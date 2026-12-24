//! Zakura transparent script verification with the Rust `zcash_script` interpreter.
#![doc(html_favicon_url = "https://zakura.com/assets/rustdoc/zakura-favicon-128.png")]
#![doc(html_logo_url = "https://zakura.com/assets/rustdoc/zakura-icon.png")]
#![doc(html_root_url = "https://docs.rs/zakura_script")]
#![forbid(unsafe_code)]

pub mod standard;

#[cfg(test)]
mod encoding_tests;
#[cfg(test)]
mod tests;

use core::fmt;
use std::{ops::Deref, sync::Arc};

use thiserror::Error;

use zakura_chain::{
    block::Height,
    parameters::{Network, NetworkUpgrade},
    transaction::{HashType, SigHasher},
    transparent,
};
use zcash_script::{
    interpreter::{CallbackTransactionSignatureChecker, Flags},
    opcode::{Operation, PossiblyBad},
    script::{self, Evaluable as _},
    Opcode,
};

/// Errors from transaction preparation and script verification.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// script verification failed
    ScriptInvalid,
    /// input index out of bounds
    TxIndex,
    /// tx is a coinbase transaction and should not be verified
    TxCoinbase,
    /// The interpreter rejected a script component.
    Interpreter {
        /// The component that failed.
        component: script::ComponentType,
        /// The interpreter error.
        #[source]
        error: script::Error,
    },
    /// transaction is invalid according to zakura_chain (not a zcash_script error)
    TxInvalid(#[from] zakura_chain::Error),
    /// The post-quantum (PQ) rules rejected this PQ input, for the reason given.
    Pq(String),
    /// The transaction has no PQ input at this index, or the PQ inputs were not prepared
    /// for verification.
    PqIndex,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&match self {
            Error::ScriptInvalid => "script verification failed".to_owned(),
            Error::TxIndex => "input index out of bounds".to_owned(),
            Error::TxCoinbase => {
                "tx is a coinbase transaction and should not be verified".to_owned()
            }
            Error::Interpreter { component, error } => {
                format!("{component:?} script failed: {error}")
            }
            Error::TxInvalid(e) => format!("tx is invalid: {e}"),
            Error::Pq(e) => format!("post-quantum input failed: {e}"),
            Error::PqIndex => "post-quantum input index out of bounds".to_owned(),
        })
    }
}

impl Error {
    /// Returns true when the script failed verification.
    ///
    /// Returns false for transaction preparation failures that prevent verification.
    pub fn is_script_failure(&self) -> bool {
        matches!(
            self,
            Error::ScriptInvalid | Error::Interpreter { .. } | Error::Pq(_)
        )
    }
}

fn parse_zip244_hash_type(raw_hash_type: i32) -> Option<HashType> {
    match raw_hash_type {
        0x01 => Some(HashType::ALL),
        0x02 => Some(HashType::NONE),
        0x03 => Some(HashType::SINGLE),
        0x81 => Some(HashType::ALL_ANYONECANPAY),
        0x82 => Some(HashType::NONE_ANYONECANPAY),
        0x83 => Some(HashType::SINGLE_ANYONECANPAY),
        _ => None,
    }
}

/// A preprocessed Transaction which can be used to verify scripts within said
/// Transaction. The cache retains its input handle so runtime ownership can
/// survive a caller's cancellation while a script worker still uses the cache.
#[derive(Debug)]
pub struct CachedFfiTransaction<T = Arc<zakura_chain::transaction::Transaction>> {
    /// The deserialized Zebra transaction.
    ///
    /// This field is private so that `transaction`, and `all_previous_outputs` always match.
    transaction: T,

    /// The outputs from previous transactions that match each input in the transaction
    /// being verified.
    all_previous_outputs: Arc<Vec<transparent::Output>>,

    /// The sighasher context to use to compute sighashes.
    sighasher: SigHasher,

    /// The PQ coins that the transaction's post-quantum (PQ) inputs spend, in PQ input
    /// order.
    pq_previous_outputs: Arc<Vec<transparent::PqOutput>>,

    /// What verifying the PQ inputs needs, or `None` for a transaction without PQ inputs,
    /// or one prepared without a network.
    pq: Option<PqVerification>,
}

/// What verifying the post-quantum (PQ) inputs of one transaction needs, computed once
/// and shared by every PQ input's check.
enum PqVerification {
    /// Native zero-allocation path for individually-authorized PQ inputs
    /// (`PqSighashVariant::Individual`). Stores whether the transaction's transparent
    /// value pool delta matches the value of every legacy and PQ coin spent less every
    /// legacy and PQ output created, matching `PreparedPqInputs::verify`.
    Individual { transparent_delta_matches: bool },
    /// Fallback to `zcash_primitives::transaction::pq::PreparedPqInputs` for shared
    /// PQ authorizations (`PqSighashVariant::Shared`) or any unknown variant.
    Prepared(
        Box<
            Result<
                zcash_primitives::transaction::pq::PreparedPqInputs,
                zcash_primitives::transaction::pq::PqInputError,
            >,
        >,
    ),
}

impl fmt::Debug for PqVerification {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Individual {
                transparent_delta_matches,
            } => f
                .debug_struct("PqVerification::Individual")
                .field("transparent_delta_matches", transparent_delta_matches)
                .finish(),
            Self::Prepared(prepared) => f
                .debug_tuple("PqVerification::Prepared")
                .field(prepared)
                .finish(),
        }
    }
}

impl PqVerification {
    fn new(
        transaction: &zakura_chain::transaction::Transaction,
        all_previous_outputs: &[transparent::Output],
        pq_previous_outputs: &[transparent::PqOutput],
        nu: NetworkUpgrade,
    ) -> Result<Self, Error> {
        if transaction.pq_sighash_variant() == transparent::PqSighashVariant::Individual {
            let spent: i128 = all_previous_outputs
                .iter()
                .map(|output| i128::from(u64::from(output.value)))
                .chain(
                    pq_previous_outputs
                        .iter()
                        .map(|output| i128::from(u64::from(output.value))),
                )
                .sum();
            let created: i128 = transaction
                .outputs()
                .iter()
                .map(|output| i128::from(u64::from(output.value)))
                .chain(
                    transaction
                        .pq_outputs()
                        .iter()
                        .map(|output| i128::from(u64::from(output.value))),
                )
                .sum();
            let delta = transaction.v7_fields().map_or(0, |fields| {
                i128::from(fields.value_deltas.transparent.zatoshis())
            });
            return Ok(Self::Individual {
                transparent_delta_matches: spent - created == delta,
            });
        }

        use zcash_protocol::value::Zatoshis;

        let zatoshis = |amount: zakura_chain::amount::Amount<zakura_chain::amount::NonNegative>| {
            Zatoshis::from_u64(u64::from(amount)).map_err(|_| Error::TxIndex)
        };
        let transparent_previous_outputs: Vec<_> = all_previous_outputs
            .iter()
            .map(|output| {
                Ok(zcash_transparent::bundle::TxOut::new(
                    zatoshis(output.value)?,
                    zcash_transparent::address::Script(script::Code(
                        output.lock_script.as_raw_bytes().to_vec(),
                    )),
                ))
            })
            .collect::<Result<_, Error>>()?;
        let pq_previous_outputs: Vec<_> = pq_previous_outputs
            .iter()
            .map(|output| {
                Ok(zcash_primitives::transaction::v7::PqTxOut::new(
                    zatoshis(output.value)?,
                    output.lock.parameters.into(),
                    output.lock.commitment,
                ))
            })
            .collect::<Result<_, Error>>()?;
        let prepared = transaction
            .to_librustzcash_data(nu)?
            .prepare_pq_inputs(&transparent_previous_outputs, &pq_previous_outputs);
        Ok(Self::Prepared(Box::new(prepared)))
    }
}

impl<T: Deref<Target = zakura_chain::transaction::Transaction>> CachedFfiTransaction<T> {
    /// Prepares a transaction from its legacy previous outputs.
    ///
    /// Returns [`Error::PqIndex`] if the transaction spends a post-quantum coin.
    /// Use [`Self::new_for_network`] to supply the coins spent by its PQ inputs.
    pub fn new(
        transaction: T,
        all_previous_outputs: Arc<Vec<transparent::Output>>,
        nu: NetworkUpgrade,
    ) -> Result<Self, Error> {
        if !transaction.pq_inputs().is_empty() {
            return Err(Error::PqIndex);
        }
        Self::from_previous_outputs(
            transaction,
            all_previous_outputs,
            Arc::new(Vec::new()),
            nu,
            None,
            None,
        )
    }

    /// Prepares the verification of every input, legacy and post-quantum (PQ), of a
    /// transaction validated at this network and height.
    ///
    /// The caller must resolve every input's previous output from trusted state:
    /// `all_previous_outputs` in legacy input order, and `pq_previous_outputs`, the PQ
    /// coins the PQ inputs spend, in PQ input order. Both feed the transaction digest.
    ///
    /// Whether PQ inputs and outputs may appear at this height at all is a consensus rule
    /// on the transaction, checked before this.
    pub fn new_for_network(
        transaction: T,
        all_previous_outputs: Arc<Vec<transparent::Output>>,
        pq_previous_outputs: Arc<Vec<transparent::PqOutput>>,
        network: &Network,
        height: Height,
    ) -> Result<Self, Error> {
        Self::new_for_network_with_txid(
            transaction,
            None,
            all_previous_outputs,
            pq_previous_outputs,
            network,
            height,
        )
    }

    /// Like [`Self::new_for_network`], reusing `txid` when the caller already computed it
    /// from `transaction` instead of re-hashing every transaction output.
    pub fn new_for_network_with_txid(
        transaction: T,
        txid: Option<zakura_chain::transaction::Hash>,
        all_previous_outputs: Arc<Vec<transparent::Output>>,
        pq_previous_outputs: Arc<Vec<transparent::PqOutput>>,
        network: &Network,
        height: Height,
    ) -> Result<Self, Error> {
        if !transaction.is_coinbase() && all_previous_outputs.len() != transaction.inputs().len() {
            return Err(Error::TxIndex);
        }
        if pq_previous_outputs.len() != transaction.pq_inputs().len() {
            return Err(Error::PqIndex);
        }
        let nu = NetworkUpgrade::current(network, height);
        let pq = if transaction.pq_inputs().is_empty() {
            None
        } else {
            Some(PqVerification::new(
                &transaction,
                &all_previous_outputs,
                &pq_previous_outputs,
                nu,
            )?)
        };
        Self::from_previous_outputs(
            transaction,
            all_previous_outputs,
            pq_previous_outputs,
            nu,
            txid,
            pq,
        )
    }

    fn from_previous_outputs(
        transaction: T,
        all_previous_outputs: Arc<Vec<transparent::Output>>,
        pq_previous_outputs: Arc<Vec<transparent::PqOutput>>,
        nu: NetworkUpgrade,
        txid: Option<zakura_chain::transaction::Hash>,
        pq: Option<PqVerification>,
    ) -> Result<Self, Error> {
        // Every v7 signature digest, legacy and shielded included, commits to the PQ coins
        // spent, so the digests the verifier checks need them.
        let sighasher = transaction.sighasher_with_txid(
            nu,
            txid,
            all_previous_outputs.clone(),
            &pq_previous_outputs,
        )?;
        Ok(Self {
            transaction,
            all_previous_outputs,
            sighasher,
            pq_previous_outputs,
            pq,
        })
    }

    /// Returns the post-quantum (PQ) inputs of this transaction.
    pub fn pq_inputs(&self) -> &[transparent::PqInput] {
        self.transaction.pq_inputs()
    }

    /// Verifies that the post-quantum (PQ) input at `pq_input_index` of the transaction
    /// correctly spends the PQ coin it refers to.
    ///
    /// The checks are those of `zcash_primitives`, which defines the PQ spend rules: the
    /// input reveals the script its coin commits to, and that script succeeds against
    /// the v7 PQ signature digest.
    pub fn is_valid_pq(&self, pq_input_index: usize) -> Result<(), Error> {
        use zcash_primitives::transaction::pq::PqInputError;

        let error = |error: &PqInputError| match error {
            PqInputError::MissingInput | PqInputError::PreviousOutputCount => Error::PqIndex,
            error => Error::Pq(error.to_string()),
        };
        let pq = self.pq.as_ref().ok_or(Error::PqIndex)?;
        match pq {
            PqVerification::Prepared(prepared) => prepared
                .as_ref()
                .as_ref()
                .map_err(error)?
                .verify(pq_input_index)
                .map_err(|e| error(&e)),
            PqVerification::Individual {
                transparent_delta_matches,
            } => {
                if !transparent_delta_matches {
                    return Err(error(&PqInputError::TransparentDeltaMismatch));
                }
                let input = self
                    .transaction
                    .pq_inputs()
                    .get(pq_input_index)
                    .ok_or(Error::PqIndex)?;
                let previous = self
                    .pq_previous_outputs
                    .get(pq_input_index)
                    .ok_or(Error::PqIndex)?;

                // Every PQ signature check in this input uses the same variant 0 digest.
                let digest = core::cell::OnceCell::new();
                let sighash = |_: &script::Code, _: &zcash_script::signature::HashType| {
                    *digest.get_or_init(|| {
                        self.sighasher
                            .v7_pq_sighash(input, previous, pq_input_index)
                            .map(|hash| hash.0)
                    })
                };
                let valid = zcash_transparent::pq::output::PqOutput::new(
                    previous.lock.parameters.into(),
                    previous.lock.commitment,
                )
                .verify_spend(
                    input.unlock_script.as_raw_bytes(),
                    &CallbackTransactionSignatureChecker {
                        sighash: &sighash,
                        lock_time: i64::from(self.transaction.raw_lock_time()),
                        is_final: input.sequence == u32::MAX,
                    },
                )
                .map_err(|e| error(&PqInputError::Output(e)))?;
                if valid {
                    Ok(())
                } else {
                    Err(error(&PqInputError::ScriptFalse))
                }
            }
        }
    }

    /// Returns the transparent inputs for this transaction.
    pub fn inputs(&self) -> &[transparent::Input] {
        self.transaction.inputs()
    }

    /// Returns the outputs from previous transactions that match each input in the transaction
    /// being verified.
    pub fn all_previous_outputs(&self) -> &Vec<transparent::Output> {
        &self.all_previous_outputs
    }

    /// Return the sighasher being used for this transaction.
    pub fn sighasher(&self) -> &SigHasher {
        &self.sighasher
    }

    /// Returns the signature operations of this transaction's inputs: the sigops of the P2SH
    /// redeem scripts its legacy inputs reveal, plus the signature checks of its post-quantum
    /// (PQ) inputs.
    ///
    /// The P2SH part mirrors zcashd's [`GetP2SHSigOpCount()`], see [`p2sh_sigop_count`]. The
    /// PQ part is [`pq_sigop_count`]. The legacy sigops of the transaction's scripts, see
    /// [`Sigops`], are not included.
    ///
    /// This must be included in the block-wide `MAX_BLOCK_SIGOPS` total to match zcashd's consensus
    /// behavior.
    ///
    /// [`GetP2SHSigOpCount()`]: https://github.com/zcash/zcash/blob/v6.11.0/src/main.cpp#L840-L852
    pub fn p2sh_sigops(&self) -> u32 {
        p2sh_sigop_count(&self.transaction, &self.all_previous_outputs)
            .saturating_add(pq_sigop_count(&self.transaction, &self.pq_previous_outputs))
    }

    /// Verify if the script in the input at `input_index` of a transaction correctly spends the
    /// matching [`transparent::Output`] it refers to.
    pub fn is_valid(&self, input_index: usize) -> Result<(), Error> {
        let previous_output = self
            .all_previous_outputs
            .get(input_index)
            .filter(|_| self.all_previous_outputs.len() == self.transaction.inputs().len())
            .ok_or(Error::TxIndex)?
            .clone();

        let transparent::Output {
            value: _,
            lock_script,
        } = previous_output;
        let script_pub_key: &[u8] = lock_script.as_raw_bytes();

        let mut flags = Flags::P2SH | Flags::CHECKLOCKTIMEVERIFY;
        // # Consensus
        //
        // > For each TransparentInputAuth whose sighashInfo specifies sighash variant 0,
        // > the hash_type byte of every nonempty signature supplied to OP_CHECKSIG,
        // > OP_CHECKSIGVERIFY, OP_CHECKMULTISIG, or OP_CHECKMULTISIGVERIFY when
        // > validating that input MUST be SIGHASH_ALL (0x01).
        //
        // <https://zips.z.cash/zip-0248#bundle-local-rules>
        //
        // The interpreter enforces this on every supplied signature, including those it
        // never checks, and fails the input with `SigHashNotAll`.
        if self.transaction.version() >= 7 {
            flags |= Flags::SigHashAllOnly;
        }

        let lock_time = self.transaction.raw_lock_time();
        let is_final = self.transaction.inputs()[input_index].sequence() == u32::MAX;
        let signature_script = match &self.transaction.inputs()[input_index] {
            transparent::Input::PrevOut {
                outpoint: _,
                unlock_script,
                sequence: _,
            } => unlock_script.as_raw_bytes(),
            transparent::Input::Coinbase { .. } => Err(Error::TxCoinbase)?,
        };

        let script =
            script::Raw::from_raw_parts(signature_script.to_vec(), script_pub_key.to_vec());

        // Returning `None` fails only this signature check, like zcashd's `CheckSig`: the
        // interpreter pushes false, which later opcodes such as `OP_NOT` may consume.
        let calculate_sighash =
            |script_code: &script::Code, hash_type: &zcash_script::signature::HashType| {
                // The interpreter rejects other hash types under `SigHashAllOnly`, and
                // the v7 sighasher has no digest for them either.
                if self.transaction.version() >= 7 {
                    let hash_type = parse_zip244_hash_type(hash_type.raw_bits())?;
                    return self
                        .sighasher()
                        .v7_transparent_sighash(hash_type, input_index)
                        .map(|sighash| sighash.0);
                }

                let script_code_vec = script_code.0.clone();

                // For pre-v5 (v4) transactions: zcashd serializes the raw
                // hash_type byte into the sighash preimage (only masking with
                // 0x1f for selection logic). Use the raw byte to match.
                if self.transaction.version() < 5 {
                    let raw_byte = hash_type
                        .raw_bits()
                        .try_into()
                        .expect("script signature hash types are one byte");
                    return Some(
                        self.sighasher()
                            .sighash_v4_raw(raw_byte, Some((input_index, script_code_vec)))
                            .0,
                    );
                }

                let our_hash_type = parse_zip244_hash_type(hash_type.raw_bits())?;

                // ZIP-244 §S.2a requires a corresponding output for
                // SIGHASH_SINGLE.
                if (our_hash_type == HashType::SINGLE
                    || our_hash_type == HashType::SINGLE_ANYONECANPAY)
                    && input_index >= self.transaction.outputs().len()
                {
                    return None;
                }

                Some(
                    self.sighasher()
                        .sighash(our_hash_type, Some((input_index, script_code_vec)))
                        .0,
                )
            };
        let checker = CallbackTransactionSignatureChecker {
            sighash: &calculate_sighash,
            lock_time: i64::from(lock_time),
            is_final,
        };
        match script.eval(flags, &checker) {
            Ok(true) => Ok(()),
            Ok(false) => Err(Error::ScriptInvalid),
            Err((component, error)) => Err(Error::Interpreter { component, error }),
        }
    }
}

/// Counts the most signature checks a post-quantum (PQ) spend can run, from the script
/// its coin commits to and the input's size.
///
/// The input's signature pushes are far larger than the legacy counter's push bound, where
/// that counter stops and would report almost none of the checks the script performs. The
/// count is the checking opcodes in the script or what the input's byte budget pays for,
/// whichever is fewer. This is accounting only: the input is still verified separately,
/// and an input that does not reveal its committed script counts as nothing here and
/// fails verification.
pub fn pq_input_sigop_count(input: &transparent::PqInput, output: &transparent::PqOutput) -> u32 {
    zcash_transparent::pq::output::PqOutput::new(
        output.lock.parameters.into(),
        output.lock.commitment,
    )
    .authenticate_spend(input.unlock_script.as_raw_bytes())
    .map_or(0, |spend| spend.sig_op_count())
}

/// Returns the signature checks of all of `tx`'s post-quantum (PQ) inputs, see
/// [`pq_input_sigop_count`].
///
/// When the PQ inputs share one authorization, only the first input's script runs, so
/// only the first input counts, against the coin it spends. Every later input carries an
/// empty script and counts nothing.
///
/// A sighash variant this node does not know counts `u32::MAX`, more than any
/// transaction may hold. Transaction verification is what rejects such a transaction.
///
/// `spent_pq_outputs` must hold the PQ coin each PQ input spends, in PQ input order. A PQ
/// input without one counts nothing here, and verification rejects its transaction.
pub fn pq_sigop_count(
    tx: &zakura_chain::transaction::Transaction,
    spent_pq_outputs: &[transparent::PqOutput],
) -> u32 {
    let Some(counted_inputs) = tx.scripted_pq_inputs() else {
        return u32::MAX;
    };
    tx.pq_inputs()
        .iter()
        .zip(spent_pq_outputs)
        .take(counted_inputs)
        .map(|(input, output)| pq_input_sigop_count(input, output))
        .fold(0, u32::saturating_add)
}

/// Trait for counting the number of transparent signature operations in the transparent inputs and
/// outputs of a transaction.
///
/// Mirrors zcashd's [`GetLegacySigOpCount()`].
///
/// All transparent inputs are included, including the coinbase input script. zcashd charges
/// coinbase `scriptSig` sigops against the block `MAX_BLOCK_SIGOPS` limit, so Zebra must do the
/// same to avoid a consensus split.
///
/// [`GetLegacySigOpCount()`]: https://github.com/zcash/zcash/blob/v6.11.0/src/main.cpp#L826-L836
pub trait Sigops {
    /// Returns the number of transparent signature operations in the
    /// transparent inputs and outputs of the given transaction.
    fn sigops(&self) -> u32 {
        self.scripts()
            .map(|script| legacy_sigop_count(&script))
            .sum()
    }

    /// Returns an iterator over the input and output scripts in the transaction.
    ///
    /// For consensus sigop accounting, this must include the coinbase input
    /// script (height prefix followed by extra data), matching zcashd's
    /// `GetLegacySigOpCount()`.
    fn scripts(&self) -> impl Iterator<Item = Vec<u8>>;
}

impl Sigops for zakura_chain::transaction::Transaction {
    fn scripts(&self) -> impl Iterator<Item = Vec<u8>> {
        self.inputs()
            .iter()
            .map(|input| match input {
                transparent::Input::PrevOut { unlock_script, .. } => {
                    unlock_script.as_raw_bytes().to_vec()
                }
                // Coinbase scriptSig = encoded height || extra data, which must be reconstructed
                // for sigop counting. `coinbase_script()` round-trips through
                // `write_coinbase_height`, which only fails when called on a malformed in-memory
                // genesis coinbase. Any coinbase that was successfully deserialized round-trips
                // cleanly, so this `expect` cannot fire on validation paths.
                transparent::Input::Coinbase { .. } => input
                    .coinbase_script()
                    .expect("coinbase_script reconstructs from a deserialized coinbase input"),
            })
            .chain(
                self.outputs()
                    .iter()
                    .map(|o| o.lock_script.as_raw_bytes().to_vec()),
            )
    }
}

impl Sigops for zakura_chain::transaction::UnminedTx {
    fn scripts(&self) -> impl Iterator<Item = Vec<u8>> {
        self.transaction().scripts()
    }
}

impl<T: Deref<Target = zakura_chain::transaction::Transaction>> Sigops for CachedFfiTransaction<T> {
    fn scripts(&self) -> impl Iterator<Item = Vec<u8>> {
        self.transaction.scripts()
    }
}

impl Sigops for zcash_primitives::transaction::Transaction {
    fn scripts(&self) -> impl Iterator<Item = Vec<u8>> {
        self.transparent_bundle().into_iter().flat_map(|bundle| {
            // `zcash_primitives` stores the coinbase input's full serialized scriptSig (height
            // prefix + extra data) in the synthesized input's script_sig, so it is included as-is
            // for sigop counting.
            bundle
                .vin
                .iter()
                .map(|i| i.script_sig().0 .0.clone())
                .chain(bundle.vout.iter().map(|o| o.script_pubkey().0 .0.clone()))
        })
    }
}

/// Counts the signature operations in `script` like zcashd's `CScript::GetSigOpCount(false)`.
///
/// zcashd reads opcodes with `GetOp` and applies no execution limits. This function therefore
/// counts sigops after pushes larger than the 520-byte execution limit, which output scripts can
/// contain because creating an output never executes its script. Every `CHECKMULTISIG` counts as
/// the maximum key count. A truncated push ends the count, like a `GetOp` failure.
pub fn legacy_sigop_count(mut script: &[u8]) -> u32 {
    // `Operation` is `repr(u8)`, so each cast yields the opcode byte.
    const CHECKSIG: u8 = Operation::OP_CHECKSIG as u8;
    const CHECKSIGVERIFY: u8 = Operation::OP_CHECKSIGVERIFY as u8;
    const CHECKMULTISIG: u8 = Operation::OP_CHECKMULTISIG as u8;
    const CHECKMULTISIGVERIFY: u8 = Operation::OP_CHECKMULTISIGVERIFY as u8;
    /// zcashd's `MAX_PUBKEYS_PER_MULTISIG`.
    const MAX_PUBKEYS_PER_MULTISIG: u32 = 20;

    let mut count = 0;
    while let Some((&opcode, rest)) = script.split_first() {
        let Some(rest) = skip_push_data(opcode, rest) else {
            break;
        };
        script = rest;
        count += match opcode {
            CHECKSIG | CHECKSIGVERIFY => 1,
            CHECKMULTISIG | CHECKMULTISIGVERIFY => MAX_PUBKEYS_PER_MULTISIG,
            _ => 0,
        };
    }
    count
}

/// Returns `script` after the push data of `opcode`, or `None` if the push data is truncated.
///
/// `script` starts after `opcode`. Opcodes that push no data return `script` unchanged.
fn skip_push_data(opcode: u8, script: &[u8]) -> Option<&[u8]> {
    /// Splits a little-endian length of `N` bytes off the front of `script`.
    fn length<const N: usize>(script: &[u8]) -> Option<(usize, &[u8])> {
        let (length, rest) = script.split_first_chunk::<N>()?;
        let mut bytes = [0; 4];
        bytes[..N].copy_from_slice(length);
        Some((usize::try_from(u32::from_le_bytes(bytes)).ok()?, rest))
    }

    let (length, script) = match opcode {
        // Direct pushes of 0 to 75 bytes, then OP_PUSHDATA1, OP_PUSHDATA2, and OP_PUSHDATA4.
        0x00..=0x4b => (usize::from(opcode), script),
        0x4c => length::<1>(script)?,
        0x4d => length::<2>(script)?,
        0x4e => length::<4>(script)?,
        _ => (0, script),
    };
    script.get(length..)
}

/// Extract the redeem script bytes from a P2SH scriptSig.
///
/// Mirrors zcashd's P2SH redeem-script extraction in
/// [`CScript::GetSigOpCount(const CScript& scriptSig)`].
///
/// Iterates the scriptSig opcodes and returns the last successfully pushed data value. Returns
/// `None` if any opcode fails to parse, OR if any opcode is not a push value (zcashd: `opcode >
/// OP_16`). This matches zcashd's behavior of returning 0 P2SH sigops for malformed or
/// non-push-only scriptSigs.
///
/// [`CScript::GetSigOpCount(const CScript& scriptSig)`]: https://github.com/zcash/zcash/blob/v6.11.0/src/script/script.cpp#L176-L199
fn extract_p2sh_redeem_script(unlock_script: &transparent::Script) -> Option<Vec<u8>> {
    let code = script::Code(unlock_script.as_raw_bytes().to_vec());
    let mut last_push_data: Option<Vec<u8>> = None;
    for opcode in code.parse() {
        match opcode {
            Ok(PossiblyBad::Good(Opcode::PushValue(pv))) => {
                last_push_data = Some(pv.value());
            }
            // Non-push opcode (operation, control, or bad) or parse error: zcashd returns 0 sigops
            // in this case. Match that behavior by discarding any data collected so far.
            _ => return None,
        }
    }
    last_push_data
}

/// Returns the P2SH sigop count for a single input.
///
/// `spent_output` must be the output spent by `input`.
///
/// Returns 0 for non-P2SH inputs, coinbase inputs, and P2SH inputs where no redeem script can be
/// extracted from the scriptSig (mirroring zcashd's `CScript::GetSigOpCount(scriptSig)`, which
/// returns 0 when the scriptSig is not push-only).
///
/// This is the per-input counting used by [`p2sh_sigop_count`] for the block-wide consensus sigop
/// total, and by the mempool standardness gate that rejects high-sigop P2SH inputs before script
/// verification.
pub fn p2sh_input_sigop_count(
    input: &transparent::Input,
    spent_output: &transparent::Output,
) -> u32 {
    let unlock_script = match input {
        transparent::Input::PrevOut { unlock_script, .. } => unlock_script,
        transparent::Input::Coinbase { .. } => return 0,
    };

    let lock_code = script::Code(spent_output.lock_script.as_raw_bytes().to_vec());

    if !lock_code.is_pay_to_script_hash() {
        return 0;
    }

    let Some(redeemed_bytes) = extract_p2sh_redeem_script(unlock_script) else {
        return 0;
    };

    // Count the redeem script's sigops in zcashd's "accurate" mode, matching
    // `GetP2SHSigOpCount` -> `CScript::GetSigOpCount(scriptSig)` -> `subscript.GetSigOpCount(true)`.
    // The redeem script is at most 520 bytes, so `zcash_script`'s execution push limit cannot stop
    // this count early. Disabled opcodes, including OP_CODESEPARATOR, do not stop it either.
    script::Code(redeemed_bytes).sig_op_count(true)
}

/// Returns the total number of P2SH sigops across all inputs of `tx`.
///
/// Mirrors zcashd's [`GetP2SHSigOpCount()`].
///
/// Coinbase transactions always return zero, matching zcashd's early-return for `tx.IsCoinBase()`.
/// Callers are therefore permitted to pass an empty `spent_outputs` slice for coinbase transactions
/// (which is what the block-verifier does, since coinbase inputs have no previous output).
///
/// # Correctness
///
/// For non-coinbase transactions, `spent_outputs.len()` must equal the number of transparent inputs
/// in `tx`. If the lengths differ, `zip()` silently truncates the longer iterator, causing an
/// incorrect (undercount) result.
///
/// # Panics
///
/// Panics if a non-coinbase transaction is passed a misaligned `spent_outputs` slice.
///
/// [`GetP2SHSigOpCount()`]: https://github.com/zcash/zcash/blob/v6.11.0/src/main.cpp#L840-L852
pub fn p2sh_sigop_count(
    tx: &zakura_chain::transaction::Transaction,
    spent_outputs: &[transparent::Output],
) -> u32 {
    if tx.is_coinbase() {
        return 0;
    }

    assert_eq!(
        tx.inputs().len(),
        spent_outputs.len(),
        "spent_outputs must align with transaction inputs for non-coinbase txs"
    );

    tx.inputs()
        .iter()
        .zip(spent_outputs.iter())
        .map(|(input, spent_output)| p2sh_input_sigop_count(input, spent_output))
        .sum()
}
