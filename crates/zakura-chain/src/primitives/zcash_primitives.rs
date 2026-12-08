//! Contains code that interfaces with the zcash_primitives crate from
//! librustzcash.

use std::{io, sync::Arc};

use zcash_primitives::transaction as zp_tx;
use zcash_protocol::value::{BalanceError, ZatBalance, Zatoshis};
use zcash_script::script;

use crate::{
    amount::{Amount, NonNegative},
    parameters::NetworkUpgrade,
    serialization::ZcashSerialize,
    transaction::{
        v7::{ShieldedSighashes, V7SighashCache},
        AuthDigest, Hash, HashType, SigHash, Transaction,
    },
    transparent::{self, Script},
    Error,
};

// TODO: move copied and modified code to a separate module.
//
// Used by boilerplate code below.

#[derive(Clone, Debug)]
struct TransparentAuth {
    all_prev_outputs: Arc<Vec<transparent::Output>>,
}

impl zcash_transparent::bundle::Authorization for TransparentAuth {
    type ScriptSig = zcash_transparent::address::Script;
}

// In this block we convert our Output to a librustzcash to TxOut.
// (We could do the serialize/deserialize route but it's simple enough to convert manually)
impl zcash_transparent::sighash::TransparentAuthorizingContext for TransparentAuth {
    fn input_amounts(&self) -> Vec<Zatoshis> {
        self.all_prev_outputs
            .iter()
            .map(|prevout| {
                prevout
                    .value
                    .try_into()
                    .expect("will not fail since it was previously validated")
            })
            .collect()
    }

    fn input_scriptpubkeys(&self) -> Vec<zcash_transparent::address::Script> {
        self.all_prev_outputs
            .iter()
            .map(|prevout| {
                zcash_transparent::address::Script(script::Code(
                    prevout.lock_script.as_raw_bytes().into(),
                ))
            })
            .collect()
    }
}

// Boilerplate mostly copied from `zcash/src/rust/src/transaction_ffi.rs` which is required
// to compute sighash.
// TODO: remove/change if they improve the API to not require this.

struct MapTransparent {
    auth: TransparentAuth,
}

impl zcash_transparent::bundle::MapAuth<zcash_transparent::bundle::Authorized, TransparentAuth>
    for MapTransparent
{
    fn map_script_sig(
        &self,
        s: <zcash_transparent::bundle::Authorized as zcash_transparent::bundle::Authorization>::ScriptSig,
    ) -> <TransparentAuth as zcash_transparent::bundle::Authorization>::ScriptSig {
        s
    }

    fn map_authorization(&self, _: zcash_transparent::bundle::Authorized) -> TransparentAuth {
        // TODO: This map should consume self, so we can move self.auth
        self.auth.clone()
    }
}

struct IdentityMap;

impl
    zp_tx::components::sapling::MapAuth<
        sapling_crypto::bundle::Authorized,
        sapling_crypto::bundle::Authorized,
    > for IdentityMap
{
    fn map_spend_proof(
        &mut self,
        p: <sapling_crypto::bundle::Authorized as sapling_crypto::bundle::Authorization>::SpendProof,
    ) -> <sapling_crypto::bundle::Authorized as sapling_crypto::bundle::Authorization>::SpendProof
    {
        p
    }

    fn map_output_proof(
        &mut self,
        p: <sapling_crypto::bundle::Authorized as sapling_crypto::bundle::Authorization>::OutputProof,
    ) -> <sapling_crypto::bundle::Authorized as sapling_crypto::bundle::Authorization>::OutputProof
    {
        p
    }

    fn map_auth_sig(
        &mut self,
        s: <sapling_crypto::bundle::Authorized as sapling_crypto::bundle::Authorization>::AuthSig,
    ) -> <sapling_crypto::bundle::Authorized as sapling_crypto::bundle::Authorization>::AuthSig
    {
        s
    }

    fn map_authorization(
        &mut self,
        a: sapling_crypto::bundle::Authorized,
    ) -> sapling_crypto::bundle::Authorized {
        a
    }
}

impl zp_tx::components::orchard::MapAuth<orchard::bundle::Authorized, orchard::bundle::Authorized>
    for IdentityMap
{
    fn map_spend_auth(
        &self,
        s: <orchard::bundle::Authorized as orchard::bundle::Authorization>::SpendAuth,
    ) -> <orchard::bundle::Authorized as orchard::bundle::Authorization>::SpendAuth {
        s
    }

    fn map_authorization(&self, a: orchard::bundle::Authorized) -> orchard::bundle::Authorized {
        a
    }
}

#[derive(Debug)]
struct PrecomputedAuth {}

impl zp_tx::Authorization for PrecomputedAuth {
    type TransparentAuth = TransparentAuth;
    type SaplingAuth = sapling_crypto::bundle::Authorized;
    type OrchardAuth = orchard::bundle::Authorized;

    #[cfg(zcash_unstable = "zfuture")]
    type TzeAuth = zp_tx::components::tze::Authorized;
}

// End of (mostly) copied code

/// Convert a Zebra transparent::Output into a librustzcash one.
impl TryFrom<&transparent::Output> for zcash_transparent::bundle::TxOut {
    type Error = io::Error;

    #[allow(clippy::unwrap_in_result)]
    fn try_from(output: &transparent::Output) -> Result<Self, Self::Error> {
        let serialized_output_bytes = output
            .zcash_serialize_to_vec()
            .expect("zcash_primitives and Zakura transparent output formats must be compatible");

        zcash_transparent::bundle::TxOut::read(&mut serialized_output_bytes.as_slice())
    }
}

/// Convert a Zebra transparent::Output into a librustzcash one.
impl TryFrom<transparent::Output> for zcash_transparent::bundle::TxOut {
    type Error = io::Error;

    // The borrow is actually needed to use TryFrom<&transparent::Output>
    #[allow(clippy::needless_borrow)]
    fn try_from(output: transparent::Output) -> Result<Self, Self::Error> {
        (&output).try_into()
    }
}

/// Convert a Zebra non-negative Amount into a librustzcash one.
impl TryFrom<Amount<NonNegative>> for zcash_protocol::value::Zatoshis {
    type Error = BalanceError;

    fn try_from(amount: Amount<NonNegative>) -> Result<Self, Self::Error> {
        zcash_protocol::value::Zatoshis::from_nonnegative_i64(amount.into())
    }
}

impl TryFrom<Amount> for ZatBalance {
    type Error = BalanceError;

    fn try_from(amount: Amount) -> Result<Self, Self::Error> {
        ZatBalance::from_i64(amount.into())
    }
}

/// Convert a Zebra Script into a librustzcash one.
impl From<&Script> for zcash_transparent::address::Script {
    fn from(script: &Script) -> Self {
        zcash_transparent::address::Script(script::Code(script.as_raw_bytes().to_vec()))
    }
}

/// Convert a Zebra Script into a librustzcash one.
impl From<Script> for zcash_transparent::address::Script {
    // The borrow is actually needed to use From<&Script>
    #[allow(clippy::needless_borrow)]
    fn from(script: Script) -> Self {
        (&script).into()
    }
}

/// Precomputed data used for sighash or txid computation.
#[derive(Debug)]
pub(crate) struct PrecomputedTxData {
    tx_data: zp_tx::TransactionData<PrecomputedAuth>,
    all_previous_outputs: Arc<Vec<transparent::Output>>,
}

impl PrecomputedTxData {
    /// Computes the data used for sighash or txid computation.
    ///
    /// # Inputs
    ///
    /// - `tx`: the relevant transaction.
    /// - `nu`: the network upgrade to which the transaction belongs.
    /// - `all_previous_outputs`: the transparent Output matching each transparent input in `tx`.
    ///
    /// # Errors
    ///
    /// - If `tx` can't be converted to its `librustzcash` equivalent.
    /// - If `nu` doesn't contain a consensus branch id convertible to its `librustzcash`
    ///   equivalent.
    ///
    /// # Consensus
    ///
    /// > [NU5 only, pre-NU6] All transactions MUST use the NU5 consensus branch ID `0xF919A198` as
    /// > defined in [ZIP-252].
    ///
    /// > [NU6 only] All transactions MUST use the NU6 consensus branch ID `0xC8E71055` as defined
    /// > in  [ZIP-253].
    ///
    /// # Notes
    ///
    /// The check that ensures compliance with the two consensus rules stated above takes place in
    /// the [`Transaction::to_librustzcash`] method. If the check fails, the tx can't be converted
    /// to its `librustzcash` equivalent, which leads to an error. The check relies on the passed
    /// `nu` parameter, which uniquely represents a consensus branch id and can, therefore, be used
    /// as an equivalent to a consensus branch id. The desired `nu` is set either by the script or
    /// tx verifier in `zakura-consensus`.
    ///
    /// [ZIP-252]: <https://zips.z.cash/zip-0252>
    /// [ZIP-253]: <https://zips.z.cash/zip-0253>
    pub(crate) fn new(
        tx: &Transaction,
        nu: NetworkUpgrade,
        all_previous_outputs: Arc<Vec<transparent::Output>>,
    ) -> Result<PrecomputedTxData, Error> {
        let tx = tx.to_librustzcash_data(nu)?;

        let f_transparent = MapTransparent {
            auth: TransparentAuth {
                all_prev_outputs: all_previous_outputs.clone(),
            },
        };

        let tx_data: zp_tx::TransactionData<PrecomputedAuth> = tx.map_authorization(
            f_transparent,
            IdentityMap,
            IdentityMap,
            #[cfg(zcash_unstable = "zfuture")]
            (),
        );

        Ok(PrecomputedTxData {
            tx_data,
            all_previous_outputs,
        })
    }

    /// Computes the v7 PQ input digest with the same Common implementation as the signer.
    ///
    /// `previous_outputs` are the PQ coins that all PQ inputs spend, in PQ input order.
    /// Returns `None` unless there is one per PQ input.
    pub(crate) fn pq_signature_hash(
        &self,
        input_index: usize,
        previous_outputs: &[transparent::PqOutput],
    ) -> Option<SigHash> {
        let digest = self
            .v7_signature_hashes(previous_outputs)?
            .pq_signature_hash(input_index)
            .ok()?;
        Some(SigHash(*digest.as_ref()))
    }

    /// Prepares Common's v7 signature digests, which commit to the outputs the legacy
    /// inputs spend and to `previous_pq_outputs`, the PQ coins the PQ inputs spend.
    /// Returns `None` if the transaction is not v7 or a list does not have one entry per
    /// input.
    fn v7_signature_hashes(
        &self,
        previous_pq_outputs: &[transparent::PqOutput],
    ) -> Option<zp_tx::sighash::V7SignatureHashes<'_, PrecomputedAuth>> {
        let spent = previous_pq_outputs
            .iter()
            .map(|output| {
                Some(zp_tx::v7::PqTxOut::new(
                    output.value.try_into().ok()?,
                    output.lock.parameters.into(),
                    output.lock.commitment,
                ))
            })
            .collect::<Option<Vec<_>>>()?;
        zp_tx::sighash::V7SignatureHashes::new(&self.tx_data, &spent).ok()
    }

    /// Computes, with Common, every digest that the legacy transparent and shielded
    /// signatures of a v7 transaction sign, or returns `None` if the transaction is not
    /// v7.
    ///
    /// `previous_pq_outputs` are the PQ coins that all PQ inputs spend, in PQ input order.
    /// Every digest commits to them and to the outputs the legacy inputs spend, so if
    /// either list does not have one entry per input the cache holds no digests.
    pub(crate) fn v7_sighash_cache(
        &self,
        previous_pq_outputs: &[transparent::PqOutput],
    ) -> Option<V7SighashCache> {
        use zp_tx::v7::ShieldedBundleType;

        if self.tx_data.version() != zp_tx::TxVersion::V7 {
            return None;
        }
        let input_count = self
            .tx_data
            .transparent_bundle()
            .map_or(0, |bundle| bundle.vin.len());
        // Common does not read the spent outputs of a transaction without a transparent
        // bundle, so it would accept any number of them; the verifier must supply one per
        // legacy input.
        if self.all_previous_outputs.len() != input_count {
            return Some(V7SighashCache::default());
        }
        let Some(hashes) = self.v7_signature_hashes(previous_pq_outputs) else {
            return Some(V7SighashCache::default());
        };
        let transparent = (0..input_count)
            .map(|input_index| self.v7_transparent_sighash(&hashes, input_index))
            .collect();
        let shielded = |bundle_type| {
            hashes
                .shielded_sighashes(bundle_type)
                .ok()
                .map(ShieldedSighashes::from)
        };
        Some(V7SighashCache::new(
            transparent,
            shielded(ShieldedBundleType::Sapling),
            shielded(ShieldedBundleType::Orchard),
            shielded(ShieldedBundleType::Ironwood),
        ))
    }

    /// Computes the `SIGHASH_ALL` digest of the signature on the legacy transparent input
    /// at `input_index` from the prepared digests, or `None` if Common refuses it, as it
    /// does for a position that does not fit in two bytes.
    fn v7_transparent_sighash(
        &self,
        hashes: &zp_tx::sighash::V7SignatureHashes<'_, PrecomputedAuth>,
        input_index: usize,
    ) -> Option<SigHash> {
        let output = self.all_previous_outputs.get(input_index)?;
        let bundle = self.tx_data.transparent_bundle()?;
        let script_pubkey: zcash_transparent::address::Script = (&output.lock_script).into();
        // Variant 0 commits to the spent script public key, not to a script code.
        let input = zcash_transparent::sighash::SignableInput::from_parts(
            bundle,
            zcash_transparent::sighash::SighashType::ALL,
            input_index,
            &script_pubkey,
            &script_pubkey,
            output.value.try_into().ok()?,
        )
        .ok()?;
        let sighash = hashes
            .signature_hash(&zp_tx::sighash::SignableInput::Transparent(input))
            .ok()?;
        Some(SigHash(*sighash.as_ref()))
    }

    /// Prepares the checks of the transaction's post-quantum inputs: see
    /// [`zp_tx::TransactionData::prepare_pq_inputs`].
    pub(crate) fn prepare_pq_inputs(
        &self,
        transparent_previous_outputs: &[zcash_transparent::bundle::TxOut],
        pq_previous_outputs: &[zp_tx::v7::PqTxOut],
    ) -> Result<zp_tx::pq::PreparedPqInputs, zp_tx::pq::PqInputError> {
        self.tx_data
            .prepare_pq_inputs(transparent_previous_outputs, pq_previous_outputs)
    }

    /// Returns the Orchard bundle in `tx_data`.
    pub fn orchard_bundle(
        &self,
    ) -> Option<orchard::bundle::Bundle<orchard::bundle::Authorized, ZatBalance>> {
        self.tx_data.orchard_bundle().cloned()
    }

    /// Returns the Ironwood bundle in `tx_data`.
    pub fn ironwood_bundle(
        &self,
    ) -> Option<orchard::bundle::Bundle<orchard::bundle::Authorized, ZatBalance>> {
        self.tx_data.ironwood_bundle().cloned()
    }

    /// Returns the Sapling bundle in `tx_data`.
    pub fn sapling_bundle(
        &self,
    ) -> Option<sapling_crypto::Bundle<sapling_crypto::bundle::Authorized, ZatBalance>> {
        self.tx_data.sapling_bundle().cloned()
    }
}

/// Internal error type returned by [`sighash_inner`] when a sighash request
/// violates one of the documented preconditions of [`sighash`] or
/// [`sighash_v4_raw`].
///
/// Public callers (`SigHasher::sighash`, `SigHasher::sighash_v4_raw`) document
/// these conditions as panics, so they unwrap the result at the public
/// boundary. Keeping the internal code `Result`-shaped avoids spreading
/// `.expect()` calls across multiple locations whose justifications all
/// depend on the same caller invariants.
#[derive(Debug)]
enum SighashError {
    /// Caller passed an `input_index` greater than or equal to the number of
    /// transparent inputs the caller declared in `all_previous_outputs`.
    InputIndexOutOfBounds {
        input_index: usize,
        input_count: usize,
    },
    /// Caller asked for a transparent sighash on a transaction that
    /// `zcash_primitives` parsed without a transparent bundle. This contradicts
    /// the precondition that `Some((input_index, _))` is only passed for
    /// transactions with at least one transparent input.
    NoTransparentBundle,
    /// `input_index` is within bounds for `all_previous_outputs` but out of
    /// bounds for the transparent bundle's `vin` returned by
    /// `zcash_primitives`. Reaching this branch indicates a serialize /
    /// deserialize round-trip inconsistency between Zebra's `Transaction` and
    /// the parsed `zcash_primitives::Transaction`, which would be a bug in
    /// either crate.
    BundleInputCountMismatch {
        input_index: usize,
        bundle_vin_len: usize,
        all_prev_outputs_len: usize,
    },
    /// The previous output's value could not be converted to `Zatoshis`.
    /// Reaching this branch means the caller passed an output whose amount
    /// was not validated by the consensus rules before sighash computation.
    InvalidPreviousOutputAmount,
    /// `zcash_primitives` refused to compute the signature hash, as it does for a v7
    /// signature that does not use `SIGHASH_ALL`.
    Common(zp_tx::sighash::SighashError),
}

impl std::fmt::Display for SighashError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InputIndexOutOfBounds {
                input_index,
                input_count,
            } => write!(
                f,
                "input_index {input_index} is out of bounds (transaction has \
                 {input_count} transparent inputs)"
            ),
            Self::NoTransparentBundle => f.write_str(
                "transparent sighash requested for a transaction with no \
                 transparent bundle (vin and vout both empty)",
            ),
            Self::BundleInputCountMismatch {
                input_index,
                bundle_vin_len,
                all_prev_outputs_len,
            } => write!(
                f,
                "input_index {input_index} valid for all_previous_outputs (len \
                 {all_prev_outputs_len}) but out of bounds for the parsed \
                 transparent bundle (vin len {bundle_vin_len}); this indicates \
                 a serialize/deserialize round-trip inconsistency"
            ),
            Self::InvalidPreviousOutputAmount => f.write_str(
                "previous output amount could not be converted to Zatoshis; \
                 the amount should have been validated before sighash \
                 computation",
            ),
            Self::Common(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for SighashError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Common(error) => Some(error),
            _ => None,
        }
    }
}

/// Compute a signature hash using librustzcash.
///
/// # Inputs
///
/// - `precomputed_tx_data`: precomputed data for the transaction whose
///   signature hash is being computed.
/// - `hash_type`: the type of hash (SIGHASH) being used.
/// - `input_index_script_code`: a tuple with the index of the transparent Input
///   for which we are producing a sighash and the respective script code being
///   validated, or None if it's a shielded input.
///
/// # Panics
///
/// - if `input_index_script_code` is `Some((input_index, _))` and `input_index`
///   is out of bounds for `precomputed_tx_data.all_previous_outputs`. The
///   public callers in `zakura-chain` document this as a precondition.
/// - if the previous output at `input_index` has a value that cannot be
///   converted to `Zatoshis`. Output values are validated before sighash
///   computation, so this branch is unreachable in practice.
pub(crate) fn sighash(
    precomputed_tx_data: &PrecomputedTxData,
    hash_type: HashType,
    input_index_script_code: Option<(usize, Vec<u8>)>,
) -> SigHash {
    sighash_inner(
        precomputed_tx_data,
        hash_type.try_into().expect("hash type should be canonical"),
        input_index_script_code,
    )
    .expect(
        "sighash precondition violated: callers must pass an in-bounds \
         input_index when computing a transparent sighash, and the transaction \
         must contain the transparent input being signed",
    )
}

/// Compute a pre-V5 (V4) signature hash using the raw `hash_type` byte.
///
/// `zcashd` serializes the full raw byte into the V4 sighash preimage and only
/// masks with `SIGHASH_MASK` (0x1f) for selection logic. Callers handling V5+
/// transactions must use [`sighash`] instead so ZIP-244 strictness is enforced.
///
/// # Panics
///
/// Same preconditions as [`sighash`].
pub(crate) fn sighash_v4_raw(
    precomputed_tx_data: &PrecomputedTxData,
    raw_hash_type: u8,
    input_index_script_code: Option<(usize, Vec<u8>)>,
) -> SigHash {
    sighash_inner(
        precomputed_tx_data,
        zcash_transparent::sighash::SighashType::from_raw(raw_hash_type),
        input_index_script_code,
    )
    .expect(
        "sighash precondition violated: callers must pass an in-bounds \
         input_index when computing a transparent sighash, and the transaction \
         must contain the transparent input being signed",
    )
}

/// Internal sighash computation that surfaces precondition violations through
/// `Result` instead of spreading `.expect()` calls across multiple sites.
///
/// All callers in `zakura-chain` unwrap the returned `Result` at the public
/// boundary, but funnelling the error variants through one type makes it
/// obvious which preconditions each call site relies on.
fn sighash_inner(
    precomputed_tx_data: &PrecomputedTxData,
    sighash_type: zcash_transparent::sighash::SighashType,
    input_index_script_code: Option<(usize, Vec<u8>)>,
) -> Result<SigHash, SighashError> {
    let lock_script: zcash_transparent::address::Script;
    let unlock_script: zcash_transparent::address::Script;
    let signable_input = match input_index_script_code {
        Some((input_index, script_code)) => {
            // The `all_previous_outputs` vector is supplied by the caller in
            // 1:1 correspondence with `tx.inputs()`, and the transparent
            // bundle was produced by round-tripping the same transaction
            // bytes through `zcash_primitives::Transaction::read`. Both have
            // length equal to `tx.inputs().len()`, so an out-of-bounds index
            // is a caller error that should be reported once here.
            let all_prev_outputs_len = precomputed_tx_data.all_previous_outputs.len();
            let output = precomputed_tx_data
                .all_previous_outputs
                .get(input_index)
                .ok_or(SighashError::InputIndexOutOfBounds {
                    input_index,
                    input_count: all_prev_outputs_len,
                })?;
            // `zcash_primitives::Transaction::read` returns
            // `transparent_bundle = None` only when both `vin` and `vout` are
            // empty. The caller only reaches this branch with `Some(_)` when
            // the transaction has at least one transparent input, so reaching
            // a `None` here means the caller violated the precondition or
            // librustzcash changed its behaviour.
            let bundle = precomputed_tx_data
                .tx_data
                .transparent_bundle()
                .ok_or(SighashError::NoTransparentBundle)?;
            lock_script = output.lock_script.clone().into();
            unlock_script = zcash_transparent::address::Script(script::Code(script_code));
            let value = output
                .value
                .try_into()
                .map_err(|_| SighashError::InvalidPreviousOutputAmount)?;
            let from_parts = zcash_transparent::sighash::SignableInput::from_parts(
                bundle,
                sighash_type,
                input_index,
                &unlock_script,
                &lock_script,
                value,
            )
            .map_err(|_| SighashError::BundleInputCountMismatch {
                input_index,
                bundle_vin_len: bundle.vin.len(),
                all_prev_outputs_len,
            })?;
            zp_tx::sighash::SignableInput::Transparent(from_parts)
        }
        None => zp_tx::sighash::SignableInput::Shielded,
    };

    let tx_data = &precomputed_tx_data.tx_data;
    let sighash: [u8; 32] = match tx_data.version() {
        // `SigHasher` answers v5 and later signature hashes from its native ZIP-244 cache, so
        // only the tests that compare against librustzcash reach this arm. It hashes the
        // transaction's effecting data on every call rather than caching it.
        zp_tx::TxVersion::V5 | zp_tx::TxVersion::V6 | zp_tx::TxVersion::V7 => {
            let txid_parts = tx_data.digest(zp_tx::txid::TxIdDigester);
            *zp_tx::sighash::signature_hash(tx_data, &signable_input, &txid_parts)
                .map_err(SighashError::Common)?
                .as_ref()
        }
        // `signature_hash` sends these versions to the same function, without the digests.
        zp_tx::TxVersion::Sprout(_) | zp_tx::TxVersion::V3 | zp_tx::TxVersion::V4 => {
            v4_signature_hash(tx_data, &signable_input)
        }
    };
    Ok(SigHash(sighash))
}

/// Returns the ZIP-243 signature hash of a pre-v5 transaction.
fn v4_signature_hash(
    tx_data: &zp_tx::TransactionData<PrecomputedAuth>,
    signable_input: &zp_tx::sighash::SignableInput<'_>,
) -> [u8; 32] {
    zp_tx::sighash_v4::v4_signature_hash(tx_data, signable_input)
        .as_bytes()
        .try_into()
        .expect("ZIP-243 signature hashes are 32 bytes")
}

/// Compute the authorizing data commitment of this transaction as specified in [ZIP-244].
///
/// # Panics
///
/// If passed a pre-v5 transaction.
///
/// [ZIP-244]: https://zips.z.cash/zip-0244
pub(crate) fn auth_digest(tx: &Transaction) -> AuthDigest {
    // ZIP 248 v7 digests are always native.
    if let Some(v7) = crate::transaction::v7::V7Ref::of(tx) {
        return v7.authorizing_digest();
    }

    // Compute the v5/v6 ZIP-244 authorizing-data digest natively, avoiding the
    // `librustzcash` reparse (see `crate::transaction::zip244`). Unsupported
    // versions fall back to `librustzcash`.
    if let Some(auth_digest) = crate::transaction::zip244::auth_digest(tx) {
        return auth_digest;
    }

    let nu = tx.network_upgrade().expect("v5+ tx has a network upgrade");

    AuthDigest(
        tx.to_librustzcash(nu)
            .expect("v5+ tx is convertible to its `zcash_params` equivalent")
            .auth_commitment()
            .as_ref()
            .try_into()
            .expect("digest has the correct size"),
    )
}

/// Compute both the transaction ID (txid) and the ZIP-244 authorizing-data
/// commitment of a v5+ transaction from a shared native ZIP-244
/// decomposition, falling back to `librustzcash` for unsupported versions.
///
/// # Panics
///
/// If passed a pre-v5 transaction.
pub(crate) fn txid_and_auth_digest(tx: &Transaction) -> (Hash, AuthDigest) {
    // ZIP 248 v7 digests are always native.
    if let Some(v7) = crate::transaction::v7::V7Ref::of(tx) {
        return (v7.txid(), v7.authorizing_digest());
    }

    // Compute the v5/v6 ZIP-244 txid and authorizing-data digest natively,
    // avoiding the `librustzcash` reparse (see `crate::transaction::zip244`).
    // Unsupported versions fall back to `librustzcash`.
    if let Some(result) = crate::transaction::zip244::txid_and_auth_digest(tx) {
        return result;
    }

    let nu = tx.network_upgrade().expect("v5+ tx has a network upgrade");

    let tx = tx
        .to_librustzcash(nu)
        .expect("v5+ tx is convertible to its `zcash_params` equivalent");

    let txid = Hash(*tx.txid().as_ref());
    let auth_digest = AuthDigest(
        tx.auth_commitment()
            .as_ref()
            .try_into()
            .expect("digest has the correct size"),
    );

    (txid, auth_digest)
}

/// Computes the txid and ZIP-244 authorizing-data digest of a v5/v6 transaction
/// strictly via the `librustzcash` conversion, bypassing the native ZIP-244
/// path. Used only as the differential oracle for the native implementation in
/// `crate::transaction::zip244` (see the `native_zip244_matches_librustzcash`
/// property test).
#[cfg(test)]
pub(crate) fn txid_and_auth_digest_via_librustzcash(tx: &Transaction) -> (Hash, AuthDigest) {
    let nu = tx.network_upgrade().expect("v5+ tx has a network upgrade");

    let tx = tx
        .to_librustzcash(nu)
        .expect("v5+ tx is convertible to its `zcash_params` equivalent");

    let txid = Hash(*tx.txid().as_ref());
    let auth_digest = AuthDigest(
        tx.auth_commitment()
            .as_ref()
            .try_into()
            .expect("digest has the correct size"),
    );

    (txid, auth_digest)
}
