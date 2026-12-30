//! Unspent transparent output data structures and functions.

use std::collections::HashMap;

use crate::{
    block::{self, Block, Height},
    transaction::{self, Transaction},
    transparent,
};

/// An unspent `transparent::Output`, with accompanying metadata.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(any(test, feature = "proptest-impl"), derive(serde::Serialize))]
pub struct Utxo {
    /// The output itself.
    pub output: transparent::Output,

    // TODO: replace the height and from_coinbase fields with OutputLocation,
    //       and provide lookup/calculation methods for height and from_coinbase
    //
    /// The height at which the output was created.
    pub height: block::Height,
    /// Whether the output originated in a coinbase transaction.
    pub from_coinbase: bool,

    /// What a post-quantum (PQ) coin is locked to, or `None` for a legacy coin.
    ///
    /// A PQ coin's `output` holds its value and the [`PQ_COIN_LEGACY_SCRIPT`]
    /// placeholder, which no legacy input can satisfy and which has no address. Only a PQ
    /// input may spend a PQ coin, and only a legacy input a legacy coin.
    ///
    /// The lock is boxed so that legacy coins, the common case, keep `Utxo` small.
    #[cfg_attr(
        any(test, feature = "proptest-impl"),
        serde(skip_serializing_if = "Option::is_none")
    )]
    pub pq_lock: Option<Box<transparent::PqLock>>,
}

// A PQ lock must not grow every legacy coin.
#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<Utxo>() == 48);

/// The lock script of the [`transparent::Output`] that stands for a post-quantum coin in
/// code that only reads legacy coins: a lone `OP_RETURN`, which fails every legacy
/// script check and has no address.
pub const PQ_COIN_LEGACY_SCRIPT: [u8; 1] = [0x6a];

/// An output that a transaction creates, with its kind: a legacy output, or a
/// post-quantum (PQ) output.
///
/// The mempool keeps the outputs of unmined transactions in this form, so that an input
/// that spends one is checked against the kind of coin it spends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CreatedOutput {
    /// A legacy transparent output.
    Legacy(transparent::Output),
    /// A PQ output.
    Pq(transparent::PqOutput),
}

impl CreatedOutput {
    /// Returns the coin this output becomes at `height`.
    pub fn into_utxo(self, height: block::Height, from_coinbase: bool) -> Utxo {
        match self {
            CreatedOutput::Legacy(output) => Utxo::new(output, height, from_coinbase),
            CreatedOutput::Pq(output) => Utxo::new_pq(output, height, from_coinbase),
        }
    }

    /// Returns `true` if this is a PQ output.
    pub fn is_pq(&self) -> bool {
        matches!(self, CreatedOutput::Pq(_))
    }
}

/// A [`Utxo`], and the index of its transaction within its block.
///
/// This extra index is used to check that spends come after outputs,
/// when a new output and its spend are both in the same block.
///
/// The extra index is only used during block verification,
/// so it does not need to be sent to the state.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    any(test, feature = "proptest-impl"),
    derive(proptest_derive::Arbitrary)
)]
//
// TODO: after modifying UTXO to contain an OutputLocation, replace this type with UTXO
pub struct OrderedUtxo {
    /// An unspent transaction output.
    pub utxo: Utxo,
    /// The index of the transaction that created the output, in the block at `height`.
    ///
    /// Used to make sure that transaction can only spend outputs
    /// that were created earlier in the chain.
    ///
    /// Note: this is different from `OutPoint.index`,
    /// which is the index of the output in its transaction.
    pub tx_index_in_block: usize,
}

impl AsRef<Utxo> for Utxo {
    fn as_ref(&self) -> &Utxo {
        self
    }
}

impl AsRef<Utxo> for OrderedUtxo {
    fn as_ref(&self) -> &Utxo {
        &self.utxo
    }
}

impl Utxo {
    /// Create a new UTXO from its fields.
    pub fn new(output: transparent::Output, height: block::Height, from_coinbase: bool) -> Utxo {
        Utxo {
            output,
            height,
            from_coinbase,
            pq_lock: None,
        }
    }

    /// Create a new post-quantum UTXO from a PQ output.
    pub fn new_pq(
        output: transparent::PqOutput,
        height: block::Height,
        from_coinbase: bool,
    ) -> Utxo {
        Utxo {
            output: transparent::Output::new(
                output.value,
                transparent::Script::new(&PQ_COIN_LEGACY_SCRIPT),
            ),
            height,
            from_coinbase,
            pq_lock: Some(Box::new(output.lock)),
        }
    }

    /// Returns `true` if this is a post-quantum coin, which only a PQ input may spend.
    pub fn is_pq(&self) -> bool {
        self.pq_lock.is_some()
    }

    /// Returns the PQ output this coin was created from, or `None` for a legacy coin.
    pub fn pq_output(&self) -> Option<transparent::PqOutput> {
        self.pq_lock.as_deref().map(|&lock| transparent::PqOutput {
            value: self.output.value,
            lock,
        })
    }

    /// Create a new UTXO from an output and its transaction location.
    pub fn from_location(
        output: transparent::Output,
        height: block::Height,
        tx_index_in_block: usize,
    ) -> Utxo {
        // Coinbase transactions are always the first transaction in their block,
        // we check the other consensus rules separately.
        let from_coinbase = tx_index_in_block == 0;

        Utxo::new(output, height, from_coinbase)
    }
}

impl OrderedUtxo {
    /// Create a new ordered UTXO from its fields.
    pub fn new(
        output: transparent::Output,
        height: block::Height,
        tx_index_in_block: usize,
    ) -> OrderedUtxo {
        // Coinbase transactions are always the first transaction in their block,
        // we check the other consensus rules separately.
        let from_coinbase = tx_index_in_block == 0;

        OrderedUtxo {
            utxo: Utxo::new(output, height, from_coinbase),
            tx_index_in_block,
        }
    }

    /// Create a new ordered post-quantum UTXO from a PQ output.
    pub fn new_pq(
        output: transparent::PqOutput,
        height: block::Height,
        tx_index_in_block: usize,
    ) -> OrderedUtxo {
        OrderedUtxo {
            utxo: Utxo::new_pq(output, height, tx_index_in_block == 0),
            tx_index_in_block,
        }
    }

    /// Create a new ordered UTXO from a UTXO and transaction index.
    #[cfg(any(test, feature = "proptest-impl"))]
    pub fn from_utxo(utxo: Utxo, tx_index_in_block: usize) -> OrderedUtxo {
        OrderedUtxo {
            utxo,
            tx_index_in_block,
        }
    }
}

/// A restriction that must be checked before spending a transparent output of a
/// coinbase transaction.
///
/// See the function `transparent_coinbase_spend` in `zakura-state` for the
/// consensus rules.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    any(test, feature = "proptest-impl"),
    derive(proptest_derive::Arbitrary)
)]
pub enum CoinbaseSpendRestriction {
    /// The UTXO is spent in a transaction with one or more transparent outputs
    /// on a network where coinbase outputs must not be spent by transactions
    /// with transparent outputs.
    DisallowCoinbaseSpend,

    /// The UTXO is spent in a transaction which only has shielded outputs, or
    /// transactions spending coinbase outputs may have transparent outputs on
    /// this network.
    CheckCoinbaseMaturity {
        /// The height at which the UTXO is spent
        spend_height: block::Height,
    },
}

/// Compute an index of [`Utxo`]s, given an index of [`OrderedUtxo`]s.
pub fn utxos_from_ordered_utxos(
    ordered_utxos: HashMap<transparent::OutPoint, OrderedUtxo>,
) -> HashMap<transparent::OutPoint, Utxo> {
    ordered_utxos
        .into_iter()
        .map(|(outpoint, ordered_utxo)| (outpoint, ordered_utxo.utxo))
        .collect()
}

/// Compute an index of [`transparent::Output`]s, given an index of [`Utxo`]s.
pub fn outputs_from_utxos(
    utxos: HashMap<transparent::OutPoint, Utxo>,
) -> HashMap<transparent::OutPoint, transparent::Output> {
    utxos
        .into_iter()
        .map(|(outpoint, utxo)| (outpoint, utxo.output))
        .collect()
}

/// Compute an index of newly created [`Utxo`]s, given a block and a
/// list of precomputed transaction hashes.
pub fn new_outputs(
    block: &Block,
    transaction_hashes: &[transaction::Hash],
) -> HashMap<transparent::OutPoint, Utxo> {
    utxos_from_ordered_utxos(new_ordered_outputs(block, transaction_hashes))
}

/// Compute an index of newly created [`Utxo`]s, given a block and a
/// list of precomputed transaction hashes.
///
/// This is a test-only function, prefer [`new_outputs`].
#[cfg(any(test, feature = "proptest-impl"))]
pub fn new_outputs_with_height(
    block: &Block,
    height: Height,
    transaction_hashes: &[transaction::Hash],
) -> HashMap<transparent::OutPoint, Utxo> {
    utxos_from_ordered_utxos(new_ordered_outputs_with_height(
        block,
        height,
        transaction_hashes,
    ))
}

/// Compute an index of newly created [`OrderedUtxo`]s, given a block and a
/// list of precomputed transaction hashes.
pub fn new_ordered_outputs(
    block: &crate::block::BlockRef,
    transaction_hashes: &[transaction::Hash],
) -> HashMap<transparent::OutPoint, OrderedUtxo> {
    let height = block.coinbase_height().expect("block has coinbase height");

    new_ordered_outputs_with_height(block, height, transaction_hashes)
}

/// Compute an index of newly created [`OrderedUtxo`]s, given a block and a
/// list of precomputed transaction hashes.
///
/// This function is intended for use in this module, and in tests.
/// Prefer [`new_ordered_outputs`].
pub fn new_ordered_outputs_with_height(
    block: &crate::block::BlockRef,
    height: Height,
    transaction_hashes: &[transaction::Hash],
) -> HashMap<transparent::OutPoint, OrderedUtxo> {
    let output_count = block
        .transactions()
        .map(|transaction| transaction.outputs().len() + transaction.pq_outputs().len())
        .sum();
    let mut new_ordered_outputs = HashMap::with_capacity(output_count);

    // Scratch: tasks read the transactions, and one thread fills the map.
    if std::env::var_os("OPT_INDEX").is_some() {
        use rayon::prelude::*;
        let tasks: Vec<Vec<_>> = (0..transaction_hashes.len())
            .into_par_iter()
            .step_by(256)
            .map(|start| {
                let end = transaction_hashes.len().min(start + 256);
                (start..end)
                    .flat_map(|index| {
                        let transaction = block
                            .transaction_at(index)
                            .expect("a block has one hash for each transaction");
                        transaction_ordered_outputs(
                            transaction,
                            transaction_hashes[index],
                            index,
                            height,
                        )
                    })
                    .collect()
            })
            .collect();
        for task in tasks {
            new_ordered_outputs.extend(task);
        }
        return new_ordered_outputs;
    }

    for (tx_index_in_block, (transaction, hash)) in block
        .transactions()
        .zip(transaction_hashes.iter().cloned())
        .enumerate()
    {
        new_ordered_outputs.extend(transaction_ordered_outputs(
            transaction,
            hash,
            tx_index_in_block,
            height,
        ));
    }

    new_ordered_outputs
}

/// Returns the coin that `transaction` creates at output index `index`: a legacy output,
/// or past the legacy outputs, a PQ output, numbered as [`new_transaction_ordered_outputs`]
/// numbers them. Returns `None` if the transaction has no such output.
pub fn created_utxo(
    transaction: &Transaction,
    index: u32,
    height: block::Height,
    tx_index_in_block: usize,
) -> Option<OrderedUtxo> {
    Some(OrderedUtxo {
        utxo: created_output(transaction, index)?.into_utxo(height, tx_index_in_block == 0),
        tx_index_in_block,
    })
}

/// Returns the output that `transaction` creates at output index `index`, with its kind:
/// a legacy output, or past the legacy outputs, a PQ output. Returns `None` if the
/// transaction has no such output.
pub fn created_output(transaction: &Transaction, index: u32) -> Option<CreatedOutput> {
    let index = usize::try_from(index).ok()?;
    let tx_out_count = transaction.outputs().len();
    match transaction.outputs().get(index) {
        Some(output) => Some(CreatedOutput::Legacy(output.clone())),
        None => transaction
            .pq_outputs()
            .get(index - tx_out_count)
            .map(|output| CreatedOutput::Pq(*output)),
    }
}

/// Returns every output that `transaction` creates, with its output index: the legacy
/// outputs, then the PQ outputs, which follow them at `outputs().len() + j`.
pub fn created_outputs(
    transaction: &Transaction,
) -> impl Iterator<Item = (usize, CreatedOutput)> + '_ {
    transaction
        .outputs()
        .iter()
        .cloned()
        .map(CreatedOutput::Legacy)
        .chain(
            transaction
                .pq_outputs()
                .iter()
                .copied()
                .map(CreatedOutput::Pq),
        )
        .enumerate()
}

/// Compute an index of newly created [`OrderedUtxo`]s, given a transaction,
/// its precomputed transaction hash, the transaction's index in its block,
/// and the block's height.
///
/// This function is only for use in this module, and in tests.
pub fn new_transaction_ordered_outputs(
    transaction: &Transaction,
    hash: transaction::Hash,
    tx_index_in_block: usize,
    height: block::Height,
) -> HashMap<transparent::OutPoint, OrderedUtxo> {
    transaction_ordered_outputs(transaction, hash, tx_index_in_block, height).collect()
}

/// Returns every coin that `transaction` creates with its outpoint. [`created_outputs`] numbers
/// the outputs, so legacy and PQ outputs share one UTXO set without overlapping outpoints.
fn transaction_ordered_outputs(
    transaction: &Transaction,
    hash: transaction::Hash,
    tx_index_in_block: usize,
    height: block::Height,
) -> impl Iterator<Item = (transparent::OutPoint, OrderedUtxo)> + '_ {
    created_outputs(transaction).map(move |(index, output)| {
        let index = index
            .try_into()
            .expect("unexpectedly large number of outputs");
        let utxo = output.into_utxo(height, tx_index_in_block == 0);
        (
            transparent::OutPoint { hash, index },
            OrderedUtxo {
                utxo,
                tx_index_in_block,
            },
        )
    })
}
