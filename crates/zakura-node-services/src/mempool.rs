//! The Zakura mempool.
//!
//! A service that manages known unmined Zcash transactions.

use std::{collections::HashSet, fmt, net::SocketAddr};

use tokio::sync::oneshot;
use zakura_chain::{
    block,
    transaction::{self, Transaction, UnminedTx, UnminedTxId, VerifiedUnminedTx},
    transparent,
};

use crate::BoxError;

mod gossip;
mod mempool_change;
pub mod port;
mod service_trait;
mod transaction_dependencies;

pub use self::{
    gossip::Gossip,
    mempool_change::{MempoolChange, MempoolChangeKind, MempoolTxSubscriber},
    service_trait::MempoolService,
    transaction_dependencies::TransactionDependencies,
};

/// The mempool is disabled until Zakura is close to the chain tip.
#[derive(Debug)]
pub struct MempoolDisabledError;

impl fmt::Display for MempoolDisabledError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("mempool is not active: wait for Zakura to sync to the tip")
    }
}

impl std::error::Error for MempoolDisabledError {}

/// The pool core does not hold the output asked for in
/// [`Request::AwaitOutput`].
///
/// The pool core answers the transaction verifier's output requests at once,
/// from the pool it published before it started the verification, instead
/// of waiting. The verifier treats this error as it treats a timeout today:
/// the input is missing.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct OutputNotInPool;

impl fmt::Display for OutputNotInPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("no transaction in the mempool creates this output")
    }
}

impl std::error::Error for OutputNotInPool {}

/// A peer source for per-peer mempool download accounting.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum QueueSource {
    /// A transaction advertisement from the legacy TCP transport.
    LegacySocket(SocketAddr),

    /// A transaction advertisement from an authenticated Zakura peer.
    ///
    /// Stored as the encoded Zakura peer id to keep this service-interface crate
    /// independent from the `zakura-network` transport types.
    Zakura(Vec<u8>),
}

impl From<SocketAddr> for QueueSource {
    fn from(source: SocketAddr) -> Self {
        Self::LegacySocket(source)
    }
}

/// A mempool service request.
///
/// Requests can query the current set of mempool transactions,
/// queue transactions to be downloaded and verified, or
/// run the mempool to check for newly verified transactions.
///
/// Requests can't modify the mempool directly,
/// because all mempool transactions must be verified.
#[derive(Debug, Eq, PartialEq)]
pub enum Request {
    /// Query all [`UnminedTxId`]s in the mempool.
    TransactionIds,

    /// Return and clear up to `limit` transaction IDs awaiting proactive
    /// advertisement through the peer set.
    ///
    /// This pending set is separate from the full mempool inventory returned
    /// by [`Request::TransactionIds`] in response to peer `mempool` requests.
    TakePendingGossipTransactionIds {
        /// Maximum number of transaction IDs to return.
        limit: usize,
    },

    /// Query matching [`UnminedTx`] in the mempool,
    /// using a unique set of [`UnminedTxId`]s.
    TransactionsById(HashSet<UnminedTxId>),

    /// Query matching [`UnminedTx`] in the mempool,
    /// using a unique set of [`transaction::Hash`]es. Pre-V5 transactions are matched
    /// directly; V5 transaction are matched just by the Hash, disregarding
    /// the [`AuthDigest`](zakura_chain::transaction::AuthDigest).
    TransactionsByMinedId(HashSet<transaction::Hash>),

    /// Request a [`transparent::Output`] identified by the given [`OutPoint`](transparent::OutPoint),
    /// waiting until it becomes available if it is unknown.
    ///
    /// This request is purely informational, and there are no guarantees about
    /// whether the UTXO remains unspent or is on the best chain, or any chain.
    /// Its purpose is to allow orphaned mempool transaction verification.
    ///
    /// # Correctness
    ///
    /// Output requests should be wrapped in a timeout, so that
    /// out-of-order and invalid requests do not hang indefinitely.
    ///
    /// Outdated requests are pruned on a regular basis.
    AwaitOutput(transparent::OutPoint),

    /// Request a [`VerifiedUnminedTx`] and its dependencies by its mined id.
    TransactionWithDepsByMinedId(transaction::Hash),

    /// Get all the [`VerifiedUnminedTx`] in the mempool.
    ///
    /// Equivalent to `TransactionsById(TransactionIds)`,
    /// but each transaction also includes the `miner_fee` and `legacy_sigop_count` fields.
    //
    // TODO: make the Transactions response return VerifiedUnminedTx,
    //       and remove the FullTransactions variant
    FullTransactions,

    /// Query matching cached rejected transaction IDs in the mempool,
    /// using a unique set of [`UnminedTxId`]s.
    RejectedTransactionIds(HashSet<UnminedTxId>),

    /// Queue a list of gossiped transactions or transaction IDs, or
    /// crawled transaction IDs.
    ///
    /// The transaction downloader checks for duplicates across IDs and transactions.
    Queue(Vec<Gossip>),

    /// Queue transactions or transaction IDs received from a specific peer,
    /// tagging each one with the peer so the downloader can enforce a per-peer
    /// queue cap. See `GHSA-4fc2-h7jh-287c`.
    QueueFromPeer {
        /// The gossiped transaction candidates received from the peer.
        transactions: Vec<Gossip>,
        /// The peer that advertised them.
        source: QueueSource,
    },

    /// Check for newly verified transactions.
    ///
    /// The transaction downloader does not push transactions into the mempool.
    /// So a task should send this request regularly (every 5-10 seconds).
    ///
    /// These checks also happen for other request variants,
    /// but we can't rely on peers to send queries regularly,
    /// and crawler queue requests depend on peer responses.
    /// Also, crawler requests aren't frequent enough for transaction propagation.
    ///
    /// # Correctness
    ///
    /// This request is required to avoid hangs in the mempool.
    ///
    /// The queue checker task can't call `poll_ready` directly on the mempool
    /// service, because the service is wrapped in a `Buffer`. Calling
    /// `Buffer::poll_ready` reserves a buffer slot, which can cause hangs
    /// when too many slots are reserved but unused:
    /// <https://docs.rs/tower/0.4.10/tower/buffer/struct.Buffer.html#a-note-on-choosing-a-bound>
    CheckForVerifiedTransactions,

    /// Request summary statistics from the mempool for `getmempoolinfo`.
    QueueStats,

    /// Check whether a transparent output is spent in the mempool.
    UnspentOutput(transparent::OutPoint),
}

/// A response to a mempool service request.
///
/// Responses can read the current set of mempool transactions,
/// check the queued status of transactions to be downloaded and verified, or
/// confirm that the mempool has been checked for newly verified transactions.
#[derive(Debug)]
pub enum Response {
    /// Returns all [`UnminedTxId`]s from the mempool.
    TransactionIds(HashSet<UnminedTxId>),

    /// Returns matching [`UnminedTx`] from the mempool.
    ///
    /// Since the [`Request::TransactionsById`] request is unique,
    /// the response transactions are also unique. The same applies to
    /// [`Request::TransactionsByMinedId`] requests, since the mempool does not allow
    /// different transactions with different mined IDs.
    Transactions(Vec<UnminedTx>),

    /// Response to [`Request::AwaitOutput`] with the transparent output
    UnspentOutput(transparent::Output),

    /// Response to [`Request::TransactionWithDepsByMinedId`].
    TransactionWithDeps {
        /// The queried transaction
        transaction: VerifiedUnminedTx,
        /// A list of dependencies of the queried transaction.
        dependencies: HashSet<transaction::Hash>,
    },

    /// Returns all [`VerifiedUnminedTx`] in the mempool.
    //
    // TODO: make the Transactions response return VerifiedUnminedTx,
    //       and remove the FullTransactions variant
    FullTransactions {
        /// All [`VerifiedUnminedTx`]s in the mempool
        transactions: Vec<VerifiedUnminedTx>,

        /// All transaction dependencies in the mempool
        transaction_dependencies: TransactionDependencies,

        /// Last seen chain tip hash by mempool service
        last_seen_tip_hash: zakura_chain::block::Hash,
    },

    /// Returns matching cached rejected [`UnminedTxId`]s from the mempool,
    RejectedTransactionIds(HashSet<UnminedTxId>),

    /// Returns a list of initial queue checks results and a oneshot receiver
    /// for awaiting download and/or verification results.
    ///
    /// Each result matches the request at the corresponding vector index.
    Queued(Vec<Result<oneshot::Receiver<Result<(), BoxError>>, BoxError>>),

    /// Confirms that the mempool has checked for recently verified transactions.
    CheckedForVerifiedTransactions,

    /// Summary statistics for the mempool: count, total size, memory usage, and regtest info.
    QueueStats {
        /// Number of transactions currently in the mempool
        size: usize,
        /// Total size in bytes of all transactions
        bytes: usize,
        /// Estimated memory usage in bytes
        usage: usize,
        /// Whether all transactions have been fully notified (regtest only)
        fully_notified: Option<bool>,
    },

    /// Returns whether a transparent output is created or spent in the mempool, if present.
    TransparentOutput(Option<CreatedOrSpent>),
}

/// Indicates whether an output was created or spent by a mempool transaction.
#[derive(Debug)]
pub enum CreatedOrSpent {
    /// An unspent legacy output that was created by a transaction in the mempool and not spent by any other mempool tx.
    Created {
        /// The output
        output: transparent::Output,
        /// The version
        tx_version: u32,
        /// The last seen hash
        last_seen_hash: block::Hash,
    },
    /// An unspent post-quantum (PQ) output that was created by a transaction in the mempool and not spent by any other mempool tx.
    CreatedPq {
        /// The PQ output
        output: transparent::PqOutput,
        /// The version
        tx_version: u32,
        /// The last seen hash
        last_seen_hash: block::Hash,
    },
    /// Indicates that an output was spent by a mempool transaction.
    Spent,
}

impl CreatedOrSpent {
    /// Looks up the legacy or post-quantum transparent output at `index` in `tx`.
    ///
    /// Legacy outputs occupy `0..tx.outputs().len()`, and PQ outputs follow at
    /// `tx.outputs().len()..tx.outputs().len() + tx.pq_outputs().len()`.
    pub fn created_from_transaction(
        tx: &Transaction,
        index: u32,
        last_seen_hash: block::Hash,
    ) -> Option<Self> {
        let index = usize::try_from(index).ok()?;
        let legacy_outputs = tx.outputs();
        if let Some(output) = legacy_outputs.get(index) {
            return Some(Self::Created {
                output: output.clone(),
                tx_version: tx.version(),
                last_seen_hash,
            });
        }

        let pq_index = index.checked_sub(legacy_outputs.len())?;
        tx.pq_outputs().get(pq_index).map(|output| Self::CreatedPq {
            output: *output,
            tx_version: tx.version(),
            last_seen_hash,
        })
    }
}

#[cfg(test)]
mod tests {
    use zakura_chain::{
        amount::Amount,
        block::{self, Height},
        parameters::NetworkUpgrade,
        transaction::{v7::V7Fields, LockTime, Transaction},
        transparent::{self, Output, PqLock, PqOutput, PqParameters},
    };

    use super::CreatedOrSpent;

    fn v7_tx(outputs: Vec<Output>, pq_outputs: Vec<PqOutput>) -> Transaction {
        Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu8,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(1_000),
            inputs: Vec::new(),
            outputs,
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                pq_outputs,
                ..V7Fields::default()
            }),
        }
    }

    fn legacy_output(zatoshis: i64) -> Output {
        Output {
            value: Amount::try_from(zatoshis).expect("valid amount"),
            lock_script: transparent::Script::new(&[0x51]),
        }
    }

    fn pq_output(zatoshis: i64, commitment: u8) -> PqOutput {
        PqOutput {
            value: Amount::try_from(zatoshis).expect("valid amount"),
            lock: PqLock {
                parameters: PqParameters::Bonsai,
                commitment: [commitment; transparent::PQ_COMMITMENT_BYTES],
            },
        }
    }

    #[test]
    fn created_from_transaction_indexes_legacy_then_pq_outputs() {
        let tip = block::Hash([0xab; 32]);
        let legacy_0 = legacy_output(10_000);
        let legacy_1 = legacy_output(20_000);
        let pq_0 = pq_output(30_000, 0xaa);
        let pq_1 = pq_output(40_000, 0xbb);
        let tx = v7_tx(vec![legacy_0, legacy_1.clone()], vec![pq_0, pq_1]);

        assert!(matches!(
            CreatedOrSpent::created_from_transaction(&tx, 1, tip),
            Some(CreatedOrSpent::Created {
                output,
                tx_version: 7,
                last_seen_hash,
            }) if output == legacy_1 && last_seen_hash == tip
        ));
        assert!(matches!(
            CreatedOrSpent::created_from_transaction(&tx, 2, tip),
            Some(CreatedOrSpent::CreatedPq {
                output,
                tx_version: 7,
                last_seen_hash,
            }) if output == pq_0 && last_seen_hash == tip
        ));
        assert!(matches!(
            CreatedOrSpent::created_from_transaction(&tx, 3, tip),
            Some(CreatedOrSpent::CreatedPq {
                output,
                tx_version: 7,
                last_seen_hash,
            }) if output == pq_1 && last_seen_hash == tip
        ));
        assert!(CreatedOrSpent::created_from_transaction(&tx, 4, tip).is_none());

        let pq_only = v7_tx(Vec::new(), vec![pq_0]);
        assert!(matches!(
            CreatedOrSpent::created_from_transaction(&pq_only, 0, tip),
            Some(CreatedOrSpent::CreatedPq {
                output,
                tx_version: 7,
                last_seen_hash,
            }) if output == pq_0 && last_seen_hash == tip
        ));
        assert!(CreatedOrSpent::created_from_transaction(&pq_only, 1, tip).is_none());
    }
}
