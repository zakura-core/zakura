//! Representation of a gossiped transaction to send to the mempool.

use zakura_chain::transaction::{UnminedTx, UnminedTxId};

/// A gossiped transaction, which can be the transaction itself or just its ID.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Gossip {
    /// Just the ID of an unmined transaction.
    Id(UnminedTxId),

    /// The full contents of an unmined transaction.
    Tx(UnminedTx),

    /// One local submission with a missing transparent parent. Its admission
    /// ends in the pool before the RPC reports a timeout.
    RpcMissingParent(UnminedTx),

    /// The RPC could not check the parents. Use normal verification time,
    /// but do not restart a pending payment after cancelling the caller.
    RpcUnchecked(UnminedTx),
}

impl Gossip {
    /// Bound only this admission. Peer submissions keep their usual deadline.
    pub fn rpc_timeout(&self) -> Option<std::time::Duration> {
        matches!(self, Self::RpcMissingParent(_)).then_some(std::time::Duration::from_secs(7))
    }

    /// Return the [`UnminedTxId`] of a gossiped transaction.
    pub fn id(&self) -> UnminedTxId {
        match self {
            Gossip::Id(txid) => *txid,
            Gossip::Tx(tx) | Gossip::RpcMissingParent(tx) | Gossip::RpcUnchecked(tx) => tx.id(),
        }
    }

    /// Return the [`UnminedTx`] of a gossiped transaction, if we have it.
    pub fn tx(&self) -> Option<UnminedTx> {
        match self {
            Gossip::Id(_) => None,
            Gossip::Tx(tx) | Gossip::RpcMissingParent(tx) | Gossip::RpcUnchecked(tx) => {
                Some(tx.clone())
            }
        }
    }
}

impl From<UnminedTxId> for Gossip {
    fn from(txid: UnminedTxId) -> Self {
        Gossip::Id(txid)
    }
}

impl From<UnminedTx> for Gossip {
    fn from(tx: UnminedTx) -> Self {
        Gossip::Tx(tx)
    }
}
