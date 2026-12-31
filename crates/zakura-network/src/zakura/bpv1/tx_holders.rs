//! Which peers announced each transaction, for the partial-overlap experiment.
//!
//! `tx-relay` writes the record and BPv1 reads it to pick the peers whose pools
//! may fill a gap. A record is only a guess: an entry can be old, and a peer
//! doesn't announce a transaction that this node sent it.

use std::{collections::VecDeque, sync::Arc};

use zakura_chain::transaction::UnminedTxId;
use zakura_node_services::mempool::port::TxHint;
use zakura_quic::NodeId;
use zakura_rt::{collections::HashMap, sync::Mutex};

/// How many transactions the record holds, about 6 MB.
const MAX_TXS: usize = 1 << 16;

/// How many peers it holds of one transaction, and names for one part.
const MAX_HOLDERS: usize = 2;

/// The first peers that announced each recent transaction. Clones share it.
#[derive(Clone, Debug, Default)]
pub(in crate::zakura) struct TxHolders(Arc<Mutex<Holders>>);

#[derive(Debug, Default)]
struct Holders {
    peers: HashMap<TxHint, [Option<NodeId>; MAX_HOLDERS]>,
    /// The transactions in the order of their first announcements.
    order: VecDeque<TxHint>,
}

impl TxHolders {
    /// Records that `peer` announced `ids`.
    pub(in crate::zakura) fn heard(&self, peer: NodeId, ids: impl Iterator<Item = UnminedTxId>) {
        // Hash before taking the lock.
        let hints: Vec<_> = ids.map(TxHint::from).collect();
        let mut record = self.lock();
        for hint in hints {
            if !record.peers.contains_key(&hint) {
                if record.order.len() >= MAX_TXS {
                    if let Some(oldest) = record.order.pop_front() {
                        record.peers.remove(&oldest);
                    }
                }
                record.order.push_back(hint);
            }
            let peers = record.peers.entry(hint).or_default();
            if !peers.contains(&Some(peer)) {
                if let Some(free) = peers.iter_mut().find(|held| held.is_none()) {
                    *free = Some(peer);
                }
            }
        }
    }

    /// Per list of `parts`, the peers that announced the most of its
    /// transactions, at most [`MAX_HOLDERS`].
    pub(super) fn likely<'a>(
        &self,
        parts: impl Iterator<Item = Vec<&'a TxHint>>,
    ) -> Vec<Vec<NodeId>> {
        parts
            .map(|hints| {
                let mut counts: HashMap<NodeId, usize> = HashMap::default();
                {
                    // Held for one part at a time, so relay waits little.
                    let record = self.lock();
                    let held = hints.iter().filter_map(|hint| record.peers.get(*hint));
                    for peer in held.flatten().flatten() {
                        *counts.entry(*peer).or_default() += 1;
                    }
                }
                let mut peers: Vec<_> = counts.into_iter().collect();
                peers.sort_unstable_by_key(|(peer, count)| {
                    (std::cmp::Reverse(*count), *peer.as_bytes())
                });
                peers.truncate(MAX_HOLDERS);
                peers.into_iter().map(|(peer, _)| peer).collect()
            })
            .collect()
    }

    fn lock(&self) -> zakura_rt::sync::MutexGuard<'_, Holders> {
        self.0
            .lock()
            .expect("the record is never poisoned: no code panics while holding it")
    }
}

#[cfg(test)]
mod tests {
    use zakura_chain::transaction::{Hash, UnminedTxId};

    use super::*;
    use crate::zakura::bpv1::test_support::node_id;

    fn id(at: usize) -> UnminedTxId {
        let mut hash = [0; 32];
        hash[..8].copy_from_slice(&at.to_le_bytes());
        UnminedTxId::Legacy(Hash(hash))
    }

    #[test]
    fn the_record_names_the_likeliest_peers_and_forgets_the_oldest_transactions() {
        let holders = TxHolders::default();
        holders.heard(node_id(1), (0..3).map(id));
        holders.heard(node_id(2), (0..2).map(id));
        holders.heard(node_id(3), (0..4).map(id));
        // Two peers hold transactions 0 and 1 already.
        let hints: Vec<_> = (0..5).map(|at| TxHint::from(id(at))).collect();
        let likely = |parts: &[&[usize]]| {
            let parts = parts.iter();
            holders.likely(parts.map(|part| part.iter().map(|at| &hints[*at]).collect()))
        };
        assert_eq!(
            likely(&[&[0, 1, 2], &[3], &[4]]),
            [vec![node_id(1), node_id(2)], vec![node_id(3)], vec![]]
        );
        holders.heard(node_id(1), (4..=MAX_TXS).map(id));
        assert_eq!(
            likely(&[&[0], &[1]]),
            [vec![], vec![node_id(1), node_id(2)]]
        );
        assert_eq!(holders.lock().peers.len(), MAX_TXS);
        assert_eq!(holders.lock().order.len(), MAX_TXS);
    }
}
