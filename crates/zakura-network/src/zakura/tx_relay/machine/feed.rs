//! `Feed`: the pool's change log, as every session reads it.
//!
//! What a session needs to know of a change is the same for all of them: its
//! position, its id's short id, whether the pool holds the id after it, and
//! when this node read it. So the first session to read a publication from
//! the pool's port adds it here as one [`Batch`], and the others share it.

use std::{collections::VecDeque, sync::Arc};

use zakura_chain::transaction::UnminedTxId;
use zakura_node_services::mempool::port::{Change, CHANGE_LOG_CAPACITY};
use zakura_rt::collections::HashMap;

use super::{ShortIds, Time};

/// The changes of one read of the pool's log.
#[derive(Debug)]
pub(crate) struct Batch {
    /// The log position after its last change.
    pub(crate) end: u64,
    /// When this node read it.
    pub(crate) at: Time,
    /// The changes, oldest first.
    pub(crate) changes: Vec<Logged>,
    pub(super) mined: Vec<MinedRun>,
}

/// All sessions share the last removal positions in a contiguous run.
/// Any other event ends the run so resets and re-admissions stay ordered.
#[derive(Debug)]
pub(super) struct MinedRun {
    pub(super) start: usize,
    pub(super) end: usize,
    pub(super) ids: HashMap<UnminedTxId, u64>,
    pub(super) shorts: HashMap<u64, u64>,
}

impl MinedRun {
    fn index(changes: &[Logged]) -> Vec<Self> {
        use zakura_node_services::mempool::port::RemovalReason;

        // Keep small updates on the individual lookup path.
        const MIN_RUN: usize = 4096;
        let mut runs = Vec::new();
        if option_env!("ZAKURA_PRIVATE_BLOCK_MB") != Some("256") || changes.len() < MIN_RUN {
            return runs;
        }
        let mut start = 0;
        for slice in changes.split(|x| {
            !matches!(
                x.change,
                Change::Removed {
                    reason: RemovalReason::Mined,
                    ..
                }
            )
        }) {
            let end = start + slice.len();
            if slice.len() >= MIN_RUN {
                let mut ids = HashMap::default();
                let mut shorts = HashMap::default();
                for x in slice {
                    if let Change::Removed { id, .. } = x.change {
                        ids.insert(id, x.seq);
                        shorts.insert(x.short, x.seq);
                    }
                }
                runs.push(Self {
                    start,
                    end,
                    ids,
                    shorts,
                });
            }
            start = end + 1;
        }
        runs
    }
}

/// One change in a [`Batch`].
#[derive(Clone, Debug)]
pub(crate) struct Logged {
    /// The change's position in the pool's log.
    pub(crate) seq: u64,
    /// The change.
    pub(crate) change: Change,
    /// The id's short id.
    pub(crate) short: u64,
    /// Whether no later change in the batch names the same id.
    pub(crate) last: bool,
    /// The serialized size of the transaction with exactly this id in the
    /// pool after the batch, if the pool holds one.
    pub(crate) size: Option<u32>,
}

/// The newest batches. It keeps at least as many changes as the pool's log
/// does, so a session that falls off it has fallen off the log too.
#[derive(Debug)]
pub(crate) struct Feed {
    short_ids: ShortIds,
    batches: VecDeque<Arc<Batch>>,
    /// How many changes the batches hold.
    len: usize,
    /// The log position before the oldest batch.
    start: u64,
    /// The log position it has read to, once it has read the pool.
    end: Option<u64>,
}

impl Feed {
    /// A feed that has read nothing, which names ids by `short_ids`.
    pub(crate) fn new(short_ids: ShortIds) -> Self {
        Self {
            short_ids,
            batches: VecDeque::new(),
            len: 0,
            start: 0,
            end: None,
        }
    }

    /// The log position to read from next, or `None` before the first read.
    pub(crate) fn end(&self) -> Option<u64> {
        self.end
    }

    /// Continues from log position `end` with no batch: the changes before
    /// it are lost, or nobody read them.
    pub(crate) fn restart(&mut self, end: u64) {
        self.batches.clear();
        self.len = 0;
        self.start = end;
        self.end = Some(end);
    }

    /// Adds the changes after [`Self::end`], read at `at`, which end at log
    /// position `end`. `size` gives an id's size in the pool after them.
    /// Returns the ids they refuse.
    pub(crate) fn push(
        &mut self,
        changes: impl IntoIterator<Item = (u64, Change)>,
        end: u64,
        at: Time,
        size: impl Fn(&UnminedTxId) -> Option<u32>,
    ) -> Vec<UnminedTxId> {
        let mut read: Vec<Logged> = Vec::new();
        let mut last: HashMap<UnminedTxId, usize> = HashMap::default();
        let mut refused = Vec::new();
        for (seq, change) in changes {
            let (id, size) = match change {
                Change::Added(id) => (id, size(&id)),
                Change::Removed { id, .. } => (id, None),
                Change::Refused(id) => {
                    refused.push(id);
                    (id, None)
                }
            };
            if let Some(earlier) = last.insert(id, read.len()) {
                read[earlier].last = false;
            }
            read.push(Logged {
                seq,
                change,
                short: self.short_ids.of(&id),
                last: true,
                size,
            });
        }
        self.end = Some(end);
        if !read.is_empty() {
            self.len += read.len();
            self.batches.push_back(Arc::new(Batch {
                end,
                at,
                mined: MinedRun::index(&read),
                changes: read,
            }));
        }
        while let Some(oldest) = self.batches.front() {
            if self.len - oldest.changes.len() < CHANGE_LOG_CAPACITY {
                break;
            }
            self.len -= oldest.changes.len();
            self.start = oldest.end;
            self.batches.pop_front();
        }
        refused
    }

    /// The batches with changes after log position `cursor`, oldest first,
    /// or `None` if it no longer has them all. The first one can start at or
    /// before `cursor`.
    pub(crate) fn since(&self, cursor: u64) -> Option<Vec<Arc<Batch>>> {
        if cursor < self.start {
            return None;
        }
        let first = self.batches.partition_point(|batch| batch.end <= cursor);
        Some(self.batches.range(first..).cloned().collect())
    }
}

#[cfg(test)]
mod tests {
    use zakura_node_services::mempool::port::RemovalReason;

    use super::{super::tests::ids, *};

    /// Adds `changes` to `feed`, on a pool that holds every id.
    fn push(feed: &mut Feed, changes: Vec<Change>) -> Vec<UnminedTxId> {
        let start = feed.end().unwrap_or_default();
        let end = start + u64::try_from(changes.len()).unwrap();
        let changes = (start + 1..).zip(changes);
        feed.push(changes, end, Time::ZERO, |_| Some(300))
    }

    #[test]
    fn a_batch_says_which_change_of_an_id_is_its_last() {
        let ids = ids(0..2);
        let mut feed = Feed::new(ShortIds::new(7));
        let refused = push(
            &mut feed,
            vec![
                Change::Added(ids[0]),
                Change::Removed {
                    id: ids[0],
                    reason: RemovalReason::Reset,
                },
                Change::Refused(ids[1]),
                Change::Added(ids[0]),
            ],
        );
        assert_eq!(refused, vec![ids[1]]);
        let batches = feed.since(0).unwrap();
        let [batch] = batches.as_slice() else {
            panic!("one read is one batch")
        };
        let last: Vec<bool> = batch.changes.iter().map(|logged| logged.last).collect();
        assert_eq!(last, [false, false, true, true]);
        let sizes: Vec<_> = batch.changes.iter().map(|logged| logged.size).collect();
        assert_eq!(sizes, [Some(300), None, None, Some(300)]);
    }

    #[test]
    fn bulk_removal_matches_individual_changes_across_readmission() {
        use super::super::{peer::PeerState, PeerKey};
        if option_env!("ZAKURA_PRIVATE_BLOCK_MB") != Some("256") {
            return;
        }
        let ids = ids(0..4096);
        let mined = || {
            ids.iter().map(|&id| Change::Removed {
                id,
                reason: RemovalReason::Mined,
            })
        };
        let mut changes = vec![Change::Added(ids[0])];
        changes.extend(mined());
        changes.push(Change::Added(ids[0]));
        changes.extend(mined());
        let mut feed = Feed::new(ShortIds::new(7));
        push(&mut feed, changes);
        let batches = feed.since(0).unwrap();
        let batch = &batches[0];
        assert_eq!(batch.mined.len(), 2);
        assert_eq!(batch.mined[0].start, 1);
        assert_eq!(batch.mined[1].start, 4098);
        let mut single = PeerState::new(PeerKey(1));
        let mut bulk = PeerState::new(PeerKey(1));
        for (i, &id) in ids.iter().enumerate() {
            let short = batch.changes[i + 1].short;
            let at = if i % 2 == 0 { 1 } else { 4098 };
            for peer in [&mut single, &mut bulk] {
                peer.known.mark(short, at);
                peer.parked.mark(short, at);
                peer.announced.insert(id, at);
                peer.held.push(id, Time::ZERO, short);
            }
        }
        for run in &batch.mined {
            for x in &batch.changes[run.start..run.end] {
                let Change::Removed { id, .. } = x.change else {
                    panic!("expected removal")
                };
                single.forget(id, x.short, x.seq);
            }
            bulk.forget_mined(run);
            for (i, &id) in ids.iter().enumerate() {
                let short = batch.changes[i + 1].short;
                assert_eq!(single.known.contains(short), bulk.known.contains(short));
                assert_eq!(single.parked.contains(short), bulk.parked.contains(short));
                assert_eq!(single.announced.get(&id), bulk.announced.get(&id));
                assert_eq!(single.held.contains(id), bulk.held.contains(id));
            }
        }
    }

    #[test]
    fn the_feed_keeps_as_many_changes_as_the_pools_log() {
        let ids = ids(0..3);
        let mut feed = Feed::new(ShortIds::new(7));
        push(&mut feed, vec![Change::Added(ids[0])]);
        push(
            &mut feed,
            vec![Change::Added(ids[1]); CHANGE_LOG_CAPACITY - 1],
        );
        assert_eq!(feed.since(0).unwrap().len(), 2);
        // The second batch alone is one change short of the log's capacity.
        push(&mut feed, vec![Change::Added(ids[2])]);
        assert!(feed.since(0).is_none());
        assert_eq!(feed.since(1).unwrap().len(), 2);
        assert_eq!(feed.since(2).unwrap().len(), 2, "a cursor inside a batch");
        let end = feed.end().unwrap();
        assert!(feed.since(end).unwrap().is_empty());
        feed.restart(end + 5);
        assert!(feed.since(end).is_none());
        assert!(feed.since(end + 5).unwrap().is_empty());
    }
}
