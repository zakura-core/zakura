//! Switches of the partial-overlap experiment. Each one is off by default, and
//! this node then offers only the released wire format.

use std::{str::FromStr, sync::OnceLock, time::Duration};

use crate::zakura::transport::{Stream, StreamQueueDepths};

use super::{
    hint_schedule::{HintOrder, HintSchedule},
    slices::SliceUse,
    split::{HintMode, MAX_PIECE_ENTRIES},
    tree::TreeUse,
    wire::{BPV1_DATA_KIND, BPV1_SECTION_STREAMS, BPV1_SPLIT_STREAMS, BPV1_STREAMS},
};

/// What the environment asks this node to try.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::zakura) struct Overlap {
    /// Trace the frames of this many in 256 connections
    /// (`WAVE_BOUNDARY_TRACE`).
    pub(in crate::zakura) traced: u16,
    /// Also count each block's part frames and requests (`WAVE_REPAIR_TRACE=1`).
    /// The replay reports them. They cost a lock per part, so a timing run of a
    /// node leaves them off. It needs `WAVE_BOUNDARY_TRACE`.
    pub(super) trace_repair: bool,
    /// Data bytes that wait for QUIC per connection, in KiB
    /// (`WAVE_DATA_WRITE_AHEAD_KB`).
    pub(super) write_ahead_kb: Option<usize>,
    /// Data frames that wait for the stream writer (`WAVE_DATA_OUTBOUND`).
    pub(super) outbound: Option<usize>,
    /// Offer the private parity layout alongside older layouts.
    pub(super) parity: bool,
    /// The hints in each piece of a split announcement (`WAVE_SPLIT_HINTS`).
    /// 0 neither offers nor proposes split announcements.
    pub(super) split_entries: u16,
    /// When this node works on those pieces (`WAVE_HINT_MODE`): 0 once all are
    /// here, 1 looks each up at once, 2 also relays each at once.
    pub(super) hint_mode: HintMode,
    /// Split each stripe's pulls over two suppliers (`WAVE_TWO_SUPPLIERS=1`).
    pub(super) two_suppliers: bool,
    /// Subscribe to parts that no known peer holds (`WAVE_LATE_SUPPLIERS=1`).
    /// It needs split announcements.
    pub(super) late_suppliers: bool,
    /// What this node does with a block's part tree (`WAVE_PART_TREE`): 0 checks
    /// it, 1 also keeps it for the parts that it rebuilds, 2 also pulls parts
    /// without proofs. The pulls need split announcements.
    pub(super) tree_use: TreeUse,
    /// Pull only the transactions that this node lacks of a part
    /// (`WAVE_SLICES`): 1 wherever the pool holds another of its transactions,
    /// 2 where that saves bytes. It needs split announcements, and it keeps the
    /// part tree.
    pub(super) slices: SliceUse,
    /// Pull slices from the proposer, however many the block lacks
    /// (`WAVE_SLICE_PROPOSER=1`).
    pub(super) slice_proposer: bool,
    /// Also ask peers for slices of parts that they do not hold yet
    /// (`WAVE_POOL_SLICES=1`). Such a peer answers from its pool. It needs
    /// `WAVE_SLICES`.
    pub(in crate::zakura) pool_slices: bool,
    /// When this node sends each peer the pieces of a split announcement
    /// (`WAVE_HINT_ORDER`): 0 all at once, 1 distant peers first, 2 distant and
    /// nearby peers in turn, 3 two nearby relays and then distant peers first.
    /// `WAVE_HINT_SPREAD_MS` spreads their starts, 20 ms by default and 50 ms at
    /// most.
    /// `WAVE_RELAY_FANOUT` picks how many of its nearest peers a node relays
    /// another's pieces to at once.
    pub(super) schedule: HintSchedule,
}

/// This node's switches, read once.
pub(in crate::zakura) fn overlap() -> &'static Overlap {
    static OVERLAP: OnceLock<Overlap> = OnceLock::new();
    OVERLAP.get_or_init(|| {
        let slices = match number("WAVE_SLICES").unwrap_or(0) {
            0 => SliceUse::Never,
            1 => SliceUse::Always,
            _ => SliceUse::Shorter,
        };
        Overlap {
            traced: number("WAVE_BOUNDARY_TRACE").unwrap_or(0),
            trace_repair: number("WAVE_REPAIR_TRACE") == Some(1),
            write_ahead_kb: number("WAVE_DATA_WRITE_AHEAD_KB"),
            outbound: number("WAVE_DATA_OUTBOUND"),
            parity: !cfg!(zakura_sim) && super::compact::private_switch("WAVE_PARITY"),
            split_entries: number("WAVE_SPLIT_HINTS")
                .unwrap_or(0)
                // The bound is 5,461, so it fits a `u16`.
                .min(MAX_PIECE_ENTRIES as u16),
            hint_mode: match number("WAVE_HINT_MODE").unwrap_or(0) {
                0 => HintMode::Buffer,
                1 => HintMode::Lookup,
                _ => HintMode::Forward,
            },
            two_suppliers: number("WAVE_TWO_SUPPLIERS") == Some(1),
            late_suppliers: number("WAVE_LATE_SUPPLIERS") == Some(1),
            tree_use: match number("WAVE_PART_TREE").unwrap_or(0) {
                0 if slices == SliceUse::Never => TreeUse::Check,
                0 | 1 => TreeUse::Keep,
                _ => TreeUse::Pull,
            },
            slices,
            slice_proposer: number("WAVE_SLICE_PROPOSER") == Some(1),
            pool_slices: number("WAVE_POOL_SLICES") == Some(1),
            schedule: HintSchedule {
                order: match number("WAVE_HINT_ORDER").unwrap_or(0) {
                    0 => HintOrder::Equal,
                    1 => HintOrder::DistantFirst,
                    2 => HintOrder::Mixed,
                    _ => HintOrder::RelaysFirst,
                },
                spread: number("WAVE_HINT_SPREAD_MS")
                    .map_or(Duration::from_millis(20), Duration::from_millis),
                relay_fanout: number("WAVE_RELAY_FANOUT"),
            },
        }
    })
}

/// Whether this private node offers the version 6 parity profile.
pub(in crate::zakura) fn parity_enabled() -> bool {
    overlap().parity
}

fn number<T: FromStr>(name: &str) -> Option<T> {
    let text = std::env::var(name).ok()?;
    let value = text.parse().ok();
    if value.is_none() {
        tracing::warn!(name, text, "ignoring a malformed experiment switch");
    }
    value
}

impl Overlap {
    /// The layouts this node offers, with this trial's data queue bounds. The
    /// peer never learns either bound. Both sides use the newest layout that
    /// they share.
    pub(super) fn streams(&self) -> Vec<Stream> {
        let mut streams = BPV1_STREAMS.to_vec();
        if self.split_entries > 0 {
            streams.extend(BPV1_SPLIT_STREAMS);
        }
        if self.parity {
            streams.extend(BPV1_SECTION_STREAMS);
        }
        for data in streams
            .iter_mut()
            .filter(|stream| stream.kind == BPV1_DATA_KIND)
        {
            if let Some(kb) = self.write_ahead_kb {
                data.write_ahead_bytes = kb
                    .saturating_mul(1024)
                    .clamp(1, zakura_quic::MAX_WRITE_AHEAD_BYTES);
            }
            if let (Some(outbound), Some(depths)) = (self.outbound, data.queue_depths) {
                data.queue_depths = Some(StreamQueueDepths {
                    outbound: outbound.max(1),
                    ..depths
                });
            }
        }
        streams
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_switch_keeps_the_declared_streams() {
        let trial = Overlap::default().streams();
        assert_eq!(trial.len(), BPV1_STREAMS.len());
        for (trial, declared) in trial.iter().zip(&BPV1_STREAMS) {
            assert_eq!(trial.version, declared.version);
            assert_eq!(trial.write_ahead_bytes, declared.write_ahead_bytes);
            assert_eq!(trial.queue_depths, declared.queue_depths);
        }
    }

    #[test]
    fn the_queue_bounds_change_only_the_data_stream() {
        let trial = Overlap {
            write_ahead_kb: Some(256),
            outbound: Some(8),
            ..Overlap::default()
        }
        .streams();
        assert_eq!(trial[0].queue_depths, BPV1_STREAMS[0].queue_depths);
        assert_eq!(trial[1].write_ahead_bytes, 256 * 1024);
        assert_eq!(
            trial[1].queue_depths,
            Some(StreamQueueDepths {
                inbound: 128,
                outbound: 8
            })
        );
        Stream::validate_layout(&trial);
    }

    #[test]
    fn split_hints_add_a_layout_with_the_same_queues() {
        let trial = Overlap {
            split_entries: 1_024,
            outbound: Some(8),
            ..Overlap::default()
        }
        .streams();
        let versions: Vec<_> = trial.iter().map(|stream| stream.version).collect();
        assert_eq!(versions, [3, 3, 4, 4]);
        for (old, new) in trial[..2].iter().zip(&trial[2..]) {
            assert_eq!(old.kind, new.kind);
            assert_eq!(old.queue_depths, new.queue_depths);
            assert_eq!(old.write_ahead_bytes, new.write_ahead_bytes);
            assert_ne!(old.capability, new.capability);
        }
        Stream::validate_layout(&trial[2..]);
    }
}
