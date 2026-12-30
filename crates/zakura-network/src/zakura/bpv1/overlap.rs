//! Switches of the partial-overlap experiment. Each one is off by default and
//! leaves the wire format alone.

use std::{str::FromStr, sync::OnceLock};

use crate::zakura::transport::{Stream, StreamQueueDepths};

use super::wire::BPV1_STREAMS;

/// What the environment asks this node to try.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::zakura) struct Overlap {
    /// Trace the frames of this many in 256 connections
    /// (`WAVE_BOUNDARY_TRACE`).
    pub(in crate::zakura) traced: u16,
    /// Data bytes that wait for QUIC per connection, in KiB
    /// (`WAVE_DATA_WRITE_AHEAD_KB`).
    pub(super) write_ahead_kb: Option<usize>,
    /// Data frames that wait for the stream writer (`WAVE_DATA_OUTBOUND`).
    pub(super) outbound: Option<usize>,
}

/// This node's switches, read once.
pub(in crate::zakura) fn overlap() -> &'static Overlap {
    static OVERLAP: OnceLock<Overlap> = OnceLock::new();
    OVERLAP.get_or_init(|| Overlap {
        traced: number("WAVE_BOUNDARY_TRACE").unwrap_or(0),
        write_ahead_kb: number("WAVE_DATA_WRITE_AHEAD_KB"),
        outbound: number("WAVE_DATA_OUTBOUND"),
    })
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
    /// BPv1's streams with this trial's data queue bounds. The peer never
    /// learns either bound.
    pub(super) fn streams(&self) -> [Stream; 2] {
        let [control, mut data] = BPV1_STREAMS;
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
        [control, data]
    }
}

/// The streams this node opens.
pub(super) fn streams() -> &'static [Stream; 2] {
    static STREAMS: OnceLock<[Stream; 2]> = OnceLock::new();
    STREAMS.get_or_init(|| overlap().streams())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_switch_keeps_the_declared_streams() {
        for (trial, declared) in Overlap::default().streams().iter().zip(&BPV1_STREAMS) {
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
}
