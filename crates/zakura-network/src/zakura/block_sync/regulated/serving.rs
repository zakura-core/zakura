//! Storage and body-byte accounting. Shared `Serve` owns scheduling and output.

use std::sync::Arc;

use zakura_chain::block;
use zakura_rt::sync::{downgrade, Mutex, PoisonError, Weak};

use super::wire::{Message, Range, RangeEnding};
use crate::zakura::{
    block_sync::{MAX_BS_BLOCKS_PER_REQUEST, MAX_BS_RESPONSE_BYTES},
    regulation::{
        Produce, Responded, ResponseCap, ResponseSink, ServeEnd, SinkProgress, WorkLease,
    },
    resume_task_panic,
    wire_codec::WireError,
};

use super::super::source::BlockRangeReadLease;
pub(super) use super::super::source::{
    BlockRangeRead as Read, BlockRangeReadResult as ReadResult, BlockRangeSource as Source,
};
#[cfg(any(test, zakura_sim))]
use crate::zakura::{
    block_sync::block_sync_observe::{LeaseStep, ObserverSlot, ServingIdentity, ServingReporter},
    regulation::{ReleaseReport, ServeStep},
};

#[derive(Debug)]
pub(super) struct Server<S: ?Sized> {
    source: Arc<S>,
    session: Option<crate::zakura::FramedSend>,
    max_blocks: u32,
    max_body_bytes: u32,
    /// Reports this session's leases and frames, in test and simulator builds.
    #[cfg(any(test, zakura_sim))]
    observed: Option<ServingReporter>,
}

impl<S: ?Sized> Server<S> {
    pub(super) fn new(
        source: Arc<S>,
        max_blocks: u32,
        max_body_bytes: u32,
    ) -> Result<Self, WireError> {
        if !(1..=MAX_BS_BLOCKS_PER_REQUEST).contains(&max_blocks)
            || !(1..=MAX_BS_RESPONSE_BYTES).contains(&max_body_bytes)
        {
            return Err(WireError::OutOfRange("GetBlocks serving limits"));
        }
        Ok(Self {
            source,
            session: None,
            max_blocks,
            max_body_bytes,
            #[cfg(any(test, zakura_sim))]
            observed: None,
        })
    }

    /// This server, reporting its reads for `session` to `observer`.
    #[cfg(any(test, zakura_sim))]
    pub(super) fn with_observer(self, observer: ObserverSlot, session: ServingIdentity) -> Self {
        Self {
            observed: Some(ServingReporter::new(observer, session)),
            ..self
        }
    }
}

impl<S: ?Sized> Server<S> {
    pub(super) fn with_session(mut self, send: crate::zakura::FramedSend) -> Self {
        self.session = Some(send);
        self
    }
}

impl<S: Source + ?Sized> Produce for Server<S> {
    type Request = Range;
    type Message = Message;

    fn response_cap(&self, range: &Range) -> ResponseCap {
        range
            .truncated(self.max_blocks)
            .response_cap(self.max_body_bytes)
    }

    async fn produce(
        &self,
        range: &Range,
        lease: WorkLease,
        sink: ResponseSink<Message>,
    ) -> Result<Responded, ServeEnd> {
        if lease.is_cancelled() {
            return Err(ServeEnd::Cancelled);
        }
        let read_range = range.truncated(self.max_blocks);
        let result = self
            .source
            .read(Read {
                start_height: read_range.start(),
                count: read_range.count(),
                max_body_bytes: self.max_body_bytes,
                lease: BlockRangeReadLease {
                    work: lease,
                    _session: self.session.clone(),
                    #[cfg(any(test, zakura_sim))]
                    observed: self.observed.clone(),
                },
            })
            .await
            .map_err(|error| ServeEnd::LocalFault(error.to_string()))?;
        let requested = *range;
        let max_body_bytes = self.max_body_bytes;
        // Copying up to the response cap into frames can still take a while.
        // Await the actual job, even after session cancellation, and keep the
        // source's lease with its retained blocks.
        resume_task_panic(
            zakura_rt::task::spawn_blocking_named("block_sync_serve_encode", move || {
                encode_response(requested, read_range.count(), max_body_bytes, result, sink)
            })
            .await,
        )
        .map_err(|_| ServeEnd::Cancelled)?
    }

    fn local_failure(&self, range: &Range, sent: SinkProgress) -> Message {
        ending(*range, sent.frames)
    }

    #[cfg(any(test, zakura_sim))]
    fn observe(&self, range: &Range, step: ServeStep<'_, Message>) {
        let Some(reporter) = &self.observed else {
            return;
        };
        let ServeStep::FailureEnding(end) = step;
        reporter.frame(range.start(), ending_type(end), 0);
    }

    #[cfg(any(test, zakura_sim))]
    fn observe_lease(&self, range: &Range) -> Option<ReleaseReport> {
        let reporter = self.observed.clone()?;
        let (start, count) = (range.start(), range.count());
        reporter.lease(start, count, LeaseStep::Acquired);
        Some(ReleaseReport::new(move || {
            reporter.lease(start, count, LeaseStep::Released)
        }))
    }
}

type FrameCache = Mutex<Option<(u16, Weak<Vec<u8>>)>>;
static CACHE: FrameCache = Mutex::new(None);

// Compare the full payload so equal-height forks never share the wrong frame.
fn shared_block(
    cache: &FrameCache,
    bytes: Vec<u8>,
) -> Result<crate::zakura::transport::PreEncodedFrame, ServeEnd> {
    use crate::zakura::{transport::PreEncodedFrame, wire_codec::encode_frame, FRAME_HEADER_BYTES};
    // Bytes owns the vector for exactly as long as a response uses it.
    // Comparing and encoding a large block must never hold the cache lock.
    struct Shared(Arc<Vec<u8>>);
    impl AsRef<[u8]> for Shared {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }
    let cached = cache.lock().unwrap_or_else(PoisonError::into_inner).clone();
    let (message_type, wire) = if let Some((kind, wire)) = cached
        .and_then(|(kind, weak)| Some((kind, weak.upgrade()?)))
        .filter(|(_, wire)| wire.get(FRAME_HEADER_BYTES + 1..) == Some(bytes.as_slice()))
    {
        metrics::counter!("sync.block.body.shared").increment(1);
        (kind, wire)
    } else {
        let frame = encode_frame(&Message::Block(bytes))
            .map_err(|error| ServeEnd::LocalFault(error.to_string()))?;
        let wire = Arc::new(
            frame
                .encode(u32::MAX)
                .map_err(|error| ServeEnd::LocalFault(error.to_string()))?,
        );
        *cache.lock().unwrap_or_else(PoisonError::into_inner) =
            Some((frame.message_type, downgrade(&wire)));
        (frame.message_type, wire)
    };
    Ok(PreEncodedFrame {
        message_type,
        payload_len: wire.len() - FRAME_HEADER_BYTES,
        bytes: bytes::Bytes::from_owner(Shared(wire)),
    })
}

/// Send the source's serialized blocks unchanged as a contiguous prefix of
/// `requested`, within `max_blocks` and `max_body_bytes`, then end the response.
#[cfg_attr(any(test, zakura_sim), allow(unreachable_code))]
fn encode_response(
    requested: Range,
    max_blocks: u32,
    max_body_bytes: u32,
    result: ReadResult,
    mut sink: ResponseSink<Message>,
) -> Result<Responded, ServeEnd> {
    let ReadResult { blocks, lease } = result;
    let mut returned = 0;
    let mut body_bytes = 0_u64;
    // Consuming the blocks drops each one once it is framed, and any unsent
    // remainder when the loop ends, all before `lease` is released.
    for (height, bytes) in blocks {
        if lease.is_cancelled() {
            return Err(ServeEnd::Cancelled);
        }
        if returned == max_blocks || height.0 != requested.start().0 + returned {
            break;
        }
        // usize fits u64 on the supported 64-bit targets.
        let len = bytes.len() as u64;
        if len > block::MAX_BLOCK_BYTES {
            return Err(ServeEnd::LocalFault(
                "stored block exceeds the block byte limit".into(),
            ));
        }
        if len > u64::from(max_body_bytes).saturating_sub(body_bytes) {
            break;
        }
        if len >= 1024 * 1024 {
            sink.send_shared(shared_block(&CACHE, bytes)?)
        } else {
            sink.send(&Message::Block(bytes))
        }
        .map_err(|error| ServeEnd::LocalFault(error.to_string()))?;
        #[cfg(any(test, zakura_sim))]
        if let Some(observed) = &lease.observed {
            observed.frame(
                requested.start(),
                crate::zakura::block_sync::MSG_BS_BLOCK,
                len,
            );
        }
        metrics::counter!("sync.block.body.served").increment(1);
        body_bytes += len;
        returned += 1;
    }
    if lease.is_cancelled() {
        return Err(ServeEnd::Cancelled);
    }
    #[cfg(any(test, zakura_sim))]
    return finish_observed(sink, requested, ending(requested, returned), &lease);
    sink.finish(&ending(requested, returned))
        .map_err(|error| ServeEnd::LocalFault(error.to_string()))
}

/// Queues `end` for `requested` as `encode_response` does, then reports the
/// ending frame to the lease's reporter if the sink took it.
#[cfg(any(test, zakura_sim))]
fn finish_observed(
    sink: ResponseSink<Message>,
    requested: Range,
    end: Message,
    lease: &BlockRangeReadLease,
) -> Result<Responded, ServeEnd> {
    let finished = sink
        .finish(&end)
        .map_err(|error| ServeEnd::LocalFault(error.to_string()));
    if let (Ok(_), Some(observed)) = (&finished, &lease.observed) {
        observed.frame(requested.start(), ending_type(&end), 0);
    }
    finished
}

/// The message type of an ending that [`ending`] built.
#[cfg(any(test, zakura_sim))]
fn ending_type(end: &Message) -> u8 {
    match end {
        Message::End(range_ending) => range_ending.message_type(),
        _ => unreachable!("`ending` builds an ending"),
    }
}

fn ending(range: Range, returned: u32) -> Message {
    Message::End(if returned == 0 {
        RangeEnding::unavailable(range.start(), range.count())
    } else {
        RangeEnding::done(range.start(), returned)
    })
}

#[test]
fn shared_body_distinguishes_forks_and_retains_old_readers() {
    use crate::zakura::FRAME_HEADER_BYTES;
    let cache = FrameCache::default();
    let a = shared_block(&cache, vec![17; 4096]).unwrap();
    let b = shared_block(&cache, vec![17; 4096]).unwrap();
    assert_eq!(a.bytes.as_ptr(), b.bytes.as_ptr());
    let other = shared_block(&cache, vec![18; 4096]).unwrap();
    assert_ne!(a.bytes.as_ptr(), other.bytes.as_ptr());
    assert_eq!(&a.bytes[FRAME_HEADER_BYTES + 1..], &[17; 4096]);
    assert_eq!(&other.bytes[FRAME_HEADER_BYTES + 1..], &[18; 4096]);
}
