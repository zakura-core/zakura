//! Frame timings at the QUIC boundary, for the partial-overlap experiment.
//!
//! A caller names a frame before it writes it ([`SendStream::trace_frame`]).
//! The connection task then records when quinn-proto took the frame's bytes
//! and when the socket accepted the packets that carried them. A traced reader
//! learns when each frame's bytes became contiguous ([`FrameArrival`]).
//!
//! quinn-proto offers no API for the stream offsets of a packet. It traces
//! them, so [`observe`] installs a subscriber for the duration of one call and
//! keeps only those events. A build that compiles quinn-proto's trace level out
//! records no packet times, and the log names them as missing.
//!
//! "Sent" means that the socket accepted the packet. The network card can send
//! it later.
//!
//! [`SendStream::trace_frame`]: crate::SendStream::trace_frame

use std::{
    cell::RefCell,
    collections::VecDeque,
    fmt::{self, Write as _},
    ops::Range,
    sync::{Arc, OnceLock},
    time::Duration,
};

use crate::key::NodeId;
use zakura_rt::time::Instant;

use quinn_proto::{Dir, Side, StreamId};
use tracing::{
    field::{Field, Visit},
    span, Dispatch, Event, Level, Metadata, Subscriber,
};

/// The most frames one connection traces at once. A frame beyond them is
/// counted, not traced.
const MAX_FRAMES: usize = 256;
/// The most streams whose offsets one connection tracks.
const MAX_STREAMS: usize = 32;
/// How long an unfinished frame may wait before the log reports it.
const REPORT_AFTER: Duration = Duration::from_secs(10);

/// What the trace calls one frame.
#[derive(Clone, Debug)]
pub struct FrameTag {
    /// The node that sends or reads the frame.
    pub local: NodeId,
    /// The block the frame belongs to.
    pub block_id: Arc<str>,
    /// The frame's message type.
    pub kind: &'static str,
    /// The frame's part or chunk index, if it has one.
    pub index: Option<u32>,
}

/// When a traced reader got one frame's bytes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FrameArrival {
    /// The frame's bytes in its stream.
    pub offsets: Range<u64>,
    /// When the connection task released the frame's first and last bytes to
    /// the reader. `None` if it did not trace the read.
    pub delivered: Option<(Instant, Instant)>,
    /// When the reader ran with the first and last bytes.
    pub woken: (Instant, Instant),
}

/// One read's place in its stream and its times.
#[derive(Clone, Copy, Debug)]
struct Arrival {
    end: u64,
    delivered: Option<Instant>,
    woken: Instant,
}

/// The arrival times of the bytes a traced reader has not consumed.
#[derive(Debug)]
pub(crate) struct ReadTimes {
    reads: VecDeque<Arrival>,
    received: u64,
    consumed: u64,
}

impl ReadTimes {
    /// Starts after `consumed` bytes, with `buffered` more that arrived
    /// before the trace.
    pub(crate) fn after(consumed: u64, buffered: u64) -> Self {
        let mut times = Self {
            reads: VecDeque::new(),
            received: consumed,
            consumed,
        };
        if buffered > 0 {
            times.received(buffered, None, Instant::now());
        }
        times
    }

    pub(crate) fn received(&mut self, bytes: u64, delivered: Option<Instant>, woken: Instant) {
        self.received += bytes;
        self.reads.push_back(Arrival {
            end: self.received,
            delivered,
            woken,
        });
    }

    pub(crate) fn consumed(&mut self, bytes: u64) {
        self.consumed += bytes;
    }

    /// The arrival of the last `len` bytes consumed. Forgets older reads.
    pub(crate) fn frame(&mut self, len: u64) -> Option<FrameArrival> {
        let start = self.consumed.checked_sub(len)?;
        while self.reads.front().is_some_and(|read| read.end <= start) {
            self.reads.pop_front();
        }
        let first = *self.reads.front()?;
        let last = *self.reads.iter().find(|read| read.end >= self.consumed)?;
        Some(FrameArrival {
            offsets: start..self.consumed,
            delivered: first.delivered.zip(last.delivered),
            woken: (first.woken, last.woken),
        })
    }
}

/// A named frame, before the connection task gets its bytes.
#[derive(Debug)]
pub(crate) struct NamedFrame {
    pub(crate) tag: FrameTag,
    pub(crate) offsets: Range<u64>,
    pub(crate) written: Instant,
}

/// The connection's state when a frame's first or last byte left.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct PathState {
    pub(crate) cwnd: u64,
    pub(crate) in_flight: u64,
    pub(crate) rtt: Duration,
    pub(crate) lost_packets: u64,
    /// Bytes that wait for quinn-proto on every stream.
    pub(crate) queued_send_bytes: u64,
    /// Received datagram bytes that wait for the connection task.
    pub(crate) queued_datagram_bytes: u64,
    /// Time that writes have waited for credit or the send window.
    pub(crate) send_blocked: Duration,
    /// Times this node told the peer that connection or stream credit ran out.
    pub(crate) credit_stalls: u64,
}

#[derive(Debug)]
struct TracedFrame {
    stream: StreamId,
    tag: FrameTag,
    offsets: Range<u64>,
    written: Instant,
    accepted_first: Option<Instant>,
    accepted_last: Option<Instant>,
    sent_first: Option<(Instant, PathState)>,
    sent_last: Option<(Instant, PathState)>,
    resent_bytes: u64,
    /// New stream bytes the connection had sent when this frame was written.
    fresh_before: u64,
    reported: bool,
}

impl TracedFrame {
    fn missing(&self) -> String {
        let mut names = Vec::new();
        for (name, seen) in [
            ("accepted_first", self.accepted_first.is_some()),
            ("accepted_last", self.accepted_last.is_some()),
            ("sent_first", self.sent_first.is_some()),
            ("sent_last", self.sent_last.is_some()),
        ] {
            if !seen {
                names.push(name);
            }
        }
        names.join(",")
    }
}

/// One stream's offsets.
#[derive(Clone, Copy, Debug)]
struct StreamProgress {
    id: StreamId,
    accepted: Option<u64>,
    sent: u64,
    /// The peer's last stream limit. Unknown until the peer raises it.
    limit: Option<u64>,
}

/// The connection task's record of its traced frames.
#[derive(Debug, Default)]
pub(crate) struct Boundaries {
    frames: VecDeque<TracedFrame>,
    streams: Vec<StreamProgress>,
    /// Frames that quinn-proto built and the socket has not accepted.
    unsent: Vec<Seen>,
    connection_limit: Option<u64>,
    /// Stream bytes sent once, and stream bytes sent again.
    fresh_bytes: u64,
    resent_bytes: u64,
    /// Frames beyond [`MAX_FRAMES`].
    skipped: u64,
}

impl Boundaries {
    fn stream(&mut self, id: StreamId) -> Option<&mut StreamProgress> {
        if let Some(at) = self.streams.iter().position(|stream| stream.id == id) {
            return self.streams.get_mut(at);
        }
        if self.streams.len() == MAX_STREAMS {
            return None;
        }
        self.streams.push(StreamProgress {
            id,
            accepted: None,
            sent: 0,
            limit: None,
        });
        self.streams.last_mut()
    }

    /// Traces `frame`, whose stream still holds `queued` bytes that
    /// quinn-proto has not taken.
    pub(crate) fn name(&mut self, stream: StreamId, frame: NamedFrame, queued: u64) {
        let accepted = frame.offsets.start.saturating_sub(queued);
        let Some(progress) = self.stream(stream) else {
            self.skipped += 1;
            return;
        };
        progress.accepted = Some(accepted);
        if self.frames.len() == MAX_FRAMES {
            let Some(done) = self.frames.iter().position(|frame| frame.reported) else {
                self.skipped += 1;
                return;
            };
            if let Some(frame) = self.frames.remove(done) {
                report_resent(&frame);
            }
        }
        self.frames.push_back(TracedFrame {
            stream,
            tag: frame.tag,
            offsets: frame.offsets,
            written: frame.written,
            accepted_first: None,
            accepted_last: None,
            sent_first: None,
            sent_last: None,
            resent_bytes: 0,
            fresh_before: self.fresh_bytes,
            reported: false,
        });
    }

    /// quinn-proto took the next `bytes` of `stream`.
    pub(crate) fn accepted(&mut self, stream: StreamId, bytes: u64, at: Instant) {
        let Some(accepted) = self
            .streams
            .iter_mut()
            .find(|progress| progress.id == stream)
            .and_then(|progress| progress.accepted.as_mut())
        else {
            return;
        };
        *accepted += bytes;
        let accepted = *accepted;
        for frame in self.frames.iter_mut().filter(|f| f.stream == stream) {
            if accepted > frame.offsets.start {
                frame.accepted_first.get_or_insert(at);
            }
            if accepted >= frame.offsets.end {
                frame.accepted_last.get_or_insert(at);
            }
        }
    }

    /// Keeps the stream frames of a packet until the socket accepts it, and
    /// the credit that the peer granted.
    pub(crate) fn observed(&mut self, seen: Vec<Seen>) {
        for seen in seen {
            match seen {
                Seen::Sent { .. } => self.unsent.push(seen),
                Seen::StreamLimit { stream, limit } => {
                    if let Some(progress) = self.stream(stream) {
                        progress.limit = progress.limit.max(Some(limit));
                    }
                }
                Seen::ConnectionLimit(limit) => {
                    self.connection_limit = self.connection_limit.max(Some(limit));
                }
            }
        }
    }

    /// The socket dropped the packets built so far.
    pub(crate) fn send_failed(&mut self) {
        self.unsent.clear();
    }

    /// The socket accepted the packets built so far.
    pub(crate) fn sent(&mut self, at: Instant, state: PathState, peer: &dyn fmt::Debug) {
        for seen in std::mem::take(&mut self.unsent) {
            let Seen::Sent { stream, offsets } = seen else {
                continue;
            };
            let Some(progress) = self.stream(stream) else {
                continue;
            };
            let before = progress.sent;
            progress.sent = before.max(offsets.end);
            let sent = progress.sent;
            self.fresh_bytes += sent - before;
            let resent = offsets.start..offsets.end.min(before);
            self.resent_bytes += resent.end.saturating_sub(resent.start);
            for frame in self.frames.iter_mut().filter(|f| f.stream == stream) {
                frame.resent_bytes += resent
                    .end
                    .min(frame.offsets.end)
                    .saturating_sub(resent.start.max(frame.offsets.start));
                if sent > frame.offsets.start {
                    frame.sent_first.get_or_insert((at, state));
                }
                if sent >= frame.offsets.end {
                    frame.sent_last.get_or_insert((at, state));
                }
            }
        }
        for at in 0..self.frames.len() {
            if self.frames[at].sent_last.is_some() && !self.frames[at].reported {
                self.report(at, peer);
            }
        }
    }

    /// Reports each frame that has waited too long, or with `all` every
    /// unfinished frame, and forgets the finished ones.
    pub(crate) fn settle(&mut self, all: bool, peer: &dyn fmt::Debug) {
        let now = Instant::now();
        for at in 0..self.frames.len() {
            let waited = now.saturating_duration_since(self.frames[at].written);
            if !self.frames[at].reported && (all || waited >= REPORT_AFTER) {
                self.report(at, peer);
            }
        }
        self.frames.retain(|frame| {
            if frame.reported {
                report_resent(frame);
            }
            !frame.reported
        });
    }

    fn report(&mut self, at: usize, peer: &dyn fmt::Debug) {
        let frame = &self.frames[at];
        let progress = self.streams.iter().find(|s| s.id == frame.stream);
        let stream_credit = progress.and_then(|s| Some(s.limit?.saturating_sub(s.sent)));
        let now = Instant::now();
        // Microseconds before this line, so a reader subtracts them from the
        // line's own time.
        let ago = |at: Instant| micros(now.saturating_duration_since(at));
        let (first, last) = (frame.sent_first, frame.sent_last);
        let own = frame.offsets.end - frame.offsets.start;
        tracing::debug!(target: "bpv1_stage",
            block_id = %frame.tag.block_id, local = ?frame.tag.local, ?peer, kind = frame.tag.kind,
            index = frame.tag.index, stream = u64::from(frame.stream),
            start = frame.offsets.start, end = frame.offsets.end,
            written_ago_us = ago(frame.written),
            accepted_first_ago_us = frame.accepted_first.map(ago),
            accepted_last_ago_us = frame.accepted_last.map(ago),
            sent_first_ago_us = first.map(|(at, _)| ago(at)),
            sent_last_ago_us = last.map(|(at, _)| ago(at)),
            cwnd_first = first.map(|(_, s)| s.cwnd), cwnd_last = last.map(|(_, s)| s.cwnd),
            in_flight_first = first.map(|(_, s)| s.in_flight),
            in_flight_last = last.map(|(_, s)| s.in_flight),
            rtt_us = last.map(|(_, s)| micros(s.rtt)),
            lost_first = first.map(|(_, s)| s.lost_packets),
            lost_last = last.map(|(_, s)| s.lost_packets),
            queued_send_bytes = first.map(|(_, s)| s.queued_send_bytes),
            queued_datagram_bytes = first.map(|(_, s)| s.queued_datagram_bytes),
            send_blocked_us = last.map(|(_, s)| micros(s.send_blocked)),
            credit_stalls = last.map(|(_, s)| s.credit_stalls),
            stream_credit, connection_limit = self.connection_limit,
            competing_bytes = (self.fresh_bytes - frame.fresh_before).saturating_sub(own),
            connection_resent_bytes = self.resent_bytes, skipped = self.skipped,
            missing = %frame.missing(), "frame_sent");
        self.frames[at].reported = true;
    }

    #[cfg(test)]
    fn missing(&self) -> Vec<String> {
        self.frames.iter().map(TracedFrame::missing).collect()
    }
}

fn report_resent(frame: &TracedFrame) {
    if frame.resent_bytes > 0 {
        tracing::debug!(target: "bpv1_stage", block_id = %frame.tag.block_id,
            kind = frame.tag.kind, index = frame.tag.index, stream = u64::from(frame.stream),
            start = frame.offsets.start, resent_bytes = frame.resent_bytes, "frame_resent");
    }
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

/// One of quinn-proto's trace events that [`observe`] keeps.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Seen {
    /// A STREAM frame went into a packet.
    Sent {
        stream: StreamId,
        offsets: Range<u64>,
    },
    /// The peer raised one stream's limit.
    StreamLimit { stream: StreamId, limit: u64 },
    /// The peer raised the connection's limit.
    ConnectionLimit(u64),
}

/// Runs `call`, and returns what quinn-proto traced about stream offsets and
/// credit on this thread meanwhile. The process's own subscriber gets no event
/// from `call`.
pub(crate) fn observe<R>(call: impl FnOnce() -> R) -> (R, Vec<Seen>) {
    static OBSERVER: OnceLock<Dispatch> = OnceLock::new();
    let observer = OBSERVER.get_or_init(|| Dispatch::new(Observer));
    SEEN.with_borrow_mut(Vec::clear);
    let result = tracing::dispatcher::with_default(observer, call);
    (result, SEEN.take())
}

thread_local! {
    static SEEN: RefCell<Vec<Seen>> = const { RefCell::new(Vec::new()) };
}

struct Observer;

impl Observer {
    /// quinn-proto traces a sent STREAM frame from its stream state and a
    /// received frame from its connection.
    fn wants(metadata: &Metadata<'_>) -> bool {
        metadata.is_event()
            && *metadata.level() == Level::TRACE
            && match metadata.target() {
                "quinn_proto::connection::streams::state" => {
                    metadata.fields().field("off").is_some()
                }
                "quinn_proto::connection" => {
                    metadata.fields().len() == 1 && metadata.fields().field("message").is_some()
                }
                _ => false,
            }
    }
}

impl Subscriber for Observer {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        Self::wants(metadata)
    }

    fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
        // `wants` refuses every span, so tracing never asks for one.
        span::Id::from_u64(1)
    }

    fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}

    fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        if !Self::wants(event.metadata()) {
            return;
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        if let Some(seen) = fields.seen() {
            SEEN.with_borrow_mut(|all| all.push(seen));
        }
    }

    fn enter(&self, _span: &span::Id) {}

    fn exit(&self, _span: &span::Id) {}
}

/// Text of at most 96 bytes. A longer value stops formatting early, so an ACK
/// with many ranges costs little.
#[derive(Default)]
struct Text {
    bytes: Vec<u8>,
}

impl fmt::Write for Text {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        if self.bytes.len() + text.len() > 96 {
            return Err(fmt::Error);
        }
        self.bytes.extend_from_slice(text.as_bytes());
        Ok(())
    }
}

#[derive(Default)]
struct Fields {
    id: Text,
    message: Text,
    off: Option<u64>,
    len: Option<u64>,
}

impl Visit for Fields {
    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "off" => self.off = Some(value),
            "len" => self.len = Some(value),
            _ => {}
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let text = match field.name() {
            "id" => &mut self.id,
            "message" => &mut self.message,
            _ => return,
        };
        let _ = write!(text, "{value:?}");
    }
}

impl Fields {
    fn seen(&self) -> Option<Seen> {
        if let (Some(off), Some(len)) = (self.off, self.len) {
            return Some(Seen::Sent {
                stream: parse_stream(std::str::from_utf8(&self.id.bytes).ok()?)?,
                offsets: off..off.checked_add(len)?,
            });
        }
        let message = std::str::from_utf8(&self.message.bytes).ok()?;
        let frame = message.strip_prefix("got frame ")?;
        if let Some(limit) = frame.strip_prefix("MaxData(") {
            return Some(Seen::ConnectionLimit(
                limit.strip_suffix(')')?.parse().ok()?,
            ));
        }
        let fields = frame.strip_prefix("MaxStreamData { id: StreamId(")?;
        let (id, limit) = fields.split_once("), offset: ")?;
        Some(Seen::StreamLimit {
            stream: stream_from_index(id.parse().ok()?),
            limit: limit.strip_suffix(" }")?.parse().ok()?,
        })
    }
}

/// Reads quinn-proto's name for a stream, such as `client bidirectional
/// stream 3`.
fn parse_stream(name: &str) -> Option<StreamId> {
    let (initiator, rest) = name.split_once(' ')?;
    let (dir, index) = rest.split_once("directional stream ")?;
    let initiator = match initiator {
        "client" => Side::Client,
        "server" => Side::Server,
        _ => return None,
    };
    let dir = match dir {
        "bi" => Dir::Bi,
        "uni" => Dir::Uni,
        _ => return None,
    };
    Some(StreamId::new(initiator, dir, index.parse().ok()?))
}

/// The stream whose wire ID is `id` (RFC 9000 §2.1).
fn stream_from_index(id: u64) -> StreamId {
    let initiator = if id & 1 == 0 {
        Side::Client
    } else {
        Side::Server
    };
    let dir = if id & 2 == 0 { Dir::Bi } else { Dir::Uni };
    StreamId::new(initiator, dir, id >> 2)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tag(index: u32) -> FrameTag {
        FrameTag {
            local: crate::NodeSecretKey::from_bytes(&[1; 32]).public(),
            block_id: "00ab".into(),
            kind: "part",
            index: Some(index),
        }
    }

    fn named(offsets: Range<u64>, index: u32) -> NamedFrame {
        NamedFrame {
            tag: tag(index),
            offsets,
            written: Instant::now(),
        }
    }

    fn sent(stream: StreamId, offsets: Range<u64>) -> Seen {
        Seen::Sent { stream, offsets }
    }

    #[test]
    fn stream_names_round_trip() {
        for id in 0..12 {
            let stream = stream_from_index(id);
            assert_eq!(u64::from(stream), id);
            assert_eq!(parse_stream(&stream.to_string()), Some(stream));
        }
        assert_eq!(parse_stream("client sideways stream 3"), None);
    }

    #[test]
    fn a_frame_reports_each_boundary_and_names_the_missing_ones() {
        let stream = stream_from_index(4);
        let mut all = Boundaries::default();
        // Ten bytes of an earlier frame still wait in the connection task.
        all.name(stream, named(110..210, 1), 10);
        all.name(stream, named(210..310, 2), 110);
        // The second name recomputes the accepted offset from the same queue.
        assert_eq!(all.streams[0].accepted, Some(100));
        let at = Instant::now();
        all.accepted(stream, 10, at);
        assert!(all.frames[0].accepted_first.is_none());
        all.accepted(stream, 60, at);
        assert_eq!(
            all.missing(),
            [
                "accepted_last,sent_first,sent_last",
                "accepted_first,accepted_last,sent_first,sent_last"
            ]
        );
        all.accepted(stream, 40, at);
        // A built packet counts only once the socket accepts it.
        all.observed(vec![sent(stream, 0..160)]);
        assert!(all.frames[0].sent_first.is_none());
        all.send_failed();
        all.sent(at, PathState::default(), &"peer");
        assert!(all.frames[0].sent_first.is_none());
        all.observed(vec![sent(stream, 0..160)]);
        all.sent(at, PathState::default(), &"peer");
        assert!(all.frames[0].sent_first.is_some() && all.frames[0].sent_last.is_none());
        all.observed(vec![sent(stream, 120..160), sent(stream, 160..210)]);
        all.sent(at, PathState::default(), &"peer");
        assert!(all.frames[0].reported);
        assert_eq!(all.frames[0].resent_bytes, 40);
        assert_eq!((all.fresh_bytes, all.resent_bytes), (210, 40));
        assert!(!all.frames[1].reported);
        all.settle(false, &"peer");
        assert_eq!(all.frames.len(), 1, "a waiting frame stays");
        all.settle(true, &"peer");
        assert!(all.frames.is_empty(), "a closed connection reports it");
    }

    #[test]
    fn the_frame_count_is_bounded_and_counts_what_it_skips() {
        let stream = stream_from_index(0);
        let mut all = Boundaries::default();
        for at in 0..MAX_FRAMES as u64 + 3 {
            all.name(stream, named(at..at + 1, 0), at);
        }
        assert_eq!((all.frames.len(), all.skipped), (MAX_FRAMES, 3));
        all.frames[7].reported = true;
        all.name(stream, named(900..901, 9), 900);
        assert_eq!((all.frames.len(), all.skipped), (MAX_FRAMES, 3));
    }

    #[test]
    fn read_times_follow_frames_that_share_a_read() {
        let t = Instant::now();
        let ms = |n| t + Duration::from_millis(n);
        let mut times = ReadTimes::after(0, 0);
        times.received(30, Some(ms(1)), ms(2));
        times.received(30, Some(ms(3)), ms(4));
        times.received(40, None, ms(6));
        times.consumed(20);
        let first = times.frame(20).unwrap();
        assert_eq!(first.offsets, 0..20);
        assert_eq!(first.delivered, Some((ms(1), ms(1))));
        times.consumed(40);
        let second = times.frame(40).unwrap();
        assert_eq!(second.offsets, 20..60);
        assert_eq!(second.delivered, Some((ms(1), ms(3))));
        assert_eq!(second.woken, (ms(2), ms(4)));
        times.consumed(40);
        assert_eq!(times.frame(40).unwrap().delivered, None);
        assert_eq!(times.reads.len(), 1);

        let mut late = ReadTimes::after(12, 5);
        late.consumed(5);
        let early = late.frame(5).unwrap();
        assert_eq!((early.offsets, early.delivered), (12..17, None));
    }

    #[test]
    fn credit_messages_parse_and_long_ones_stop() {
        let message = |text: &str| {
            let mut fields = Fields::default();
            let _ = write!(fields.message, "{text}");
            fields.seen()
        };
        assert_eq!(
            message("got frame MaxData(77)"),
            Some(Seen::ConnectionLimit(77))
        );
        assert_eq!(
            message("got frame MaxStreamData { id: StreamId(4), offset: 12 }"),
            Some(Seen::StreamLimit {
                stream: stream_from_index(4),
                limit: 12
            })
        );
        assert_eq!(message("got frame Ping"), None);
        assert_eq!(message(&"x".repeat(200)), None);
    }
}
