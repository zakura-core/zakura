//! UDP sockets: the socket seam the driver runs on, bind and buffer sizing
//! (SOCK-1 to SOCK-5), datagram I/O with the Linux offload fast path
//! (SOCK-13), and the socket cell that survives a one-shot rebind (SOCK-9).
//!
//! The driver reaches sockets only through [`UdpIo`] and binds them only
//! through a [`SocketFactory`]. [`UdpFactory`] and [`TokioUdpIo`] are the
//! production pair. A simulation injects its own through
//! [`crate::QuicEndpoint::bind_with`], and those never touch the OS.
//!
//! On Linux, sends go through `sendmsg` and receives through `recvmmsg`, with
//! generic segmentation offload (`UDP_SEGMENT`), generic receive offload
//! (`UDP_GRO`), packet info for wildcard binds and the don't-fragment option
//! that path MTU discovery needs. Other platforms use tokio's plain
//! `send_to`/`recv_from`: correct, but one datagram per system call and no
//! MTU discovery.

use std::{
    fmt,
    future::Future,
    io,
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use quinn_proto::Transmit;
use socket2::{Domain, Protocol, Socket, Type};
#[cfg(any(target_os = "linux", all(test, unix)))]
use zakura_rt::sync::atomic::AtomicU8;
use zakura_rt::sync::{
    atomic::{AtomicBool, Ordering},
    watch, Mutex, Notify, PoisonError,
};

/// Receive buffer size: the largest UDP payload, and the largest batch GRO
/// coalesces (SOCK-13).
pub(crate) const RECV_BUFFER_BYTES: usize = 1 << 16;
/// Datagrams per segmented send (SOCK-13). Matches the `quinn` crate.
const MAX_GSO_SEGMENTS: usize = 10;
/// Consecutive segmented sends that fail with `EIO` before a socket stops
/// segmenting (SOCK-13).
#[cfg(any(target_os = "linux", all(test, unix)))]
const GSO_EIO_LIMIT: u8 = 3;
/// The longest a rebind or shutdown waits for connection tasks to drop their
/// handles to a closed socket (SOCK-9, API-7).
pub(crate) const RELEASE_WAIT: Duration = Duration::from_secs(1);

/// The effective socket buffer sizes read back after bind (SOCK-3).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SocketBuffers {
    /// Requested `SO_RCVBUF`.
    pub recv_requested: usize,
    /// Effective `SO_RCVBUF` as the kernel reports it.
    pub recv_effective: usize,
    /// Requested `SO_SNDBUF`.
    pub send_requested: usize,
    /// Effective `SO_SNDBUF` as the kernel reports it.
    pub send_effective: usize,
}

/// A freshly bound socket and its metadata.
#[derive(Debug)]
pub struct BoundSocket<S> {
    /// The socket.
    pub io: S,
    /// The address the socket is bound to.
    pub local_addr: SocketAddr,
    /// The SOCK-3 read-back, or `None` for an injected socket.
    pub buffers: Option<SocketBuffers>,
    /// The `/proc/net/udp` inode SOCK-7 polls, or `None` when there is none.
    pub inode: Option<u64>,
}

/// Binds an endpoint's sockets, at bind time and for each SOCK-9 rebind.
///
/// The endpoint calls [`SocketFactory::bind`] once per address in
/// [`crate::QuicBindConfig::addrs`], then again with the same address
/// whenever a socket fails (SOCK-9).
pub trait SocketFactory: Send + Sync + 'static {
    /// The sockets this factory binds.
    type Socket: UdpIo;

    /// Binds one socket to `addr`.
    fn bind(&self, addr: SocketAddr) -> io::Result<BoundSocket<Self::Socket>>;
}

/// The production factory: OS UDP sockets with sized buffers and the SOCK-13
/// offloads.
#[derive(Clone, Copy, Debug)]
pub(crate) struct UdpFactory {
    pub(crate) recv_buffer_bytes: usize,
    pub(crate) send_buffer_bytes: usize,
    /// Enables GSO and GRO where the kernel supports them (CTRL-12).
    pub(crate) offload: bool,
}

impl SocketFactory for UdpFactory {
    type Socket = TokioUdpIo;

    /// Binds an OS socket, sizes its buffers and enables the offloads.
    fn bind(&self, addr: SocketAddr) -> io::Result<BoundSocket<TokioUdpIo>> {
        let bound = bind_udp(addr, self.recv_buffer_bytes, self.send_buffer_bytes)?;
        Ok(BoundSocket {
            io: TokioUdpIo::new(bound.socket, self.offload)?,
            local_addr: bound.local_addr,
            buffers: Some(bound.buffers),
            inode: bound.inode,
        })
    }
}

/// A freshly bound OS socket and its metadata.
struct OsSocket {
    socket: std::net::UdpSocket,
    local_addr: SocketAddr,
    buffers: SocketBuffers,
    inode: Option<u64>,
}

/// Binds one UDP socket and sizes its buffers.
fn bind_udp(
    addr: SocketAddr,
    recv_buffer_bytes: usize,
    send_buffer_bytes: usize,
) -> io::Result<OsSocket> {
    let socket = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))?;
    if addr.is_ipv6() {
        // SOCK-2.
        socket.set_only_v6(true)?;
    }
    socket.bind(&addr.into())?;
    socket.set_nonblocking(true)?;

    // SOCK-3: request both sizes and read them back.
    if let Err(error) = socket.set_recv_buffer_size(recv_buffer_bytes) {
        tracing::warn!(target: "zakura_quic", %addr, %error, "failed to set SO_RCVBUF");
    }
    if let Err(error) = socket.set_send_buffer_size(send_buffer_bytes) {
        tracing::warn!(target: "zakura_quic", %addr, %error, "failed to set SO_SNDBUF");
    }
    let buffers = SocketBuffers {
        recv_requested: recv_buffer_bytes,
        recv_effective: socket.recv_buffer_size().unwrap_or(0),
        send_requested: send_buffer_bytes,
        send_effective: socket.send_buffer_size().unwrap_or(0),
    };
    warn_if_clamped(addr, &buffers);

    let socket: std::net::UdpSocket = socket.into();
    let local_addr = socket.local_addr()?;
    #[cfg(target_os = "linux")]
    let inode = crate::sys::socket_inode(&socket);
    #[cfg(not(target_os = "linux"))]
    let inode = None;
    Ok(OsSocket {
        socket,
        local_addr,
        buffers,
        inode,
    })
}

/// Returns the granted size. Linux reports double the size it grants, to cover
/// bookkeeping overhead (SOCK-4).
fn granted(effective: usize) -> usize {
    if cfg!(target_os = "linux") {
        effective / 2
    } else {
        effective
    }
}

/// Logs one warning per clamped buffer (SOCK-4).
fn warn_if_clamped(addr: SocketAddr, buffers: &SocketBuffers) {
    if granted(buffers.recv_effective) < buffers.recv_requested {
        tracing::warn!(
            target: "zakura_quic",
            %addr,
            requested = buffers.recv_requested,
            granted = granted(buffers.recv_effective),
            reported = buffers.recv_effective,
            "kernel clamped SO_RCVBUF below the request; raise net.core.rmem_max",
        );
    }
    if granted(buffers.send_effective) < buffers.send_requested {
        tracing::warn!(
            target: "zakura_quic",
            %addr,
            requested = buffers.send_requested,
            granted = granted(buffers.send_effective),
            reported = buffers.send_effective,
            "kernel clamped SO_SNDBUF below the request; raise net.core.wmem_max",
        );
    }
}

/// One received datagram, or one GRO batch of equal-size datagrams.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecvMeta {
    /// The sender.
    pub remote: SocketAddr,
    /// Bytes received.
    pub len: usize,
    /// The size of each datagram in the batch; equals `len` without GRO.
    pub stride: usize,
    /// The local address the datagram arrived on, for wildcard binds.
    pub dst_ip: Option<IpAddr>,
}

/// A bound datagram socket, as the driver uses it.
///
/// Readiness follows tokio's: a wait may end without data, and the `try_`
/// calls return `WouldBlock` when the socket isn't ready. The endpoint task
/// is the only reader. The methods return `impl Future + Send` rather than
/// being `async fn`, so the driver tasks stay `Send`, and the driver is
/// generic over the socket because such a trait isn't dyn-compatible.
pub trait UdpIo: fmt::Debug + Send + Sync + 'static {
    /// Whether socket pacing can use an OS timer thread.
    const WALL_CLOCK: bool = false;

    /// Waits until a receive may succeed.
    fn readable(&self) -> impl Future<Output = io::Result<()>> + Send;

    /// Waits until a send may succeed.
    fn writable(&self) -> impl Future<Output = io::Result<()>> + Send;

    /// Receives one datagram or GRO batch into `buf`.
    ///
    /// Returns `Ok(None)` for a datagram the socket dropped as malformed, and
    /// `WouldBlock` once the queue is empty.
    fn try_recv(&self, buf: &mut [u8]) -> io::Result<Option<RecvMeta>>;

    /// The most messages one [`try_recv_batch`](Self::try_recv_batch) call
    /// fills. The endpoint keeps this many receive buffers.
    const RECV_BATCH: usize = 1;

    /// Receives up to one datagram or GRO batch into each of `bufs`, and
    /// writes what [`try_recv`](Self::try_recv) would return for it to the
    /// matching slot of `metas`. Returns how many slots it filled.
    ///
    /// It fails only when the first receive fails, with `WouldBlock` once the
    /// queue is empty. A later error ends the batch early, and the next call
    /// reports it if it persists. The default calls `try_recv` once per
    /// buffer.
    fn try_recv_batch(
        &self,
        bufs: &mut [Vec<u8>],
        metas: &mut [Option<RecvMeta>],
    ) -> io::Result<usize> {
        let mut filled = 0;
        for (buf, meta) in bufs.iter_mut().zip(metas.iter_mut()) {
            match self.try_recv(buf) {
                Ok(received) => {
                    *meta = received;
                    filled += 1;
                }
                Err(error) if filled == 0 => return Err(error),
                Err(_) => break,
            }
        }
        Ok(filled)
    }

    /// Sends one transmit. A datagram the network can't take is dropped
    /// rather than reported, because QUIC recovers from loss.
    fn try_send(&self, transmit: &Transmit, contents: &[u8]) -> io::Result<()>;

    /// Whether the socket currently accepts segmented sends.
    fn gso(&self) -> bool;

    /// Whether the socket refuses to fragment, which MTU discovery needs.
    fn mtud_allowed(&self) -> bool;

    /// Datagrams one transmit may carry.
    fn max_transmit_segments(&self) -> usize {
        if self.gso() {
            static SEGMENTS: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
            *SEGMENTS.get_or_init(|| {
                if std::env::var_os("WAVE_COLD_GSO").as_deref() == Some(std::ffi::OsStr::new("1")) {
                    // 44 datagrams of up to 1472 bytes fit in the 64 KiB batch.
                    44
                } else if crate::config::private_gso20() {
                    20
                } else {
                    MAX_GSO_SEGMENTS
                }
            })
        } else {
            1
        }
    }
}

/// Whether a socket segments its sends, and how its last segmented sends
/// went (SOCK-13).
///
/// An `EIO` on a segmented send means the device refused that batch, often
/// because it can't checksum segmented sends. The batch goes out again one
/// datagram at a time, so nothing is lost. Segmenting stops for good only
/// after [`GSO_EIO_LIMIT`] such failures in a row, so one transient error
/// doesn't cost the socket its offload.
#[derive(Debug)]
struct Gso {
    enabled: AtomicBool,
    /// Segmented sends in a row that failed with `EIO`.
    #[cfg(any(target_os = "linux", all(test, unix)))]
    eio_streak: AtomicU8,
}

impl Gso {
    fn new(enabled: bool) -> Self {
        Self {
            enabled: AtomicBool::new(enabled),
            #[cfg(any(target_os = "linux", all(test, unix)))]
            eio_streak: AtomicU8::new(0),
        }
    }

    fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    /// Sends `transmit` through `send`, which makes one system call. A
    /// segmented batch goes out one datagram at a time through the same
    /// `send` when its segmented send fails with `EIO`, or at once if
    /// segmenting has stopped. Either way it keeps its source address and
    /// don't-fragment option.
    ///
    /// A retry the socket refuses returns `WouldBlock`, so the caller keeps
    /// the transmit (SOCK-6). Once some datagrams left, the error carries a
    /// [`PartialSend`] that says how many bytes did, so the caller keeps
    /// only the rest.
    #[cfg(any(target_os = "linux", all(test, unix)))]
    fn send(
        &self,
        transmit: &Transmit,
        contents: &[u8],
        mut send: impl FnMut(&Transmit, &[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        let Some(segment) = transmit
            .segment_size
            .filter(|segment| *segment > 0 && *segment < contents.len())
        else {
            return send(transmit, contents);
        };
        // A batch can still carry a segment size after segmenting stopped:
        // the rest of a transmit the socket blocked part-way keeps it.
        if self.enabled() {
            let error = match send(transmit, contents) {
                Err(error) if is_eio(&error) => error,
                other => {
                    if other.is_ok() {
                        self.eio_streak.store(0, Ordering::Relaxed);
                    }
                    return other;
                }
            };
            metrics::counter!("zakura.quic.socket.gso_eio").increment(1);
            let streak = self
                .eio_streak
                .fetch_add(1, Ordering::Relaxed)
                .saturating_add(1);
            if streak >= GSO_EIO_LIMIT && self.enabled.swap(false, Ordering::Relaxed) {
                tracing::info!(target: "zakura_quic", %error, streak, "disabling GSO after repeated EIO");
            }
        }
        let mut sent_bytes = 0;
        for datagram in contents.chunks(segment) {
            let single = Transmit {
                destination: transmit.destination,
                ecn: transmit.ecn,
                size: datagram.len(),
                segment_size: None,
                src_ip: transmit.src_ip,
            };
            match send(&single, datagram) {
                Ok(()) => sent_bytes += datagram.len(),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock && sent_bytes == 0 => {
                    return Err(error);
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        PartialSend { sent_bytes },
                    ));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

/// The bytes of a transmit the socket took before it refused the rest with
/// `WouldBlock`. Whole datagrams always: `sent_bytes` ends on a segment
/// boundary.
#[derive(Debug)]
pub(crate) struct PartialSend {
    pub(crate) sent_bytes: usize,
}

impl PartialSend {
    /// The bytes a `WouldBlock` from [`UdpIo::try_send`] says left anyway.
    pub(crate) fn sent_bytes(error: &io::Error) -> usize {
        error
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<Self>())
            .map_or(0, |partial| partial.sent_bytes)
    }
}

impl std::fmt::Display for PartialSend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the socket took {} bytes, then would block",
            self.sent_bytes
        )
    }
}

impl std::error::Error for PartialSend {}

/// Whether `error` is `EIO`, the error a device gives for a segmented send it
/// can't handle.
#[cfg(any(target_os = "linux", all(test, unix)))]
fn is_eio(error: &io::Error) -> bool {
    error.raw_os_error() == Some(libc::EIO)
}

/// The production socket: a tokio UDP socket and the offloads it supports
/// (SOCK-13).
#[derive(Debug)]
pub(crate) struct TokioUdpIo {
    socket: tokio::net::UdpSocket,
    gso: Gso,
    #[cfg(target_os = "linux")]
    gro: bool,
    #[cfg(target_os = "linux")]
    pktinfo: bool,
    mtud: bool,
}

impl TokioUdpIo {
    /// Wraps a bound socket. `offload` enables GSO and GRO where the kernel
    /// supports them (CTRL-12).
    pub(crate) fn new(socket: std::net::UdpSocket, offload: bool) -> io::Result<Self> {
        #[cfg(target_os = "linux")]
        let caps = linux::configure(&socket, offload);
        #[cfg(not(target_os = "linux"))]
        let caps = {
            let _ = offload;
            Caps::default()
        };
        Ok(Self {
            socket: tokio::net::UdpSocket::from_std(socket)?,
            gso: Gso::new(caps.gso),
            #[cfg(target_os = "linux")]
            gro: caps.gro,
            #[cfg(target_os = "linux")]
            pktinfo: caps.pktinfo,
            mtud: caps.mtud,
        })
    }
}

#[cfg(test)]
impl TokioUdpIo {
    /// Takes the failure [`test_hooks::RECV_FAIL_PORT`] injects for this
    /// socket's port.
    fn injected_recv_failure(&self) -> Option<io::Error> {
        let port = test_hooks::RECV_FAIL_PORT.load(Ordering::Relaxed);
        (port != 0
            && self.socket.local_addr().map(|a| a.port()).ok() == Some(port)
            && test_hooks::RECV_FAIL_PORT
                .compare_exchange(port, 0, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok())
        .then(|| io::Error::other("injected socket failure"))
    }
}

impl UdpIo for TokioUdpIo {
    const WALL_CLOCK: bool = true;

    /// Waits on tokio's readiness for the socket.
    async fn readable(&self) -> io::Result<()> {
        self.socket.readable().await
    }

    /// Waits on tokio's readiness for the socket.
    async fn writable(&self) -> io::Result<()> {
        self.socket.writable().await
    }

    /// `recvmmsg` returns up to 32 messages per call on Linux.
    #[cfg(target_os = "linux")]
    const RECV_BATCH: usize = linux::RECV_BATCH;

    /// Receives through one `recvmmsg` call with GRO and packet info.
    #[cfg(target_os = "linux")]
    fn try_recv_batch(
        &self,
        bufs: &mut [Vec<u8>],
        metas: &mut [Option<RecvMeta>],
    ) -> io::Result<usize> {
        #[cfg(test)]
        if let Some(error) = self.injected_recv_failure() {
            return Err(error);
        }
        self.socket.try_io(tokio::io::Interest::READABLE, || {
            linux::recv_batch(&self.socket, bufs, metas, self.gro)
        })
    }

    /// Receives through `recvmsg` with GRO and packet info on Linux, and
    /// `recv_from` elsewhere.
    fn try_recv(&self, buf: &mut [u8]) -> io::Result<Option<RecvMeta>> {
        #[cfg(test)]
        if let Some(error) = self.injected_recv_failure() {
            return Err(error);
        }
        #[cfg(target_os = "linux")]
        {
            self.socket.try_io(tokio::io::Interest::READABLE, || {
                linux::recv(&self.socket, buf, self.gro)
            })
        }
        #[cfg(not(target_os = "linux"))]
        {
            let (len, remote) = self.socket.try_recv_from(buf)?;
            Ok(Some(RecvMeta {
                remote,
                len,
                stride: len,
                dst_ip: None,
            }))
        }
    }

    /// Sends through `sendmsg` with GSO on Linux, and one `send_to` per
    /// datagram elsewhere. Drops what [`is_droppable`] allows.
    fn try_send(&self, transmit: &Transmit, contents: &[u8]) -> io::Result<()> {
        #[cfg(test)]
        {
            let port = test_hooks::SEND_WOULD_BLOCK_PORT.load(Ordering::Relaxed);
            if port != 0
                && self.socket.local_addr().map(|a| a.port()).ok() == Some(port)
                && test_hooks::take_one(&test_hooks::SEND_WOULD_BLOCK)
            {
                return Err(io::ErrorKind::WouldBlock.into());
            }
        }
        #[cfg(target_os = "linux")]
        {
            let src_ip = transmit.src_ip.filter(|_| self.pktinfo);
            self.gso.send(transmit, contents, |transmit, contents| {
                let result = self.socket.try_io(tokio::io::Interest::WRITABLE, || {
                    linux::send(&self.socket, transmit, src_ip, contents)
                });
                match result {
                    Err(error) if is_droppable(&error) => {
                        metrics::counter!("zakura.quic.socket.send_dropped").increment(1);
                        Ok(())
                    }
                    other => other,
                }
            })
        }
        #[cfg(not(target_os = "linux"))]
        {
            let segment = transmit.segment_size.unwrap_or(contents.len()).max(1);
            for datagram in contents.chunks(segment) {
                match self.socket.try_send_to(datagram, transmit.destination) {
                    Ok(_) => {}
                    Err(error) if is_droppable(&error) => {
                        metrics::counter!("zakura.quic.socket.send_dropped").increment(1);
                    }
                    Err(error) => return Err(error),
                }
            }
            Ok(())
        }
    }

    /// Whether the kernel accepted segmented sends at bind time and fewer
    /// than [`GSO_EIO_LIMIT`] segmented sends in a row have failed with
    /// `EIO` since.
    fn gso(&self) -> bool {
        self.gso.enabled()
    }

    /// Whether `PMTUDISC_PROBE` took at bind time.
    fn mtud_allowed(&self) -> bool {
        self.mtud
    }
}

/// Errors that lose one datagram but leave the socket usable.
fn is_droppable(error: &io::Error) -> bool {
    // EMSGSIZE: an MTU probe larger than the path. EADDRNOTAVAIL and EINVAL:
    // a packet-info source address that left the host (SOCK-12).
    #[cfg(unix)]
    {
        matches!(
            error.raw_os_error(),
            Some(
                libc::EMSGSIZE
                    | libc::EADDRNOTAVAIL
                    | libc::EINVAL
                    | libc::ENETUNREACH
                    | libc::EHOSTUNREACH
            )
        )
    }
    #[cfg(not(unix))]
    {
        let _ = error;
        false
    }
}

/// The offloads a socket supports.
#[derive(Clone, Copy, Debug, Default)]
struct Caps {
    gso: bool,
    #[cfg(target_os = "linux")]
    gro: bool,
    #[cfg(target_os = "linux")]
    pktinfo: bool,
    mtud: bool,
}

/// A shared handle to the current socket whose last drop wakes
/// [`SocketCell::replace`] right after closing the socket (SOCK-9).
#[derive(Debug)]
pub(crate) struct SocketHandle<S> {
    io: Option<S>,
    released: Arc<Notify>,
}

impl<S> SocketHandle<S> {
    fn new(io: S) -> (Arc<Self>, Arc<Notify>) {
        let released = Arc::new(Notify::new());
        let handle = Arc::new(Self {
            io: Some(io),
            released: Arc::clone(&released),
        });
        (handle, released)
    }
}

impl<S> std::ops::Deref for SocketHandle<S> {
    type Target = S;

    fn deref(&self) -> &S {
        self.io
            .as_ref()
            .expect("a live SocketHandle always holds its socket")
    }
}

impl<S> Drop for SocketHandle<S> {
    fn drop(&mut self) {
        // Close the underlying socket before waking `SocketCell::replace` so
        // the port is unbound before the replacement binds it again.
        self.io.take();
        self.released.notify_one();
    }
}

/// A socket handle and the notifier its last drop wakes.
type CurrentSocket<S> = Option<(Arc<SocketHandle<S>>, Arc<Notify>)>;

/// Holds a socket's current [`UdpIo`] and lets the endpoint swap it after a
/// fatal error (SOCK-9). The replacement comes from the endpoint's
/// [`SocketFactory`], so an injected socket's cell never reaches the OS.
///
/// Connection tasks cache the socket handle and refresh or drop it on every
/// generation change, so a rebind can close the old socket before it binds
/// the same address again without locking the cell on every transmit.
#[derive(Debug)]
pub(crate) struct SocketCell<S> {
    pub(crate) pacer: Option<crate::pacing::SocketPacer>,
    current: Mutex<CurrentSocket<S>>,
    generation: watch::Sender<u64>,
}

impl<S: UdpIo> SocketCell<S> {
    /// A cell that holds `io`.
    pub(crate) fn new(io: S) -> Self {
        Self {
            pacer: S::WALL_CLOCK
                .then(crate::pacing::SocketPacer::configured)
                .flatten(),
            current: Mutex::new(Some(SocketHandle::new(io))),
            generation: watch::Sender::new(0),
        }
    }

    /// The current socket, or `None` while a rebind runs.
    pub(crate) fn get(&self) -> Option<Arc<SocketHandle<S>>> {
        self.current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|(handle, _)| Arc::clone(handle))
    }

    /// Closes the socket for good once its last in-flight user lets go.
    pub(crate) fn close(&self) {
        self.take();
    }

    /// Closes the socket for good and waits up to [`RELEASE_WAIT`] for its
    /// last users to let go, so its port is free once this returns.
    pub(crate) async fn close_and_wait(&self) {
        if let Some(released) = self.take() {
            // The last handle's drop closes the socket and then stores a
            // permit in `released`. Wait for that permit whoever drops last:
            // a zero strong count only says the drop started, not that the
            // socket closed (SOCK-9).
            let _ = zakura_rt::time::timeout(RELEASE_WAIT, released.notified()).await;
        }
    }

    /// Changes whenever the socket is taken or replaced.
    pub(crate) fn subscribe(&self) -> watch::Receiver<u64> {
        self.generation.subscribe()
    }

    /// Closes the current socket, waits up to [`RELEASE_WAIT`] for its last
    /// users to let go, and installs the socket `rebind` returns.
    pub(crate) async fn replace(&self, rebind: impl FnOnce() -> io::Result<S>) -> io::Result<()> {
        self.close_and_wait().await;
        let io = rebind()?;
        *self.current.lock().unwrap_or_else(PoisonError::into_inner) = Some(SocketHandle::new(io));
        self.generation.send_modify(|generation| *generation += 1);
        Ok(())
    }

    /// Empties the cell and drops its handle to the socket. Returns what the
    /// socket's last handle notifies once it has closed the socket, or `None`
    /// if the cell was already empty.
    fn take(&self) -> Option<Arc<Notify>> {
        let current = self
            .current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        self.generation.send_modify(|generation| *generation += 1);
        let (handle, released) = current?;
        drop(handle);
        Some(released)
    }
}

// SOCK-13: the fast path needs `sendmsg`/`recvmsg` with control messages,
// which no safe std or socket2 API exposes.
#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
mod linux {
    //! The Linux fast path (SOCK-13). Every `unsafe` block carries a
    //! `SAFETY` comment; control messages are parsed with explicit bounds
    //! checks and never trust a length the kernel or a peer could influence.

    use std::{
        io, mem,
        net::{IpAddr, Ipv4Addr, Ipv6Addr},
        os::fd::AsRawFd,
        ptr,
        sync::OnceLock,
    };

    use quinn_proto::Transmit;
    use socket2::{SockAddr, SockAddrStorage};

    use super::{Caps, RecvMeta};

    /// Control buffer size; GRO plus IPv6 packet info needs 64 bytes.
    const CONTROL_BYTES: usize = 128;

    /// Messages one `recvmmsg` call reads. Matches the per-call datagram
    /// count of the `quinn` crate's receive path.
    pub(super) const RECV_BATCH: usize = 32;

    /// A control buffer aligned for `cmsghdr`.
    #[repr(C, align(8))]
    struct Control([u8; CONTROL_BYTES]);

    /// Types every bit pattern of which is a valid value, so they can be read
    /// from and written to byte buffers.
    ///
    /// # Safety
    ///
    /// Implementers must be plain C structs or integers without invalid bit
    /// patterns. Raw pointers count: any address is a valid raw pointer.
    /// `write_pod` copies padding bytes too, so only use it with types that
    /// have no padding (`msghdr` has some and goes only through `zeroed`).
    unsafe trait Pod: Copy {}
    // SAFETY: integers and C structs of integers, arrays and raw pointers.
    unsafe impl Pod for libc::c_int {}
    unsafe impl Pod for u16 {}
    unsafe impl Pod for libc::cmsghdr {}
    unsafe impl Pod for libc::msghdr {}
    unsafe impl Pod for libc::in_pktinfo {}
    unsafe impl Pod for libc::in6_pktinfo {}

    /// Reads a `T` at `at`, or `None` if it doesn't fit in `bytes`.
    fn read_pod<T: Pod>(bytes: &[u8], at: usize) -> Option<T> {
        let end = at.checked_add(mem::size_of::<T>())?;
        let source = bytes.get(at..end)?;
        // SAFETY: `source` holds exactly `size_of::<T>()` initialized bytes,
        // `read_unaligned` needs no alignment, and `T: Pod` accepts any bits.
        Some(unsafe { source.as_ptr().cast::<T>().read_unaligned() })
    }

    /// Writes `value` at `at`; returns `false` if it doesn't fit.
    fn write_pod<T: Pod>(bytes: &mut [u8], at: usize, value: T) -> bool {
        let Some(end) = at.checked_add(mem::size_of::<T>()) else {
            return false;
        };
        let Some(target) = bytes.get_mut(at..end) else {
            return false;
        };
        // SAFETY: `target` has room for exactly one `T` and
        // `write_unaligned` needs no alignment.
        unsafe { target.as_mut_ptr().cast::<T>().write_unaligned(value) };
        true
    }

    /// An all-zero `T`.
    fn zeroed<T: Pod>() -> T {
        read_pod(&[0u8; 128], 0).expect("every Pod type this module uses is under 128 bytes")
    }

    /// `CMSG_ALIGN`: Linux aligns control messages to the pointer size.
    const fn align(len: usize) -> usize {
        (len + mem::size_of::<usize>() - 1) & !(mem::size_of::<usize>() - 1)
    }

    /// Bytes from a control message's start to its data (`CMSG_LEN(0)`).
    const HEADER: usize = align(mem::size_of::<libc::cmsghdr>());

    fn setsockopt(
        socket: &impl AsRawFd,
        level: libc::c_int,
        name: libc::c_int,
        value: libc::c_int,
    ) -> io::Result<()> {
        // SAFETY: `value` outlives the call and the length is its exact size,
        // which fits in `socklen_t`.
        let result = unsafe {
            libc::setsockopt(
                socket.as_raw_fd(),
                level,
                name,
                (&value as *const libc::c_int).cast(),
                mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    /// Whether the kernel accepts `UDP_SEGMENT`, probed once on a scratch
    /// socket so the option's default never applies to a real one.
    fn gso_supported() -> bool {
        static SUPPORTED: OnceLock<bool> = OnceLock::new();
        *SUPPORTED.get_or_init(|| {
            std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
                .and_then(|probe| setsockopt(&probe, libc::SOL_UDP, libc::UDP_SEGMENT, 1500))
                .is_ok()
        })
    }

    /// Sets the socket options the fast path uses and reports which took.
    pub(super) fn configure(socket: &std::net::UdpSocket, offload: bool) -> Caps {
        let local = socket.local_addr().ok();
        let ipv6 = local.is_some_and(|addr| addr.is_ipv6());
        let wildcard = local.is_some_and(|addr| addr.ip().is_unspecified());
        // quinn-proto's MTU discovery needs packets that never fragment.
        let mtud = if ipv6 {
            setsockopt(
                socket,
                libc::IPPROTO_IPV6,
                libc::IPV6_MTU_DISCOVER,
                libc::IPV6_PMTUDISC_PROBE,
            )
        } else {
            setsockopt(
                socket,
                libc::IPPROTO_IP,
                libc::IP_MTU_DISCOVER,
                libc::IP_PMTUDISC_PROBE,
            )
        }
        .is_ok();
        // A wildcard socket must reply from the address each peer used.
        let pktinfo = wildcard
            && if ipv6 {
                setsockopt(socket, libc::IPPROTO_IPV6, libc::IPV6_RECVPKTINFO, 1)
            } else {
                setsockopt(socket, libc::IPPROTO_IP, libc::IP_PKTINFO, 1)
            }
            .is_ok();
        let gro = offload && setsockopt(socket, libc::SOL_UDP, libc::UDP_GRO, 1).is_ok();
        let gso = offload && gso_supported();
        Caps {
            gso,
            gro,
            pktinfo,
            mtud,
        }
    }

    pub(super) fn recv(
        socket: &tokio::net::UdpSocket,
        buf: &mut [u8],
        gro: bool,
    ) -> io::Result<Option<RecvMeta>> {
        let mut name = SockAddrStorage::zeroed();
        let mut iov = libc::iovec {
            iov_base: buf.as_mut_ptr().cast(),
            iov_len: buf.len(),
        };
        let mut control = Control([0; CONTROL_BYTES]);
        let mut hdr: libc::msghdr = zeroed();
        hdr.msg_name = (&raw mut name).cast();
        hdr.msg_namelen = name.size_of();
        hdr.msg_iov = &mut iov;
        hdr.msg_iovlen = 1;
        hdr.msg_control = control.0.as_mut_ptr().cast();
        hdr.msg_controllen = CONTROL_BYTES as _;
        // SAFETY: every pointer in `hdr` refers to a live buffer of the length
        // `hdr` gives, and nothing else borrows them during the call.
        let received = unsafe { libc::recvmsg(socket.as_raw_fd(), &mut hdr, 0) };
        // A negative return is the only failure; others are byte counts.
        let Ok(len) = usize::try_from(received) else {
            return Err(io::Error::last_os_error());
        };
        Ok(received_meta(&hdr, len, name, &control, gro))
    }

    /// Receives up to one datagram or GRO batch into each of `bufs` with one
    /// `recvmmsg` call, and returns how many it received. Each message's
    /// name, control buffer and header live on this stack frame; only the
    /// payload buffers are the caller's.
    pub(super) fn recv_batch(
        socket: &tokio::net::UdpSocket,
        bufs: &mut [Vec<u8>],
        metas: &mut [Option<RecvMeta>],
        gro: bool,
    ) -> io::Result<usize> {
        let count = bufs.len().min(metas.len()).min(RECV_BATCH);
        let mut names: [SockAddrStorage; RECV_BATCH] =
            std::array::from_fn(|_| SockAddrStorage::zeroed());
        let mut controls: [Control; RECV_BATCH] =
            std::array::from_fn(|_| Control([0; CONTROL_BYTES]));
        let mut iovs: [libc::iovec; RECV_BATCH] = std::array::from_fn(|_| libc::iovec {
            iov_base: ptr::null_mut(),
            iov_len: 0,
        });
        let mut msgs: [libc::mmsghdr; RECV_BATCH] = std::array::from_fn(|_| libc::mmsghdr {
            msg_hdr: zeroed(),
            msg_len: 0,
        });
        for (i, buf) in bufs.iter_mut().take(count).enumerate() {
            iovs[i] = libc::iovec {
                iov_base: buf.as_mut_ptr().cast(),
                iov_len: buf.len(),
            };
            let hdr = &mut msgs[i].msg_hdr;
            hdr.msg_namelen = names[i].size_of();
            hdr.msg_name = (&raw mut names[i]).cast();
            hdr.msg_iov = &raw mut iovs[i];
            hdr.msg_iovlen = 1;
            hdr.msg_control = controls[i].0.as_mut_ptr().cast();
            hdr.msg_controllen = CONTROL_BYTES as _;
        }
        // RECV_BATCH bounds `count`, so it fits in `c_uint`.
        let vlen = count as libc::c_uint;
        // SAFETY: the first `count` headers point at live names, control
        // buffers and iovecs on this frame and at `count` live payload
        // buffers of the lengths given, which nothing else borrows during
        // the call. The kernel writes at most `vlen` headers.
        let received = unsafe {
            libc::recvmmsg(
                socket.as_raw_fd(),
                msgs.as_mut_ptr(),
                vlen,
                0,
                ptr::null_mut(),
            )
        };
        // A negative return is the only failure; others are message counts.
        let Ok(received) = usize::try_from(received) else {
            return Err(io::Error::last_os_error());
        };
        let received = received.min(count);
        for (i, meta) in metas.iter_mut().take(received).enumerate() {
            let name = mem::replace(&mut names[i], SockAddrStorage::zeroed());
            // `msg_len` is a byte count no larger than the buffer, a `usize`.
            let len = (msgs[i].msg_len as usize).min(bufs[i].len());
            *meta = received_meta(&msgs[i].msg_hdr, len, name, &controls[i], gro);
        }
        Ok(received)
    }

    /// Turns a receive the kernel completed into its metadata, or `None` for
    /// a datagram to drop.
    fn received_meta(
        hdr: &libc::msghdr,
        len: usize,
        name: SockAddrStorage,
        control: &Control,
        gro: bool,
    ) -> Option<RecvMeta> {
        if hdr.msg_flags & (libc::MSG_TRUNC | libc::MSG_CTRUNC) != 0 {
            // A truncated datagram is corrupt, and without the GRO control
            // message the batch can't be split.
            metrics::counter!("zakura.quic.socket.recv_truncated").increment(1);
            return None;
        }
        // SAFETY: the kernel initialized `msg_namelen` bytes of `name`, which
        // can't exceed the storage size passed in.
        let remote = unsafe { SockAddr::new(name, hdr.msg_namelen) }.as_socket()?;
        // glibc declares `msg_controllen` as `usize` and musl as `u32`; both fit.
        #[allow(clippy::unnecessary_cast)]
        let controllen = (hdr.msg_controllen as usize).min(CONTROL_BYTES);
        let (stride, dst_ip) = parse_control(&control.0[..controllen]);
        Some(RecvMeta {
            remote,
            len,
            stride: stride.filter(|_| gro).unwrap_or(len).clamp(1, len.max(1)),
            dst_ip,
        })
    }

    /// Reads the GRO segment size and the packet-info destination address.
    fn parse_control(control: &[u8]) -> (Option<usize>, Option<IpAddr>) {
        let mut stride = None;
        let mut dst_ip = None;
        let mut at = 0;
        while let Some(header) = read_pod::<libc::cmsghdr>(control, at) {
            // glibc declares `cmsg_len` as `usize` and musl as `u32`; both fit.
            #[allow(clippy::unnecessary_cast)]
            let len = header.cmsg_len as usize;
            let Some(end) = at
                .checked_add(len)
                .filter(|end| len >= HEADER && *end <= control.len())
            else {
                break;
            };
            let data = &control[at + HEADER..end];
            match (header.cmsg_level, header.cmsg_type) {
                (libc::SOL_UDP, libc::UDP_GRO) => {
                    stride = read_pod::<libc::c_int>(data, 0)
                        .and_then(|size| usize::try_from(size).ok())
                        .filter(|size| *size > 0);
                }
                (libc::IPPROTO_IP, libc::IP_PKTINFO) => {
                    dst_ip = read_pod::<libc::in_pktinfo>(data, 0)
                        .map(|info| IpAddr::V4(Ipv4Addr::from(u32::from_be(info.ipi_addr.s_addr))));
                }
                (libc::IPPROTO_IPV6, libc::IPV6_PKTINFO) => {
                    dst_ip = read_pod::<libc::in6_pktinfo>(data, 0)
                        .map(|info| IpAddr::V6(Ipv6Addr::from(info.ipi6_addr.s6_addr)));
                }
                _ => {}
            }
            at += align(len);
        }
        (stride, dst_ip)
    }

    /// Appends one control message; returns the new length, or `None` if the
    /// buffer is full.
    fn push_control<T: Pod>(
        control: &mut [u8],
        at: usize,
        level: libc::c_int,
        kind: libc::c_int,
        value: T,
    ) -> Option<usize> {
        let mut header: libc::cmsghdr = zeroed();
        header.cmsg_len = (HEADER + mem::size_of::<T>()) as _;
        header.cmsg_level = level;
        header.cmsg_type = kind;
        let next = at + align(HEADER + mem::size_of::<T>());
        (next <= control.len()
            && write_pod(control, at, header)
            && write_pod(control, at + HEADER, value))
        .then_some(next)
    }

    pub(super) fn send(
        socket: &tokio::net::UdpSocket,
        transmit: &Transmit,
        src_ip: Option<IpAddr>,
        contents: &[u8],
    ) -> io::Result<()> {
        let destination = SockAddr::from(transmit.destination);
        let mut iov = libc::iovec {
            iov_base: contents.as_ptr().cast_mut().cast(),
            iov_len: contents.len(),
        };
        let mut control = Control([0; CONTROL_BYTES]);
        let mut used = 0;
        if let Some(segment) = transmit
            .segment_size
            .filter(|segment| *segment < contents.len())
        {
            // quinn-proto caps segments at the MTU, so the size fits in u16.
            let segment = u16::try_from(segment).unwrap_or(u16::MAX);
            used = push_control(
                &mut control.0,
                used,
                libc::SOL_UDP,
                libc::UDP_SEGMENT,
                segment,
            )
            .expect("the control buffer has room for every message");
        }
        match src_ip {
            Some(IpAddr::V4(ip)) => {
                let mut info: libc::in_pktinfo = zeroed();
                info.ipi_spec_dst.s_addr = u32::from(ip).to_be();
                used = push_control(
                    &mut control.0,
                    used,
                    libc::IPPROTO_IP,
                    libc::IP_PKTINFO,
                    info,
                )
                .expect("the control buffer has room for every message");
            }
            Some(IpAddr::V6(ip)) => {
                let mut info: libc::in6_pktinfo = zeroed();
                info.ipi6_addr.s6_addr = ip.octets();
                used = push_control(
                    &mut control.0,
                    used,
                    libc::IPPROTO_IPV6,
                    libc::IPV6_PKTINFO,
                    info,
                )
                .expect("the control buffer has room for every message");
            }
            None => {}
        }
        let mut hdr: libc::msghdr = zeroed();
        hdr.msg_name = destination.as_ptr().cast_mut().cast();
        hdr.msg_namelen = destination.len();
        hdr.msg_iov = &mut iov;
        hdr.msg_iovlen = 1;
        if used > 0 {
            hdr.msg_control = control.0.as_mut_ptr().cast();
            hdr.msg_controllen = used as _;
        }
        // SAFETY: every pointer in `hdr` refers to a live buffer of the length
        // `hdr` gives; `sendmsg` only reads them.
        let sent = unsafe { libc::sendmsg(socket.as_raw_fd(), &hdr, 0) };
        if sent < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn message<T: Pod>(level: libc::c_int, kind: libc::c_int, value: T) -> Vec<u8> {
            let mut control = vec![0u8; CONTROL_BYTES];
            let len = push_control(&mut control, 0, level, kind, value).unwrap();
            control.truncate(len);
            control
        }

        #[test]
        fn control_messages_round_trip() {
            let mut control = message(libc::SOL_UDP, libc::UDP_GRO, 1200 as libc::c_int);
            let mut info: libc::in_pktinfo = zeroed();
            info.ipi_addr.s_addr = u32::from(Ipv4Addr::new(192, 0, 2, 7)).to_be();
            control.extend(message(libc::IPPROTO_IP, libc::IP_PKTINFO, info));
            assert_eq!(
                parse_control(&control),
                (Some(1200), Some(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 7))))
            );
        }

        #[test]
        fn malformed_control_messages_are_ignored() {
            let valid = message(libc::SOL_UDP, libc::UDP_GRO, 1200 as libc::c_int);
            // Every truncation shorter than `cmsg_len` parses to nothing.
            for len in 0..HEADER + mem::size_of::<libc::c_int>() {
                assert_eq!(parse_control(&valid[..len]), (None, None), "length {len}");
            }
            // A header that claims more bytes than the buffer holds.
            let mut lying = valid.clone();
            let mut header: libc::cmsghdr = read_pod(&lying, 0).unwrap();
            header.cmsg_len = 4096;
            write_pod(&mut lying, 0, header);
            assert_eq!(parse_control(&lying), (None, None));
            // A header shorter than itself must not loop forever.
            let mut short = valid.clone();
            header.cmsg_len = 0;
            write_pod(&mut short, 0, header);
            assert_eq!(parse_control(&short), (None, None));
            // A zero or negative GRO size is ignored.
            assert_eq!(
                parse_control(&message(libc::SOL_UDP, libc::UDP_GRO, -5 as libc::c_int)),
                (None, None)
            );
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::net::SocketAddr;

    use super::*;

    const DATAGRAM: usize = 1200;

    /// A batch of three full datagrams and a short one.
    fn batch() -> (Transmit, Vec<u8>) {
        let contents = vec![7; 3 * DATAGRAM + 500];
        let transmit = Transmit {
            destination: SocketAddr::from(([192, 0, 2, 1], 8233)),
            ecn: None,
            size: contents.len(),
            segment_size: Some(DATAGRAM),
            src_ip: Some([198, 51, 100, 7].into()),
        };
        (transmit, contents)
    }

    fn eio() -> io::Error {
        io::Error::from_raw_os_error(libc::EIO)
    }

    /// SOCK-13: an `EIO` on a segmented send retries each datagram
    /// unsegmented with the batch's addresses, and the socket stops
    /// segmenting only after three such failures in a row.
    #[test]
    fn a_segmented_eio_retries_each_datagram_and_disables_gso_after_three() {
        let gso = Gso::new(true);
        let (transmit, contents) = batch();
        for round in 1..=GSO_EIO_LIMIT {
            let mut sends = Vec::new();
            let result = gso.send(&transmit, &contents, |sent, data| {
                assert_eq!(sent.size, data.len());
                assert_eq!(sent.destination, transmit.destination);
                assert_eq!(sent.src_ip, transmit.src_ip);
                sends.push((sent.segment_size, data.len()));
                match sent.segment_size {
                    Some(_) => Err(eio()),
                    None => Ok(()),
                }
            });
            assert!(result.is_ok(), "round {round}: {result:?}");
            assert_eq!(
                sends,
                [
                    (Some(DATAGRAM), contents.len()),
                    (None, DATAGRAM),
                    (None, DATAGRAM),
                    (None, DATAGRAM),
                    (None, 500),
                ],
                "round {round}"
            );
            assert_eq!(gso.enabled(), round < GSO_EIO_LIMIT, "round {round}");
        }
    }

    /// SOCK-13: a segmented send that succeeds resets the `EIO` count, so
    /// scattered failures never turn segmenting off.
    #[test]
    fn a_successful_segmented_send_resets_the_eio_count() {
        let gso = Gso::new(true);
        let (transmit, contents) = batch();
        for _ in 0..4 * GSO_EIO_LIMIT {
            for fail in [true; GSO_EIO_LIMIT as usize - 1]
                .into_iter()
                .chain([false])
            {
                let result = gso.send(&transmit, &contents, |sent, _| {
                    if fail && sent.segment_size.is_some() {
                        Err(eio())
                    } else {
                        Ok(())
                    }
                });
                assert!(result.is_ok());
            }
        }
        assert!(gso.enabled());
    }

    /// SOCK-13: once segmenting stopped, a batch that still carries a
    /// segment size, such as the rest of a transmit the socket blocked
    /// part-way, goes out one datagram at a time with no segmented try.
    #[test]
    fn a_batch_after_segmenting_stopped_skips_the_segmented_send() {
        let gso = Gso::new(false);
        let (transmit, contents) = batch();
        let mut sends = Vec::new();
        let result = gso.send(&transmit, &contents, |sent, data| {
            sends.push((sent.segment_size, data.len()));
            Ok(())
        });
        assert!(result.is_ok());
        assert_eq!(
            sends,
            [
                (None, DATAGRAM),
                (None, DATAGRAM),
                (None, DATAGRAM),
                (None, 500),
            ]
        );
    }

    /// SOCK-6: a retry the socket refuses returns
    /// `WouldBlock`, so the connection keeps the transmit. Once some
    /// datagrams left, the error says how many bytes did, so the connection
    /// keeps the rest instead of dropping it.
    #[test]
    fn a_blocked_retry_reports_what_left() {
        let gso = Gso::new(true);
        let (transmit, contents) = batch();
        let segment = transmit.segment_size.unwrap();
        for accepted in [0, 2] {
            let mut sent = 0;
            let result = gso.send(&transmit, &contents, |transmit, _| {
                if transmit.segment_size.is_some() {
                    return Err(eio());
                }
                if sent == accepted {
                    return Err(io::ErrorKind::WouldBlock.into());
                }
                sent += 1;
                Ok(())
            });
            let error = result.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
            assert_eq!(PartialSend::sent_bytes(&error), accepted * segment);
            assert_eq!(sent, accepted);
        }
    }

    /// An unsegmented send's `EIO` isn't a segmenting failure: it reaches
    /// the caller and leaves GSO on.
    #[test]
    fn an_unsegmented_eio_reaches_the_caller() {
        let gso = Gso::new(true);
        let (mut transmit, contents) = batch();
        transmit.segment_size = None;
        for _ in 0..GSO_EIO_LIMIT {
            let result = gso.send(&transmit, &contents, |_, _| Err(eio()));
            assert!(result.is_err_and(|error| is_eio(&error)));
        }
        assert!(gso.enabled());
    }
}

#[cfg(test)]
mod batch_tests {
    use std::{collections::VecDeque, net::SocketAddr};

    use super::*;

    /// A socket that replays scripted receive results.
    #[derive(Debug, Default)]
    struct Scripted {
        results: Mutex<VecDeque<io::Result<Option<RecvMeta>>>>,
    }

    impl UdpIo for Scripted {
        async fn readable(&self) -> io::Result<()> {
            Ok(())
        }

        async fn writable(&self) -> io::Result<()> {
            Ok(())
        }

        fn try_recv(&self, _buf: &mut [u8]) -> io::Result<Option<RecvMeta>> {
            self.results
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop_front()
                .unwrap_or_else(|| Err(io::ErrorKind::WouldBlock.into()))
        }

        fn try_send(&self, _transmit: &Transmit, _contents: &[u8]) -> io::Result<()> {
            Ok(())
        }

        fn gso(&self) -> bool {
            false
        }

        fn mtud_allowed(&self) -> bool {
            false
        }
    }

    fn meta(port: u16) -> RecvMeta {
        RecvMeta {
            remote: SocketAddr::from(([192, 0, 2, 1], port)),
            len: 1,
            stride: 1,
            dst_ip: None,
        }
    }

    /// The default batch fills one slot per `try_recv`, keeps a malformed
    /// datagram's `None`, fails only on the first receive and stops at the
    /// first later error.
    #[test]
    fn the_default_batch_calls_try_recv_once_per_buffer() {
        let socket = Scripted::default();
        socket.results.lock().unwrap().extend([
            Ok(Some(meta(1))),
            Ok(None),
            Ok(Some(meta(3))),
            Err(io::ErrorKind::WouldBlock.into()),
            Err(io::ErrorKind::ConnectionReset.into()),
        ]);
        let mut bufs = vec![vec![0; 8]; 4];
        let mut metas = vec![None; 4];
        assert_eq!(socket.try_recv_batch(&mut bufs, &mut metas).unwrap(), 3);
        assert_eq!(metas[..3], [Some(meta(1)), None, Some(meta(3))]);
        let error = socket.try_recv_batch(&mut bufs, &mut metas).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
        let error = socket.try_recv_batch(&mut bufs, &mut metas).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    }

    /// SOCK-13: on Linux one `recvmmsg` call returns every queued datagram,
    /// each in its own buffer with its own sender.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn one_receive_call_returns_many_datagrams() {
        const COUNT: usize = 20;
        let receiver = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        receiver.set_nonblocking(true).unwrap();
        let addr = receiver.local_addr().unwrap();
        // Without GRO, so each datagram arrives as its own message.
        let io = TokioUdpIo::new(receiver, false).unwrap();
        let senders: Vec<_> = (0..2)
            .map(|_| std::net::UdpSocket::bind("127.0.0.1:0").unwrap())
            .collect();
        for i in 0..COUNT {
            // Payloads of different sizes, so a mixed-up buffer shows. `i`
            // stays below COUNT, so it fits in a byte.
            senders[i % 2]
                .send_to(&vec![i as u8; 100 + i], addr)
                .unwrap();
        }
        let mut bufs = vec![vec![0; RECV_BUFFER_BYTES]; TokioUdpIo::RECV_BATCH];
        let mut metas = vec![None; TokioUdpIo::RECV_BATCH];
        io.readable().await.unwrap();
        let filled = io.try_recv_batch(&mut bufs, &mut metas).unwrap();
        // Loopback queues each datagram before `send_to` returns.
        assert_eq!(filled, COUNT);
        for (i, (buf, meta)) in bufs.iter().zip(&metas).take(filled).enumerate() {
            let meta = meta.expect("a well-formed datagram");
            assert_eq!(meta.remote, senders[i % 2].local_addr().unwrap());
            assert_eq!((meta.len, meta.stride), (100 + i, 100 + i));
            assert!(buf[..meta.len].iter().all(|byte| usize::from(*byte) == i));
        }
        let error = io.try_recv_batch(&mut bufs, &mut metas).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    }

    /// A socket whose close takes a while and is recorded.
    #[derive(Debug)]
    struct SlowClose {
        closed: Arc<AtomicBool>,
    }

    impl Drop for SlowClose {
        fn drop(&mut self) {
            std::thread::sleep(Duration::from_millis(2));
            self.closed.store(true, Ordering::SeqCst);
        }
    }

    impl UdpIo for SlowClose {
        async fn readable(&self) -> io::Result<()> {
            Ok(())
        }

        async fn writable(&self) -> io::Result<()> {
            Ok(())
        }

        fn try_recv(&self, _buf: &mut [u8]) -> io::Result<Option<RecvMeta>> {
            Err(io::ErrorKind::WouldBlock.into())
        }

        fn try_send(&self, _transmit: &Transmit, _contents: &[u8]) -> io::Result<()> {
            Ok(())
        }

        fn gso(&self) -> bool {
            false
        }

        fn mtud_allowed(&self) -> bool {
            false
        }
    }

    /// SOCK-9: a rebind starts only after the old socket closed, whichever
    /// holder drops the last handle. A connection task drops its handle on
    /// another thread as the rebind starts, so the rounds cover both orders.
    /// No round can force the last drop into the instant between the
    /// endpoint's drop and its wait, so `replace` must not read the strong
    /// count at all.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rebind_waits_until_the_old_socket_closes() {
        for _ in 0..200 {
            let closed = Arc::new(AtomicBool::new(false));
            let cell = SocketCell::new(SlowClose {
                closed: Arc::clone(&closed),
            });
            let held = cell.get().expect("a new cell holds its socket");
            let start = Arc::new(std::sync::Barrier::new(2));
            let dropper = {
                let start = Arc::clone(&start);
                std::thread::spawn(move || {
                    start.wait();
                    drop(held);
                })
            };
            start.wait();
            cell.replace(|| {
                assert!(
                    closed.load(Ordering::SeqCst),
                    "the rebind started before the old socket closed"
                );
                Ok(SlowClose {
                    closed: Arc::default(),
                })
            })
            .await
            .unwrap();
            dropper.join().unwrap();
        }
    }
}

#[cfg(test)]
pub(crate) mod test_hooks {
    use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
    /// The local port whose sends fail with `WouldBlock` (0: none).
    pub(crate) static SEND_WOULD_BLOCK_PORT: AtomicU16 = AtomicU16::new(0);
    /// How many of that port's sends fail before the socket is tried.
    pub(crate) static SEND_WOULD_BLOCK: AtomicUsize = AtomicUsize::new(0);
    /// The local port whose next receive fails fatally (0: none).
    pub(crate) static RECV_FAIL_PORT: AtomicU16 = AtomicU16::new(0);

    /// Takes one from `counter` unless it is 0, and reports whether it did.
    pub(crate) fn take_one(counter: &AtomicUsize) -> bool {
        let mut n = counter.load(Ordering::Relaxed);
        while n > 0 {
            match counter.compare_exchange_weak(n, n - 1, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => return true,
                Err(current) => n = current,
            }
        }
        false
    }
}
