//! Bounded pre-authentication connection admission and deadline tracking.
//!
//! Server-initiated transport activity (such as HTTP/2 keepalive PING frames and
//! client PING ACKs) must never extend an unauthenticated connection indefinitely.
//! A connection's pre-authentication deadline is never reset by raw transport I/O
//! and is disarmed only when cryptographic application authentication succeeds.

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Maximum time an admitted connection may stay open before authenticating.
pub(crate) const PRE_AUTH_TIMEOUT: Duration = Duration::from_secs(15);

/// Maximum simultaneous unauthenticated connections admitted per listener.
pub(crate) const MAX_PRE_AUTH_CONNECTIONS: usize = 256;

/// Maximum simultaneous unauthenticated connections admitted from one peer IP.
pub(crate) const MAX_PRE_AUTH_CONNECTIONS_PER_PEER: usize = 16;

/// Computes the bounded pre-authentication connection pool size for a listener.
///
/// Always admits at least one pre-auth connection, caps pre-auth occupancy at
/// half of total capacity (when total >= 2) and at `MAX_PRE_AUTH_CONNECTIONS`,
/// so unauthenticated peers cannot exhaust slots reserved for authenticated
/// connections.
pub(crate) fn pre_auth_slot_limit(maximum_connections: usize) -> usize {
    (maximum_connections / 2)
        .clamp(1, MAX_PRE_AUTH_CONNECTIONS)
        .min(maximum_connections.max(1))
}

/// Computes the bounded per-peer-IP pre-authentication connection cap for a
/// listener so a single unauthenticated peer cannot monopolize the pre-auth pool.
pub(crate) fn pre_auth_per_peer_slot_limit(maximum_connections: usize) -> usize {
    let global = pre_auth_slot_limit(maximum_connections);
    (global / 4)
        .clamp(1, MAX_PRE_AUTH_CONNECTIONS_PER_PEER)
        .min(global)
}

/// Computes the effective pre-authentication deadline for one listener.
pub(crate) fn pre_auth_timeout(idle_timeout: Duration) -> Duration {
    idle_timeout.min(PRE_AUTH_TIMEOUT)
}

/// Optional peer IP extracted from an accepted transport stream for per-peer
/// pre-authentication fairness.
pub(crate) trait PreAuthPeerKey {
    fn pre_auth_peer_ip(&self) -> Option<IpAddr>;
}

impl PreAuthPeerKey for tokio::net::TcpStream {
    fn pre_auth_peer_ip(&self) -> Option<IpAddr> {
        self.peer_addr().ok().map(|addr| addr.ip())
    }
}

#[cfg(unix)]
impl PreAuthPeerKey for tokio::net::UnixStream {
    fn pre_auth_peer_ip(&self) -> Option<IpAddr> {
        None
    }
}

impl PreAuthPeerKey for tokio::io::DuplexStream {
    fn pre_auth_peer_ip(&self) -> Option<IpAddr> {
        None
    }
}

type PeerPreAuthCounts = Arc<Mutex<BTreeMap<IpAddr, usize>>>;

/// Bounded global + per-peer-IP pre-authentication admission pool.
///
/// The active IP table holds at most `global_limit <= MAX_PRE_AUTH_CONNECTIONS`
/// live entries, so memory is strictly bounded even under spoofed-IP traffic.
#[derive(Clone, Debug)]
pub(crate) struct PreAuthAdmissionPool {
    global: Arc<Semaphore>,
    per_peer_limit: usize,
    per_peer_counts: PeerPreAuthCounts,
}

impl PreAuthAdmissionPool {
    pub(crate) fn new(maximum_connections: usize) -> Self {
        Self::with_per_peer_override(maximum_connections, None)
    }

    pub(crate) fn with_per_peer_override(
        maximum_connections: usize,
        per_peer_override: Option<std::num::NonZeroU32>,
    ) -> Self {
        let global_limit = pre_auth_slot_limit(maximum_connections);
        let per_peer_limit = per_peer_override.map_or_else(
            || pre_auth_per_peer_slot_limit(maximum_connections),
            |configured| (configured.get() as usize).clamp(1, global_limit),
        );
        Self {
            global: Arc::new(Semaphore::new(global_limit)),
            per_peer_limit,
            per_peer_counts: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_limits(global_limit: usize, per_peer_limit: usize) -> Self {
        Self {
            global: Arc::new(Semaphore::new(global_limit)),
            per_peer_limit,
            per_peer_counts: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub(crate) fn try_acquire(&self, peer_ip: Option<IpAddr>) -> Option<PreAuthPermit> {
        let global_permit = Arc::clone(&self.global).try_acquire_owned().ok()?;
        // Loopback traffic originates from local host processes (and shares one
        // IP across all local clients/pools); bound it by the global pre-auth
        // pool rather than the remote per-peer cap.
        if let Some(ip) = peer_ip.filter(|ip| !ip.is_loopback()) {
            let mut counts = self.per_peer_counts.lock().ok()?;
            let entry = counts.entry(ip).or_insert(0);
            if *entry >= self.per_peer_limit {
                if *entry == 0 {
                    counts.remove(&ip);
                }
                return None;
            }
            *entry += 1;
            return Some(PreAuthPermit {
                _global: global_permit,
                peer_release: Some((ip, Arc::clone(&self.per_peer_counts))),
            });
        }
        Some(PreAuthPermit {
            _global: global_permit,
            peer_release: None,
        })
    }
}

/// RAII pre-authentication slot permit releasing both the global and per-peer
/// reservations when dropped (on authentication or connection close).
#[derive(Debug)]
pub(crate) struct PreAuthPermit {
    _global: OwnedSemaphorePermit,
    peer_release: Option<(IpAddr, PeerPreAuthCounts)>,
}

impl Drop for PreAuthPermit {
    fn drop(&mut self) {
        if let Some((ip, counts)) = self.peer_release.take()
            && let Ok(mut guard) = counts.lock()
            && let Some(count) = guard.get_mut(&ip)
        {
            if *count <= 1 {
                guard.remove(&ip);
            } else {
                *count -= 1;
            }
        }
    }
}

/// Per-connection authentication latch and pre-authentication slot owner.
#[derive(Debug)]
pub(crate) struct ConnectionAuthState {
    authenticated: AtomicBool,
    pre_auth_permit: Mutex<Option<PreAuthPermit>>,
    /// When the connection's stream stops admitting I/O unless it has
    /// authenticated by then; set once the stream is wrapped.
    pre_auth_deadline: Mutex<Option<tokio::time::Instant>>,
}

/// How long before a connection's pre-authentication deadline a request
/// waiting to authenticate stops waiting, so its retryable answer is written
/// before the stream refuses I/O (`ADR-0380` Amendment 3 item 8).
pub(crate) const PRE_AUTH_ANSWER_MARGIN: Duration = Duration::from_millis(250);

impl ConnectionAuthState {
    /// Creates an unauthenticated connection state holding its pre-auth permit.
    pub(crate) fn unauthenticated(pre_auth_permit: PreAuthPermit) -> Arc<Self> {
        Arc::new(Self {
            authenticated: AtomicBool::new(false),
            pre_auth_permit: Mutex::new(Some(pre_auth_permit)),
            pre_auth_deadline: Mutex::new(None),
        })
    }

    /// Creates an unauthenticated connection state with its stream's
    /// pre-authentication deadline recorded (`ADR-0380` Amendment 4 item 2).
    pub(crate) fn unauthenticated_until(
        pre_auth_permit: PreAuthPermit,
        deadline: tokio::time::Instant,
    ) -> Arc<Self> {
        let auth = Self::unauthenticated(pre_auth_permit);
        auth.record_pre_auth_deadline(deadline);
        auth
    }

    /// Records when the connection's stream stops admitting I/O unless it
    /// has authenticated.
    pub(crate) fn record_pre_auth_deadline(&self, deadline: tokio::time::Instant) {
        if let Ok(mut recorded) = self.pre_auth_deadline.lock() {
            *recorded = Some(deadline);
        }
    }

    /// The latest instant a request on this still unauthenticated connection
    /// may wait before authenticating and still be answered: the stream's
    /// pre-authentication deadline less [`PRE_AUTH_ANSWER_MARGIN`]. `None`
    /// once the connection has authenticated, or before its stream is
    /// wrapped.
    pub(crate) fn pre_auth_answer_deadline(&self) -> Option<tokio::time::Instant> {
        if self.is_authenticated() {
            return None;
        }
        self.pre_auth_deadline
            .lock()
            .ok()
            .and_then(|deadline| *deadline)
            .map(|deadline| {
                deadline
                    .checked_sub(PRE_AUTH_ANSWER_MARGIN)
                    .unwrap_or(deadline)
            })
    }

    /// Marks the connection authenticated and releases its pre-auth slot.
    pub(crate) fn mark_authenticated(&self) {
        self.authenticated.store(true, Ordering::Release);
        if let Ok(mut guard) = self.pre_auth_permit.lock() {
            guard.take();
        }
    }

    /// Returns whether cryptographic authentication has succeeded on this connection.
    pub(crate) fn is_authenticated(&self) -> bool {
        self.authenticated.load(Ordering::Acquire)
    }
}

/// Extension carried from a gRPC listener connection into request middleware,
/// preserving Tonic's native `TcpConnectInfo` / `UdsConnectInfo` (required for
/// `request.remote_addr()`) alongside the connection's pre-authentication state.
#[derive(Clone, Debug)]
pub(crate) struct GrpcConnectInfoWithAuth {
    pub(crate) tcp: Option<tonic::transport::server::TcpConnectInfo>,
    #[cfg(unix)]
    pub(crate) uds: Option<tonic::transport::server::UdsConnectInfo>,
    pub(crate) auth: Arc<ConnectionAuthState>,
    /// The leaf of the client certificate chain the TLS handshake verified
    /// against the listener's client CA, when the client presented one.
    pub(crate) peer_certificate: Option<riffdb_api_grpc::VerifiedPeerCertificate>,
}

tokio::task_local! {
    static ACTIVE_CONNECTION_AUTH: Arc<ConnectionAuthState>;
}

/// Scopes `auth` as the active connection authentication handle while `future` runs.
pub(crate) async fn scope_connection_auth<F: Future>(
    auth: Option<Arc<ConnectionAuthState>>,
    future: F,
) -> F::Output {
    match auth {
        Some(auth) => ACTIVE_CONNECTION_AUTH.scope(auth, future).await,
        None => future.await,
    }
}

/// Marks the currently scoped request's connection as authenticated, if any.
pub(crate) fn mark_active_connection_authenticated() {
    let _ = ACTIVE_CONNECTION_AUTH.try_with(|auth| auth.mark_authenticated());
}

/// A bounded stream wrapper enforcing both idle and pre-authentication
/// deadlines while holding a listener connection permit (F-82).
pub(crate) struct PermittedStream<IO> {
    inner: IO,
    _permit: OwnedSemaphorePermit,
    auth: Arc<ConnectionAuthState>,
    idle_timeout: Duration,
    read_idle: Pin<Box<tokio::time::Sleep>>,
    write_idle: Pin<Box<tokio::time::Sleep>>,
    pre_auth_read: Pin<Box<tokio::time::Sleep>>,
    pre_auth_write: Pin<Box<tokio::time::Sleep>>,
}

impl<IO> PermittedStream<IO> {
    pub(crate) fn new(
        inner: IO,
        permit: OwnedSemaphorePermit,
        auth: Arc<ConnectionAuthState>,
        idle_timeout: Duration,
        pre_auth_timeout: Duration,
    ) -> Self {
        let idle_deadline = tokio::time::Instant::now() + idle_timeout;
        let pre_auth_deadline = tokio::time::Instant::now() + pre_auth_timeout;
        auth.record_pre_auth_deadline(pre_auth_deadline);
        Self {
            inner,
            _permit: permit,
            auth,
            idle_timeout,
            read_idle: Box::pin(tokio::time::sleep_until(idle_deadline)),
            write_idle: Box::pin(tokio::time::sleep_until(idle_deadline)),
            pre_auth_read: Box::pin(tokio::time::sleep_until(pre_auth_deadline)),
            pre_auth_write: Box::pin(tokio::time::sleep_until(pre_auth_deadline)),
        }
    }

    pub(crate) fn auth_state(&self) -> Arc<ConnectionAuthState> {
        Arc::clone(&self.auth)
    }
}

impl<IO: AsyncRead + Unpin> AsyncRead for PermittedStream<IO> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.auth.is_authenticated() && self.pre_auth_read.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "pre-authentication deadline elapsed",
            )));
        }
        if self.read_idle.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "connection idle limit elapsed",
            )));
        }
        let before = buf.filled().len();
        let result = Pin::new(&mut self.inner).poll_read(cx, buf);
        if matches!(result, Poll::Ready(Ok(()))) && buf.filled().len() > before {
            let deadline = tokio::time::Instant::now() + self.idle_timeout;
            self.read_idle.as_mut().reset(deadline);
            self.write_idle.as_mut().reset(deadline);
        }
        result
    }
}

impl<IO: AsyncWrite + Unpin> AsyncWrite for PermittedStream<IO> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if !self.auth.is_authenticated() && self.pre_auth_write.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "pre-authentication deadline elapsed",
            )));
        }
        if self.write_idle.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "connection idle limit elapsed",
            )));
        }
        let result = Pin::new(&mut self.inner).poll_write(cx, buf);
        if matches!(result, Poll::Ready(Ok(written)) if written > 0) {
            let deadline = tokio::time::Instant::now() + self.idle_timeout;
            self.read_idle.as_mut().reset(deadline);
            self.write_idle.as_mut().reset(deadline);
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        if !self.auth.is_authenticated() && self.pre_auth_write.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "pre-authentication deadline elapsed",
            )));
        }
        if self.write_idle.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "connection idle limit elapsed",
            )));
        }
        let result = Pin::new(&mut self.inner).poll_write_vectored(cx, buffers);
        if matches!(result, Poll::Ready(Ok(written)) if written > 0) {
            let deadline = tokio::time::Instant::now() + self.idle_timeout;
            self.read_idle.as_mut().reset(deadline);
            self.write_idle.as_mut().reset(deadline);
        }
        result
    }
}

/// Cleartext loopback listener enforcing connection permits, pre-auth slot
/// bounds, and idle/pre-authentication timeouts (F-82).
pub(crate) struct BoundedCleartextListener {
    tcp: tokio::net::TcpListener,
    idle_timeout: Duration,
    pre_auth_timeout: Duration,
    permits: Arc<Semaphore>,
    pre_auth_pool: PreAuthAdmissionPool,
    local_addr: SocketAddr,
}

impl BoundedCleartextListener {
    pub(crate) fn new(
        tcp: tokio::net::TcpListener,
        idle_timeout: Duration,
        maximum_connections: usize,
        local_addr: SocketAddr,
    ) -> Self {
        Self {
            tcp,
            idle_timeout,
            pre_auth_timeout: pre_auth_timeout(idle_timeout),
            permits: Arc::new(Semaphore::new(maximum_connections)),
            pre_auth_pool: PreAuthAdmissionPool::new(maximum_connections),
            local_addr,
        }
    }
}

impl axum::serve::Listener for BoundedCleartextListener {
    type Io = PermittedStream<tokio::net::TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.tcp.accept().await {
                Ok((tcp_stream, peer_addr)) => {
                    let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() else {
                        drop(tcp_stream);
                        continue;
                    };
                    let Some(pre_auth_permit) =
                        self.pre_auth_pool.try_acquire(Some(peer_addr.ip()))
                    else {
                        drop(tcp_stream);
                        continue;
                    };
                    let _ = tcp_stream.set_nodelay(true);
                    let auth = ConnectionAuthState::unauthenticated(pre_auth_permit);
                    let stream = PermittedStream::new(
                        tcp_stream,
                        permit,
                        auth,
                        self.idle_timeout,
                        self.pre_auth_timeout,
                    );
                    return (stream, peer_addr);
                }
                Err(_) => {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self.local_addr)
    }
}
