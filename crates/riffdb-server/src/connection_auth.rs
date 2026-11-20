//! Bounded pre-authentication connection admission and deadline tracking.
//!
//! Server-initiated transport activity (such as HTTP/2 keepalive PING frames and
//! client PING ACKs) must never extend an unauthenticated connection indefinitely.
//! A connection's pre-authentication deadline is never reset by raw transport I/O
//! and is disarmed only when cryptographic application authentication succeeds.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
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

/// Computes the effective pre-authentication deadline for one listener.
pub(crate) fn pre_auth_timeout(idle_timeout: Duration) -> Duration {
    idle_timeout.min(PRE_AUTH_TIMEOUT)
}

/// Per-connection authentication latch and pre-authentication slot owner.
#[derive(Debug)]
pub(crate) struct ConnectionAuthState {
    authenticated: AtomicBool,
    pre_auth_permit: Mutex<Option<OwnedSemaphorePermit>>,
}

impl ConnectionAuthState {
    /// Creates an unauthenticated connection state holding its pre-auth permit.
    pub(crate) fn unauthenticated(pre_auth_permit: OwnedSemaphorePermit) -> Arc<Self> {
        Arc::new(Self {
            authenticated: AtomicBool::new(false),
            pre_auth_permit: Mutex::new(Some(pre_auth_permit)),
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
    pre_auth_permits: Arc<Semaphore>,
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
            pre_auth_permits: Arc::new(Semaphore::new(pre_auth_slot_limit(maximum_connections))),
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
                    let Ok(pre_auth_permit) =
                        Arc::clone(&self.pre_auth_permits).try_acquire_owned()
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
