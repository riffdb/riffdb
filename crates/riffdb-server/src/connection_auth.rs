//! Bounded pre-authentication connection admission and deadline tracking.
//!
//! Server-initiated transport activity (such as HTTP/2 keepalive PING frames and
//! client PING ACKs) must never extend an unauthenticated connection indefinitely.
//! A connection's pre-authentication deadline is never reset by raw transport I/O
//! and is disarmed only when cryptographic application authentication succeeds.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::OwnedSemaphorePermit;

/// Maximum time an admitted connection may stay open before authenticating.
pub(crate) const PRE_AUTH_TIMEOUT: Duration = Duration::from_secs(15);

/// Maximum simultaneous unauthenticated connections admitted per listener.
pub(crate) const MAX_PRE_AUTH_CONNECTIONS: usize = 64;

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
