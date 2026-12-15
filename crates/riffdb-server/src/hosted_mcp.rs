#![expect(
    clippy::expect_used,
    reason = "the fixed loopback MCP authority and URI satisfy the parser's validated grammar"
)]

//! Owned loopback HTTP transport for the native MCP service.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::{Future, IntoFuture};
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::task::Poll;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{ConnectInfo, State};
use axum::http::header::{AUTHORIZATION, CACHE_CONTROL, WWW_AUTHENTICATE};
use axum::http::{Request, Response, StatusCode};
use axum::routing::any;
use futures_util::stream::FuturesUnordered;
use riffdb_api_grpc::DATABASE_METADATA_KEY;
use riffdb_api_mcp::{
    HostedMcpHttpConfiguration, HostedMcpHttpConfigurationError, HostedMcpHttpRegistration,
    HostedMcpSessionMaintenanceError, HostedServiceMcpBackend, McpAdmissionSessionKey,
    McpInflightLimiter, McpMonotonicClock, McpRateLimitConfig, McpRateLimiter, McpTransportKind,
    RequestIdSource, RiffDbMcpServer, SystemMcpMonotonicClock, SystemMcpRateClock,
    register_hosted_service_mcp_http,
};
use riffdb_types::{DatabaseAlias, MAX_DATABASES_PER_PROCESS};
use tokio::sync::oneshot;
use tokio::task::{JoinError, JoinHandle};
use tokio::time::{Instant, MissedTickBehavior};
use tokio_stream::Stream as _;
use tower_service::Service;

use crate::cutover_hold_gate::CutoverHoldRoute;
use crate::lifecycle_service::SwappableApplicationService;
use crate::process_graph::HostedMcpDependencies;

const SESSION_MAINTENANCE_INTERVAL: Duration = Duration::from_secs(5);
const HOSTED_MCP_DRAIN_LIMIT: Duration = Duration::from_secs(35);
/// A hosted MCP request's own deadline, the MCP service's call timeout: the
/// longest it waits for a cutover swap before it authenticates.
const HOSTED_MCP_CALL_TIMEOUT: Duration = Duration::from_secs(30);
const SESSION_KEY_PREFIX: &str = "riffdb-http-";

type HostedMcpService = RiffDbMcpServer<HostedServiceMcpBackend>;
type HostedMcpRegistration = HostedMcpHttpRegistration<HostedMcpService>;

struct SwappableHostedMcpSlot {
    authenticator: RwLock<Option<Arc<dyn riffdb_auth::CredentialAuthenticator>>>,
    service: Arc<SwappableApplicationService>,
    /// The database's cutover route, which a request waits on before it
    /// authenticates (`ADR-0380` Amendment 3 item 3).
    cutover_route: RwLock<Option<Arc<CutoverHoldRoute>>>,
}

impl SwappableHostedMcpSlot {
    fn new(
        authenticator: Arc<dyn riffdb_auth::CredentialAuthenticator>,
        service: Arc<dyn riffdb_service::ApplicationService>,
        cutover_route: Option<Arc<CutoverHoldRoute>>,
    ) -> Self {
        Self {
            authenticator: RwLock::new(Some(authenticator)),
            service: Arc::new(SwappableApplicationService::new(service)),
            cutover_route: RwLock::new(cutover_route),
        }
    }

    fn cutover_route(&self) -> Option<Arc<CutoverHoldRoute>> {
        self.cutover_route
            .read()
            .ok()
            .and_then(|guard| guard.clone())
    }

    fn service(&self) -> Arc<dyn riffdb_service::ApplicationService> {
        Arc::clone(&self.service) as Arc<dyn riffdb_service::ApplicationService>
    }

    fn replace(
        &self,
        authenticator: Arc<dyn riffdb_auth::CredentialAuthenticator>,
        service: Arc<dyn riffdb_service::ApplicationService>,
        cutover_route: Option<Arc<CutoverHoldRoute>>,
    ) {
        if let Ok(mut guard) = self.authenticator.write() {
            *guard = Some(authenticator);
        }
        if let Ok(mut guard) = self.cutover_route.write() {
            *guard = cutover_route;
        }
        self.service.replace(service);
    }

    fn clear(&self) {
        if let Ok(mut guard) = self.authenticator.write() {
            *guard = None;
        }
        if let Ok(mut guard) = self.cutover_route.write() {
            *guard = None;
        }
        self.service.clear();
    }
}

impl riffdb_auth::CredentialAuthenticator for SwappableHostedMcpSlot {
    fn authenticate(
        &self,
        credential: riffdb_auth::OpaqueCredential<'_>,
        context: &riffdb_auth::AuthenticationContext,
    ) -> Result<riffdb_auth::AuthenticatedPrincipal, riffdb_auth::AuthenticationFailure> {
        let authenticator = self
            .authenticator
            .read()
            .ok()
            .and_then(|guard| guard.clone())
            .ok_or(riffdb_auth::AuthenticationFailure::Unavailable)?;
        authenticator.authenticate(credential, context)
    }
}

#[derive(Clone)]
struct HostedMcpRouteEntry {
    registration: HostedMcpRegistration,
    slot: Arc<SwappableHostedMcpSlot>,
}

/// One bound MCP listener plus its session-maintenance owner.
pub(crate) struct HostedMcp {
    routes: HostedMcpRoutes,
    factory: HostedMcpRegistrationFactory,
    shutdown: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<(), HostedMcpTaskError>>,
}

#[derive(Clone)]
struct HostedMcpRegistrationFactory {
    listener: crate::config::McpListenerConfig,
    allowed_origins: Arc<[String]>,
    rate_limiter: Arc<McpRateLimiter<SystemMcpRateClock>>,
    monotonic_clock: Arc<dyn McpMonotonicClock>,
    inflight: Arc<McpInflightLimiter>,
    session_sequence: Arc<AtomicU64>,
}

impl HostedMcpRegistrationFactory {
    fn build_config(
        listener: &crate::config::McpListenerConfig,
        authentication: riffdb_auth::AuthenticationContext,
        allowed_origins: &[String],
    ) -> Result<HostedMcpHttpConfiguration, HostedMcpStartError> {
        match listener {
            crate::config::McpListenerConfig::LoopbackCleartext(address) => {
                HostedMcpHttpConfiguration::new(
                    *address,
                    authentication,
                    allowed_origins.iter().cloned(),
                )
                .map_err(HostedMcpStartError::Configuration)
            }
            crate::config::McpListenerConfig::DirectTls(tls_listener) => {
                HostedMcpHttpConfiguration::new_direct_tls(
                    tls_listener.listen_address(),
                    authentication,
                    allowed_origins.iter().cloned(),
                )
                .map_err(HostedMcpStartError::Configuration)
            }
        }
    }

    fn build(
        &self,
        database_alias: DatabaseAlias,
        dependencies: HostedMcpDependencies,
    ) -> Result<HostedMcpRouteEntry, HostedMcpStartError> {
        let authentication_audience = dependencies.authentication.audience().clone();
        let configuration = Self::build_config(
            &self.listener,
            dependencies.authentication,
            &self.allowed_origins,
        )?;
        let slot = Arc::new(SwappableHostedMcpSlot::new(
            dependencies.authenticator,
            dependencies.service,
            dependencies.cutover_route,
        ));
        let swappable_service = slot.service();
        let swappable_authenticator: Arc<dyn riffdb_auth::CredentialAuthenticator> =
            Arc::clone(&slot) as Arc<dyn riffdb_auth::CredentialAuthenticator>;
        let observer_request_ids: Arc<dyn RequestIdSource> =
            Arc::new(dependencies.request_ids.clone());
        let observer_service = Arc::new(HostedServiceMcpBackend::new(
            Arc::clone(&swappable_service),
            observer_request_ids,
            database_alias.clone(),
            authentication_audience.clone(),
        ));
        let factory_service = swappable_service;
        let factory_request_ids = dependencies.request_ids;
        let factory_telemetry = dependencies.telemetry;
        let session_sequence = Arc::clone(&self.session_sequence);
        let inflight = Arc::clone(&self.inflight);
        let service_factory = move || {
            let sequence = session_sequence
                .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                    current.checked_add(1)
                })
                .map_err(|_| io::Error::other("hosted MCP session capacity exhausted"))?
                .checked_add(1)
                .ok_or_else(|| io::Error::other("hosted MCP session capacity exhausted"))?;
            let session = McpAdmissionSessionKey::new(format!("{SESSION_KEY_PREFIX}{sequence}"))
                .map_err(|_| io::Error::other("hosted MCP session identity is unavailable"))?;
            let request_ids: Arc<dyn RequestIdSource> = Arc::new(factory_request_ids.clone());
            let backend = HostedServiceMcpBackend::new(
                Arc::clone(&factory_service),
                request_ids,
                database_alias.clone(),
                authentication_audience.clone(),
            );
            Ok(RiffDbMcpServer::with_shared_admission_and_telemetry(
                backend,
                McpTransportKind::StreamableHttp,
                Arc::clone(&inflight),
                session,
                Arc::clone(&factory_telemetry),
            ))
        };
        let registration = register_hosted_service_mcp_http(
            configuration,
            swappable_authenticator,
            Arc::clone(&self.monotonic_clock),
            Arc::clone(&self.rate_limiter),
            observer_service,
            service_factory,
        );
        Ok(HostedMcpRouteEntry { registration, slot })
    }
}

type DirectTlsMcpHandshake =
    Pin<Box<dyn Future<Output = Option<(PermittedTlsStream, SocketAddr)>> + Send + 'static>>;

struct DirectTlsMcpListener {
    tcp: tokio::net::TcpListener,
    tls_identity: crate::daemon::ReloadableHttp1TlsIdentity,
    handshake_timeout: Duration,
    idle_timeout: Duration,
    pre_auth_timeout: Duration,
    permits: Arc<tokio::sync::Semaphore>,
    pre_auth_pool: crate::connection_auth::PreAuthAdmissionPool,
    maximum_handshakes: usize,
    handshakes: FuturesUnordered<DirectTlsMcpHandshake>,
    accept_backoff: Option<Pin<Box<tokio::time::Sleep>>>,
    local_addr: SocketAddr,
}

impl DirectTlsMcpListener {
    fn new(
        tcp: tokio::net::TcpListener,
        tls_identity: crate::daemon::ReloadableHttp1TlsIdentity,
        handshake_timeout: Duration,
        idle_timeout: Duration,
        maximum_connections: usize,
        local_addr: SocketAddr,
    ) -> Self {
        Self {
            tcp,
            tls_identity,
            handshake_timeout,
            idle_timeout,
            pre_auth_timeout: crate::connection_auth::pre_auth_timeout(idle_timeout),
            permits: Arc::new(tokio::sync::Semaphore::new(maximum_connections)),
            pre_auth_pool: crate::connection_auth::PreAuthAdmissionPool::new(maximum_connections),
            maximum_handshakes: maximum_connections,
            handshakes: FuturesUnordered::new(),
            accept_backoff: None,
            local_addr,
        }
    }
}

struct PermittedTlsStream {
    inner: tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    _permit: tokio::sync::OwnedSemaphorePermit,
    auth: Arc<crate::connection_auth::ConnectionAuthState>,
    idle_timeout: Duration,
    read_idle: Pin<Box<tokio::time::Sleep>>,
    write_idle: Pin<Box<tokio::time::Sleep>>,
    pre_auth_read: Pin<Box<tokio::time::Sleep>>,
    pre_auth_write: Pin<Box<tokio::time::Sleep>>,
}

impl PermittedTlsStream {
    fn auth_state(&self) -> Arc<crate::connection_auth::ConnectionAuthState> {
        Arc::clone(&self.auth)
    }
}

impl tokio::io::AsyncRead for PermittedTlsStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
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
        let result = std::pin::Pin::new(&mut self.inner).poll_read(cx, buf);
        if matches!(result, Poll::Ready(Ok(()))) && buf.filled().len() > before {
            let deadline = tokio::time::Instant::now() + self.idle_timeout;
            self.read_idle.as_mut().reset(deadline);
            self.write_idle.as_mut().reset(deadline);
        }
        result
    }
}

impl tokio::io::AsyncWrite for PermittedTlsStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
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
        let result = std::pin::Pin::new(&mut self.inner).poll_write(cx, buf);
        if matches!(result, Poll::Ready(Ok(written)) if written > 0) {
            let deadline = tokio::time::Instant::now() + self.idle_timeout;
            self.read_idle.as_mut().reset(deadline);
            self.write_idle.as_mut().reset(deadline);
        }
        result
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> std::task::Poll<io::Result<usize>> {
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
        let result = std::pin::Pin::new(&mut self.inner).poll_write_vectored(cx, buffers);
        if matches!(result, Poll::Ready(Ok(written)) if written > 0) {
            let deadline = tokio::time::Instant::now() + self.idle_timeout;
            self.read_idle.as_mut().reset(deadline);
            self.write_idle.as_mut().reset(deadline);
        }
        result
    }
}

impl axum::serve::Listener for DirectTlsMcpListener {
    type Io = PermittedTlsStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        std::future::poll_fn(|context| {
            // F-189: renew an auto-issued leaf while idle, like the gRPC listener.
            let _ = self.tls_identity.poll_proactive_renewal(context);
            loop {
                while self.handshakes.len() < self.maximum_handshakes {
                    if let Some(backoff) = self.accept_backoff.as_mut() {
                        if backoff.as_mut().poll(context).is_pending() {
                            break;
                        }
                        self.accept_backoff = None;
                    }
                    match self.tcp.poll_accept(context) {
                        Poll::Ready(Ok((tcp_stream, peer_addr))) => {
                            let _ = tcp_stream.set_nodelay(true);
                            let (Ok(permit), Some(pre_auth_permit)) = (
                                Arc::clone(&self.permits).try_acquire_owned(),
                                self.pre_auth_pool.try_acquire(Some(peer_addr.ip())),
                            ) else {
                                drop(tcp_stream);
                                continue;
                            };
                            let acceptor = self.tls_identity.acceptor_for_new_handshake();
                            let timeout = self.handshake_timeout;
                            let idle_timeout = self.idle_timeout;
                            let pre_auth_timeout = self.pre_auth_timeout;
                            self.handshakes.push(Box::pin(async move {
                                match tokio::time::timeout(timeout, acceptor.accept(tcp_stream))
                                    .await
                                {
                                    Ok(Ok(tls_stream)) => {
                                        let pre_auth_deadline =
                                            tokio::time::Instant::now() + pre_auth_timeout;
                                        let auth = crate::connection_auth::ConnectionAuthState::unauthenticated(
                                            pre_auth_permit,
                                        );
                                        auth.record_pre_auth_deadline(pre_auth_deadline);
                                        Some((
                                            PermittedTlsStream {
                                                inner: tls_stream,
                                                _permit: permit,
                                                auth,
                                                idle_timeout,
                                                read_idle: Box::pin(tokio::time::sleep(idle_timeout)),
                                                write_idle: Box::pin(tokio::time::sleep(idle_timeout)),
                                                pre_auth_read: Box::pin(tokio::time::sleep_until(
                                                    pre_auth_deadline,
                                                )),
                                                pre_auth_write: Box::pin(tokio::time::sleep_until(
                                                    pre_auth_deadline,
                                                )),
                                            },
                                            peer_addr,
                                        ))
                                    }
                                    Ok(Err(_)) | Err(_) => None,
                                }
                            }));
                        }
                        Poll::Ready(Err(_)) => {
                            self.accept_backoff =
                                Some(Box::pin(tokio::time::sleep(Duration::from_millis(10))));
                        }
                        Poll::Pending => break,
                    }
                }
                match Pin::new(&mut self.handshakes).poll_next(context) {
                    Poll::Ready(Some(Some(accepted))) => return Poll::Ready(accepted),
                    Poll::Ready(Some(None)) => continue,
                    Poll::Ready(None) | Poll::Pending => return Poll::Pending,
                }
            }
        })
        .await
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self.local_addr)
    }
}

#[derive(Clone)]
struct McpPeerAddr {
    peer: SocketAddr,
    auth: Option<Arc<crate::connection_auth::ConnectionAuthState>>,
}

impl
    axum::extract::connect_info::Connected<
        axum::serve::IncomingStream<'_, crate::connection_auth::BoundedCleartextListener>,
    > for McpPeerAddr
{
    fn connect_info(
        stream: axum::serve::IncomingStream<'_, crate::connection_auth::BoundedCleartextListener>,
    ) -> Self {
        Self {
            peer: *stream.remote_addr(),
            auth: Some(stream.io().auth_state()),
        }
    }
}

impl axum::extract::connect_info::Connected<axum::serve::IncomingStream<'_, DirectTlsMcpListener>>
    for McpPeerAddr
{
    fn connect_info(stream: axum::serve::IncomingStream<'_, DirectTlsMcpListener>) -> Self {
        Self {
            peer: *stream.remote_addr(),
            auth: Some(stream.io().auth_state()),
        }
    }
}

impl HostedMcp {
    pub(crate) async fn bind_listener(
        listener: &crate::config::McpListenerConfig,
        allowed_origins: &[String],
        dependencies: HostedMcpDependencies,
    ) -> Result<Self, HostedMcpStartError> {
        Self::bind_listener_routes(
            listener,
            allowed_origins,
            [(DatabaseAlias::default_alias(), dependencies)],
        )
        .await
    }

    pub(crate) async fn bind_listener_routes(
        listener_config: &crate::config::McpListenerConfig,
        allowed_origins: &[String],
        dependencies: impl IntoIterator<Item = (DatabaseAlias, HostedMcpDependencies)>,
    ) -> Result<Self, HostedMcpStartError> {
        let dependencies = dependencies.into_iter().collect::<Vec<_>>();
        if dependencies.is_empty() || dependencies.len() > MAX_DATABASES_PER_PROCESS {
            return Err(HostedMcpStartError::Routes);
        }
        let configuration = HostedMcpRegistrationFactory::build_config(
            listener_config,
            dependencies[0].1.authentication.clone(),
            allowed_origins,
        )?;
        let tls_acceptor = match listener_config {
            crate::config::McpListenerConfig::LoopbackCleartext(_) => None,
            crate::config::McpListenerConfig::DirectTls(tls_listener) => {
                let tls_identity = crate::daemon::ReloadableHttp1TlsIdentity::load(tls_listener)?;
                Some((tls_identity, tls_listener.bounds()))
            }
        };
        let listener = tokio::net::TcpListener::bind(configuration.bind_address())
            .await
            .map_err(HostedMcpStartError::Listener)?;
        let local_addr = listener
            .local_addr()
            .map_err(HostedMcpStartError::Listener)?;
        let factory = HostedMcpRegistrationFactory {
            listener: listener_config.clone(),
            allowed_origins: Arc::from(allowed_origins.to_vec()),
            rate_limiter: Arc::new(McpRateLimiter::new(
                SystemMcpRateClock::new(),
                McpRateLimitConfig::poc_default(),
            )),
            monotonic_clock: Arc::new(SystemMcpMonotonicClock::new()),
            inflight: Arc::new(McpInflightLimiter::new()),
            session_sequence: Arc::new(AtomicU64::new(0)),
        };

        let mut routes = BTreeMap::new();
        for (alias, dependencies) in dependencies {
            let registration = factory.build(alias.clone(), dependencies)?;
            if routes.insert(alias, registration).is_some() {
                return Err(HostedMcpStartError::Routes);
            }
        }
        let configured = Arc::new(RwLock::new(routes.keys().cloned().collect()));
        let routes = HostedMcpRoutes {
            active: Arc::new(RwLock::new(routes)),
            configured,
        };
        let application = Router::new()
            .fallback(any(proxy))
            .layer(axum::middleware::from_fn(crate::telemetry_ingress::mcp))
            .with_state(routes.clone());
        let (shutdown, stopped) = oneshot::channel();
        let routes_for_maintenance = routes.clone();
        let task = tokio::spawn(async move {
            let server_future: std::pin::Pin<
                Box<dyn std::future::Future<Output = io::Result<()>> + Send>,
            > = match tls_acceptor {
                None => {
                    let bounds = riffdb_config::ListenerBounds::alpha_default();
                    let cleartext_listener = crate::connection_auth::BoundedCleartextListener::new(
                        listener,
                        bounds.idle_timeout(),
                        bounds.max_connections().get() as usize,
                        local_addr,
                    );
                    Box::pin(
                        axum::serve(
                            cleartext_listener,
                            application.into_make_service_with_connect_info::<McpPeerAddr>(),
                        )
                        .with_graceful_shutdown(async move {
                            let _ = stopped.await;
                        })
                        .into_future(),
                    )
                }
                Some((acceptor, bounds)) => {
                    let tls_listener = DirectTlsMcpListener::new(
                        listener,
                        acceptor,
                        bounds.handshake_timeout(),
                        bounds.idle_timeout(),
                        bounds.max_connections().get() as usize,
                        local_addr,
                    );
                    Box::pin(
                        axum::serve(
                            tls_listener,
                            application.into_make_service_with_connect_info::<McpPeerAddr>(),
                        )
                        .with_graceful_shutdown(async move {
                            let _ = stopped.await;
                        })
                        .into_future(),
                    )
                }
            };
            tokio::pin!(server_future);
            let mut interval = tokio::time::interval_at(
                Instant::now() + SESSION_MAINTENANCE_INTERVAL,
                SESSION_MAINTENANCE_INTERVAL,
            );
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    result = &mut server_future => {
                        return result.map_err(|_| HostedMcpTaskError::Server);
                    }
                    _ = interval.tick() => {
                        let registrations = routes_for_maintenance
                            .snapshot()
                            .map_err(HostedMcpTaskError::Maintenance)?;
                        for registration in &registrations {
                            registration
                                .expire_due_sessions()
                                .await
                                .map_err(HostedMcpTaskError::Maintenance)?;
                        }
                    }
                }
            }
        });

        Ok(Self {
            routes,
            factory,
            shutdown: Some(shutdown),
            task,
        })
    }

    pub(crate) fn is_finished(&self) -> bool {
        self.task.is_finished()
    }

    pub(crate) fn begin_shutdown(&mut self) {
        if let Ok(routes) = self.routes.active.read() {
            for entry in routes.values() {
                entry.slot.clear();
                entry.registration.shutdown();
            }
        }
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
    }

    pub(crate) async fn drain_after_signal(&mut self) -> Result<(), HostedMcpStopError> {
        self.begin_shutdown();
        let completion = tokio::time::timeout(HOSTED_MCP_DRAIN_LIMIT, &mut self.task)
            .await
            .map_err(|_| HostedMcpStopError::DrainTimeout)?;
        classify_completion(&completion)
    }

    pub(crate) async fn completed(&mut self) -> Result<(), HostedMcpStopError> {
        let completion = (&mut self.task).await;
        classify_completion(&completion)
    }

    pub(crate) fn replace(
        &self,
        alias: &DatabaseAlias,
        dependencies: HostedMcpDependencies,
    ) -> Result<(), HostedMcpStartError> {
        HostedMcpRegistrationFactory::build_config(
            &self.factory.listener,
            dependencies.authentication.clone(),
            &self.factory.allowed_origins,
        )?;
        let configured = self
            .routes
            .configured
            .read()
            .map_err(|_| HostedMcpStartError::Routes)?;
        if !configured.contains(alias) {
            return Err(HostedMcpStartError::Routes);
        }
        let mut routes = self
            .routes
            .active
            .write()
            .map_err(|_| HostedMcpStartError::Routes)?;
        if let Some(existing) = routes.get(alias) {
            existing.slot.replace(
                dependencies.authenticator,
                dependencies.service,
                dependencies.cutover_route,
            );
            existing.registration.set_suspended(false);
            return Ok(());
        }
        let entry = self.factory.build(alias.clone(), dependencies)?;
        routes.insert(alias.clone(), entry);
        Ok(())
    }

    pub(crate) fn insert(
        &self,
        alias: DatabaseAlias,
        dependencies: HostedMcpDependencies,
    ) -> Result<(), HostedMcpStartError> {
        let entry = self.factory.build(alias.clone(), dependencies)?;
        let mut configured = self
            .routes
            .configured
            .write()
            .map_err(|_| HostedMcpStartError::Routes)?;
        if configured.len() >= MAX_DATABASES_PER_PROCESS || configured.contains(&alias) {
            return Err(HostedMcpStartError::Routes);
        }
        let mut active = self
            .routes
            .active
            .write()
            .map_err(|_| HostedMcpStartError::Routes)?;
        configured.insert(alias.clone());
        active.insert(alias, entry);
        Ok(())
    }

    pub(crate) fn remove(&self, alias: &DatabaseAlias) -> Result<(), HostedMcpStartError> {
        let mut configured = self
            .routes
            .configured
            .write()
            .map_err(|_| HostedMcpStartError::Routes)?;
        if configured.len() <= 1 || !configured.contains(alias) {
            return Err(HostedMcpStartError::Routes);
        }
        let mut active = self
            .routes
            .active
            .write()
            .map_err(|_| HostedMcpStartError::Routes)?;
        configured.remove(alias);
        let removed = active.remove(alias);
        drop(active);
        drop(configured);
        if let Some(entry) = removed {
            entry.slot.clear();
            entry.registration.shutdown();
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn contains(&self, alias: &DatabaseAlias) -> bool {
        self.routes
            .configured
            .read()
            .is_ok_and(|configured| configured.contains(alias))
    }

    pub(crate) fn suspend(&self, alias: &DatabaseAlias) -> Result<(), HostedMcpStartError> {
        let configured = self
            .routes
            .configured
            .read()
            .map_err(|_| HostedMcpStartError::Routes)?;
        if !configured.contains(alias) {
            return Err(HostedMcpStartError::Routes);
        }
        let routes = self
            .routes
            .active
            .read()
            .map_err(|_| HostedMcpStartError::Routes)?;
        if let Some(entry) = routes.get(alias) {
            entry.registration.set_suspended(true);
            entry.slot.clear();
        }
        Ok(())
    }
}

#[derive(Clone)]
struct HostedMcpRoutes {
    active: Arc<RwLock<BTreeMap<DatabaseAlias, HostedMcpRouteEntry>>>,
    configured: Arc<RwLock<BTreeSet<DatabaseAlias>>>,
}

impl HostedMcpRoutes {
    fn snapshot(&self) -> Result<Vec<HostedMcpRegistration>, HostedMcpSessionMaintenanceError> {
        self.active
            .read()
            .map(|routes| {
                routes
                    .values()
                    .map(|entry| entry.registration.clone())
                    .collect()
            })
            .map_err(|_| HostedMcpSessionMaintenanceError)
    }
}

impl fmt::Debug for HostedMcp {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("HostedMcp([CAPABILITIES])")
    }
}

async fn proxy(
    State(routes): State<HostedMcpRoutes>,
    ConnectInfo(McpPeerAddr { peer, auth }): ConnectInfo<McpPeerAddr>,
    mut request: Request<Body>,
) -> Response<Body> {
    // One deadline per request, from its arrival: the wait below spends it,
    // and every service call the MCP request makes gets the rest.
    let arrival_deadline = std::time::Instant::now() + HOSTED_MCP_CALL_TIMEOUT;
    request
        .extensions_mut()
        .insert(riffdb_api_mcp::HostedRequestDeadline::new(arrival_deadline));
    let mut values = request.headers().get_all(DATABASE_METADATA_KEY).iter();
    let selected = values.next();
    let duplicated = values.next().is_some();
    let singleton = routes
        .configured
        .read()
        .is_ok_and(|configured| configured.len() == 1);
    let alias = match selected {
        _ if duplicated => None,
        Some(value) => value
            .to_str()
            .ok()
            .and_then(|value| DatabaseAlias::new(value).ok()),
        None if singleton => routes
            .configured
            .read()
            .ok()
            .and_then(|configured| configured.iter().next().cloned()),
        None => None,
    };
    let Some(alias) = alias.filter(|alias| {
        routes
            .configured
            .read()
            .is_ok_and(|configured| configured.contains(alias))
    }) else {
        return unselected_database_rejection(&routes, peer, auth, request).await;
    };
    let registration = routes.active.read().ok().and_then(|active| {
        active
            .get(&alias)
            .map(|entry| (entry.registration.clone(), entry.slot.cutover_route()))
    });
    // A configured database that has no active route yet cannot
    // authenticate, so it keeps its own answer (ADR-0391 Amendment 1
    // decision 5, "what remains distinguishable").
    let Some((registration, cutover_route)) = registration else {
        return inactive_database_rejection();
    };
    let Ok(mut connection) = registration.service_for_peer(peer) else {
        return Response::builder()
            .status(StatusCode::FORBIDDEN)
            .body(Body::empty())
            .expect("the static MCP peer rejection response is valid");
    };
    // While a committed cutover swap has no routes for this database to
    // authenticate against, the request waits here for the successor's,
    // holding no thread and no gate waiter slot, at most until its own
    // deadline; authentication inside the MCP service never waits, and only
    // an authenticated request reaches the gate (`ADR-0380` Amendment 4
    // items 1 and 2). On a connection not yet authenticated it also stops
    // shortly before the connection's pre-authentication deadline, so the
    // request is answered retryable 503 `StorageUnavailable` without charging
    // the failed-authentication rate limiter if no route is installed by then.
    if let Some(route) = cutover_route {
        let until = auth
            .as_deref()
            .and_then(crate::connection_auth::ConnectionAuthState::pre_auth_answer_deadline)
            .map_or(Instant::from_std(arrival_deadline), |connection| {
                connection.min(Instant::from_std(arrival_deadline))
            });
        if !route
            .wait_for_successor_routes(riffdb_commit::seam_ports::SeamInstant::from_std_deadline(
                until.into_std(),
            ))
            .await
        {
            return swap_storage_unavailable_response();
        }
    }
    match crate::connection_auth::scope_connection_auth(auth, connection.call(request)).await {
        Ok(response) => response.map(Body::new),
        Err(never) => match never {},
    }
}

fn swap_storage_unavailable_response() -> Response<Body> {
    let public_error = riffdb_errors::PublicError::storage_unavailable();
    let payload = serde_json::json!({
        "jsonrpc": "2.0",
        "id": serde_json::Value::Null,
        "error": {
            "code": -32000,
            "message": public_error.safe_message(),
            "data": {
                "code": public_error.code(),
                "message": public_error.safe_message(),
                "class": "unavailable",
                "recovery_action": "retry",
            },
        }
    });
    let body = serde_json::to_vec(&payload)
        .map(Body::from)
        .unwrap_or_else(|_| Body::empty());
    Response::builder()
        .status(StatusCode::SERVICE_UNAVAILABLE)
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .header(CACHE_CONTROL, "no-store")
        .body(body)
        .expect("the static MCP storage-unavailable response is valid")
}

/// The answer for a configured database whose hosted MCP route is not
/// active, so it cannot authenticate yet.
fn inactive_database_rejection() -> Response<Body> {
    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .body(Body::empty())
        .expect("the static MCP route rejection response is valid")
}

/// The answer to a request whose `riffdb-database` selector selects no
/// database: absent among several, duplicated, malformed or unknown.
///
/// ADR-0391 Amendment 1 decision 5: it is exactly the answer a known alias
/// gets with no credential, because no credential can authenticate against a
/// database that is not selected. Every `Authorization` header is removed and
/// the request goes through an active database's own pre-authentication
/// pipeline, which answers its origin, method, authority and rate checks and
/// then refuses the missing credential. Without a credential it can reach
/// nothing past that refusal, so no database is touched.
async fn unselected_database_rejection(
    routes: &HostedMcpRoutes,
    peer: SocketAddr,
    auth: Option<Arc<crate::connection_auth::ConnectionAuthState>>,
    mut request: Request<Body>,
) -> Response<Body> {
    while request.headers_mut().remove(AUTHORIZATION).is_some() {}
    let registration = routes.active.read().ok().and_then(|active| {
        active
            .values()
            .next()
            .map(|entry| entry.registration.clone())
    });
    let Some(registration) = registration else {
        return Response::builder()
            .status(StatusCode::UNAUTHORIZED)
            .header(CACHE_CONTROL, "no-store")
            .header(WWW_AUTHENTICATE, "Bearer")
            .body(Body::empty())
            .expect("the static MCP authentication refusal is valid");
    };
    let Ok(mut connection) = registration.service_for_peer(peer) else {
        return Response::builder()
            .status(StatusCode::FORBIDDEN)
            .body(Body::empty())
            .expect("the static MCP peer rejection response is valid");
    };
    match crate::connection_auth::scope_connection_auth(auth, connection.call(request)).await {
        Ok(response) => response.map(Body::new),
        Err(never) => match never {},
    }
}

fn classify_completion(
    completion: &Result<Result<(), HostedMcpTaskError>, JoinError>,
) -> Result<(), HostedMcpStopError> {
    match completion {
        Ok(Ok(())) => Ok(()),
        Ok(Err(HostedMcpTaskError::Server)) => Err(HostedMcpStopError::Server),
        Ok(Err(HostedMcpTaskError::Maintenance(_))) => Err(HostedMcpStopError::Maintenance),
        Err(_) => Err(HostedMcpStopError::Task),
    }
}

enum HostedMcpTaskError {
    Server,
    Maintenance(HostedMcpSessionMaintenanceError),
}

/// Closed startup failure for the optional hosted endpoint.
pub(crate) enum HostedMcpStartError {
    Configuration(HostedMcpHttpConfigurationError),
    Listener(io::Error),
    Tls,
    Routes,
}

impl fmt::Debug for HostedMcpStartError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("HostedMcpStartError([REDACTED])")
    }
}

impl fmt::Display for HostedMcpStartError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("hosted MCP could not start")
    }
}

impl std::error::Error for HostedMcpStartError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Configuration(source) => Some(source),
            Self::Listener(source) => Some(source),
            Self::Tls | Self::Routes => None,
        }
    }
}

/// Closed completion failure for the optional hosted endpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum HostedMcpStopError {
    Server,
    Maintenance,
    Task,
    DrainTimeout,
}

impl fmt::Display for HostedMcpStopError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("hosted MCP did not reach a clean process boundary")
    }
}

impl std::error::Error for HostedMcpStopError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_identity_is_bounded_for_every_sequence() {
        let maximum = format!("{SESSION_KEY_PREFIX}{}", u64::MAX);
        assert!(McpAdmissionSessionKey::new(maximum).is_ok());
    }

    #[test]
    fn errors_are_closed_and_redacted() {
        assert_eq!(
            HostedMcpStopError::Maintenance.to_string(),
            "hosted MCP did not reach a clean process boundary"
        );
        assert_eq!(
            format!(
                "{:?}",
                HostedMcpStartError::Configuration(HostedMcpHttpConfigurationError)
            ),
            "HostedMcpStartError([REDACTED])"
        );
    }

    // req: MCP-021, NET-001, SEC-001
    #[tokio::test]
    async fn direct_tls_mcp_listener_runs_handshakes_concurrently_when_peer_stalls() {
        use axum::serve::Listener as _;
        use riffdb_config::{
            CanonicalHttpsEndpoint, DirectTlsListenerConfig, ListenerBounds, ProtectedFilePath,
            ServerTlsFiles, issue_tls_bundle, write_protected_pem_file,
        };
        use rustls_pki_types::{CertificateDer, ServerName, pem::PemObject as _};

        let temp = tempfile::TempDir::with_prefix("riffdb-mcp-tls-").expect("temp dir");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(temp.path(), std::fs::Permissions::from_mode(0o700))
                .expect("chmod 0700 temp dir");
        }

        let tcp_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral tcp listener");
        let listen_addr = tcp_listener.local_addr().expect("listener local addr");

        let ca_cert_path = temp.path().join("ca.pem");
        let server_cert_path = temp.path().join("server.pem");
        let server_key_path = temp.path().join("server.key");
        let endpoint = CanonicalHttpsEndpoint::parse(&format!("https://{listen_addr}"))
            .expect("canonical https endpoint");
        let bundle = issue_tls_bundle(&riffdb_config::SystemRandom::new(), &endpoint, 30, false)
            .expect("issue tls bundle");
        write_protected_pem_file(&ca_cert_path, bundle.ca().certificate_pem(), false)
            .expect("write ca.pem");
        write_protected_pem_file(&server_cert_path, bundle.server().certificate_pem(), false)
            .expect("write server.pem");
        write_protected_pem_file(&server_key_path, bundle.server().private_key_pem(), true)
            .expect("write server.key");

        let tls_files = ServerTlsFiles::new(
            ProtectedFilePath::new(&server_cert_path).expect("server cert"),
            ProtectedFilePath::new(&server_key_path).expect("server key"),
        )
        .expect("server tls files");
        let listener_cfg = DirectTlsListenerConfig::new(
            listen_addr,
            endpoint,
            tls_files,
            ListenerBounds::alpha_default(),
        )
        .expect("direct tls listener config");
        let acceptor = crate::daemon::ReloadableHttp1TlsIdentity::load(&listener_cfg)
            .expect("load tls acceptor");

        let mut tls_listener = DirectTlsMcpListener::new(
            tcp_listener,
            acceptor,
            Duration::from_secs(30),
            Duration::from_millis(50),
            1,
            listen_addr,
        );

        let _stalled_peer = tokio::net::TcpStream::connect(listen_addr)
            .await
            .expect("connect stalled peer");

        let mut roots = tokio_rustls::rustls::RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(bundle.ca().certificate_pem().as_bytes()) {
            roots
                .add(cert.expect("parse ca cert"))
                .expect("add ca cert");
        }
        let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
        let client_config = tokio_rustls::rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("protocol versions")
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = tokio_rustls::TlsConnector::from(Arc::new(client_config));

        // Permit limit is 1; revise to 2 so stalled + active can coexist, then verify idle timeout.
        tls_listener.permits = Arc::new(tokio::sync::Semaphore::new(2));
        tls_listener.pre_auth_pool =
            crate::connection_auth::PreAuthAdmissionPool::with_limits(2, 2);
        tls_listener.maximum_handshakes = 2;

        let client_task = tokio::spawn(async move {
            let tcp = tokio::net::TcpStream::connect(listen_addr)
                .await
                .expect("connect valid tls peer");
            let server_name = ServerName::from(listen_addr.ip());
            connector
                .connect(server_name, tcp)
                .await
                .expect("complete tls handshake")
        });

        let (mut accepted_stream, accepted_addr) =
            tokio::time::timeout(Duration::from_secs(2), tls_listener.accept())
                .await
                .expect("stalled TLS handshake must not block subsequent connection");
        let _client_stream = client_task.await.expect("join client task");
        assert!(accepted_addr.ip().is_loopback());

        let mut buf = [0u8; 8];
        let idle_err = tokio::io::AsyncReadExt::read(&mut accepted_stream, &mut buf)
            .await
            .expect_err("idle stream must time out");
        assert_eq!(idle_err.kind(), io::ErrorKind::TimedOut);
    }
}
