use std::fmt;
use std::fs;
use std::future::Future;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::JoinSet;

use crate::protocol::{
    DRIVER_PROTOCOL_VERSION_V1, DRIVER_PROTOCOL_VERSION_V2, DRIVER_PROTOCOL_VERSION_V3,
};
use crate::{DriverHost, DriverRequest, DriverResponse, FrameCodec};

const MAX_CONNECTIONS: usize = 256;
const RESPONSE_QUEUE: usize = 64;
const MAX_INFLIGHT_PER_CONNECTION: usize = 64;
const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);
const MAX_ALLOWED_PEER_UIDS: usize = 16;
const REJECTION_QUEUE: usize = 64;

/// Closed reason a local peer was refused by [`DriverSocket::serve_until`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SocketRejectionReason {
    /// The peer's verified uid is neither the socket owner's nor an allowed
    /// peer uid.
    PeerNotAllowed,
    /// The peer's credentials could not be verified.
    PeerCredentialsUnavailable,
    /// The peer's first frame was not an admissible handshake for this host.
    HandshakeRefused,
}

/// One refused local peer, in closed terms: the reason, the verified peer
/// uid where known, the socket's own admission policy (owner uid and the
/// allowed peer uids), and for a refused handshake its closed code and
/// mismatched fields. It carries no path, payload or peer-supplied text.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SocketRejection {
    /// Why the peer was refused.
    pub reason: SocketRejectionReason,
    /// The peer's `SO_PEERCRED` uid, when it could be read.
    pub peer_uid: Option<u32>,
    /// The socket owner's uid, which is always admitted.
    pub owner_uid: u32,
    allowed_peer_uids: [u32; MAX_ALLOWED_PEER_UIDS],
    allowed_peer_uid_count: u8,
    /// The refused handshake, for [`SocketRejectionReason::HandshakeRefused`].
    pub handshake: Option<crate::HandshakeRefusal>,
    /// Rejections dropped since the previous delivered one because the
    /// fixed-size observer queue was full.
    pub dropped_before: u64,
}

/// The operator line `riffdb-driverd` prints after its program-name prefix,
/// with exactly the fields earlier releases printed.
impl std::fmt::Display for SocketRejection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.reason {
            SocketRejectionReason::PeerNotAllowed => write!(
                formatter,
                "rejected local socket connection: peer uid {} does not match socket owner uid {} or allowed_peer_uids {:?}",
                self.peer_uid
                    .map_or_else(|| "unknown".to_owned(), |uid| uid.to_string()),
                self.owner_uid,
                self.allowed_peer_uids()
            ),
            SocketRejectionReason::PeerCredentialsUnavailable => formatter
                .write_str("rejected local socket connection: could not verify peer credentials"),
            SocketRejectionReason::HandshakeRefused => match self.handshake {
                Some(crate::HandshakeRefusal {
                    code: Some(code), ..
                }) => write!(
                    formatter,
                    "rejected local socket handshake ({}): {}",
                    code.as_str(),
                    self.handshake.unwrap_or_default().message()
                ),
                _ => formatter.write_str("rejected local socket handshake"),
            },
        }
    }
}

impl SocketRejection {
    /// The explicitly allowed peer uids besides the owner (at most 16).
    #[must_use]
    pub fn allowed_peer_uids(&self) -> &[u32] {
        &self.allowed_peer_uids[..usize::from(self.allowed_peer_uid_count)]
    }
}

/// Caller-supplied, read-only observer of refused local peers
/// (`ADR-0407` decision 3). It sees a copy of each rejection after the
/// refusal is decided and cannot change it. Deliveries come from one bounded
/// queue; when it is full a rejection is dropped and counted, and the
/// refusal itself never waits for the observer.
pub trait SocketRejectionObserver: Send + Sync {
    /// Receives one rejection.
    fn observe(&self, rejection: SocketRejection);

    /// Receives, once serving has stopped, the count of rejections dropped
    /// after the last delivered one. Not called when none were.
    fn dropped_at_shutdown(&self, _count: u64) {}
}

/// The default observer: ignores every rejection. Library embedders that
/// want no output pass this.
#[derive(Clone, Copy, Debug, Default)]
pub struct IgnoreSocketRejections;

impl SocketRejectionObserver for IgnoreSocketRejections {
    fn observe(&self, _rejection: SocketRejection) {}
}

/// Fixed-size, non-blocking producer half of the observer queue.
#[derive(Clone)]
struct RejectionSender {
    queue: mpsc::Sender<SocketRejection>,
    dropped: Arc<AtomicU64>,
    owner_uid: u32,
    allowed_peer_uids: [u32; MAX_ALLOWED_PEER_UIDS],
    allowed_peer_uid_count: u8,
}

impl RejectionSender {
    fn reject(
        &self,
        reason: SocketRejectionReason,
        peer_uid: Option<u32>,
        handshake: Option<crate::HandshakeRefusal>,
    ) {
        let rejection = SocketRejection {
            reason,
            peer_uid,
            owner_uid: self.owner_uid,
            allowed_peer_uids: self.allowed_peer_uids,
            allowed_peer_uid_count: self.allowed_peer_uid_count,
            handshake,
            dropped_before: 0,
        };
        if self.queue.try_send(rejection).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Validates the optional explicit non-zero peer UID allowlist.
pub(crate) fn validate_allowed_peer_uids(allowed_peer_uids: &[u32]) -> Result<(), SocketError> {
    if allowed_peer_uids.len() > MAX_ALLOWED_PEER_UIDS || allowed_peer_uids.contains(&0) {
        return Err(SocketError::BindFailed);
    }
    Ok(())
}

/// Validate the actual platform address before filesystem or remote work.
pub(crate) fn checked_socket_path(path: &Path) -> Result<(), SocketError> {
    if !path.is_absolute()
        || path.as_os_str().as_encoded_bytes().len() > 4_096
        || std::os::unix::net::SocketAddr::from_pathname(path).is_err()
    {
        return Err(SocketError::InvalidPath);
    }
    Ok(())
}

/// Owned protected Unix listener for one driver host.
pub struct DriverSocket {
    listener: UnixListener,
    path: PathBuf,
    owner_uid: u32,
    allowed_peer_uids: Vec<u32>,
}

impl DriverSocket {
    /// Binds a new or safely recognized stale private socket in an existing
    /// private directory. Live duplicate ownership fails closed.
    pub fn bind(path: impl AsRef<Path>) -> Result<Self, SocketError> {
        Self::bind_with_allowed_peer_uids(path, Vec::new())
    }

    /// Binds a socket that admits the socket owner UID plus up to 16 explicit
    /// non-zero peer UIDs verified via `SO_PEERCRED`.
    pub fn bind_with_allowed_peer_uids(
        path: impl AsRef<Path>,
        allowed_peer_uids: Vec<u32>,
    ) -> Result<Self, SocketError> {
        validate_allowed_peer_uids(&allowed_peer_uids)?;
        let path = path.as_ref();
        checked_socket_path(path)?;
        let parent = path.parent().ok_or(SocketError::InvalidPath)?;
        let parent_metadata =
            fs::symlink_metadata(parent).map_err(|_| SocketError::UnsafeDirectory)?;
        let forbidden_parent_mask = if allowed_peer_uids.is_empty() {
            0o077
        } else {
            0o022
        };
        if !parent_metadata.is_dir()
            || parent_metadata.file_type().is_symlink()
            || parent_metadata.permissions().mode() & forbidden_parent_mask != 0
        {
            return Err(SocketError::UnsafeDirectory);
        }
        let owner_uid = parent_metadata.uid();
        if let Ok(existing) = fs::symlink_metadata(path) {
            let existing_mode = existing.permissions().mode() & 0o777;
            let mode_ok = if allowed_peer_uids.is_empty() {
                existing_mode & 0o077 == 0
            } else {
                matches!(existing_mode, 0o600 | 0o660 | 0o666)
            };
            if !existing.file_type().is_socket() || existing.uid() != owner_uid || !mode_ok {
                return Err(SocketError::DuplicateOwner);
            }
            if std::os::unix::net::UnixStream::connect(path).is_ok() {
                return Err(SocketError::DuplicateOwner);
            }
            fs::remove_file(path).map_err(|_| SocketError::DuplicateOwner)?;
        }
        let listener = UnixListener::bind(path).map_err(|_| SocketError::BindFailed)?;
        let socket_mode = if allowed_peer_uids.is_empty() {
            0o600
        } else {
            0o666
        };
        fs::set_permissions(path, fs::Permissions::from_mode(socket_mode))
            .map_err(|_| SocketError::BindFailed)?;
        Ok(Self {
            listener,
            path: path.to_owned(),
            owner_uid,
            allowed_peer_uids,
        })
    }

    /// Returns the explicit additional non-zero peer UIDs admitted on this socket.
    #[must_use]
    pub fn allowed_peer_uids(&self) -> &[u32] {
        &self.allowed_peer_uids
    }

    /// Serves checked peers until shutdown, then drains accepted connections.
    /// Each refused peer is reported to `observer` through a fixed-size queue;
    /// the library itself writes nothing to stdout or stderr.
    pub async fn serve_until<F>(
        self,
        host: DriverHost,
        observer: Arc<dyn SocketRejectionObserver>,
        shutdown: F,
    ) -> Result<(), SocketError>
    where
        F: Future<Output = ()>,
    {
        tokio::pin!(shutdown);
        let (queue, mut deliveries) = mpsc::channel(REJECTION_QUEUE);
        // Bind validated the allowlist to at most 16 uids.
        let mut allowed_peer_uids = [0; MAX_ALLOWED_PEER_UIDS];
        let allowed_peer_uid_count = self.allowed_peer_uids.len().min(MAX_ALLOWED_PEER_UIDS);
        allowed_peer_uids[..allowed_peer_uid_count]
            .copy_from_slice(&self.allowed_peer_uids[..allowed_peer_uid_count]);
        let rejections = RejectionSender {
            queue,
            dropped: Arc::new(AtomicU64::new(0)),
            owner_uid: self.owner_uid,
            allowed_peer_uids,
            allowed_peer_uid_count: u8::try_from(allowed_peer_uid_count).unwrap_or(u8::MAX),
        };
        let dropped = Arc::clone(&rejections.dropped);
        let delivery = tokio::spawn(async move {
            while let Some(mut rejection) = deliveries.recv().await {
                rejection.dropped_before = dropped.swap(0, Ordering::Relaxed);
                observer.observe(rejection);
            }
            // Every sender is gone: report rejections dropped after the last
            // delivered one, so none is lost silently.
            let trailing = dropped.swap(0, Ordering::Relaxed);
            if trailing != 0 {
                observer.dropped_at_shutdown(trailing);
            }
        });
        let result = self.serve_connections(host, &rejections, shutdown).await;
        drop(rejections);
        let _ = delivery.await;
        result
    }

    async fn serve_connections<F>(
        &self,
        host: DriverHost,
        rejections: &RejectionSender,
        shutdown: std::pin::Pin<&mut F>,
    ) -> Result<(), SocketError>
    where
        F: Future<Output = ()>,
    {
        let mut shutdown = shutdown;
        let (drain, _) = watch::channel(false);
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                () = &mut shutdown => break,
                accepted = self.listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                    let (stream, _) = accepted.map_err(|_|SocketError::AcceptFailed)?;
                    let peer_uid = stream.peer_cred().ok().map(|cred| cred.uid());
                    match peer_uid {
                        Some(uid) if uid == self.owner_uid || self.allowed_peer_uids.contains(&uid) => {
                            let host = host.clone();
                            let drain = drain.subscribe();
                            let rejections = rejections.clone();
                            connections.spawn(async move {
                                serve_connection(stream, host, drain, rejections, peer_uid).await;
                            });
                        }
                        Some(_) => rejections.reject(SocketRejectionReason::PeerNotAllowed, peer_uid, None),
                        None => rejections.reject(SocketRejectionReason::PeerCredentialsUnavailable, None, None),
                    }
                }
                Some(_) = connections.join_next(), if !connections.is_empty() => {}
            }
        }
        let _ = drain.send(true);
        if tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while connections.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            connections.abort_all();
            while connections.join_next().await.is_some() {}
        }
        let metadata = fs::symlink_metadata(&self.path).map_err(|_| SocketError::CleanupFailed)?;
        if metadata.file_type().is_socket() && metadata.uid() == self.owner_uid {
            fs::remove_file(&self.path).map_err(|_| SocketError::CleanupFailed)?;
        }
        Ok(())
    }
}

async fn serve_connection(
    stream: UnixStream,
    host: DriverHost,
    mut drain: watch::Receiver<bool>,
    rejections: RejectionSender,
    peer_uid: Option<u32>,
) {
    let (mut reader, mut writer) = stream.into_split();
    let (responses, mut outbound) = mpsc::channel::<(DriverResponse, bool)>(RESPONSE_QUEUE);
    let writer_task = tokio::spawn(async move {
        while let Some((response, may_have_mutated)) = outbound.recv().await {
            match FrameCodec::write_response(&mut writer, &response).await {
                Ok(()) => {}
                Err(crate::protocol::ProtocolError::Io) => break,
                Err(_) => {
                    let already_uncertain = matches!(
                        response,
                        DriverResponse::Error {
                            outcome_uncertain: true,
                            ..
                        }
                    );
                    let outcome_uncertain = already_uncertain
                        || (may_have_mutated
                            && matches!(
                                response,
                                DriverResponse::Result { .. } | DriverResponse::BatchResult { .. }
                            ));
                    let fallback = if outcome_uncertain {
                        DriverResponse::Error {
                            request_id: response.request_id().map(ToOwned::to_owned),
                            code: "RDB-UNCERTAIN-0101".to_owned(),
                            category: "uncertainty".to_owned(),
                            operation: None,
                            symbol_path: Vec::new(),
                            authorization_diagnostic: None,
        idempotency_diagnostic: None,
                            resource: None,
                            contract_lineage: None,
                            contract_version: None,
                            trace_id: None,
                            incident_id: None,
                            message: "committed driver response exceeded protocol frame bounds; outcome must be resolved with the same idempotency key".to_owned(),
                            retryability: "not_retryable".to_owned(),
                            recovery_action: "resolve_with_same_idempotency_key".to_owned(),
                            outcome_uncertain: true,
                        }
                    } else {
                        DriverResponse::Error {
                            request_id: response.request_id().map(ToOwned::to_owned),
                            code: "RDB-LIMIT-0101".to_owned(),
                            category: "limit_exceeded".to_owned(),
                            operation: None,
                            symbol_path: Vec::new(),
                            authorization_diagnostic: None,
                            idempotency_diagnostic: None,
                            resource: None,
                            contract_lineage: None,
                            contract_version: None,
                            trace_id: None,
                            incident_id: None,
                            message: "driver response exceeded protocol frame bounds".to_owned(),
                            retryability: "not_retryable".to_owned(),
                            recovery_action: "reduce_page_size_or_payload".to_owned(),
                            outcome_uncertain: false,
                        }
                    };
                    if FrameCodec::write_response(&mut writer, &fallback)
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        }
    });
    let first = match tokio::select! {
        changed=drain.changed()=>{let _=changed;None}
        request=tokio::time::timeout(HANDSHAKE_TIMEOUT, FrameCodec::read_request(&mut reader))=>request.ok().and_then(Result::ok),
    } {
        Some(request) => request,
        None => {
            drop(responses);
            let _ = writer_task.await;
            return;
        }
    };
    let protocol_version = match &first {
        DriverRequest::Handshake {
            protocol_version, ..
        } => *protocol_version,
        _ => 0,
    };
    let (handshake, session_host) = host.handshake_session(&first);
    let Some(host) = session_host else {
        if matches!(handshake, DriverResponse::Error { .. }) {
            rejections.reject(
                SocketRejectionReason::HandshakeRefused,
                peer_uid,
                Some(crate::HandshakeRefusal::of_response(&handshake)),
            );
        }
        let _ = responses.send((handshake, false)).await;
        drop(responses);
        let _ = writer_task.await;
        return;
    };
    if responses.send((handshake, false)).await.is_err() {
        drop(responses);
        let _ = writer_task.await;
        return;
    }
    let mut operations = JoinSet::new();
    let operation_admission = std::sync::Arc::new(Semaphore::new(MAX_INFLIGHT_PER_CONNECTION));
    let mut client_disconnected = false;
    loop {
        while operations.try_join_next().is_some() {}
        let request = tokio::select! {
            changed=drain.changed()=>{let _=changed;break;}
            request=FrameCodec::read_request(&mut reader)=>match request{
                Ok(request)=>request,
                Err(_)=>{
                    client_disconnected = true;
                    break;
                }
            },
        };
        if matches!(
            (protocol_version, &request),
            (
                DRIVER_PROTOCOL_VERSION_V1,
                DriverRequest::Invoke { options, .. }
            ) if options.accept_compact_result || options.accept_packed_result
        ) || matches!(
            (protocol_version, &request),
            (
                DRIVER_PROTOCOL_VERSION_V2,
                DriverRequest::Invoke { options, .. }
            ) if options.accept_packed_result
        ) || matches!(
            (protocol_version, &request),
            (
                DRIVER_PROTOCOL_VERSION_V1
                    | DRIVER_PROTOCOL_VERSION_V2
                    | DRIVER_PROTOCOL_VERSION_V3,
                DriverRequest::Invoke { options, .. }
            ) if options.query_consistency.is_some()
        ) {
            let response = local_protocol_error(
                &request,
                "this driver protocol cannot negotiate the requested query feature",
            );
            if responses.send((response, false)).await.is_err() {
                break;
            }
            continue;
        }
        match request {
            DriverRequest::Invoke {
                request_id,
                operation,
                input_schema_hash,
                input,
                options,
            } => {
                let may_have_mutated = host.is_mutating_operation(&operation);
                let submits_command = host.submits_command_operation(&operation);
                let reserved = host.reserve_inflight(&request_id, &operation, submits_command);
                let request = DriverRequest::Invoke {
                    request_id,
                    operation,
                    input_schema_hash,
                    input,
                    options,
                };
                let Ok(permit) = operation_admission.clone().try_acquire_owned() else {
                    drop(reserved);
                    let response = local_capacity_error(&request);
                    if responses.send((response, false)).await.is_err() {
                        break;
                    }
                    continue;
                };
                let reserved = match reserved {
                    Ok(reserved) => reserved,
                    Err(response) => {
                        if responses.send((*response, false)).await.is_err() {
                            break;
                        }
                        continue;
                    }
                };
                let host = host.clone();
                let responses = responses.clone();
                operations.spawn(async move {
                    let _permit = permit;
                    let response = host.invoke_reserved(request, reserved).await;
                    let _ = responses.send((response, may_have_mutated)).await;
                });
            }
            DriverRequest::Batch {
                request_id,
                operation,
                input_schema_hash,
                items,
                concurrency,
                checkpoint,
                options,
            } => {
                let reserved = host.reserve_inflight(&request_id, &operation, true);
                let request = DriverRequest::Batch {
                    request_id,
                    operation,
                    input_schema_hash,
                    items,
                    concurrency,
                    checkpoint,
                    options,
                };
                let Ok(permit) = operation_admission.clone().try_acquire_owned() else {
                    drop(reserved);
                    let response = local_capacity_error(&request);
                    if responses.send((response, false)).await.is_err() {
                        break;
                    }
                    continue;
                };
                let reserved = match reserved {
                    Ok(reserved) => reserved,
                    Err(response) => {
                        if responses.send((*response, false)).await.is_err() {
                            break;
                        }
                        continue;
                    }
                };
                let host = host.clone();
                let responses = responses.clone();
                operations.spawn(async move {
                    let _permit = permit;
                    let response = host.batch_reserved(request, reserved).await;
                    let _ = responses.send((response, true)).await;
                });
            }
            DriverRequest::Cancel {
                request_id,
                target_request_id,
            } => {
                let response = host.cancel(request_id, target_request_id).await;
                if responses.send((response, false)).await.is_err() {
                    break;
                }
            }
            DriverRequest::Handshake { request_id, .. } => {
                let response = DriverResponse::Error {
                    request_id: Some(request_id),
                    code: "RDB-DRIVER-0001".to_owned(),
                    category: "protocol".to_owned(),
                    operation: None,
                    symbol_path: Vec::new(),
                    authorization_diagnostic: None,
                    idempotency_diagnostic: None,
                    resource: None,
                    contract_lineage: None,
                    contract_version: None,
                    trace_id: None,
                    incident_id: None,
                    message: "driver handshake was already completed".to_owned(),
                    retryability: "not_retryable".to_owned(),
                    recovery_action: "reconnect".to_owned(),
                    outcome_uncertain: false,
                };
                if responses.send((response, false)).await.is_err() {
                    break;
                }
            }
        }
    }
    if client_disconnected {
        host.cancel_all_inflight();
    }
    if tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while operations.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        operations.abort_all();
        while operations.join_next().await.is_some() {}
    }
    drop(responses);
    let _ = tokio::time::timeout(std::time::Duration::from_secs(1), writer_task).await;
}

fn local_capacity_error(request: &DriverRequest) -> DriverResponse {
    let (request_id, operation) = match request {
        DriverRequest::Invoke {
            request_id,
            operation,
            ..
        }
        | DriverRequest::Batch {
            request_id,
            operation,
            ..
        } => (Some(request_id.clone()), Some(operation.clone())),
        DriverRequest::Handshake { .. } | DriverRequest::Cancel { .. } => (None, None),
    };
    DriverResponse::Error {
        request_id,
        code: "RDB-CAPACITY-0101".to_owned(),
        category: "capacity".to_owned(),
        operation,
        symbol_path: Vec::new(),
        authorization_diagnostic: None,
        idempotency_diagnostic: None,
        resource: None,
        contract_lineage: None,
        contract_version: None,
        trace_id: None,
        incident_id: None,
        message: "driver host is over capacity".to_owned(),
        retryability: "retryable".to_owned(),
        recovery_action: "retry_later".to_owned(),
        outcome_uncertain: false,
    }
}

fn local_protocol_error(request: &DriverRequest, message: &'static str) -> DriverResponse {
    let (request_id, operation) = match request {
        DriverRequest::Invoke {
            request_id,
            operation,
            ..
        }
        | DriverRequest::Batch {
            request_id,
            operation,
            ..
        } => (Some(request_id.clone()), Some(operation.clone())),
        DriverRequest::Handshake { .. } | DriverRequest::Cancel { .. } => (None, None),
    };
    DriverResponse::Error {
        request_id,
        code: "RDB-DRIVER-0001".to_owned(),
        category: "protocol".to_owned(),
        operation,
        symbol_path: Vec::new(),
        authorization_diagnostic: None,
        idempotency_diagnostic: None,
        resource: None,
        contract_lineage: None,
        contract_version: None,
        trace_id: None,
        incident_id: None,
        message: message.to_owned(),
        retryability: "not_retryable".to_owned(),
        recovery_action: "upgrade_driver".to_owned(),
        outcome_uncertain: false,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use riffdb_client_rust::{CallMetadata, StableApplicationClient};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::UnixStream;
    use tokio::sync::watch;
    use tonic::transport::Endpoint;

    use super::serve_connection;
    use crate::{
        ApplicationCatalog, DRIVER_ERROR_REGISTRY_HASH, DRIVER_PROTOCOL_VERSION,
        DRIVER_VALUE_REGISTRY_HASH, DriverHost, DriverPool, DriverRequest, DriverResponse,
        FrameCodec,
    };

    fn host_and_handshake() -> (DriverHost, DriverRequest) {
        let catalog = ApplicationCatalog::from_exact_artifacts(
            include_bytes!("../../../examples/agent-alpha/riffdb.application.lock.json"),
            include_bytes!("../../../examples/agent-alpha/generated/riffdb.application.exact.json"),
            include_bytes!("../../../examples/agent-alpha/generated/mcp/tools.json"),
            "default",
            "AgentAlphaApplication",
        )
        .expect("catalog");
        let remote_identity_hash = "00".repeat(32);
        let handshake = DriverRequest::Handshake {
            request_id: "quiet-session-handshake".to_owned(),
            protocol_version: DRIVER_PROTOCOL_VERSION,
            application_manifest_hash: catalog.application_manifest_hash(),
            operation_catalog_hash: catalog.catalog_hash(),
            contract_lineage: catalog.contract_lineage().to_owned(),
            contract_version: catalog.contract_version(),
            contract_bundle_hash: catalog.contract_bundle_hash_hex(),
            value_registry_hash: DRIVER_VALUE_REGISTRY_HASH.to_owned(),
            error_registry_hash: DRIVER_ERROR_REGISTRY_HASH.to_owned(),
            database: catalog.database().to_owned(),
            role: catalog.role().to_owned(),
            role_definition_hash: catalog.role_definition_hash(),
            remote_identity_hash: remote_identity_hash.clone(),
        };
        let channel = Endpoint::from_static("http://127.0.0.1:9").connect_lazy();
        let pool =
            DriverPool::from_clients(vec![StableApplicationClient::from_channel(channel)], 1)
                .expect("pool");
        let host = DriverHost::new(catalog, pool, CallMetadata::default(), remote_identity_hash)
            .expect("host");
        (host, handshake)
    }

    async fn exchange(stream: &mut UnixStream, request: &DriverRequest) -> DriverResponse {
        stream
            .write_all(&FrameCodec::encode_request(request).expect("request frame"))
            .await
            .expect("write request");
        let mut prefix = [0_u8; 4];
        stream
            .read_exact(&mut prefix)
            .await
            .expect("read response prefix");
        let length = usize::try_from(u32::from_be_bytes(prefix)).expect("frame length");
        let mut body = vec![0_u8; length];
        stream
            .read_exact(&mut body)
            .await
            .expect("read response body");
        let mut frame = prefix.to_vec();
        frame.extend_from_slice(&body);
        FrameCodec::decode_response(&frame).expect("response frame")
    }

    #[tokio::test(start_paused = true)]
    async fn established_session_survives_more_than_the_handshake_timeout_without_traffic() {
        let (host, handshake) = host_and_handshake();
        let (mut client, server) = UnixStream::pair().expect("local stream pair");
        let (drain, receiver) = watch::channel(false);
        let (queue, _deliveries) = tokio::sync::mpsc::channel(1);
        let rejections = super::RejectionSender {
            queue,
            dropped: std::sync::Arc::default(),
            owner_uid: 0,
            allowed_peer_uids: [0; super::MAX_ALLOWED_PEER_UIDS],
            allowed_peer_uid_count: 0,
        };
        let serving = tokio::spawn(serve_connection(server, host, receiver, rejections, None));

        assert!(matches!(
            exchange(&mut client, &handshake).await,
            DriverResponse::Handshake { .. }
        ));
        tokio::time::advance(Duration::from_secs(301)).await;

        let duplicate = match handshake {
            DriverRequest::Handshake {
                protocol_version,
                application_manifest_hash,
                operation_catalog_hash,
                contract_lineage,
                contract_version,
                contract_bundle_hash,
                value_registry_hash,
                error_registry_hash,
                database,
                role,
                role_definition_hash,
                remote_identity_hash,
                ..
            } => DriverRequest::Handshake {
                request_id: "quiet-session-still-attached".to_owned(),
                protocol_version,
                application_manifest_hash,
                operation_catalog_hash,
                contract_lineage,
                contract_version,
                contract_bundle_hash,
                value_registry_hash,
                error_registry_hash,
                database,
                role,
                role_definition_hash,
                remote_identity_hash,
            },
            _ => unreachable!("fixture is a handshake"),
        };
        assert!(matches!(
            exchange(&mut client, &duplicate).await,
            DriverResponse::Error { code, .. } if code == "RDB-DRIVER-0001"
        ));

        drain.send(true).expect("request drain");
        serving.await.expect("connection task");
    }

    async fn read_response(stream: &mut UnixStream) -> DriverResponse {
        let mut prefix = [0_u8; 4];
        stream
            .read_exact(&mut prefix)
            .await
            .expect("read response prefix");
        let length = usize::try_from(u32::from_be_bytes(prefix)).expect("frame length");
        let mut body = vec![0_u8; length];
        stream
            .read_exact(&mut body)
            .await
            .expect("read response body");
        let mut frame = prefix.to_vec();
        frame.extend_from_slice(&body);
        FrameCodec::decode_response(&frame).expect("response frame")
    }

    fn batch_request_for_socket_test(request_id: &str) -> DriverRequest {
        let catalog = ApplicationCatalog::from_exact_artifacts(
            include_bytes!("../../../examples/agent-alpha/riffdb.application.lock.json"),
            include_bytes!("../../../examples/agent-alpha/generated/riffdb.application.exact.json"),
            include_bytes!("../../../examples/agent-alpha/generated/mcp/tools.json"),
            "default",
            "AgentAlphaApplication",
        )
        .expect("catalog");
        let spec = catalog
            .operation("agent_alpha_create_item")
            .expect("agent_alpha_create_item command");
        let items = (0..4)
            .map(|idx| {
                std::collections::BTreeMap::from([
                    (
                        "idempotency_key".to_owned(),
                        crate::DriverValue::String(format!("{request_id}-k-{idx}")),
                    ),
                    (
                        "item_id".to_owned(),
                        crate::DriverValue::Uuid(format!(
                            "018f0f8b-7c6d-7e31-8a4f-2c2d37a5{:04}",
                            idx + 1
                        )),
                    ),
                    (
                        "title".to_owned(),
                        crate::DriverValue::String(format!("Item {idx}")),
                    ),
                ])
            })
            .collect();
        DriverRequest::Batch {
            request_id: request_id.to_owned(),
            operation: spec.public_name().to_owned(),
            input_schema_hash: spec.input_schema_hash(),
            items,
            concurrency: 1,
            checkpoint: 0,
            options: crate::InvokeOptions {
                deadline_millis: 30_000,
                maximum_attempts: 1,
                read_after_commit: None,
                cursor: None,
                query_consistency: None,
                accept_compact_result: false,
                accept_packed_result: false,
            },
        }
    }

    #[tokio::test]
    async fn immediate_batch_cancel_and_disconnect_admit_zero_items() {
        // 1. Back-to-back Batch + Cancel in a single write buffer must cancel before any item is admitted.
        let (host, handshake) = host_and_handshake();
        let batch_req = batch_request_for_socket_test("imm-batch-cancel");
        let cancel_req = DriverRequest::Cancel {
            request_id: "imm-cancel-1".to_owned(),
            target_request_id: "imm-batch-cancel".to_owned(),
        };
        let (mut client, server) = UnixStream::pair().expect("local stream pair");
        let (drain, receiver) = watch::channel(false);
        let (queue, _deliveries) = tokio::sync::mpsc::channel(1);
        let rejections = super::RejectionSender {
            queue,
            dropped: std::sync::Arc::default(),
            owner_uid: 0,
            allowed_peer_uids: [0; super::MAX_ALLOWED_PEER_UIDS],
            allowed_peer_uid_count: 0,
        };
        let serving = tokio::spawn(serve_connection(server, host, receiver, rejections, None));

        assert!(matches!(
            exchange(&mut client, &handshake).await,
            DriverResponse::Handshake { .. }
        ));
        let mut combined = FrameCodec::encode_request(&batch_req).expect("batch frame");
        combined.extend_from_slice(&FrameCodec::encode_request(&cancel_req).expect("cancel frame"));
        client
            .write_all(&combined)
            .await
            .expect("write combined frames");

        let mut saw_cancelled = false;
        let mut saw_batch = false;
        for _ in 0..2 {
            match read_response(&mut client).await {
                DriverResponse::Cancelled {
                    target_request_id,
                    terminal,
                    ..
                } => {
                    assert_eq!(target_request_id, "imm-batch-cancel");
                    assert!(!terminal, "cancel must hit reserved batch registration");
                    saw_cancelled = true;
                }
                DriverResponse::BatchResult {
                    checkpoint, items, ..
                } => {
                    assert_eq!(checkpoint, 0);
                    assert_eq!(items.len(), 4);
                    for item in items {
                        assert!(matches!(
                            item.outcome,
                            crate::DriverBatchOutcome::Error {
                                ref code,
                                outcome_uncertain: false,
                                ..
                            } if code == "RDB-APP-0002"
                        ));
                    }
                    saw_batch = true;
                }
                other => panic!("unexpected response: {other:?}"),
            }
        }
        assert!(saw_cancelled && saw_batch);
        drain.send(true).expect("request drain");
        serving.await.expect("connection task");

        // 2. Batch followed immediately by EOF disconnect must cancel synchronously and exit promptly.
        let (host, handshake) = host_and_handshake();
        let batch_req = batch_request_for_socket_test("imm-batch-eof");
        let (mut client, server) = UnixStream::pair().expect("local stream pair");
        let (_drain, receiver) = watch::channel(false);
        let (queue, _deliveries) = tokio::sync::mpsc::channel(1);
        let rejections = super::RejectionSender {
            queue,
            dropped: std::sync::Arc::default(),
            owner_uid: 0,
            allowed_peer_uids: [0; super::MAX_ALLOWED_PEER_UIDS],
            allowed_peer_uid_count: 0,
        };
        let serving = tokio::spawn(serve_connection(server, host, receiver, rejections, None));

        assert!(matches!(
            exchange(&mut client, &handshake).await,
            DriverResponse::Handshake { .. }
        ));
        client
            .write_all(&FrameCodec::encode_request(&batch_req).expect("batch frame"))
            .await
            .expect("write batch frame");
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), serving)
            .await
            .expect("socket connection must terminate promptly on immediate EOF after batch")
            .expect("connection task");
    }

    const QUIET_REJECTION_CHILD: &str = "RIFFDB_DH_QUIET_REJECTION_CHILD";

    #[derive(Default)]
    struct Recorded(std::sync::Mutex<Vec<crate::SocketRejection>>);

    impl crate::SocketRejectionObserver for Recorded {
        fn observe(&self, rejection: crate::SocketRejection) {
            if let Ok(mut seen) = self.0.lock() {
                seen.push(rejection);
            }
        }
    }

    fn current_uid() -> u32 {
        use std::os::unix::fs::MetadataExt as _;
        // A directory this process just created is owned by its effective uid.
        let probe = std::env::temp_dir().join(format!("riffdb-dh-uid-{}", std::process::id()));
        std::fs::create_dir_all(&probe).expect("uid probe");
        let uid = std::fs::metadata(&probe).expect("uid probe metadata").uid();
        let _ = std::fs::remove_dir(&probe);
        uid
    }

    /// Child half of the test below: serves one refused handshake through the
    /// public bound socket and reports what its observer saw on stdout.
    #[tokio::test]
    async fn quiet_rejection_child() {
        if std::env::var_os(QUIET_REJECTION_CHILD).is_none() {
            return;
        }
        let root = std::env::temp_dir().join(format!("riffdb-dh-quiet-{}", std::process::id()));
        std::fs::create_dir(&root).expect("private root");
        std::fs::set_permissions(
            &root,
            <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700),
        )
        .expect("permissions");
        let path = root.join("driver.sock");
        let socket = crate::DriverSocket::bind(&path).expect("bind private socket");
        let (host, handshake) = host_and_handshake();
        // Another role definition is refused by the host's handshake.
        let DriverRequest::Handshake {
            request_id,
            protocol_version,
            application_manifest_hash,
            operation_catalog_hash,
            contract_lineage,
            contract_version,
            contract_bundle_hash,
            value_registry_hash,
            error_registry_hash,
            database,
            role,
            remote_identity_hash,
            ..
        } = handshake
        else {
            unreachable!("fixture is a handshake")
        };
        let refused = DriverRequest::Handshake {
            request_id,
            protocol_version,
            application_manifest_hash,
            operation_catalog_hash,
            contract_lineage,
            contract_version,
            contract_bundle_hash,
            value_registry_hash,
            error_registry_hash,
            database,
            role,
            role_definition_hash: "ff".repeat(32),
            remote_identity_hash,
        };
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let observed = std::sync::Arc::new(Recorded::default());
        let observer: std::sync::Arc<dyn crate::SocketRejectionObserver> = observed.clone();
        let serving = tokio::spawn(socket.serve_until(host, observer, async move {
            let _ = stopped.await;
        }));
        let mut client = UnixStream::connect(&path).await.expect("connect");
        assert!(matches!(
            exchange(&mut client, &refused).await,
            DriverResponse::Error { .. }
        ));
        drop(client);
        let _ = stop.send(());
        serving.await.expect("serve task").expect("serve");
        let _ = std::fs::remove_dir_all(&root);
        // The observer saw exactly this refusal with the verified peer uid,
        // after serve_until returned (its queue drains before it does).
        let seen = observed.0.lock().expect("observer state").clone();
        assert_eq!(seen.len(), 1, "{seen:?}");
        let rejection = seen[0];
        assert_eq!(
            rejection.reason,
            crate::SocketRejectionReason::HandshakeRefused
        );
        assert_eq!(rejection.peer_uid, Some(current_uid()));
        assert_eq!(rejection.owner_uid, current_uid());
        assert_eq!(rejection.allowed_peer_uids(), &[] as &[u32]);
        assert_eq!(rejection.dropped_before, 0);
        // The closed code and mismatched field the old print carried as
        // "(RDB-DRIVER-0002): ... (mismatched: role_definition_hash)".
        let handshake = rejection.handshake.expect("a refused handshake");
        assert_eq!(
            handshake.code,
            Some(crate::DriverErrorCode::IdentityMismatch)
        );
        assert_eq!(
            handshake.mismatched.fields().collect::<Vec<_>>(),
            [crate::HandshakeIdentityField::RoleDefinitionHash]
        );
        assert_eq!(
            handshake.message(),
            "driver application identity does not match (mismatched: role_definition_hash)"
        );
        // riffdb-driverd prints at least what earlier releases printed.
        assert_eq!(
            rejection.to_string(),
            "rejected local socket handshake (RDB-DRIVER-0002): driver application identity does not match (mismatched: role_definition_hash)"
        );
        let refused_peer = crate::SocketRejection {
            reason: crate::SocketRejectionReason::PeerNotAllowed,
            peer_uid: Some(4242),
            owner_uid: 1000,
            allowed_peer_uids: {
                let mut uids = [0; super::MAX_ALLOWED_PEER_UIDS];
                uids[..2].copy_from_slice(&[65532, 65533]);
                uids
            },
            allowed_peer_uid_count: 2,
            handshake: None,
            dropped_before: 0,
        };
        assert_eq!(
            refused_peer.to_string(),
            "rejected local socket connection: peer uid 4242 does not match socket owner uid 1000 or allowed_peer_uids [65532, 65533]"
        );
        println!("quiet-rejection-child-done");
    }

    /// `ADR-0407` decision 3: the public socket library writes nothing to
    /// stdout or stderr when it refuses a peer.
    #[test]
    fn a_refused_peer_reaches_the_observer_and_the_library_prints_nothing() {
        let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--exact",
                "socket::tests::quiet_rejection_child",
                "--nocapture",
                "--test-threads",
                "1",
            ])
            .env(QUIET_REJECTION_CHILD, "1")
            .stdin(std::process::Stdio::null())
            .output()
            .expect("run child");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "child failed: {stdout} {stderr}");
        assert!(
            stdout.contains("quiet-rejection-child-done"),
            "child did not run: {stdout}"
        );
        for stream in [&stdout, &stderr] {
            assert!(
                !stream.contains("riffdb-driverd") && !stream.contains("rejected"),
                "the driver socket library printed a rejection: {stream}"
            );
        }
    }
}

/// Closed safe local socket failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SocketError {
    /// Socket path is not bounded, absolute, and normalized.
    InvalidPath,
    /// Parent directory is not an existing private real directory.
    UnsafeDirectory,
    /// A live owner or unsafe filesystem object already occupies the path.
    DuplicateOwner,
    /// The private socket could not be created.
    BindFailed,
    /// The listener failed while accepting a local peer.
    AcceptFailed,
    /// The owned socket could not be safely removed during shutdown.
    CleanupFailed,
}
impl fmt::Display for SocketError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidPath => "driver socket path is invalid",
            Self::UnsafeDirectory => "driver socket directory is not private",
            Self::DuplicateOwner => "driver socket already has an owner",
            Self::BindFailed => "driver socket could not bind",
            Self::AcceptFailed => "driver socket could not accept",
            Self::CleanupFailed => "driver socket could not clean up",
        })
    }
}
impl std::error::Error for SocketError {}
