use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use riffdb_client_rust::{
    ApplicationCardinality, ApplicationClientError, ApplicationCommand, ApplicationCommandResult,
    ApplicationContextualBatch, ApplicationContextualReaction, ApplicationContract,
    ApplicationEventAcknowledgement, ApplicationEventBatch, ApplicationEventCheckpoint,
    ApplicationEventConsumer, ApplicationEventConsumerPublicStatus, ApplicationEventConsumerStatus,
    ApplicationEventId, ApplicationEventLeaseEvidence, ApplicationEventMutationResult,
    ApplicationEventPullDisposition, ApplicationLiveQueryUpdate, ApplicationReactiveOperation,
    ApplicationRecord, ApplicationValue, AttemptBudget, CallMetadata, DatabaseAlias,
    EventConsumerOptions, LiveQueryCursor, LiveQueryPatchOperation, NamedQuery, QueryOptions,
    StableApplicationClient, VectorModelVersionItem, VectorStalenessItem, VectorStateInspection,
    VectorStateInspectionKind, VectorStateInspectionResult, app_v1,
    load_protected_bearer_credential, raise_query_result as raise_wire_query_result,
    raise_value as raise_wire_value,
};
use riffdb_config::TlsClientConfig;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

use crate::catalog::{
    ApplicationCatalog, OperationKind, OperationSpec, ReactiveKind, VectorInspectionKind,
};
use crate::protocol::{
    DRIVER_PROTOCOL_VERSION, DRIVER_PROTOCOL_VERSION_V1, DRIVER_PROTOCOL_VERSION_V2,
    DRIVER_PROTOCOL_VERSION_V3, DriverBatchItem, DriverBatchOutcome, DriverPackedColumn,
    DriverRequest, DriverResponse, DriverTimestamp, DriverValue, InvokeOptions,
    MAX_INVOKE_DEADLINE_MILLIS,
};

#[cfg(test)]
#[path = "../../../tests/drivers/protocol_conformance.rs"]
mod protocol_conformance;

/// Exact alpha host build identity.
pub const DRIVER_IDENTITY: &str = concat!("riffdb-driverd/", env!("CARGO_PKG_VERSION"));
/// Exact alpha application-value registry identity.
pub const DRIVER_VALUE_REGISTRY_HASH: &str =
    "8e1681ddf5e6a82e7fa646f9737128ad7e36f54f8b5846ac6e33e732125407e5";
#[cfg(test)]
const DRIVER_VALUE_REGISTRY_DESCRIPTION: &str = "riffdb-driver-value-registry-v2:null,bool,i64,u64,string,uuid,enum,bytes,date,timestamp,decimal,money,vector<f32bits[1..4096]>,list,record";
/// Exact alpha structured-error registry identity.
pub const DRIVER_ERROR_REGISTRY_HASH: &str =
    "b94d685ecbc18f2369a2bfa1a53139d06100699c4ee41b31c86d6a7e17039850";
const MAX_POOL_CONNECTIONS: usize = 16;
const MAX_QUEUED_OPERATIONS: usize = 4_096;
const MAX_APPLICATION_TARGETS: usize = 64;
const REACTIVE_PROCESSING_ALLOWANCE: Duration = Duration::from_secs(5);
const REMOTE_REQUEST_TIMEOUT: Duration = Duration::from_millis(MAX_INVOKE_DEADLINE_MILLIS)
    .saturating_add(REACTIVE_PROCESSING_ALLOWANCE)
    .saturating_add(Duration::from_secs(5));

async fn connect_driver_peer(
    config: &TlsClientConfig,
) -> Result<StableApplicationClient, DriverHostError> {
    StableApplicationClient::connect_verified_tls_with_request_timeout(
        config,
        REMOTE_REQUEST_TIMEOUT,
    )
    .await
    .map_err(|_| DriverHostError::RemoteUnavailable)
}

/// Bounded reusable pool of verified application-only connections.
#[derive(Clone)]
pub struct DriverPool {
    clients: Arc<Vec<StableApplicationClient>>,
    next: Arc<AtomicUsize>,
    admission: Arc<Semaphore>,
    startup_contract_wait: Duration,
}

impl DriverPool {
    /// Connects the configured number of independent verified TLS channels.
    pub async fn connect_verified_tls(config: &TlsClientConfig) -> Result<Self, DriverHostError> {
        let count = usize::try_from(config.max_pool_connections().get())
            .map_err(|_| DriverHostError::InvalidConfiguration)?;
        if count == 0 || count > MAX_POOL_CONNECTIONS {
            return Err(DriverHostError::InvalidConfiguration);
        }
        let mut clients = Vec::with_capacity(count);
        for _ in 0..count {
            clients.push(connect_driver_peer(config).await?);
        }
        let streams = usize::try_from(config.max_streams_per_connection().get())
            .map_err(|_| DriverHostError::InvalidConfiguration)?;
        let capacity = count
            .checked_mul(streams)
            .map(|value| value.min(MAX_QUEUED_OPERATIONS))
            .filter(|value| *value != 0)
            .ok_or(DriverHostError::InvalidConfiguration)?;
        Ok(Self {
            clients: Arc::new(clients),
            next: Arc::new(AtomicUsize::new(0)),
            admission: Arc::new(Semaphore::new(capacity)),
            startup_contract_wait: riffdb_client_rust::DEFAULT_STARTUP_CONTRACT_WAIT,
        })
    }

    /// Connects the configured number of independent verified TLS channels along
    /// with optional bounded standby and read-replica channels.
    pub async fn connect_verified_tls_with_topology(
        config: &TlsClientConfig,
        standby_configs: &[TlsClientConfig],
        read_replica_configs: &[TlsClientConfig],
    ) -> Result<Self, DriverHostError> {
        if standby_configs.len() > 4 || read_replica_configs.len() > 4 {
            return Err(DriverHostError::InvalidConfiguration);
        }
        let pool = Self::connect_verified_tls(config).await?;
        let mut standbys = Vec::with_capacity(standby_configs.len());
        for standby_config in standby_configs {
            standbys.push(connect_driver_peer(standby_config).await?);
        }
        let mut replicas = Vec::with_capacity(read_replica_configs.len());
        for replica_config in read_replica_configs {
            replicas.push(connect_driver_peer(replica_config).await?);
        }
        pool.with_standby_clients(standbys)?
            .with_read_replica_clients(replicas)
    }

    /// Attaches up to 4 standby application clients to every pooled client for
    /// verified primary failover.
    pub fn with_standby_clients(
        mut self,
        standby_clients: Vec<StableApplicationClient>,
    ) -> Result<Self, DriverHostError> {
        if standby_clients.is_empty() {
            return Ok(self);
        }
        let mut updated = Vec::with_capacity(self.clients.len());
        let mut clients = self.clients.iter();
        if let Some(first) = clients.next() {
            let first = first
                .clone()
                .with_standby_clients(standby_clients)
                .map_err(|_| DriverHostError::InvalidConfiguration)?;
            for client in clients {
                let mut cloned = client.clone();
                cloned.share_topology_from(&first);
                updated.push(cloned);
            }
            updated.insert(0, first);
        }
        self.clients = Arc::new(updated);
        Ok(self)
    }

    /// Attaches up to 4 read-replica application clients to every pooled client
    /// for eligible read query routing.
    pub fn with_read_replica_clients(
        mut self,
        read_replica_clients: Vec<StableApplicationClient>,
    ) -> Result<Self, DriverHostError> {
        if read_replica_clients.is_empty() {
            return Ok(self);
        }
        let mut updated = Vec::with_capacity(self.clients.len());
        let mut clients = self.clients.iter();
        if let Some(first) = clients.next() {
            let first = first
                .clone()
                .with_read_replica_clients(read_replica_clients)
                .map_err(|_| DriverHostError::InvalidConfiguration)?;
            for client in clients {
                let mut cloned = client.clone();
                cloned.share_topology_from(&first);
                updated.push(cloned);
            }
            updated.insert(0, first);
        }
        self.clients = Arc::new(updated);
        Ok(self)
    }

    /// Configures the bounded startup readiness wait (`0s..=300s`) used when
    /// verifying remote contract identities against a rolling database deploy.
    pub fn with_startup_contract_wait(mut self, wait: Duration) -> Result<Self, DriverHostError> {
        if wait > riffdb_client_rust::MAX_STARTUP_CONTRACT_WAIT {
            return Err(DriverHostError::InvalidConfiguration);
        }
        self.startup_contract_wait = wait;
        Ok(self)
    }

    /// Builds a bounded pool from already-connected loopback/direct application
    /// clients for in-process native bindings (`ADR-0454`).
    #[doc(hidden)]
    pub fn from_in_process_clients(
        clients: Vec<StableApplicationClient>,
        capacity: usize,
    ) -> Result<Self, DriverHostError> {
        if clients.is_empty()
            || clients.len() > MAX_POOL_CONNECTIONS
            || capacity == 0
            || capacity > MAX_QUEUED_OPERATIONS
        {
            return Err(DriverHostError::InvalidConfiguration);
        }
        Ok(Self {
            clients: Arc::new(clients),
            next: Arc::new(AtomicUsize::new(0)),
            admission: Arc::new(Semaphore::new(capacity)),
            startup_contract_wait: riffdb_client_rust::DEFAULT_STARTUP_CONTRACT_WAIT,
        })
    }

    #[cfg(test)]
    pub(crate) fn from_clients(
        clients: Vec<StableApplicationClient>,
        capacity: usize,
    ) -> Result<Self, DriverHostError> {
        Self::from_in_process_clients(clients, capacity)
    }

    /// Admits one in-process operation against the bounded pool semaphore and
    /// returns the next round-robin client (`ADR-0454`).
    #[doc(hidden)]
    pub fn try_admit_in_process(
        &self,
    ) -> Result<(StableApplicationClient, OwnedSemaphorePermit), DriverHostError> {
        let permit = self.try_admit()?;
        Ok((self.select(), permit))
    }

    fn try_admit(&self) -> Result<OwnedSemaphorePermit, DriverHostError> {
        self.admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| DriverHostError::Overloaded)
    }

    fn select(&self) -> StableApplicationClient {
        let index = self.next.fetch_add(1, Ordering::Relaxed) % self.clients.len();
        self.clients[index].clone()
    }

    /// Verifies every pooled TLS channel against the active remote contract
    /// (or serving window / locked ancestor readiness wait) before the local
    /// socket can advertise the pinned application identity.
    pub async fn verify_remote_identity(
        &self,
        catalog: &ApplicationCatalog,
        metadata: &CallMetadata,
    ) -> Result<(), DriverHostError> {
        for client in self.clients.iter() {
            let mut client = client
                .clone()
                .with_startup_contract_wait(self.startup_contract_wait);
            client
                .verify_active_contract_with_ancestry(
                    catalog.database(),
                    catalog.contract_lineage(),
                    catalog.contract_version(),
                    catalog.contract_bundle_hash(),
                    catalog.contract_lineage_ancestry(),
                    metadata,
                )
                .await
                .map_err(|_| DriverHostError::RemoteIdentityMismatch)?;
        }
        Ok(())
    }
}

/// Long-lived application-only host state shared by local connections.
#[derive(Clone)]
pub struct DriverHost {
    inner: Arc<DriverHostInner>,
    targets: Arc<Vec<Arc<DriverHostInner>>>,
    inflight: Arc<Mutex<BTreeMap<String, InflightRequest>>>,
}

const MAX_RETAINED_WATCH_STREAMS: usize = 64;

struct RetainedWatchStream {
    operation: ApplicationReactiveOperation,
    cursor: LiveQueryCursor,
    stream: riffdb_client_rust::ApplicationLiveQueryStream,
}

struct DriverHostInner {
    catalog: ApplicationCatalog,
    pool: DriverPool,
    metadata: Mutex<ReloadableMetadata>,
    remote_identity_hash: String,
    watches: Mutex<std::collections::VecDeque<RetainedWatchStream>>,
}

struct ReloadableMetadata {
    current: CallMetadata,
    credential_file: Option<CredentialFileWatcher>,
}

struct CredentialFileWatcher {
    path: PathBuf,
    database: DatabaseAlias,
    last_stamp: Option<CredentialFileStamp>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct CredentialFileStamp {
    dev: u64,
    ino: u64,
    mtime_sec: i64,
    mtime_nsec: i64,
    len: u64,
}

impl CredentialFileStamp {
    fn from_metadata(meta: &fs::Metadata) -> Option<Self> {
        if !meta.is_file()
            || meta.file_type().is_symlink()
            || meta.permissions().mode() & 0o077 != 0
        {
            return None;
        }
        Some(Self {
            dev: meta.dev(),
            ino: meta.ino(),
            mtime_sec: meta.mtime(),
            mtime_nsec: meta.mtime_nsec(),
            len: meta.len(),
        })
    }
}

struct InflightRequest {
    cancel: watch::Sender<bool>,
    command: bool,
}

impl DriverHostInner {
    fn current_metadata(&self) -> Result<CallMetadata, DriverHostError> {
        let mut guard = self
            .metadata
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(watcher) = &mut guard.credential_file {
            let meta = fs::symlink_metadata(&watcher.path)
                .map_err(|_| DriverHostError::InvalidConfiguration)?;
            let stamp = CredentialFileStamp::from_metadata(&meta)
                .ok_or(DriverHostError::InvalidConfiguration)?;
            if watcher.last_stamp != Some(stamp) {
                let credential = load_protected_bearer_credential(&watcher.path)
                    .map_err(|_| DriverHostError::InvalidConfiguration)?;
                let refreshed = fs::symlink_metadata(&watcher.path)
                    .ok()
                    .and_then(|meta| CredentialFileStamp::from_metadata(&meta))
                    .unwrap_or(stamp);
                watcher.last_stamp = Some(refreshed);
                guard.current =
                    CallMetadata::authenticated(credential).with_database(watcher.database.clone());
            }
        }
        Ok(guard.current.clone())
    }

    fn take_watch(
        &self,
        operation: &ApplicationReactiveOperation,
        cursor: &LiveQueryCursor,
    ) -> Option<riffdb_client_rust::ApplicationLiveQueryStream> {
        let mut watches = self
            .watches
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let index = watches
            .iter()
            .position(|entry| &entry.operation == operation && &entry.cursor == cursor)?;
        watches.remove(index).map(|entry| entry.stream)
    }

    fn store_watch(
        &self,
        operation: ApplicationReactiveOperation,
        cursor: LiveQueryCursor,
        stream: riffdb_client_rust::ApplicationLiveQueryStream,
    ) {
        let mut watches = self
            .watches
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while watches.len() >= MAX_RETAINED_WATCH_STREAMS {
            watches.pop_front();
        }
        watches.push_back(RetainedWatchStream {
            operation,
            cursor,
            stream,
        });
    }
}

async fn wait_cancelled(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow_and_update() {
        return;
    }
    loop {
        if rx.changed().await.is_err() || *rx.borrow_and_update() {
            return;
        }
    }
}

struct InflightRegistration {
    inflight: Arc<Mutex<BTreeMap<String, InflightRequest>>>,
    request_id: String,
    cancel: watch::Sender<bool>,
}

pub(crate) struct ReservedInflight {
    registration: InflightRegistration,
    cancelled: watch::Receiver<bool>,
}

impl Drop for InflightRegistration {
    fn drop(&mut self) {
        let mut inflight = self
            .inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // A stale owner must never remove a newer request with the same identity.
        if inflight
            .get(&self.request_id)
            .is_some_and(|request| request.cancel.same_channel(&self.cancel))
        {
            inflight.remove(&self.request_id);
        }
    }
}

impl DriverHost {
    fn inflight(&self) -> MutexGuard<'_, BTreeMap<String, InflightRequest>> {
        // Only bounded local registration changes occur while this lock is held.
        // Recover ownership during unwinding so cancellation can still release it.
        self.inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Creates one host from already verified exact identities and remote pool.
    pub fn new(
        catalog: ApplicationCatalog,
        pool: DriverPool,
        metadata: CallMetadata,
        remote_identity_hash: String,
    ) -> Result<Self, DriverHostError> {
        if remote_identity_hash.len() != 64
            || !remote_identity_hash
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err(DriverHostError::InvalidConfiguration);
        }
        let inner = Arc::new(DriverHostInner {
            catalog,
            pool,
            metadata: Mutex::new(ReloadableMetadata {
                current: metadata,
                credential_file: None,
            }),
            remote_identity_hash,
            watches: Mutex::new(std::collections::VecDeque::new()),
        });
        Ok(Self {
            targets: Arc::new(vec![inner.clone()]),
            inner,
            inflight: Arc::new(Mutex::new(BTreeMap::new())),
        })
    }

    /// Registers an additional verified application `(database, role, contract_version)`
    /// target to be multiplexed over the same local Unix socket.
    pub fn with_additional_target(mut self, target: Self) -> Result<Self, DriverHostError> {
        if self.targets.len() >= MAX_APPLICATION_TARGETS {
            return Err(DriverHostError::InvalidConfiguration);
        }
        let db = target.inner.catalog.database();
        let role = target.inner.catalog.role();
        let version = target.inner.catalog.contract_version();
        if self.targets.iter().any(|existing| {
            existing.catalog.database() == db
                && existing.catalog.role() == role
                && existing.catalog.contract_version() == version
        }) {
            return Err(DriverHostError::InvalidConfiguration);
        }
        let mut updated = (*self.targets).clone();
        updated.push(target.inner);
        self.targets = Arc::new(updated);
        Ok(self)
    }

    /// Configures live reload from a protected on-disk bearer credential file
    /// whenever the file is atomically rotated or updated on disk.
    pub fn with_credential_file(
        self,
        credential_path: PathBuf,
        database: DatabaseAlias,
    ) -> Result<Self, DriverHostError> {
        let meta = fs::symlink_metadata(&credential_path)
            .map_err(|_| DriverHostError::InvalidConfiguration)?;
        let stamp = CredentialFileStamp::from_metadata(&meta)
            .ok_or(DriverHostError::InvalidConfiguration)?;
        let credential = load_protected_bearer_credential(&credential_path)
            .map_err(|_| DriverHostError::InvalidConfiguration)?;
        {
            let mut guard = self
                .inner
                .metadata
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.current = CallMetadata::authenticated(credential).with_database(database.clone());
            guard.credential_file = Some(CredentialFileWatcher {
                path: credential_path,
                database,
                last_stamp: Some(stamp),
            });
        }
        Ok(self)
    }

    /// Returns a snapshot of the active call metadata, reloading the configured
    /// `credential_file` if it was rotated on disk.
    pub fn resolve_call_metadata(&self) -> Result<CallMetadata, DriverHostError> {
        self.inner.current_metadata()
    }

    /// Validates one local handshake without contacting storage.
    #[must_use]
    pub fn handshake(&self, request: &DriverRequest) -> DriverResponse {
        self.handshake_session(request).0
    }

    /// Validates one local handshake and returns the target-bound session host
    /// when accepted.
    #[must_use]
    pub fn handshake_session(&self, request: &DriverRequest) -> (DriverResponse, Option<Self>) {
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
            role_definition_hash,
            remote_identity_hash,
        } = request
        else {
            return (
                local_error(
                    None,
                    None,
                    DriverErrorCode::HandshakeRequired.as_str(),
                    "protocol",
                    HANDSHAKE_REQUIRED_MESSAGE,
                    false,
                    "restart_handshake",
                ),
                None,
            );
        };
        if !matches!(
            *protocol_version,
            DRIVER_PROTOCOL_VERSION_V1
                | DRIVER_PROTOCOL_VERSION_V2
                | DRIVER_PROTOCOL_VERSION_V3
                | DRIVER_PROTOCOL_VERSION
        ) || value_registry_hash != DRIVER_VALUE_REGISTRY_HASH
            || error_registry_hash != DRIVER_ERROR_REGISTRY_HASH
        {
            return (
                local_error(
                    Some(request_id.clone()),
                    None,
                    "RDB-DRIVER-0002",
                    "identity",
                    "driver application identity does not match",
                    false,
                    "regenerate_bindings",
                ),
                None,
            );
        }
        let matching = self
            .targets
            .iter()
            .filter(|candidate| {
                (contract_lineage.is_empty()
                    || contract_lineage == candidate.catalog.contract_lineage())
                    && (*contract_version == 0
                        || *contract_version == candidate.catalog.contract_version())
                    && (contract_bundle_hash.is_empty()
                        || contract_bundle_hash == &candidate.catalog.contract_bundle_hash_hex())
                    && (role.is_empty() || role == candidate.catalog.role())
                    && (database.is_empty() || database == candidate.catalog.database())
                    && (application_manifest_hash.is_empty()
                        || application_manifest_hash
                            == &candidate.catalog.application_manifest_hash())
                    && (operation_catalog_hash.is_empty()
                        || operation_catalog_hash == &candidate.catalog.catalog_hash())
                    && (role_definition_hash.is_empty()
                        || role_definition_hash == &candidate.catalog.role_definition_hash())
                    && (remote_identity_hash.is_empty()
                        || remote_identity_hash == &candidate.remote_identity_hash)
            })
            .collect::<Vec<_>>();
        let [matched] = matching.as_slice() else {
            let detail = if matching.len() > 1 {
                HandshakeRefusal {
                    code: Some(DriverErrorCode::IdentityMismatch),
                    mismatched: HandshakeMismatch::default(),
                    ambiguous_target: true,
                }
                .message()
            } else if let Some(candidate) = self
                .targets
                .iter()
                .find(|candidate| {
                    (!contract_lineage.is_empty()
                        && contract_lineage == candidate.catalog.contract_lineage())
                        || (!database.is_empty() && database == candidate.catalog.database())
                        || (!role.is_empty() && role == candidate.catalog.role())
                })
                .or_else(|| self.targets.first())
            {
                let mut mismatched = Vec::new();
                if !contract_lineage.is_empty()
                    && contract_lineage != candidate.catalog.contract_lineage()
                {
                    mismatched.push(HandshakeIdentityField::ContractLineage);
                }
                if *contract_version != 0
                    && *contract_version != candidate.catalog.contract_version()
                {
                    mismatched.push(HandshakeIdentityField::ContractVersion);
                }
                if !contract_bundle_hash.is_empty()
                    && contract_bundle_hash != &candidate.catalog.contract_bundle_hash_hex()
                {
                    mismatched.push(HandshakeIdentityField::ContractBundleHash);
                }
                if !database.is_empty() && database != candidate.catalog.database() {
                    mismatched.push(HandshakeIdentityField::Database);
                }
                if !role.is_empty() && role != candidate.catalog.role() {
                    mismatched.push(HandshakeIdentityField::Role);
                }
                if !application_manifest_hash.is_empty()
                    && application_manifest_hash != &candidate.catalog.application_manifest_hash()
                {
                    mismatched.push(HandshakeIdentityField::ApplicationManifestHash);
                }
                if !operation_catalog_hash.is_empty()
                    && operation_catalog_hash != &candidate.catalog.catalog_hash()
                {
                    mismatched.push(HandshakeIdentityField::OperationCatalogHash);
                }
                if !role_definition_hash.is_empty()
                    && role_definition_hash != &candidate.catalog.role_definition_hash()
                {
                    mismatched.push(HandshakeIdentityField::RoleDefinitionHash);
                }
                if !remote_identity_hash.is_empty()
                    && remote_identity_hash != &candidate.remote_identity_hash
                {
                    mismatched.push(HandshakeIdentityField::RemoteIdentityHash);
                }
                HandshakeRefusal {
                    code: Some(DriverErrorCode::IdentityMismatch),
                    mismatched: mismatched.into_iter().collect(),
                    ambiguous_target: false,
                }
                .message()
            } else {
                "driver application identity does not match".to_owned()
            };
            return (
                local_error(
                    Some(request_id.clone()),
                    None,
                    "RDB-DRIVER-0002",
                    "identity",
                    &detail,
                    false,
                    "regenerate_bindings",
                ),
                None,
            );
        };
        let session_host = Self {
            inner: (*matched).clone(),
            targets: self.targets.clone(),
            inflight: Arc::new(Mutex::new(BTreeMap::new())),
        };
        (
            DriverResponse::Handshake {
                request_id: request_id.clone(),
                protocol_version: *protocol_version,
                driver_identity: DRIVER_IDENTITY.to_owned(),
                application_manifest_hash: matched.catalog.application_manifest_hash(),
                operation_catalog_hash: matched.catalog.catalog_hash(),
                contract_lineage: matched.catalog.contract_lineage().to_owned(),
                contract_version: matched.catalog.contract_version(),
                contract_bundle_hash: matched.catalog.contract_bundle_hash_hex(),
                database: matched.catalog.database().to_owned(),
                role: matched.catalog.role().to_owned(),
                role_definition_hash: matched.catalog.role_definition_hash(),
                remote_identity_hash: matched.remote_identity_hash.clone(),
            },
            Some(session_host),
        )
    }

    pub(crate) fn is_mutating_operation(&self, operation: &str) -> bool {
        self.inner.catalog.operation(operation).is_some_and(|spec| {
            matches!(
                spec.kind(),
                OperationKind::Command | OperationKind::Reactive
            )
        })
    }

    pub(crate) fn submits_command_operation(&self, operation: &str) -> bool {
        self.inner
            .catalog
            .operation(operation)
            .is_some_and(OperationSpec::submits_command)
    }

    /// Synchronously reserves an in-flight cancellation identity before spawning
    /// an async task so an immediately following cancel frame or disconnect can
    /// never race ahead of registration.
    pub(crate) fn reserve_inflight(
        &self,
        request_id: &str,
        operation: &str,
        command: bool,
    ) -> Result<ReservedInflight, Box<DriverResponse>> {
        let (cancel, cancelled) = watch::channel(false);
        {
            let mut inflight = self.inflight();
            if inflight.contains_key(request_id) {
                return Err(Box::new(local_error(
                    Some(request_id.to_owned()),
                    Some(operation.to_owned()),
                    "RDB-DRIVER-0005",
                    "input",
                    "driver request identity is already in flight",
                    false,
                    "correct_request",
                )));
            }
            inflight.insert(
                request_id.to_owned(),
                InflightRequest {
                    cancel: cancel.clone(),
                    command,
                },
            );
        }
        Ok(ReservedInflight {
            registration: InflightRegistration {
                inflight: self.inflight.clone(),
                request_id: request_id.to_owned(),
                cancel,
            },
            cancelled,
        })
    }

    /// Executes one generated catalog operation with bounded admission and deadline.
    pub async fn invoke(&self, request: DriverRequest) -> DriverResponse {
        self.invoke_with_parent_cancellation(request, None, None)
            .await
    }

    pub(crate) async fn invoke_reserved(
        &self,
        request: DriverRequest,
        reserved: ReservedInflight,
    ) -> DriverResponse {
        self.invoke_with_parent_cancellation(request, None, Some(reserved))
            .await
    }

    async fn invoke_with_parent_cancellation(
        &self,
        request: DriverRequest,
        mut parent_cancelled: Option<watch::Receiver<bool>>,
        reserved: Option<ReservedInflight>,
    ) -> DriverResponse {
        let DriverRequest::Invoke {
            request_id,
            operation,
            input_schema_hash,
            input,
            options,
        } = request
        else {
            return local_error(
                None,
                None,
                "RDB-DRIVER-0003",
                "input",
                "driver invocation is invalid",
                false,
                "correct_request",
            );
        };
        let Some(spec) = self.inner.catalog.operation(&operation).cloned() else {
            return local_error(
                Some(request_id),
                Some(operation),
                "RDB-DRIVER-0004",
                "authorization",
                "operation is absent from the exact generated catalog",
                false,
                "regenerate_bindings",
            );
        };
        let matches_schema_or_plan = input_schema_hash == spec.input_schema_hash()
            || spec.plan_hash_hex().as_deref() == Some(input_schema_hash.as_str())
            || (spec.kind() == OperationKind::VectorInspection
                && input_schema_hash == self.inner.catalog.contract_bundle_hash_hex());
        if !matches_schema_or_plan {
            return local_error(
                Some(request_id),
                Some(operation),
                "RDB-DRIVER-0002",
                "identity",
                "generated operation schema does not match",
                false,
                "regenerate_bindings",
            );
        }
        if reserved.as_ref().is_some_and(|r| *r.cancelled.borrow()) {
            return local_error(
                Some(request_id),
                Some(operation),
                "RDB-APP-0002",
                "control",
                "application request was cancelled before submission",
                false,
                "none",
            );
        }
        if parent_cancelled.as_ref().is_some_and(|rx| *rx.borrow()) {
            return local_error(
                Some(request_id),
                Some(operation),
                "RDB-APP-0002",
                "control",
                "application batch was cancelled",
                false,
                "none",
            );
        }
        let permit = match self.inner.pool.try_admit() {
            Ok(permit) => permit,
            Err(_) => {
                return local_error(
                    Some(request_id),
                    Some(operation),
                    "RDB-CAPACITY-0101",
                    "capacity",
                    "driver host is over capacity",
                    false,
                    "retry_later",
                );
            }
        };
        let submits_command = spec.submits_command();
        let ReservedInflight {
            registration: _registration,
            mut cancelled,
        } = match reserved {
            Some(reserved) => reserved,
            None => match self.reserve_inflight(&request_id, &operation, submits_command) {
                Ok(reserved) => reserved,
                Err(error) => return *error,
            },
        };
        if *cancelled.borrow() {
            return local_error(
                Some(request_id),
                Some(operation),
                "RDB-APP-0002",
                "control",
                "application request was cancelled before submission",
                false,
                "none",
            );
        }
        let deadline = invocation_deadline(
            spec.kind(),
            spec.reactive_action(),
            Duration::from_millis(options.deadline_millis),
        );
        let execution = self.execute(request_id.clone(), &spec, input, options, permit);
        let response = tokio::select! {
            biased;
            () = wait_cancelled(&mut cancelled) => {
                local_error(Some(request_id.clone()), Some(operation.clone()), "RDB-APP-0002", "control", "application request was cancelled", submits_command, if submits_command { "resolve_with_same_idempotency_key" } else { "none" })
            },
            () = async {
                match parent_cancelled.as_mut() {
                    Some(cancelled) => wait_cancelled(cancelled).await,
                    None => std::future::pending().await,
                }
            } => {
                local_error(Some(request_id.clone()), Some(operation.clone()), "RDB-APP-0002", "control", "application batch was cancelled", submits_command, if submits_command { "resolve_with_same_idempotency_key" } else { "none" })
            },
            result = tokio::time::timeout(deadline, execution) => match result {
                Ok(response) => response,
                Err(_) => local_error(Some(request_id.clone()), Some(operation.clone()), "RDB-APP-0003", "control", "application request deadline elapsed", submits_command, if submits_command { "resolve_with_same_idempotency_key" } else { "retry" }),
            },
        };
        response
    }

    /// Cancels one exact in-flight local request without claiming a command did not commit.
    pub async fn cancel(&self, request_id: String, target_request_id: String) -> DriverResponse {
        let (terminal, uncertain) = {
            let inflight = self.inflight();
            match inflight.get(&target_request_id) {
                Some(target) => {
                    target.cancel.send_replace(true);
                    (false, target.command)
                }
                None => (true, false),
            }
        };
        DriverResponse::Cancelled {
            request_id,
            target_request_id,
            terminal,
            outcome_uncertain: uncertain,
        }
    }

    /// Cancels every in-flight operation registered on this isolated socket session.
    pub(crate) fn cancel_all_inflight(&self) {
        let inflight = self.inflight();
        for target in inflight.values() {
            target.cancel.send_replace(true);
        }
    }

    /// Executes independently idempotent generated commands with bounded
    /// concurrency and a contiguous resume checkpoint.
    pub async fn batch(&self, request: DriverRequest) -> DriverResponse {
        self.batch_inner(request, None).await
    }

    pub(crate) async fn batch_reserved(
        &self,
        request: DriverRequest,
        reserved: ReservedInflight,
    ) -> DriverResponse {
        self.batch_inner(request, Some(reserved)).await
    }

    async fn batch_inner(
        &self,
        request: DriverRequest,
        reserved: Option<ReservedInflight>,
    ) -> DriverResponse {
        let DriverRequest::Batch {
            request_id,
            operation,
            input_schema_hash,
            items,
            concurrency,
            checkpoint,
            options,
        } = request
        else {
            return local_error(
                None,
                None,
                "RDB-DRIVER-0003",
                "input",
                "driver batch is invalid",
                false,
                "correct_request",
            );
        };
        let Some(spec) = self.inner.catalog.operation(&operation) else {
            return local_error(
                Some(request_id),
                Some(operation),
                "RDB-DRIVER-0004",
                "authorization",
                "operation is absent from the exact generated catalog",
                false,
                "regenerate_bindings",
            );
        };
        if spec.kind() != OperationKind::Command
            || (input_schema_hash != spec.input_schema_hash()
                && spec.plan_hash_hex().as_deref() != Some(input_schema_hash.as_str()))
        {
            return local_error(
                Some(request_id),
                Some(operation),
                "RDB-DRIVER-0002",
                "identity",
                "generated command schema does not match",
                false,
                "regenerate_bindings",
            );
        }
        let total = match u32::try_from(items.len()) {
            Ok(value) => value,
            Err(_) => {
                return local_error(
                    Some(request_id),
                    Some(operation),
                    "RDB-INPUT-0101",
                    "input",
                    "application input is invalid",
                    false,
                    "correct_request",
                );
            }
        };
        let ReservedInflight {
            registration: _registration,
            mut cancelled,
        } = match reserved {
            Some(reserved) => reserved,
            None => match self.reserve_inflight(&request_id, &operation, true) {
                Ok(reserved) => reserved,
                Err(error) => return *error,
            },
        };
        let limit = usize::try_from(concurrency).unwrap_or(1).max(1);
        let mut tasks = tokio::task::JoinSet::new();
        let prefix = request_id.chars().take(96).collect::<String>();
        let mut pending = items
            .into_iter()
            .enumerate()
            .skip(usize::try_from(checkpoint).unwrap_or(usize::MAX));
        let mut completed = BTreeMap::new();
        let mut dispatched = BTreeSet::new();
        let mut batch_cancelled = false;

        loop {
            if *cancelled.borrow_and_update() {
                batch_cancelled = true;
                break;
            }
            while tasks.len() < limit {
                if *cancelled.borrow_and_update() {
                    batch_cancelled = true;
                    break;
                }
                let Some((index, input)) = pending.next() else {
                    break;
                };
                dispatched.insert(index);
                let host = self.clone();
                let operation = operation.clone();
                let input_schema_hash = input_schema_hash.clone();
                let options = options.clone();
                let item_cancelled = cancelled.clone();
                let item_request_id = format!("{prefix}.{index}");
                tasks.spawn(async move {
                    let response = host
                        .invoke_with_parent_cancellation(
                            DriverRequest::Invoke {
                                request_id: item_request_id,
                                operation,
                                input_schema_hash,
                                input,
                                options,
                            },
                            Some(item_cancelled),
                            None,
                        )
                        .await;
                    (index, response)
                });
            }
            if batch_cancelled || tasks.is_empty() {
                break;
            }
            tokio::select! {
                biased;
                () = wait_cancelled(&mut cancelled) => {
                    batch_cancelled = true;
                    break;
                }
                joined = tasks.join_next() => {
                    if let Some(Ok((index, response))) = joined {
                        dispatched.remove(&index);
                        completed.insert(index, response);
                    }
                }
            }
        }
        if batch_cancelled {
            tasks.abort_all();
            while let Some(joined) = tasks.join_next().await {
                if let Ok((index, response)) = joined {
                    dispatched.remove(&index);
                    completed.insert(index, response);
                }
            }
        }
        let checkpoint_usize = usize::try_from(checkpoint).unwrap_or(0);
        let total_usize = usize::try_from(total).unwrap_or(0);
        for index in checkpoint_usize..total_usize {
            let was_dispatched = dispatched.contains(&index);
            completed.entry(index).or_insert_with(|| {
                if batch_cancelled && !was_dispatched {
                    local_error(
                        Some(format!("{prefix}.{index}")),
                        Some(operation.clone()),
                        "RDB-APP-0002",
                        "control",
                        "application batch was cancelled before submission",
                        false,
                        "none",
                    )
                } else {
                    DriverResponse::Error {
                        request_id: Some(format!("{prefix}.{index}")),
                        code: "RDB-UNCERTAIN-0101".to_owned(),
                        category: "uncertainty".to_owned(),
                        operation: Some(operation.clone()),
                        symbol_path: Vec::new(),
                        authorization_diagnostic: None,
                        idempotency_diagnostic: None,
                        resource: None,
                        contract_lineage: None,
                        contract_version: None,
                        trace_id: None,
                        incident_id: None,
                        message: "the RiffDB driver batch item terminated unexpectedly".to_owned(),
                        retryability: "not_retryable".to_owned(),
                        recovery_action: "resolve_with_same_idempotency_key".to_owned(),
                        outcome_uncertain: true,
                    }
                }
            });
        }
        let mut next = usize::try_from(checkpoint).unwrap_or(0);
        while completed
            .get(&next)
            .is_some_and(|response| matches!(response, DriverResponse::Result { .. }))
        {
            next += 1;
        }
        let items = completed
            .into_iter()
            .filter_map(|(index, response)| {
                let index = u32::try_from(index).ok()?;
                let outcome = match response {
                    DriverResponse::Result {
                        value,
                        application_head,
                        cursor,
                        replayed,
                        ..
                    } => DriverBatchOutcome::Result {
                        value,
                        commit_sequence: application_head,
                        outcome_uri: cursor,
                        replayed,
                    },
                    DriverResponse::Error {
                        code,
                        category,
                        operation,
                        symbol_path,
                        authorization_diagnostic,
                        idempotency_diagnostic,
                        resource,
                        contract_lineage,
                        contract_version,
                        trace_id,
                        incident_id,
                        message,
                        recovery_action,
                        outcome_uncertain,
                        ..
                    } => DriverBatchOutcome::Error {
                        code,
                        category,
                        operation,
                        symbol_path,
                        authorization_diagnostic,
                        idempotency_diagnostic,
                        resource,
                        contract_lineage,
                        contract_version,
                        trace_id,
                        incident_id,
                        message,
                        recovery_action,
                        outcome_uncertain,
                    },
                    _ => DriverBatchOutcome::Error {
                        code: "RDB-PROTOCOL-0101".to_owned(),
                        category: "protocol".to_owned(),
                        operation: Some(operation.clone()),
                        symbol_path: Vec::new(),
                        authorization_diagnostic: None,
                        idempotency_diagnostic: None,
                        resource: None,
                        contract_lineage: None,
                        contract_version: None,
                        trace_id: None,
                        incident_id: None,
                        message: "the RiffDB peer returned an invalid application response"
                            .to_owned(),
                        recovery_action: "contact_operator".to_owned(),
                        outcome_uncertain: true,
                    },
                };
                Some(DriverBatchItem { index, outcome })
            })
            .collect();
        DriverResponse::BatchResult {
            request_id,
            items,
            checkpoint: u32::try_from(next).unwrap_or(total),
            total,
        }
    }

    async fn execute(
        &self,
        request_id: String,
        spec: &OperationSpec,
        input: BTreeMap<String, DriverValue>,
        options: InvokeOptions,
        _permit: OwnedSemaphorePermit,
    ) -> DriverResponse {
        let application_input = match input
            .into_iter()
            .map(|(name, value)| Ok((name, lower_value(value)?)))
            .collect::<Result<BTreeMap<_, _>, DriverHostError>>()
        {
            Ok(input) => input,
            Err(_) => {
                return local_error(
                    Some(request_id),
                    Some(spec.public_name().to_owned()),
                    "RDB-INPUT-0101",
                    "input",
                    "application input is invalid",
                    false,
                    "correct_request",
                );
            }
        };
        let metadata = match self.inner.current_metadata() {
            Ok(metadata) => metadata,
            Err(_) => {
                return local_error(
                    Some(request_id),
                    Some(spec.public_name().to_owned()),
                    "RDB-AUTH-0001",
                    "authentication",
                    "application credential is unavailable or unsafe",
                    false,
                    "reauthenticate",
                );
            }
        };
        let mut client = self.inner.pool.select();
        match spec.kind() {
            OperationKind::Command => {
                if options.accept_compact_result || options.accept_packed_result {
                    return local_error(
                        Some(request_id),
                        Some(spec.public_name().to_owned()),
                        "RDB-INPUT-0101",
                        "input",
                        "application input is invalid",
                        false,
                        "correct_request",
                    );
                }
                // A saga get, await, cancel, or resume acts on an instance that
                // is already pinned: it carries no contract version and answers
                // with the instance's identity (`ADR-0409` Amendment 1).
                let expected_version =
                    (!crate::protocol_core::is_saga_by_identity_input(&application_input))
                        .then(|| self.inner.catalog.contract_version());
                let command = match ApplicationCommand::new(
                    spec.symbol(),
                    expected_version,
                    application_input,
                ) {
                    Ok(command) => command,
                    Err(error) => return application_error(request_id, spec, error, true),
                };
                let attempts = AttemptBudget::new(options.maximum_attempts)
                    .expect("protocol checked nonzero attempt bound");
                match crate::dispatch_command(&mut client, &metadata, command, attempts, None).await
                {
                    Ok(result) => {
                        let mut fields = match result.outcome_value.map(raise_value) {
                            Some(DriverValue::Record(fields)) => fields,
                            Some(value) => BTreeMap::from([("value".to_owned(), value)]),
                            None => BTreeMap::new(),
                        };
                        if let Some(outcome) = result.outcome {
                            if fields.contains_key("outcome") {
                                return application_error(
                                    request_id,
                                    spec,
                                    ApplicationClientError::InvalidResponse,
                                    true,
                                );
                            }
                            fields.insert("outcome".to_owned(), DriverValue::Enum(outcome));
                        }
                        DriverResponse::Result {
                            request_id,
                            value: DriverValue::Record(fields),
                            application_head: result.commit_sequence,
                            cursor: result.outcome_uri,
                            disposition: None,
                            replayed: result.replayed,
                        }
                    }
                    Err(error) => application_error(request_id, spec, error, true),
                }
            }
            OperationKind::Query => {
                let accept_compact_result = options.accept_compact_result;
                let accept_packed_result = options.accept_packed_result;
                let contract = ApplicationContract::Exact {
                    lineage: self.inner.catalog.contract_lineage().to_owned(),
                    version: self.inner.catalog.contract_version(),
                    bundle_hash: Some(self.inner.catalog.contract_bundle_hash()),
                };
                let attempts = AttemptBudget::new(options.maximum_attempts)
                    .expect("protocol checked nonzero attempt bound");
                let mut query_options = QueryOptions::new().with_maximum_attempts(attempts);
                if let Some(cursor) = options.cursor {
                    query_options = query_options.after(cursor);
                }
                if let Some(frontier) = options.read_after_commit {
                    query_options = query_options.read_after_commit(frontier);
                }
                if options.query_consistency
                    == Some(crate::protocol::DriverQueryConsistency::AdmissionHead)
                {
                    query_options = query_options.at_least_admission_head();
                }
                let query = NamedQuery::new(
                    contract,
                    spec.symbol(),
                    spec.module_hash(),
                    application_input,
                    None,
                )
                .and_then(|query| {
                    let query = spec
                        .plan_hash()
                        .map_or(query.clone(), |hash| query.expect_plan_hash(hash));
                    let query = if accept_packed_result {
                        query.accept_packed_result_v1()
                    } else {
                        query
                    };
                    query.with_options(query_options)
                });
                let query = match query {
                    Ok(query) => query,
                    Err(error) => return application_error(request_id, spec, error, false),
                };
                // The caller's invocation deadline bounds the routed query and
                // any server-side freshness wait (sent as `grpc-timeout`).
                let metadata = std::time::Instant::now()
                    .checked_add(Duration::from_millis(options.deadline_millis))
                    .map_or_else(
                        || metadata.clone(),
                        |deadline| metadata.clone().with_request_deadline(deadline),
                    );
                if accept_compact_result || accept_packed_result {
                    match crate::dispatch_named_query(&mut client, &metadata, query, true).await {
                        Ok(crate::QueryDispatchResult::Wire(response))
                            if response.selected_result_encoding
                                == app_v1::NamedResultEncoding::PackedV1 as i32
                                && accept_packed_result =>
                        {
                            let packed = match response.packed_result {
                                Some(packed)
                                    if response.fields.is_empty()
                                        && response.compact_result.is_none() =>
                                {
                                    packed
                                }
                                _ => {
                                    return application_error(
                                        request_id,
                                        spec,
                                        ApplicationClientError::InvalidResponse,
                                        false,
                                    );
                                }
                            };
                            DriverResponse::PackedQueryResult {
                                request_id,
                                outcome: response.outcome,
                                result_name: packed.name,
                                entity: packed.entity,
                                fields: packed.fields,
                                row_count: packed.row_count,
                                columns: packed
                                    .columns
                                    .into_iter()
                                    .map(|column| DriverPackedColumn {
                                        data: BASE64.encode(column.data),
                                        offsets: column.offsets,
                                    })
                                    .collect(),
                                application_head: response.application_head,
                                cursor: response.next_cursor,
                            }
                        }
                        Ok(crate::QueryDispatchResult::Wire(response))
                            if response.selected_result_encoding
                                == app_v1::NamedResultEncoding::CompactV1 as i32 =>
                        {
                            let compact = match response.compact_result {
                                Some(compact) if response.fields.is_empty() => compact,
                                _ => {
                                    return application_error(
                                        request_id,
                                        spec,
                                        ApplicationClientError::InvalidResponse,
                                        false,
                                    );
                                }
                            };
                            let rows = compact
                                .rows
                                .into_iter()
                                .map(|row| {
                                    row.values
                                        .into_iter()
                                        .map(|value| {
                                            raise_wire_value(value).map(raise_value).map_err(|_| ())
                                        })
                                        .collect::<Result<Vec<_>, _>>()
                                })
                                .collect::<Result<Vec<_>, _>>();
                            let rows = match rows {
                                Ok(rows) => rows,
                                Err(()) => {
                                    return application_error(
                                        request_id,
                                        spec,
                                        ApplicationClientError::InvalidResponse,
                                        false,
                                    );
                                }
                            };
                            DriverResponse::CompactQueryResult {
                                request_id,
                                outcome: response.outcome,
                                result_name: compact.name,
                                entity: compact.entity,
                                fields: compact.fields,
                                rows,
                                application_head: response.application_head,
                                cursor: response.next_cursor,
                            }
                        }
                        Ok(crate::QueryDispatchResult::Wire(response)) => {
                            match raise_wire_query_result(response) {
                                Ok(result) => legacy_query_response(request_id, result),
                                Err(error) => application_error(request_id, spec, error, false),
                            }
                        }
                        Ok(crate::QueryDispatchResult::Records(_)) => application_error(
                            request_id,
                            spec,
                            ApplicationClientError::InvalidResponse,
                            false,
                        ),
                        Err(error) => application_error(request_id, spec, error, false),
                    }
                } else {
                    match crate::dispatch_named_query(&mut client, &metadata, query, false).await {
                        Ok(crate::QueryDispatchResult::Records(result)) => {
                            legacy_query_response(request_id, result)
                        }
                        Ok(crate::QueryDispatchResult::Wire(_)) => application_error(
                            request_id,
                            spec,
                            ApplicationClientError::InvalidResponse,
                            false,
                        ),
                        Err(error) => application_error(request_id, spec, error, false),
                    }
                }
            }
            OperationKind::VectorInspection => {
                if options.accept_compact_result
                    || options.read_after_commit.is_some()
                    || options.query_consistency.is_some()
                {
                    return local_error(
                        Some(request_id),
                        Some(spec.public_name().to_owned()),
                        "RDB-INPUT-0101",
                        "input",
                        "application input is invalid",
                        false,
                        "correct_request",
                    );
                }
                let target = match spec.vector_target() {
                    Some(target) => target,
                    None => {
                        return application_error(
                            request_id,
                            spec,
                            ApplicationClientError::InvalidResponse,
                            false,
                        );
                    }
                };
                let mut input = application_input;
                let partition = match input.remove("partition") {
                    Some(value) => value,
                    None => {
                        return application_error(
                            request_id,
                            spec,
                            ApplicationClientError::InvalidInput,
                            false,
                        );
                    }
                };
                let limit = match input.remove("limit") {
                    Some(ApplicationValue::U64(value)) => match u32::try_from(value) {
                        Ok(value) if (1..=500).contains(&value) => value,
                        _ => {
                            return application_error(
                                request_id,
                                spec,
                                ApplicationClientError::InvalidInput,
                                false,
                            );
                        }
                    },
                    _ => {
                        return application_error(
                            request_id,
                            spec,
                            ApplicationClientError::InvalidInput,
                            false,
                        );
                    }
                };
                if !input.is_empty() {
                    return application_error(
                        request_id,
                        spec,
                        ApplicationClientError::InvalidInput,
                        false,
                    );
                }
                let kind = match target.kind() {
                    VectorInspectionKind::Staleness => VectorStateInspectionKind::Stale,
                    VectorInspectionKind::ModelVersions => VectorStateInspectionKind::OutdatedModel,
                };
                let mut inspection = VectorStateInspection::new(
                    ApplicationContract::Exact {
                        lineage: self.inner.catalog.contract_lineage().to_owned(),
                        version: self.inner.catalog.contract_version(),
                        bundle_hash: Some(self.inner.catalog.contract_bundle_hash()),
                    },
                    target.entity(),
                    target.field(),
                    partition,
                    kind,
                    limit,
                );
                if let Some(cursor) = options.cursor {
                    let cursor = match BASE64.decode(cursor) {
                        Ok(cursor) => cursor,
                        Err(_) => {
                            return application_error(
                                request_id,
                                spec,
                                ApplicationClientError::InvalidInput,
                                false,
                            );
                        }
                    };
                    inspection = inspection.after(cursor);
                }
                match client.inspect_vector_state(inspection, &metadata).await {
                    Ok(result) => vector_inspection_response(request_id, result),
                    Err(error) => application_error(request_id, spec, error, false),
                }
            }
            OperationKind::Reactive => {
                if options.accept_compact_result {
                    return local_error(
                        Some(request_id),
                        Some(spec.public_name().to_owned()),
                        "RDB-INPUT-0101",
                        "input",
                        "application input is invalid",
                        false,
                        "correct_request",
                    );
                }
                self.execute_reactive(
                    request_id,
                    spec,
                    application_input,
                    options,
                    &mut client,
                    &metadata,
                )
                .await
            }
        }
    }

    async fn execute_reactive(
        &self,
        request_id: String,
        spec: &OperationSpec,
        mut input: BTreeMap<String, ApplicationValue>,
        options: InvokeOptions,
        client: &mut StableApplicationClient,
        metadata: &CallMetadata,
    ) -> DriverResponse {
        let parameters = match take_record(&mut input, "parameters") {
            Ok(value) => value,
            Err(error) => return application_error(request_id, spec, error, false),
        };
        let module_hash = match spec.module_hash() {
            Some(value) => value,
            None => {
                return local_error(
                    Some(request_id),
                    Some(spec.public_name().to_owned()),
                    "RDB-DRIVER-0002",
                    "identity",
                    "generated reactive identity does not match",
                    false,
                    "regenerate_bindings",
                );
            }
        };
        let operation =
            match ApplicationReactiveOperation::new(module_hash, spec.symbol(), parameters) {
                Ok(value) => value,
                Err(error) => return application_error(request_id, spec, error, false),
            };
        let action = spec.reactive_action().unwrap_or_default();
        let result: Result<(DriverValue, Option<u64>, Option<String>), ApplicationClientError> =
            async {
                match (spec.reactive_kind(), action) {
                    (Some(ReactiveKind::Stream), "next") => {
                        let consumer =
                            consumer(operation, take_string(&mut input, "consumer_name")?)?;
                        let batch_limit = take_bounded_u64(&mut input, "batch_limit", 1, 1, 64)?;
                        let in_flight_limit =
                            take_bounded_u64(&mut input, "in_flight_limit", 16, 1, 64)?;
                        let lease_seconds =
                            take_bounded_u64(&mut input, "lease_seconds", 60, 5, 900)?;
                        let wait = options
                            .deadline_millis
                            .saturating_mul(1_000_000)
                            .min(30_000_000_000);
                        let batch = client
                            .consume_event_stream(
                                &consumer,
                                EventConsumerOptions {
                                    batch_limit: u32::try_from(batch_limit)
                                        .map_err(|_| ApplicationClientError::InvalidInput)?,
                                    in_flight_limit: u32::try_from(in_flight_limit)
                                        .map_err(|_| ApplicationClientError::InvalidInput)?,
                                    lease_seconds,
                                    maximum_wait_nanos: wait,
                                },
                                metadata,
                            )
                            .await?;
                        Ok((raise_event_batch(batch), None, None))
                    }
                    (Some(ReactiveKind::Stream), "ack") => {
                        let consumer =
                            consumer(operation, take_string(&mut input, "consumer_name")?)?;
                        let evidence = take_leases(&mut input)?;
                        let answers = client
                            .acknowledge_event_leases(&consumer, &evidence, metadata)
                            .await?;
                        Ok((acknowledgements(answers), None, None))
                    }
                    (Some(ReactiveKind::Stream), "nack") => {
                        let consumer =
                            consumer(operation, take_string(&mut input, "consumer_name")?)?;
                        let evidence = take_lease(&mut input)?;
                        let retry_delay_nanos = take_bounded_u64(
                            &mut input,
                            "retry_delay_nanos",
                            0,
                            0,
                            300_000_000_000,
                        )?;
                        let outcome = client
                            .negative_acknowledge_event_lease(
                                &consumer,
                                &evidence,
                                retry_delay_nanos,
                                metadata,
                            )
                            .await?;
                        Ok((mutation_result(outcome), None, None))
                    }
                    (Some(ReactiveKind::Stream), "seek") => {
                        let consumer =
                            consumer(operation, take_string(&mut input, "consumer_name")?)?;
                        let checkpoint = parse_checkpoint(&take_string(&mut input, "checkpoint")?)?;
                        let outcome = client
                            .seek_event_consumer(&consumer, checkpoint, metadata)
                            .await?;
                        Ok((mutation_result(outcome), None, None))
                    }
                    (Some(ReactiveKind::Stream), "status") => {
                        let consumer =
                            consumer(operation, take_string(&mut input, "consumer_name")?)?;
                        let status = client.event_consumer_status(&consumer, metadata).await?;
                        Ok((
                            status
                                .map(raise_consumer_public_status)
                                .unwrap_or(DriverValue::Null),
                            None,
                            None,
                        ))
                    }
                    (Some(ReactiveKind::Subscription), "next") => {
                        let consumer =
                            consumer(operation, take_string(&mut input, "consumer_name")?)?;
                        let wait = options
                            .deadline_millis
                            .saturating_mul(1_000_000)
                            .min(30_000_000_000);
                        let batch = client
                            .consume_contextual_subscription(&consumer, wait, metadata)
                            .await?;
                        Ok((raise_contextual_batch(batch), None, None))
                    }
                    (Some(ReactiveKind::Subscription), "ack")
                    | (Some(ReactiveKind::Subscription), "nack") => {
                        let consumer =
                            consumer(operation, take_string(&mut input, "consumer_name")?)?;
                        let evidence = take_lease(&mut input)?;
                        let outcome = if action == "ack" {
                            client
                                .acknowledge_contextual_lease(&consumer, &evidence, metadata)
                                .await?
                        } else {
                            let retry_delay_nanos = take_bounded_u64(
                                &mut input,
                                "retry_delay_nanos",
                                0,
                                0,
                                300_000_000_000,
                            )?;
                            client
                                .negative_acknowledge_contextual_lease(
                                    &consumer,
                                    &evidence,
                                    retry_delay_nanos,
                                    metadata,
                                )
                                .await?
                        };
                        Ok((mutation_result(outcome), None, None))
                    }
                    (Some(ReactiveKind::Subscription), "status") => {
                        let consumer =
                            consumer(operation, take_string(&mut input, "consumer_name")?)?;
                        let status = client
                            .contextual_subscription_status(&consumer, metadata)
                            .await?;
                        Ok((
                            status
                                .map(raise_consumer_public_status)
                                .unwrap_or(DriverValue::Null),
                            None,
                            None,
                        ))
                    }
                    (Some(ReactiveKind::Subscription), action) if action.starts_with("react_") => {
                        let consumer =
                            consumer(operation, take_string(&mut input, "consumer_name")?)?;
                        let reaction = spec
                            .reaction()
                            .ok_or(ApplicationClientError::InvalidInput)?;
                        let token =
                            take_string(&mut input, "causation_token").and_then(|value| {
                                BASE64
                                    .decode(value)
                                    .map_err(|_| ApplicationClientError::InvalidInput)
                            })?;
                        let reaction = ApplicationContextualReaction::checked(
                            reaction.name(),
                            reaction.command_name(),
                            reaction.command_id(),
                            token,
                        )?;
                        let command = ApplicationCommand::new(
                            reaction.command_name.clone(),
                            Some(self.inner.catalog.contract_version()),
                            take_record(&mut input, "input")?,
                        )?;
                        let result = client
                            .execute_contextual_reaction(&consumer, &reaction, command, metadata)
                            .await?;
                        let mut fields = match result.outcome_value.map(raise_value) {
                            Some(DriverValue::Record(fields)) => fields,
                            Some(value) => BTreeMap::from([("value".to_owned(), value)]),
                            None => BTreeMap::new(),
                        };
                        if let Some(outcome) = result.outcome {
                            if fields.contains_key("outcome") {
                                return Err(ApplicationClientError::InvalidResponse);
                            }
                            fields.insert("outcome".to_owned(), DriverValue::Enum(outcome));
                        }
                        Ok((
                            DriverValue::Record(fields),
                            result.commit_sequence,
                            result.outcome_uri,
                        ))
                    }
                    (Some(ReactiveKind::Watch), "watch") => {
                        let cursor = match input.remove("cursor") {
                            Some(ApplicationValue::String(value)) => {
                                Some(LiveQueryCursor::from_standard_base64(&value)?)
                            }
                            Some(ApplicationValue::Null) | None => options
                                .cursor
                                .map(|value| LiveQueryCursor::from_standard_base64(&value))
                                .transpose()?,
                            _ => return Err(ApplicationClientError::InvalidInput),
                        };
                        if let Some(ref resume_cursor) = cursor
                            && let Some(mut stream) =
                                self.inner.take_watch(&operation, resume_cursor)
                            && let Some(update) = stream.message().await?
                        {
                            let (value, head, next_cursor) = raise_live_update(update);
                            if let Some(ref next) = next_cursor
                                && let Ok(parsed) = LiveQueryCursor::from_standard_base64(next)
                            {
                                self.inner.store_watch(operation, parsed, stream);
                            }
                            return Ok((value, head, next_cursor));
                        }
                        let mut stream = client
                            .watch_named_query(&operation, cursor, metadata)
                            .await?;
                        let update = stream
                            .message()
                            .await?
                            .ok_or(ApplicationClientError::InvalidResponse)?;
                        let (value, head, next_cursor) = raise_live_update(update);
                        if let Some(ref next) = next_cursor
                            && let Ok(parsed) = LiveQueryCursor::from_standard_base64(next)
                        {
                            self.inner.store_watch(operation, parsed, stream);
                        }
                        Ok((value, head, next_cursor))
                    }
                    _ => Err(ApplicationClientError::InvalidInput),
                }
            }
            .await;
        match result {
            Ok((value, application_head, cursor)) => DriverResponse::Result {
                request_id,
                value,
                application_head,
                cursor,
                disposition: None,
                replayed: false,
            },
            Err(error) => application_error(request_id, spec, error, spec.submits_command()),
        }
    }
}

#[doc(hidden)]
pub fn command_result_to_driver_response(
    request_id: String,
    operation: &str,
    result: ApplicationCommandResult,
) -> DriverResponse {
    let mut fields = match result.outcome_value.map(raise_value) {
        Some(DriverValue::Record(fields)) => fields,
        Some(value) => BTreeMap::from([("value".to_owned(), value)]),
        None => BTreeMap::new(),
    };
    if let Some(outcome) = result.outcome {
        if fields.contains_key("outcome") {
            return application_error_response(
                request_id,
                operation,
                ApplicationClientError::InvalidResponse,
                true,
            );
        }
        fields.insert("outcome".to_owned(), DriverValue::Enum(outcome));
    }
    DriverResponse::Result {
        request_id,
        value: DriverValue::Record(fields),
        application_head: result.commit_sequence,
        cursor: result.outcome_uri,
        disposition: None,
        replayed: result.replayed,
    }
}

#[doc(hidden)]
pub fn query_dispatch_to_driver_response(
    request_id: String,
    operation: &str,
    result: Result<crate::QueryDispatchResult, ApplicationClientError>,
    accept_compact_or_packed: bool,
    accept_packed_result: bool,
) -> DriverResponse {
    if accept_compact_or_packed {
        match result {
            Ok(crate::QueryDispatchResult::Wire(response))
                if response.selected_result_encoding
                    == app_v1::NamedResultEncoding::PackedV1 as i32
                    && accept_packed_result =>
            {
                let packed = match response.packed_result {
                    Some(packed)
                        if response.fields.is_empty() && response.compact_result.is_none() =>
                    {
                        packed
                    }
                    _ => {
                        return application_error_response(
                            request_id,
                            operation,
                            ApplicationClientError::InvalidResponse,
                            false,
                        );
                    }
                };
                DriverResponse::PackedQueryResult {
                    request_id,
                    outcome: response.outcome,
                    result_name: packed.name,
                    entity: packed.entity,
                    fields: packed.fields,
                    row_count: packed.row_count,
                    columns: packed
                        .columns
                        .into_iter()
                        .map(|column| DriverPackedColumn {
                            data: BASE64.encode(column.data),
                            offsets: column.offsets,
                        })
                        .collect(),
                    application_head: response.application_head,
                    cursor: response.next_cursor,
                }
            }
            Ok(crate::QueryDispatchResult::Wire(response))
                if response.selected_result_encoding
                    == app_v1::NamedResultEncoding::CompactV1 as i32 =>
            {
                let compact = match response.compact_result {
                    Some(compact) if response.fields.is_empty() => compact,
                    _ => {
                        return application_error_response(
                            request_id,
                            operation,
                            ApplicationClientError::InvalidResponse,
                            false,
                        );
                    }
                };
                let rows = compact
                    .rows
                    .into_iter()
                    .map(|row| {
                        row.values
                            .into_iter()
                            .map(|value| raise_wire_value(value).map(raise_value).map_err(|_| ()))
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .collect::<Result<Vec<_>, _>>();
                let rows = match rows {
                    Ok(rows) => rows,
                    Err(()) => {
                        return application_error_response(
                            request_id,
                            operation,
                            ApplicationClientError::InvalidResponse,
                            false,
                        );
                    }
                };
                DriverResponse::CompactQueryResult {
                    request_id,
                    outcome: response.outcome,
                    result_name: compact.name,
                    entity: compact.entity,
                    fields: compact.fields,
                    rows,
                    application_head: response.application_head,
                    cursor: response.next_cursor,
                }
            }
            Ok(crate::QueryDispatchResult::Wire(response)) => {
                match raise_wire_query_result(response) {
                    Ok(result) => legacy_query_response(request_id, result),
                    Err(error) => application_error_response(request_id, operation, error, false),
                }
            }
            Ok(crate::QueryDispatchResult::Records(_)) => application_error_response(
                request_id,
                operation,
                ApplicationClientError::InvalidResponse,
                false,
            ),
            Err(error) => application_error_response(request_id, operation, error, false),
        }
    } else {
        match result {
            Ok(crate::QueryDispatchResult::Records(result)) => {
                legacy_query_response(request_id, result)
            }
            Ok(crate::QueryDispatchResult::Wire(_)) => application_error_response(
                request_id,
                operation,
                ApplicationClientError::InvalidResponse,
                false,
            ),
            Err(error) => application_error_response(request_id, operation, error, false),
        }
    }
}

#[doc(hidden)]
pub fn vector_inspection_response(
    request_id: String,
    result: VectorStateInspectionResult,
) -> DriverResponse {
    let (fields, application_head, cursor) = match result {
        VectorStateInspectionResult::StalenessSummary(summary) => (
            BTreeMap::from([
                (
                    "kind".to_owned(),
                    DriverValue::Enum("staleness_summary".to_owned()),
                ),
                (
                    "total_entities".to_owned(),
                    DriverValue::U64(summary.total_entities.to_string()),
                ),
                (
                    "stale_count".to_owned(),
                    DriverValue::U64(summary.stale_count.to_string()),
                ),
                (
                    "stale_entity_count_threshold".to_owned(),
                    DriverValue::U64(summary.stale_entity_count_threshold.to_string()),
                ),
                (
                    "slo_breached".to_owned(),
                    DriverValue::Bool(summary.slo_breached),
                ),
            ]),
            None,
            None,
        ),
        VectorStateInspectionResult::StaleEntities(page) => {
            let application_head = page.observed_frontier;
            let cursor = page.next_cursor;
            let items = page.items.into_iter().map(vector_staleness_item).collect();
            vector_inspection_page("stale_entities", items, application_head, cursor)
        }
        VectorStateInspectionResult::ModelVersionSummary(summary) => (
            BTreeMap::from([
                (
                    "kind".to_owned(),
                    DriverValue::Enum("model_version_summary".to_owned()),
                ),
                (
                    "current_count".to_owned(),
                    DriverValue::U64(summary.current_count.to_string()),
                ),
                (
                    "outdated_count".to_owned(),
                    DriverValue::U64(summary.outdated_count.to_string()),
                ),
            ]),
            None,
            None,
        ),
        VectorStateInspectionResult::OutdatedModelEntities(page) => {
            let application_head = page.observed_frontier;
            let cursor = page.next_cursor;
            let items = page
                .items
                .into_iter()
                .map(vector_model_version_item)
                .collect();
            vector_inspection_page("outdated_model_entities", items, application_head, cursor)
        }
    };
    DriverResponse::Result {
        request_id,
        value: DriverValue::Record(fields),
        application_head,
        cursor,
        disposition: None,
        replayed: false,
    }
}

fn vector_inspection_page(
    kind: &str,
    items: Vec<DriverValue>,
    application_head: Option<u64>,
    next_cursor: Option<Vec<u8>>,
) -> (BTreeMap<String, DriverValue>, Option<u64>, Option<String>) {
    let cursor = next_cursor.map(|cursor| BASE64.encode(cursor));
    (
        BTreeMap::from([
            ("kind".to_owned(), DriverValue::Enum(kind.to_owned())),
            ("items".to_owned(), DriverValue::List(items)),
            (
                "observed_frontier".to_owned(),
                application_head.map_or(DriverValue::Null, |value| {
                    DriverValue::U64(value.to_string())
                }),
            ),
        ]),
        application_head,
        cursor,
    )
}

fn vector_staleness_item(item: VectorStalenessItem) -> DriverValue {
    DriverValue::Record(BTreeMap::from([
        (
            "entity_key".to_owned(),
            DriverValue::Bytes(BASE64.encode(item.entity_key)),
        ),
        (
            "newest_source_write".to_owned(),
            DriverValue::U64(item.newest_source_write.to_string()),
        ),
        (
            "embedding_write".to_owned(),
            item.embedding_write.map_or(DriverValue::Null, |value| {
                DriverValue::U64(value.to_string())
            }),
        ),
    ]))
}

fn vector_model_version_item(item: VectorModelVersionItem) -> DriverValue {
    DriverValue::Record(BTreeMap::from([
        (
            "entity_key".to_owned(),
            DriverValue::Bytes(BASE64.encode(item.entity_key)),
        ),
        ("model".to_owned(), DriverValue::String(item.model)),
        (
            "model_version".to_owned(),
            DriverValue::String(item.model_version),
        ),
        (
            "embedding_write".to_owned(),
            DriverValue::U64(item.embedding_write.to_string()),
        ),
    ]))
}

fn legacy_query_response(
    request_id: String,
    result: riffdb_client_rust::NamedQueryResult,
) -> DriverResponse {
    let mut fields = BTreeMap::from([("outcome".to_owned(), DriverValue::Enum(result.outcome))]);
    for (name, field) in result.fields {
        let value = match field.cardinality {
            ApplicationCardinality::One | ApplicationCardinality::Maybe => field
                .records
                .into_iter()
                .next()
                .map(raise_record)
                .unwrap_or(DriverValue::Null),
            ApplicationCardinality::Many => {
                DriverValue::List(field.records.into_iter().map(raise_record).collect())
            }
        };
        fields.insert(name, value);
    }
    DriverResponse::Result {
        request_id,
        value: DriverValue::Record(fields),
        application_head: Some(result.application_head),
        cursor: result.next_cursor,
        disposition: Some(result.disposition.as_str().to_owned()),
        replayed: false,
    }
}

fn invocation_deadline(
    kind: OperationKind,
    reactive_action: Option<&str>,
    caller_wait: Duration,
) -> Duration {
    if kind == OperationKind::Reactive && reactive_action == Some("next") {
        caller_wait.saturating_add(REACTIVE_PROCESSING_ALLOWANCE)
    } else {
        caller_wait
    }
}

/// Closed host setup/runtime failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DriverHostError {
    /// One pool size or remote transport bound is invalid.
    InvalidConfiguration,
    /// The verified remote endpoint could not be reached.
    RemoteUnavailable,
    /// The authenticated remote database does not match the exact application lock.
    RemoteIdentityMismatch,
    /// The bounded local admission queue is full.
    Overloaded,
    /// A local typed value is malformed or out of range.
    InvalidValue,
}
impl fmt::Display for DriverHostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidConfiguration => "driver host configuration is invalid",
            Self::RemoteUnavailable => "driver remote endpoint is unavailable",
            Self::RemoteIdentityMismatch => "driver remote application identity does not match",
            Self::Overloaded => "driver host is over capacity",
            Self::InvalidValue => "driver application value is invalid",
        })
    }
}
impl std::error::Error for DriverHostError {}

fn application_error(
    request_id: String,
    spec: &OperationSpec,
    error: ApplicationClientError,
    command: bool,
) -> DriverResponse {
    application_error_response(request_id, spec.public_name(), error, command)
}

#[doc(hidden)]
pub fn application_error_response(
    request_id: String,
    operation: &str,
    error: ApplicationClientError,
    command: bool,
) -> DriverResponse {
    if let Some(semantic) = error.semantic_error() {
        let code = semantic.code();
        let context = semantic.context();
        let (contract_lineage, contract_version) = context
            .contract()
            .map_or((None, None), |(lineage, version)| {
                (Some(lineage.as_str().to_owned()), Some(version.get()))
            });
        return DriverResponse::Error {
            request_id: Some(request_id),
            code: code.as_str().to_owned(),
            category: code.category().as_str().to_owned(),
            operation: context
                .operation_symbol()
                .map(str::to_owned)
                .or_else(|| Some(operation.to_owned())),
            symbol_path: context.symbol_path().to_vec(),
            authorization_diagnostic: context
                .authorization_diagnostic()
                .map(|diagnostic| diagnostic.as_str().to_owned()),
            idempotency_diagnostic: context
                .idempotency_diagnostic()
                .map(|diagnostic| diagnostic.as_str().to_owned()),
            resource: semantic
                .execution_resource()
                .map(|resource| resource.as_str().to_owned()),
            contract_lineage,
            contract_version,
            trace_id: context.trace_id().map(|value| value.to_string()),
            incident_id: semantic.incident_id().map(ToString::to_string),
            message: semantic.safe_message().to_owned(),
            retryability: if matches!(
                code.recovery_action(),
                riffdb_errors::ApplicationRecoveryAction::Retry
            ) {
                "retryable"
            } else {
                "not_retryable"
            }
            .to_owned(),
            recovery_action: code.recovery_action().as_str().to_owned(),
            outcome_uncertain: code == riffdb_errors::ApplicationErrorCode::OutcomeUnknown,
        };
    }
    let (code, category, message, uncertain, recovery) = match &error {
        ApplicationClientError::InvalidInput => (
            "RDB-INPUT-0101",
            "input",
            "application input is invalid",
            false,
            "correct_request",
        ),
        ApplicationClientError::InvalidResponse => (
            "RDB-PROTOCOL-0101",
            "protocol",
            "the RiffDB peer returned an invalid application response",
            command,
            "contact_operator",
        ),
        ApplicationClientError::IdentifierUnavailable => (
            "RDB-INTERNAL-0001",
            "internal",
            "an internal error occurred",
            false,
            "contact_operator",
        ),
        ApplicationClientError::Client(riffdb_client_rust::ClientError::OutcomeUnknown(_)) => (
            "RDB-UNCERTAIN-0101",
            "uncertainty",
            "command outcome is not yet known",
            true,
            "resolve_with_same_idempotency_key",
        ),
        ApplicationClientError::Client(riffdb_client_rust::ClientError::Protocol(failure))
            if failure.kind()
                == riffdb_client_rust::ProtocolFailureKind::OutcomeRecoveryUnsupported =>
        {
            (
                crate::OUTCOME_RECOVERY_UNSUPPORTED_CODE,
                "protocol",
                riffdb_client_rust::OUTCOME_RECOVERY_UNSUPPORTED,
                true,
                "contact_operator",
            )
        }
        ApplicationClientError::Client(riffdb_client_rust::ClientError::DetailsFree(status)) => {
            match status {
                riffdb_client_rust::DetailsFreeStatus::Unauthenticated => (
                    "RDB-AUTH-0214",
                    "authorization",
                    "application operation is not authorized",
                    false,
                    "obtain_permission",
                ),
                riffdb_client_rust::DetailsFreeStatus::Cancelled => (
                    "RDB-APP-0002",
                    "control",
                    "application request was cancelled",
                    command,
                    if command {
                        "resolve_with_same_idempotency_key"
                    } else {
                        "none"
                    },
                ),
                riffdb_client_rust::DetailsFreeStatus::DeadlineExceeded => (
                    "RDB-APP-0003",
                    "control",
                    "application request deadline elapsed",
                    command,
                    if command {
                        "resolve_with_same_idempotency_key"
                    } else {
                        "retry"
                    },
                ),
                riffdb_client_rust::DetailsFreeStatus::ResponseTooLarge => (
                    "RDB-RESOURCE-0101",
                    "resource",
                    "application result exceeds the service limit",
                    false,
                    "correct_request",
                ),
                riffdb_client_rust::DetailsFreeStatus::EmergencyInternal => (
                    "RDB-INTERNAL-0001",
                    "internal",
                    "an internal error occurred",
                    command,
                    "contact_operator",
                ),
                riffdb_client_rust::DetailsFreeStatus::TransportUnavailable => (
                    "RDB-DRIVER-0101",
                    "transport",
                    "verified remote transport is unavailable",
                    command,
                    if command {
                        "resolve_with_same_idempotency_key"
                    } else {
                        "retry"
                    },
                ),
            }
        }
        ApplicationClientError::Client(client) if client.public_error().is_some() => {
            let public = client.public_error().expect("guarded");
            let code = public.application_code_hint().unwrap_or_else(|| {
                riffdb_errors::ApplicationErrorCode::from_public_kind(public.kind())
            });
            let authorization_diagnostic = (code
                == riffdb_errors::ApplicationErrorCode::AuthorizationDenied)
                .then(|| public.authorization_diagnostic())
                .flatten()
                .map(|diagnostic| diagnostic.as_str().to_owned());
            let idempotency_diagnostic = (code
                == riffdb_errors::ApplicationErrorCode::IdempotencyKeyReuse)
                .then(|| public.idempotency_diagnostic())
                .flatten()
                .map(|diagnostic| diagnostic.as_str().to_owned());
            let recovery_action = code.recovery_action().as_str();
            return DriverResponse::Error {
                request_id: Some(request_id),
                code: code.as_str().to_owned(),
                category: code.category().as_str().to_owned(),
                operation: Some(operation.to_owned()),
                symbol_path: Vec::new(),
                authorization_diagnostic,
                idempotency_diagnostic,
                resource: public
                    .execution_resource()
                    .map(|resource| resource.as_str().to_owned()),
                contract_lineage: None,
                contract_version: None,
                trace_id: None,
                incident_id: public.incident_id().map(ToString::to_string),
                message: crate::protocol_core::public_application_message(code, public).to_owned(),
                retryability: if recovery_action == "retry" || recovery_action == "retry_later" {
                    "retryable"
                } else {
                    "not_retryable"
                }
                .to_owned(),
                recovery_action: recovery_action.to_owned(),
                outcome_uncertain: command
                    && code == riffdb_errors::ApplicationErrorCode::OutcomeUnknown,
            };
        }
        ApplicationClientError::Client(
            riffdb_client_rust::ClientError::ConnectionFailure
            | riffdb_client_rust::ClientError::Tls(_),
        ) => (
            "RDB-DRIVER-0101",
            "transport",
            "verified remote transport is unavailable",
            command,
            if command {
                "resolve_with_same_idempotency_key"
            } else {
                "retry"
            },
        ),
        ApplicationClientError::Client(riffdb_client_rust::ClientError::Protocol(_)) => (
            "RDB-PROTOCOL-0101",
            "protocol",
            "the RiffDB peer returned an invalid application response",
            command,
            "contact_operator",
        ),
        ApplicationClientError::Client(riffdb_client_rust::ClientError::IdentifierGeneration(
            _,
        )) => (
            "RDB-INTERNAL-0001",
            "internal",
            "an internal error occurred",
            false,
            "contact_operator",
        ),
        ApplicationClientError::Client(
            riffdb_client_rust::ClientError::Application(_)
            | riffdb_client_rust::ClientError::Public(_),
        ) => unreachable!("handled by semantic/public guards"),
    };
    local_error(
        Some(request_id),
        Some(operation.to_owned()),
        code,
        category,
        message,
        uncertain,
        recovery,
    )
}

/// Closed code of a refused driver handshake (`ADR-0407` decision 3).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DriverErrorCode {
    /// `RDB-DRIVER-0001`: the first frame was not a handshake.
    HandshakeRequired,
    /// `RDB-DRIVER-0002`: the handshake names no unique served application.
    IdentityMismatch,
}

impl DriverErrorCode {
    /// The stable public code.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::HandshakeRequired => "RDB-DRIVER-0001",
            Self::IdentityMismatch => "RDB-DRIVER-0002",
        }
    }

    fn from_code(code: &str) -> Option<Self> {
        [Self::HandshakeRequired, Self::IdentityMismatch]
            .into_iter()
            .find(|candidate| candidate.as_str() == code)
    }
}

/// Closed handshake identity field that did not match the served target.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HandshakeIdentityField {
    /// `contract_lineage`
    ContractLineage,
    /// `contract_version`
    ContractVersion,
    /// `contract_bundle_hash`
    ContractBundleHash,
    /// `database`
    Database,
    /// `role`
    Role,
    /// `application_manifest_hash`
    ApplicationManifestHash,
    /// `operation_catalog_hash`
    OperationCatalogHash,
    /// `role_definition_hash`
    RoleDefinitionHash,
    /// `remote_identity_hash`
    RemoteIdentityHash,
}

impl HandshakeIdentityField {
    /// Every field, in the order a refusal lists them.
    pub const ALL: [Self; 9] = [
        Self::ContractLineage,
        Self::ContractVersion,
        Self::ContractBundleHash,
        Self::Database,
        Self::Role,
        Self::ApplicationManifestHash,
        Self::OperationCatalogHash,
        Self::RoleDefinitionHash,
        Self::RemoteIdentityHash,
    ];

    /// The handshake field's wire name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ContractLineage => "contract_lineage",
            Self::ContractVersion => "contract_version",
            Self::ContractBundleHash => "contract_bundle_hash",
            Self::Database => "database",
            Self::Role => "role",
            Self::ApplicationManifestHash => "application_manifest_hash",
            Self::OperationCatalogHash => "operation_catalog_hash",
            Self::RoleDefinitionHash => "role_definition_hash",
            Self::RemoteIdentityHash => "remote_identity_hash",
        }
    }

    const fn bit(self) -> u16 {
        1 << self as u16
    }
}

/// The closed set of mismatched handshake identity fields.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct HandshakeMismatch(u16);

impl HandshakeMismatch {
    /// Whether `field` did not match.
    #[must_use]
    pub const fn contains(self, field: HandshakeIdentityField) -> bool {
        self.0 & field.bit() != 0
    }

    /// The mismatched fields, in refusal order.
    pub fn fields(self) -> impl Iterator<Item = HandshakeIdentityField> {
        HandshakeIdentityField::ALL
            .into_iter()
            .filter(move |field| self.contains(*field))
    }
}

impl FromIterator<HandshakeIdentityField> for HandshakeMismatch {
    fn from_iter<I: IntoIterator<Item = HandshakeIdentityField>>(fields: I) -> Self {
        Self(fields.into_iter().fold(0, |bits, field| bits | field.bit()))
    }
}

const HANDSHAKE_REQUIRED_MESSAGE: &str = "driver handshake is required";
const IDENTITY_MISMATCH_MESSAGE: &str = "driver application identity does not match";
const AMBIGUOUS_TARGET_SUFFIX: &str =
    " (ambiguous target: specify database, role, and contract_version)";

/// A refused handshake in closed terms: no peer-supplied value, path or
/// payload. Its [`message`](Self::message) is the refusal text the peer
/// received.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct HandshakeRefusal {
    /// The refusal's code, when it is one of the closed handshake codes.
    pub code: Option<DriverErrorCode>,
    /// The identity fields that did not match the served target.
    pub mismatched: HandshakeMismatch,
    /// Whether the handshake matched more than one served target.
    pub ambiguous_target: bool,
}

impl HandshakeRefusal {
    /// The exact refusal message the peer received.
    #[must_use]
    pub fn message(&self) -> String {
        match self.code {
            Some(DriverErrorCode::HandshakeRequired) => HANDSHAKE_REQUIRED_MESSAGE.to_owned(),
            Some(DriverErrorCode::IdentityMismatch) if self.ambiguous_target => {
                format!("{IDENTITY_MISMATCH_MESSAGE}{AMBIGUOUS_TARGET_SUFFIX}")
            }
            Some(DriverErrorCode::IdentityMismatch) => {
                let fields = self
                    .mismatched
                    .fields()
                    .map(HandshakeIdentityField::as_str)
                    .collect::<Vec<_>>();
                if fields.is_empty() {
                    IDENTITY_MISMATCH_MESSAGE.to_owned()
                } else {
                    format!(
                        "{IDENTITY_MISMATCH_MESSAGE} (mismatched: {})",
                        fields.join(", ")
                    )
                }
            }
            None => String::new(),
        }
    }

    /// Classifies a refusal response this host built. Its code and message
    /// come only from the closed tables above; anything else is left
    /// unclassified rather than guessed.
    pub(crate) fn of_response(response: &DriverResponse) -> Self {
        let DriverResponse::Error { code, message, .. } = response else {
            return Self::default();
        };
        let Some(code) = DriverErrorCode::from_code(code) else {
            return Self::default();
        };
        let candidates = match code {
            DriverErrorCode::HandshakeRequired => vec![Self {
                code: Some(code),
                ..Self::default()
            }],
            DriverErrorCode::IdentityMismatch => {
                let mismatched = message
                    .strip_prefix(IDENTITY_MISMATCH_MESSAGE)
                    .and_then(|rest| rest.strip_prefix(" (mismatched: "))
                    .and_then(|rest| rest.strip_suffix(')'))
                    .map(|list| {
                        list.split(", ")
                            .filter_map(|name| {
                                HandshakeIdentityField::ALL
                                    .into_iter()
                                    .find(|field| field.as_str() == name)
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                vec![
                    Self {
                        code: Some(code),
                        mismatched,
                        ambiguous_target: false,
                    },
                    Self {
                        code: Some(code),
                        mismatched: HandshakeMismatch::default(),
                        ambiguous_target: true,
                    },
                ]
            }
        };
        // Only a classification that reproduces the exact message stands.
        candidates
            .into_iter()
            .find(|candidate| candidate.message() == *message)
            .unwrap_or_default()
    }
}

#[doc(hidden)]
pub fn local_error(
    request_id: Option<String>,
    operation: Option<String>,
    code: &str,
    category: &str,
    message: &str,
    outcome_uncertain: bool,
    recovery_action: &str,
) -> DriverResponse {
    DriverResponse::Error {
        request_id,
        code: code.to_owned(),
        category: category.to_owned(),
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
        retryability: if recovery_action == "retry" || recovery_action == "retry_later" {
            "retryable"
        } else {
            "not_retryable"
        }
        .to_owned(),
        recovery_action: recovery_action.to_owned(),
        outcome_uncertain,
    }
}

fn lower_value(value: DriverValue) -> Result<ApplicationValue, DriverHostError> {
    crate::lower_driver_value(value).map_err(|_| DriverHostError::InvalidValue)
}
fn raise_value(value: ApplicationValue) -> DriverValue {
    crate::raise_driver_value(value)
}
fn raise_record(record: ApplicationRecord) -> DriverValue {
    DriverValue::Record(
        record
            .fields
            .into_iter()
            .map(|(name, value)| (name, raise_value(value)))
            .collect(),
    )
}

fn take_string(
    input: &mut BTreeMap<String, ApplicationValue>,
    name: &str,
) -> Result<String, ApplicationClientError> {
    match input.remove(name) {
        Some(ApplicationValue::String(value)) | Some(ApplicationValue::Enum(value)) => Ok(value),
        _ => Err(ApplicationClientError::InvalidInput),
    }
}
fn take_record(
    input: &mut BTreeMap<String, ApplicationValue>,
    name: &str,
) -> Result<BTreeMap<String, ApplicationValue>, ApplicationClientError> {
    match input.remove(name) {
        Some(ApplicationValue::Record(value)) => Ok(value),
        _ => Err(ApplicationClientError::InvalidInput),
    }
}
fn take_bounded_u64(
    input: &mut BTreeMap<String, ApplicationValue>,
    name: &str,
    default: u64,
    minimum: u64,
    maximum: u64,
) -> Result<u64, ApplicationClientError> {
    let value = match input.remove(name) {
        None => default,
        Some(ApplicationValue::U64(value)) => value,
        Some(ApplicationValue::I64(value)) => {
            u64::try_from(value).map_err(|_| ApplicationClientError::InvalidInput)?
        }
        Some(ApplicationValue::String(value)) => value
            .parse()
            .map_err(|_| ApplicationClientError::InvalidInput)?,
        _ => return Err(ApplicationClientError::InvalidInput),
    };
    if !(minimum..=maximum).contains(&value) {
        return Err(ApplicationClientError::InvalidInput);
    }
    Ok(value)
}
fn consumer(
    operation: ApplicationReactiveOperation,
    name: String,
) -> Result<ApplicationEventConsumer, ApplicationClientError> {
    ApplicationEventConsumer::new(operation, name)
}
fn parse_event_id(value: &str) -> Result<ApplicationEventId, ApplicationClientError> {
    let (commit, ordinal) = value
        .split_once(':')
        .ok_or(ApplicationClientError::InvalidInput)?;
    let commit_sequence = commit
        .parse()
        .map_err(|_| ApplicationClientError::InvalidInput)?;
    let event_ordinal = ordinal
        .parse()
        .map_err(|_| ApplicationClientError::InvalidInput)?;
    if commit_sequence == 0 {
        return Err(ApplicationClientError::InvalidInput);
    }
    Ok(ApplicationEventId {
        commit_sequence,
        event_ordinal,
    })
}
#[doc(hidden)]
pub fn take_lease(
    input: &mut BTreeMap<String, ApplicationValue>,
) -> Result<ApplicationEventLeaseEvidence, ApplicationClientError> {
    let event_id = parse_event_id(&take_string(input, "event_id")?)?;
    let lease = BASE64
        .decode(take_string(input, "lease_token")?)
        .map_err(|_| ApplicationClientError::InvalidInput)?;
    let history = take_bounded_u64(input, "history_incarnation", 0, 1, u64::MAX)?;
    ApplicationEventLeaseEvidence::new(event_id, lease, history)
}
/// The leases of one stream acknowledgement (`ADR-0421`): 1 to 64 entries
/// of `event_id` and base64 `lease_token` under one `history_incarnation`.
/// Order and the bound are checked again by the client and the service.
#[doc(hidden)]
pub fn take_leases(
    input: &mut BTreeMap<String, ApplicationValue>,
) -> Result<Vec<ApplicationEventLeaseEvidence>, ApplicationClientError> {
    let Some(ApplicationValue::List(entries)) = input.remove("leases") else {
        return Err(ApplicationClientError::InvalidInput);
    };
    if entries.is_empty() || entries.len() > 64 {
        return Err(ApplicationClientError::InvalidInput);
    }
    let history = take_bounded_u64(input, "history_incarnation", 0, 1, u64::MAX)?;
    entries
        .into_iter()
        .map(|entry| {
            let ApplicationValue::Record(mut entry) = entry else {
                return Err(ApplicationClientError::InvalidInput);
            };
            let event_id = parse_event_id(&take_string(&mut entry, "event_id")?)?;
            let lease = BASE64
                .decode(take_string(&mut entry, "lease_token")?)
                .map_err(|_| ApplicationClientError::InvalidInput)?;
            if !entry.is_empty() {
                return Err(ApplicationClientError::InvalidInput);
            }
            ApplicationEventLeaseEvidence::new(event_id, lease, history)
        })
        .collect()
}
/// One answer per acknowledged lease, in request order (`ADR-0421`).
#[doc(hidden)]
pub fn acknowledgements(answers: Vec<ApplicationEventAcknowledgement>) -> DriverValue {
    DriverValue::Record(BTreeMap::from([(
        "acknowledgements".to_owned(),
        DriverValue::List(
            answers
                .into_iter()
                .map(|answer| {
                    DriverValue::Record(BTreeMap::from([
                        ("event_id".to_owned(), event_id(answer.event_id)),
                        ("result".to_owned(), mutation_result(answer.result)),
                    ]))
                })
                .collect(),
        ),
    )]))
}
#[doc(hidden)]
pub fn parse_checkpoint(value: &str) -> Result<ApplicationEventCheckpoint, ApplicationClientError> {
    if value == "before-first" {
        Ok(ApplicationEventCheckpoint::BeforeFirst)
    } else {
        parse_event_id(value).map(ApplicationEventCheckpoint::After)
    }
}

fn event_id(value: ApplicationEventId) -> DriverValue {
    DriverValue::String(format!("{}:{}", value.commit_sequence, value.event_ordinal))
}
#[doc(hidden)]
pub fn mutation_result(value: ApplicationEventMutationResult) -> DriverValue {
    DriverValue::Enum(
        match value {
            ApplicationEventMutationResult::Applied => "applied",
            ApplicationEventMutationResult::StateChanged => "state_changed",
            ApplicationEventMutationResult::NotFound => "not_found",
            ApplicationEventMutationResult::OutstandingLease => "outstanding_lease",
            ApplicationEventMutationResult::StaleLease => "stale_lease",
            ApplicationEventMutationResult::LeaseExpired => "lease_expired",
            ApplicationEventMutationResult::AlreadyResolved => "already_resolved",
        }
        .to_owned(),
    )
}
fn raise_checkpoint(value: ApplicationEventCheckpoint) -> DriverValue {
    match value {
        ApplicationEventCheckpoint::BeforeFirst => DriverValue::String("before-first".to_owned()),
        ApplicationEventCheckpoint::After(id) => event_id(id),
    }
}
fn raise_consumer_status(value: ApplicationEventConsumerStatus) -> DriverValue {
    DriverValue::Record(BTreeMap::from([
        (
            "revision".to_owned(),
            DriverValue::U64(value.revision.to_string()),
        ),
        ("checkpoint".to_owned(), raise_checkpoint(value.checkpoint)),
        (
            "history_incarnation".to_owned(),
            DriverValue::U64(value.history_incarnation.to_string()),
        ),
        (
            "live_leases".to_owned(),
            DriverValue::U64(u64::from(value.live_leases).to_string()),
        ),
        (
            "retries".to_owned(),
            DriverValue::U64(u64::from(value.retries).to_string()),
        ),
        (
            "dead_letters".to_owned(),
            DriverValue::U64(u64::from(value.dead_letters).to_string()),
        ),
    ]))
}

#[doc(hidden)]
pub fn raise_consumer_public_status(value: ApplicationEventConsumerPublicStatus) -> DriverValue {
    match value {
        ApplicationEventConsumerPublicStatus::Exact(status) => raise_consumer_status(status),
        ApplicationEventConsumerPublicStatus::Protected(status) => {
            DriverValue::Record(BTreeMap::from([
                ("kind".to_owned(), DriverValue::Enum("protected".to_owned())),
                (
                    "history_incarnation".to_owned(),
                    DriverValue::U64(status.history_incarnation.to_string()),
                ),
                (
                    "progress_cursor".to_owned(),
                    DriverValue::Bytes(BASE64.encode(status.progress_cursor.as_bytes())),
                ),
            ]))
        }
    }
}

fn raise_event_disposition(value: ApplicationEventPullDisposition) -> DriverValue {
    DriverValue::Enum(
        match value {
            ApplicationEventPullDisposition::Ready => "ready",
            ApplicationEventPullDisposition::WaitTimedOut => "wait_timed_out",
            ApplicationEventPullDisposition::BoundedProgress => "bounded_progress",
        }
        .to_owned(),
    )
}
fn raise_delivery(value: riffdb_client_rust::ApplicationEventDelivery) -> DriverValue {
    let event = value.event;
    DriverValue::Record(BTreeMap::from([
        ("event_id".to_owned(), event_id(event.id)),
        ("event_name".to_owned(), DriverValue::Enum(event.name)),
        (
            "writer_contract_version".to_owned(),
            DriverValue::U64(event.writer_contract_version.to_string()),
        ),
        (
            "command_name".to_owned(),
            DriverValue::String(event.command_name),
        ),
        ("actor_kind".to_owned(), DriverValue::Enum(event.actor_kind)),
        (
            "provenance_uri".to_owned(),
            DriverValue::String(event.provenance_uri),
        ),
        (
            "history_incarnation".to_owned(),
            DriverValue::U64(event.history_incarnation.to_string()),
        ),
        (
            "fields".to_owned(),
            DriverValue::Record(
                event
                    .fields
                    .into_iter()
                    .map(|(name, value)| (name, raise_value(value)))
                    .collect(),
            ),
        ),
        (
            "attempt".to_owned(),
            DriverValue::U64(u64::from(value.attempt).to_string()),
        ),
        (
            "lease_token".to_owned(),
            DriverValue::String(BASE64.encode(value.lease_token)),
        ),
        (
            "expires_at".to_owned(),
            DriverValue::Timestamp(DriverTimestamp {
                seconds: value.expires_at.0.to_string(),
                nanos: value.expires_at.1,
            }),
        ),
    ]))
}
#[doc(hidden)]
pub fn raise_event_batch(value: ApplicationEventBatch) -> DriverValue {
    DriverValue::Record(BTreeMap::from([
        (
            "events".to_owned(),
            DriverValue::List(value.events.into_iter().map(raise_delivery).collect()),
        ),
        (
            "status".to_owned(),
            raise_consumer_public_status(value.status),
        ),
        (
            "disposition".to_owned(),
            raise_event_disposition(value.disposition),
        ),
        (
            "wait_timed_out".to_owned(),
            DriverValue::Bool(value.wait_timed_out),
        ),
    ]))
}
#[doc(hidden)]
pub fn raise_contextual_batch(value: ApplicationContextualBatch) -> DriverValue {
    let items = value
        .items
        .into_iter()
        .map(|item| {
            let hydrations = item
                .hydrations
                .into_iter()
                .map(|hydration| {
                    let mut fields = BTreeMap::from([
                        ("name".to_owned(), DriverValue::String(hydration.name)),
                        ("outcome".to_owned(), DriverValue::Enum(hydration.outcome)),
                    ]);
                    for (name, field) in hydration.fields {
                        let value = match field.cardinality {
                            ApplicationCardinality::One | ApplicationCardinality::Maybe => field
                                .records
                                .into_iter()
                                .next()
                                .map(raise_record)
                                .unwrap_or(DriverValue::Null),
                            ApplicationCardinality::Many => DriverValue::List(
                                field.records.into_iter().map(raise_record).collect(),
                            ),
                        };
                        fields.insert(name, value);
                    }
                    DriverValue::Record(fields)
                })
                .collect();
            let reactions = item
                .available_reactions
                .into_iter()
                .map(|reaction| {
                    let causation_token = BASE64.encode(reaction.causation_token());
                    DriverValue::Record(BTreeMap::from([
                        ("name".to_owned(), DriverValue::String(reaction.name)),
                        (
                            "command_name".to_owned(),
                            DriverValue::String(reaction.command_name),
                        ),
                        (
                            "command_id".to_owned(),
                            DriverValue::U64(u64::from(reaction.command_id).to_string()),
                        ),
                        (
                            "causation_token".to_owned(),
                            DriverValue::String(causation_token),
                        ),
                    ]))
                })
                .collect();
            DriverValue::Record(BTreeMap::from([
                ("delivery".to_owned(), raise_delivery(item.delivery)),
                (
                    "context_head".to_owned(),
                    DriverValue::U64(item.context_head.to_string()),
                ),
                ("hydrations".to_owned(), DriverValue::List(hydrations)),
                (
                    "available_reactions".to_owned(),
                    DriverValue::List(reactions),
                ),
            ]))
        })
        .collect();
    DriverValue::Record(BTreeMap::from([
        ("items".to_owned(), DriverValue::List(items)),
        (
            "status".to_owned(),
            raise_consumer_public_status(value.status),
        ),
        (
            "disposition".to_owned(),
            raise_event_disposition(value.disposition),
        ),
        (
            "wait_timed_out".to_owned(),
            DriverValue::Bool(value.wait_timed_out),
        ),
    ]))
}
fn raise_query_result(result: riffdb_client_rust::NamedQueryResult) -> DriverValue {
    let mut fields = BTreeMap::from([("outcome".to_owned(), DriverValue::Enum(result.outcome))]);
    for (name, field) in result.fields {
        let value = match field.cardinality {
            ApplicationCardinality::One | ApplicationCardinality::Maybe => field
                .records
                .into_iter()
                .next()
                .map(raise_record)
                .unwrap_or(DriverValue::Null),
            ApplicationCardinality::Many => {
                DriverValue::List(field.records.into_iter().map(raise_record).collect())
            }
        };
        fields.insert(name, value);
    }
    DriverValue::Record(fields)
}
fn checkpoint_record(history: u64, head: u64, cursor: &LiveQueryCursor) -> DriverValue {
    DriverValue::Record(BTreeMap::from([
        (
            "history_incarnation".to_owned(),
            DriverValue::U64(history.to_string()),
        ),
        (
            "application_head".to_owned(),
            DriverValue::U64(head.to_string()),
        ),
        (
            "cursor".to_owned(),
            DriverValue::String(cursor.to_standard_base64()),
        ),
    ]))
}
#[doc(hidden)]
pub fn raise_live_update(
    value: ApplicationLiveQueryUpdate,
) -> (DriverValue, Option<u64>, Option<String>) {
    match value {
        ApplicationLiveQueryUpdate::Snapshot {
            result,
            cursor,
            history_incarnation,
            application_head,
        } => (
            DriverValue::Record(BTreeMap::from([
                ("kind".to_owned(), DriverValue::Enum("snapshot".to_owned())),
                ("result".to_owned(), raise_query_result(result)),
                (
                    "checkpoint".to_owned(),
                    checkpoint_record(history_incarnation, application_head, &cursor),
                ),
            ])),
            Some(application_head),
            Some(cursor.to_standard_base64()),
        ),
        ApplicationLiveQueryUpdate::Reset {
            reason,
            result,
            cursor,
            history_incarnation,
            application_head,
        } => (
            DriverValue::Record(BTreeMap::from([
                ("kind".to_owned(), DriverValue::Enum("reset".to_owned())),
                ("reason".to_owned(), DriverValue::Enum(reason)),
                ("result".to_owned(), raise_query_result(result)),
                (
                    "checkpoint".to_owned(),
                    checkpoint_record(history_incarnation, application_head, &cursor),
                ),
            ])),
            Some(application_head),
            Some(cursor.to_standard_base64()),
        ),
        ApplicationLiveQueryUpdate::Checkpoint(checkpoint) => (
            DriverValue::Record(BTreeMap::from([
                (
                    "kind".to_owned(),
                    DriverValue::Enum("checkpoint".to_owned()),
                ),
                (
                    "checkpoint".to_owned(),
                    checkpoint_record(
                        checkpoint.history_incarnation,
                        checkpoint.application_head,
                        &checkpoint.cursor,
                    ),
                ),
            ])),
            Some(checkpoint.application_head),
            Some(checkpoint.cursor.to_standard_base64()),
        ),
        ApplicationLiveQueryUpdate::Terminal(terminal) => (
            DriverValue::Record(BTreeMap::from([
                ("kind".to_owned(), DriverValue::Enum("terminal".to_owned())),
                ("reason".to_owned(), DriverValue::Enum(terminal.reason)),
                (
                    "last_frontier".to_owned(),
                    terminal
                        .last_frontier
                        .map(|(history, head)| {
                            DriverValue::Record(BTreeMap::from([
                                (
                                    "history_incarnation".to_owned(),
                                    DriverValue::U64(history.to_string()),
                                ),
                                (
                                    "application_head".to_owned(),
                                    DriverValue::U64(head.to_string()),
                                ),
                            ]))
                        })
                        .unwrap_or(DriverValue::Null),
                ),
            ])),
            terminal.last_frontier.map(|(_, head)| head),
            None,
        ),
        ApplicationLiveQueryUpdate::Patch(patch) => {
            let head = patch.checkpoint.application_head;
            let cursor = patch.checkpoint.cursor.to_standard_base64();
            let operations = patch
                .operations
                .into_iter()
                .map(|operation| match operation {
                    LiveQueryPatchOperation::Insert { index, record } => {
                        DriverValue::Record(BTreeMap::from([
                            (
                                "operation".to_owned(),
                                DriverValue::Enum("insert".to_owned()),
                            ),
                            (
                                "index".to_owned(),
                                DriverValue::U64(u64::from(index).to_string()),
                            ),
                            ("record".to_owned(), raise_record(record)),
                        ]))
                    }
                    LiveQueryPatchOperation::Remove { index, key } => {
                        DriverValue::Record(BTreeMap::from([
                            (
                                "operation".to_owned(),
                                DriverValue::Enum("remove".to_owned()),
                            ),
                            (
                                "index".to_owned(),
                                DriverValue::U64(u64::from(index).to_string()),
                            ),
                            (
                                "key".to_owned(),
                                DriverValue::Record(
                                    key.into_iter()
                                        .map(|(name, value)| (name, raise_value(value)))
                                        .collect(),
                                ),
                            ),
                        ]))
                    }
                    LiveQueryPatchOperation::Replace { index, record } => {
                        DriverValue::Record(BTreeMap::from([
                            (
                                "operation".to_owned(),
                                DriverValue::Enum("replace".to_owned()),
                            ),
                            (
                                "index".to_owned(),
                                DriverValue::U64(u64::from(index).to_string()),
                            ),
                            ("record".to_owned(), raise_record(record)),
                        ]))
                    }
                    LiveQueryPatchOperation::Move { from, to, key } => {
                        DriverValue::Record(BTreeMap::from([
                            ("operation".to_owned(), DriverValue::Enum("move".to_owned())),
                            (
                                "from".to_owned(),
                                DriverValue::U64(u64::from(from).to_string()),
                            ),
                            ("to".to_owned(), DriverValue::U64(u64::from(to).to_string())),
                            (
                                "key".to_owned(),
                                DriverValue::Record(
                                    key.into_iter()
                                        .map(|(name, value)| (name, raise_value(value)))
                                        .collect(),
                                ),
                            ),
                        ]))
                    }
                })
                .collect();
            (
                DriverValue::Record(BTreeMap::from([
                    ("kind".to_owned(), DriverValue::Enum("patch".to_owned())),
                    (
                        "result_field".to_owned(),
                        DriverValue::String(patch.result_field),
                    ),
                    ("operations".to_owned(), DriverValue::List(operations)),
                    (
                        "checkpoint".to_owned(),
                        checkpoint_record(
                            patch.checkpoint.history_incarnation,
                            head,
                            &patch.checkpoint.cursor,
                        ),
                    ),
                ])),
                Some(head),
                Some(cursor),
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn existing_socket_value_path_matches_the_shared_protocol_corpus() {
        use crate::{
            DriverRequest, DriverValue, FrameCodec, InvokeOptions, normalize_python_value_request,
        };

        const HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";
        for entry in protocol_conformance::corpus().entries {
            let value: DriverValue =
                serde_json::from_value(protocol_conformance::driver_value(&entry))
                    .expect("corpus driver value");
            let request = DriverRequest::Invoke {
                request_id: "in-process-binding".to_owned(),
                operation: "BindingValue".to_owned(),
                input_schema_hash: HASH.to_owned(),
                input: BTreeMap::from([("value".to_owned(), value)]),
                options: InvokeOptions {
                    deadline_millis: 1,
                    maximum_attempts: 1,
                    read_after_commit: None,
                    cursor: None,
                    query_consistency: None,
                    accept_compact_result: false,
                    accept_packed_result: false,
                },
            };
            let socket_material = FrameCodec::encode_request(&request);
            let in_process =
                normalize_python_value_request(protocol_conformance::python_value(&entry));
            match (&socket_material, &in_process) {
                (Ok(socket), Ok((_, in_process))) => assert_eq!(
                    socket, in_process,
                    "{} produced different request bytes across transports",
                    entry.name
                ),
                (Err(_), Err(_)) => {}
                _ => panic!(
                    "{} produced different public error classes across transports",
                    entry.name
                ),
            }
            let observation = FrameCodec::encode_request(&request)
                .and_then(|frame| FrameCodec::decode_request(&frame))
                .map_err(|_| ())
                .and_then(|request| {
                    let DriverRequest::Invoke { mut input, .. } = request else {
                        return Err(());
                    };
                    let value = input.remove("value").ok_or(())?;
                    lower_value(value).map_err(|_| ())
                })
                .map_or_else(
                    |_| protocol_conformance::invalid_input(),
                    protocol_conformance::accepted,
                );
            protocol_conformance::assert_observation(&entry, observation);
        }
    }
    use std::fmt::Write as _;

    use sha2::{Digest as _, Sha256};
    use tonic::transport::Endpoint;

    #[test]
    fn value_registry_hash_receipts_the_exact_vector_successor() {
        let mut actual = String::with_capacity(64);
        for byte in Sha256::digest(DRIVER_VALUE_REGISTRY_DESCRIPTION) {
            write!(actual, "{byte:02x}").expect("string write");
        }
        assert_eq!(actual, DRIVER_VALUE_REGISTRY_HASH);
    }

    #[test]
    fn reactive_poll_reserves_bounded_processing_time_after_caller_wait() {
        assert_eq!(
            invocation_deadline(
                OperationKind::Reactive,
                Some("next"),
                Duration::from_millis(1),
            ),
            Duration::from_millis(1) + REACTIVE_PROCESSING_ALLOWANCE,
        );
        assert_eq!(
            invocation_deadline(
                OperationKind::Reactive,
                Some("ack"),
                Duration::from_millis(1),
            ),
            Duration::from_millis(1),
        );
        assert_eq!(
            invocation_deadline(OperationKind::Command, None, Duration::from_secs(2)),
            Duration::from_secs(2),
        );
    }

    #[test]
    fn contextual_lease_accepts_the_generated_unsigned_history_value() {
        let mut input = BTreeMap::from([
            (
                "event_id".to_owned(),
                ApplicationValue::String("1:0".to_owned()),
            ),
            (
                "lease_token".to_owned(),
                ApplicationValue::String(BASE64.encode([7_u8; 32])),
            ),
            ("history_incarnation".to_owned(), ApplicationValue::U64(1)),
        ]);
        let _evidence = take_lease(&mut input).expect("generated lease evidence");
        assert!(input.is_empty());
    }

    // req: CON-005
    #[test]
    fn stream_acknowledgement_takes_one_to_sixty_four_leases_of_one_incarnation() {
        let lease = |event_id: &str| {
            ApplicationValue::Record(BTreeMap::from([
                (
                    "event_id".to_owned(),
                    ApplicationValue::String(event_id.to_owned()),
                ),
                (
                    "lease_token".to_owned(),
                    ApplicationValue::String(BASE64.encode([7_u8; 32])),
                ),
            ]))
        };
        let input = |leases: Vec<ApplicationValue>| {
            BTreeMap::from([
                ("leases".to_owned(), ApplicationValue::List(leases)),
                ("history_incarnation".to_owned(), ApplicationValue::U64(1)),
            ])
        };
        let mut batch = input(vec![lease("1:0"), lease("1:1"), lease("2:0")]);
        let evidence = take_leases(&mut batch).expect("three leases");
        let expected = [(1, 0), (1, 1), (2, 0)]
            .map(|(commit_sequence, event_ordinal)| {
                ApplicationEventLeaseEvidence::new(
                    ApplicationEventId {
                        commit_sequence,
                        event_ordinal,
                    },
                    vec![7_u8; 32],
                    1,
                )
                .expect("evidence")
            })
            .to_vec();
        assert_eq!(evidence, expected);
        assert!(batch.is_empty());
        assert!(matches!(
            take_leases(&mut input(Vec::new())),
            Err(ApplicationClientError::InvalidInput)
        ));
        assert!(matches!(
            take_leases(&mut input(
                (0..65)
                    .map(|ordinal| lease(&format!("1:{ordinal}")))
                    .collect()
            )),
            Err(ApplicationClientError::InvalidInput)
        ));
        let mut extra = input(vec![ApplicationValue::Record(BTreeMap::from([
            (
                "event_id".to_owned(),
                ApplicationValue::String("1:0".to_owned()),
            ),
            (
                "lease_token".to_owned(),
                ApplicationValue::String(BASE64.encode([7_u8; 32])),
            ),
            ("consumer".to_owned(), ApplicationValue::U64(2)),
        ]))]);
        assert!(matches!(
            take_leases(&mut extra),
            Err(ApplicationClientError::InvalidInput)
        ));
    }

    fn host() -> DriverHost {
        host_with_channel(Endpoint::from_static("http://127.0.0.1:9").connect_lazy())
    }

    fn host_with_channel(channel: tonic::transport::Channel) -> DriverHost {
        let catalog = ApplicationCatalog::from_exact_artifacts(
            include_bytes!("../../../examples/agent-alpha/riffdb.application.lock.json"),
            include_bytes!("../../../examples/agent-alpha/generated/riffdb.application.exact.json"),
            include_bytes!("../../../examples/agent-alpha/generated/mcp/tools.json"),
            "default",
            "AgentAlphaApplication",
        )
        .expect("catalog");
        let pool =
            DriverPool::from_clients(vec![StableApplicationClient::from_channel(channel)], 1)
                .expect("pool");
        DriverHost::new(catalog, pool, CallMetadata::default(), "00".repeat(32)).expect("host")
    }

    fn command_request(host: &DriverHost, request_id: &str) -> DriverRequest {
        let spec = host
            .inner
            .catalog
            .operation("agent_alpha_create_item")
            .expect("command");
        DriverRequest::Invoke {
            request_id: request_id.to_owned(),
            operation: spec.public_name().to_owned(),
            input_schema_hash: spec.input_schema_hash(),
            input: BTreeMap::from([
                (
                    "idempotency_key".to_owned(),
                    DriverValue::String("drop-command".to_owned()),
                ),
                (
                    "item_id".to_owned(),
                    DriverValue::Uuid("018f0f8b-7c6d-7e31-8a4f-2c2d37a52b10".to_owned()),
                ),
                (
                    "title".to_owned(),
                    DriverValue::String("Cancellation fixture".to_owned()),
                ),
            ]),
            options: InvokeOptions {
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

    fn poll_once<F: std::future::Future>(
        future: std::pin::Pin<&mut F>,
    ) -> std::task::Poll<F::Output> {
        std::future::Future::poll(
            future,
            &mut std::task::Context::from_waker(std::task::Waker::noop()),
        )
    }

    // req: DRV-010, DRV-011
    #[tokio::test]
    async fn dropped_invocation_releases_registration_and_admission_before_identity_reuse() {
        let host = host();
        for _ in 0..3 {
            let mut invocation = Box::pin(host.invoke(command_request(&host, "dropped-invoke")));
            assert!(poll_once(invocation.as_mut()).is_pending());
            assert_eq!(host.inflight().len(), 1);
            assert_eq!(host.inner.pool.admission.available_permits(), 0);
            drop(invocation);
            assert!(
                host.inflight().is_empty(),
                "aborted invocation retained its cancellation registration"
            );
            assert_eq!(host.inner.pool.admission.available_permits(), 1);
            assert_eq!(
                host.cancel("after-drop".to_owned(), "dropped-invoke".to_owned())
                    .await,
                DriverResponse::Cancelled {
                    request_id: "after-drop".to_owned(),
                    target_request_id: "dropped-invoke".to_owned(),
                    terminal: true,
                    outcome_uncertain: false,
                },
            );
        }
    }

    // req: DRV-010, DRV-011, AAA-007
    #[tokio::test]
    async fn dropped_batch_releases_parent_cancellation_registration() {
        let host = host();
        let DriverRequest::Invoke {
            operation,
            input_schema_hash,
            input,
            options,
            ..
        } = command_request(&host, "batch-input")
        else {
            unreachable!()
        };
        let mut batch = Box::pin(host.batch(DriverRequest::Batch {
            request_id: "dropped-batch".to_owned(),
            operation,
            input_schema_hash,
            items: vec![input],
            concurrency: 1,
            checkpoint: 0,
            options,
        }));
        // One poll registers the parent and queues its child; the single-thread
        // schedule drops the parent before the child can start.
        assert!(poll_once(batch.as_mut()).is_pending());
        assert!(host.inflight().contains_key("dropped-batch"));
        drop(batch);
        assert!(
            host.inflight().is_empty(),
            "aborted batch retained its parent registration"
        );
        assert_eq!(host.inner.pool.admission.available_permits(), 1);
    }

    // req: DRV-010, DRV-011, AAA-007
    #[tokio::test]
    async fn dropped_batch_aborts_started_child_and_releases_its_registration() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener");
        let channel = Endpoint::from_shared(format!(
            "http://{}",
            listener.local_addr().expect("local address")
        ))
        .expect("endpoint")
        .connect_lazy();
        let host = host_with_channel(channel);
        let DriverRequest::Invoke {
            operation,
            input_schema_hash,
            input,
            options,
            ..
        } = command_request(&host, "batch-input")
        else {
            unreachable!()
        };
        let mut batch = Box::pin(host.batch(DriverRequest::Batch {
            request_id: "started-batch".to_owned(),
            operation,
            input_schema_hash,
            items: vec![input],
            concurrency: 1,
            checkpoint: 0,
            options,
        }));
        assert!(poll_once(batch.as_mut()).is_pending());
        // Accepting the child's actual connection is the schedule barrier. Keep
        // the transport open without replying so the ordinary RPC stays pending.
        let (_connection, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
            .await
            .expect("child connected")
            .expect("accept");
        assert!(host.inflight().contains_key("started-batch"));
        assert!(host.inflight().contains_key("started-batch.0"));
        assert_eq!(host.inner.pool.admission.available_permits(), 0);
        drop(batch);
        assert!(!host.inflight().contains_key("started-batch"));
        // Joining the child's released admission proves its abort was polled;
        // the bound detects hangs and does not synchronize through a sleep.
        let permit =
            tokio::time::timeout(Duration::from_secs(5), host.inner.pool.admission.acquire())
                .await
                .expect("child released admission")
                .expect("pool open");
        assert!(host.inflight().is_empty());
        drop(permit);
        assert_eq!(host.inner.pool.admission.available_permits(), 1);
    }

    // req: DRV-010, DRV-011
    #[tokio::test]
    async fn explicit_cancellation_releases_owned_registration_without_claiming_failure() {
        let host = host();
        let mut invocation = Box::pin(host.invoke(command_request(&host, "cancelled-invoke")));
        assert!(poll_once(invocation.as_mut()).is_pending());
        assert_eq!(
            host.cancel("cancel".to_owned(), "cancelled-invoke".to_owned())
                .await,
            DriverResponse::Cancelled {
                request_id: "cancel".to_owned(),
                target_request_id: "cancelled-invoke".to_owned(),
                terminal: false,
                outcome_uncertain: true,
            }
        );
        assert!(
            matches!(invocation.await, DriverResponse::Error { code, outcome_uncertain: true, recovery_action, .. }
            if code == "RDB-APP-0002" && recovery_action == "resolve_with_same_idempotency_key")
        );
        assert!(host.inflight().is_empty());
        assert_eq!(host.inner.pool.admission.available_permits(), 1);
    }

    // req: DRV-011
    #[tokio::test]
    async fn stale_registration_drop_preserves_the_new_exact_owner() {
        let host = host();
        let (old_cancel, _) = watch::channel(false);
        let old = InflightRegistration {
            inflight: host.inflight.clone(),
            request_id: "reused".to_owned(),
            cancel: old_cancel,
        };
        let (new_cancel, _) = watch::channel(false);
        host.inflight().insert(
            "reused".to_owned(),
            InflightRequest {
                cancel: new_cancel.clone(),
                command: true,
            },
        );
        drop(old);
        assert!(
            host.inflight()
                .get("reused")
                .expect("new owner")
                .cancel
                .same_channel(&new_cancel)
        );
        drop(InflightRegistration {
            inflight: host.inflight.clone(),
            request_id: "reused".to_owned(),
            cancel: new_cancel,
        });
        assert!(host.inflight().is_empty());
    }

    #[tokio::test]
    async fn cancellation_never_claims_a_pending_command_failed() {
        let host = host();
        let (command_cancel, _) = watch::channel(false);
        let (query_cancel, _) = watch::channel(false);
        {
            let mut inflight = host.inflight();
            inflight.insert(
                "command-1".to_owned(),
                InflightRequest {
                    cancel: command_cancel,
                    command: true,
                },
            );
            inflight.insert(
                "query-1".to_owned(),
                InflightRequest {
                    cancel: query_cancel,
                    command: false,
                },
            );
        }
        assert_eq!(
            host.cancel("cancel-1".to_owned(), "command-1".to_owned())
                .await,
            DriverResponse::Cancelled {
                request_id: "cancel-1".to_owned(),
                target_request_id: "command-1".to_owned(),
                terminal: false,
                outcome_uncertain: true,
            }
        );
        assert_eq!(
            host.cancel("cancel-2".to_owned(), "query-1".to_owned())
                .await,
            DriverResponse::Cancelled {
                request_id: "cancel-2".to_owned(),
                target_request_id: "query-1".to_owned(),
                terminal: false,
                outcome_uncertain: false,
            }
        );
    }

    /// A host over one scripted peer whose single submission ends in
    /// uncertainty and whose outcome lookup is answered with `outcome`.
    async fn host_after_uncertain_submission(
        outcome: impl FnOnce(&ApplicationCatalog) -> riffdb_client_rust::v1::GetOutcomeResponse,
    ) -> (DriverHost, StableApplicationClient) {
        let catalog = recovery_catalog();
        let answer = Ok(outcome(&catalog));
        host_after_uncertain_submission_answered(answer).await
    }

    fn recovery_catalog() -> ApplicationCatalog {
        ApplicationCatalog::from_exact_artifacts(
            include_bytes!("../../../examples/agent-alpha/riffdb.application.lock.json"),
            include_bytes!("../../../examples/agent-alpha/generated/riffdb.application.exact.json"),
            include_bytes!("../../../examples/agent-alpha/generated/mcp/tools.json"),
            "default",
            "AgentAlphaApplication",
        )
        .expect("catalog")
    }

    /// A host over one scripted peer whose single submission ends in
    /// uncertainty and whose recovery call is answered with `answer`.
    async fn host_after_uncertain_submission_answered(
        answer: Result<riffdb_client_rust::v1::GetOutcomeResponse, riffdb_client_rust::ClientError>,
    ) -> (DriverHost, StableApplicationClient) {
        use riffdb_client_rust::v1;

        let catalog = recovery_catalog();
        let peer = StableApplicationClient::scripted_for_test(v1::GetActiveContractResponse {
            result: Some(v1::get_active_contract_response::Result::Present(
                v1::ContractDescriptor {
                    contract_lineage: catalog.contract_lineage().to_owned(),
                    contract_version: catalog.contract_version(),
                    bundle_hash: catalog.contract_bundle_hash().to_vec(),
                    ..v1::ContractDescriptor::default()
                },
            )),
            database_alias: catalog.database().to_owned(),
        })
        .push_scripted_command(Err(riffdb_client_rust::ClientError::OutcomeUnknown(
            riffdb_client_rust::OutcomeUnknown,
        )))
        .push_scripted_outcome(answer);
        let pool = DriverPool::from_clients(vec![peer.clone()], 4).expect("pool");
        pool.verify_remote_identity(&catalog, &CallMetadata::default())
            .await
            .expect("verify remote identity");
        let host =
            DriverHost::new(catalog, pool, CallMetadata::default(), "00".repeat(32)).expect("host");
        (host, peer)
    }

    /// The one recovery call the host issues: the exact command request it
    /// submitted, input included, so the server answers for that request and
    /// no other. The command itself was submitted once.
    fn assert_one_recovery_of_the_submitted_request(peer: &StableApplicationClient) {
        let submitted = peer.scripted_command_inputs();
        assert_eq!(
            submitted.len(),
            1,
            "recovery must never resubmit the command"
        );
        let lookups = peer.scripted_outcome_lookups();
        assert_eq!(lookups.len(), 1);
        assert_eq!(lookups[0].command_name, "CreateItem");
        assert_eq!(lookups[0].input, submitted[0]);
    }

    // The Go and TypeScript bindings reach the server only through this
    // invocation, so this is their uncertainty recovery.
    // req: DRV-001, DRV-003, DRV-012
    #[tokio::test]
    async fn an_uncertain_command_returns_its_stored_outcome_to_the_local_caller() {
        use riffdb_client_rust::v1;

        let (host, peer) = host_after_uncertain_submission(|catalog| v1::GetOutcomeResponse {
            result: Some(v1::get_outcome_response::Result::Found(
                v1::ExecuteCommandResponse {
                    status: v1::execute_command_response::CompletionStatus::Replayed as i32,
                    commit_sequence: 12,
                    contract_version: catalog.contract_version(),
                    plan_hash: catalog
                        .operation("agent_alpha_create_item")
                        .and_then(OperationSpec::plan_hash)
                        .expect("command plan")
                        .to_vec(),
                    outcome_type: "Created".to_owned(),
                    outcome: Some(v1::Value {
                        kind: Some(v1::value::Kind::NullValue(v1::NullValue::NullValue as i32)),
                    }),
                    provenance_uri: "riffdb://provenance/12".to_owned(),
                    durability_mode: "group_commit_synced".to_owned(),
                    outcome_uri: Some("riffdb://outcomes/12".to_owned()),
                    history_incarnation: 2,
                },
            )),
        })
        .await;

        let response = host
            .invoke(command_request(&host, "recovered-command-1"))
            .await;
        assert!(
            matches!(
                response,
                DriverResponse::Result {
                    application_head: Some(12),
                    ..
                }
            ),
            "a stored outcome is the command's result, got {response:?}"
        );
        assert_one_recovery_of_the_submitted_request(&peer);
    }

    // req: DRV-001, DRV-003, DRV-012
    #[tokio::test]
    async fn an_uncertain_command_without_a_stored_outcome_stays_uncertain() {
        use riffdb_client_rust::v1;

        let (host, peer) = host_after_uncertain_submission(|_| v1::GetOutcomeResponse {
            result: Some(v1::get_outcome_response::Result::NotFound(v1::Unit {})),
        })
        .await;

        let response = host
            .invoke(command_request(&host, "unresolved-command-1"))
            .await;
        assert!(
            matches!(
                &response,
                DriverResponse::Error {
                    outcome_uncertain: true,
                    recovery_action,
                    ..
                } if recovery_action == "resolve_with_same_idempotency_key"
            ),
            "an unresolved outcome stays uncertain, got {response:?}"
        );
        assert_one_recovery_of_the_submitted_request(&peer);
    }

    // The key holds an outcome for different input: the Go and TypeScript
    // caller is told so and is never handed the other request's result.
    // req: DRV-001, DRV-003, DRV-012
    #[tokio::test]
    async fn an_uncertain_command_whose_key_holds_different_input_reports_key_reuse() {
        let (host, peer) =
            host_after_uncertain_submission_answered(Err(riffdb_client_rust::ClientError::Public(
                riffdb_client_rust::PublicError::idempotency_key_reuse(),
            )))
            .await;

        let response = host
            .invoke(command_request(&host, "reused-command-1"))
            .await;
        assert!(
            matches!(
                &response,
                DriverResponse::Error {
                    code,
                    outcome_uncertain: false,
                    ..
                } if code == "RDB-COMMAND-0101"
            ),
            "another request's outcome is never this command's result, got {response:?}"
        );
        assert_one_recovery_of_the_submitted_request(&peer);
    }

    // req: DRV-001, DRV-012
    #[tokio::test]
    async fn an_uncertain_command_on_a_server_without_recovery_names_the_upgrade() {
        // What the client makes of an old server's `Unimplemented` answer.
        let (host, peer) = host_after_uncertain_submission_answered(Err(
            riffdb_client_rust::ClientError::from_recovery_status(tonic::Status::unimplemented("")),
        ))
        .await;

        let response = host
            .invoke(command_request(&host, "old-server-command-1"))
            .await;
        assert!(
            matches!(
                &response,
                DriverResponse::Error {
                    code,
                    message,
                    outcome_uncertain: true,
                    ..
                } if code == crate::OUTCOME_RECOVERY_UNSUPPORTED_CODE
                    && message == riffdb_client_rust::OUTCOME_RECOVERY_UNSUPPORTED
            ),
            "an old server is refused by name, got {response:?}"
        );
        assert_one_recovery_of_the_submitted_request(&peer);
    }

    // req: REP-004, REP-005, DRV-001, DRV-005
    #[tokio::test]
    async fn driver_pool_and_application_client_failover_to_standby_and_route_replica_reads() {
        use riffdb_client_rust::v1;

        let catalog = ApplicationCatalog::from_exact_artifacts(
            include_bytes!("../../../examples/agent-alpha/riffdb.application.lock.json"),
            include_bytes!("../../../examples/agent-alpha/generated/riffdb.application.exact.json"),
            include_bytes!("../../../examples/agent-alpha/generated/mcp/tools.json"),
            "default",
            "AgentAlphaApplication",
        )
        .expect("catalog");
        let active_contract = || v1::GetActiveContractResponse {
            result: Some(v1::get_active_contract_response::Result::Present(
                v1::ContractDescriptor {
                    contract_lineage: catalog.contract_lineage().to_owned(),
                    contract_version: catalog.contract_version(),
                    bundle_hash: catalog.contract_bundle_hash().to_vec(),
                    ..v1::ContractDescriptor::default()
                },
            )),
            database_alias: catalog.database().to_owned(),
        };
        let command_spec = catalog
            .operation("agent_alpha_create_item")
            .cloned()
            .expect("command spec");
        let query_spec = catalog
            .operation("agent_alpha_item_page")
            .cloned()
            .expect("query spec");

        let primary = StableApplicationClient::scripted_for_test(active_contract())
            .push_scripted_command(Err(riffdb_client_rust::ClientError::Public(
                riffdb_client_rust::PublicError::primary_fenced(),
            )));
        let standby = StableApplicationClient::scripted_for_test(active_contract())
            .push_scripted_command(Ok(v1::ExecuteCommandResponse {
                status: v1::execute_command_response::CompletionStatus::Committed as i32,
                commit_sequence: 12,
                contract_version: catalog.contract_version(),
                plan_hash: command_spec.plan_hash().unwrap_or([0x22; 32]).to_vec(),
                outcome_type: "Created".to_owned(),
                outcome: Some(v1::Value {
                    kind: Some(v1::value::Kind::NullValue(v1::NullValue::NullValue as i32)),
                }),
                provenance_uri: "riffdb://provenance/12".to_owned(),
                durability_mode: "group_commit_synced".to_owned(),
                outcome_uri: Some("riffdb://outcomes/12".to_owned()),
                history_incarnation: 2,
            }));
        let replica = StableApplicationClient::scripted_for_test(active_contract())
            .push_scripted_query(Ok(app_v1::ExecuteQueryResponse {
                disposition: 0,
                identity: Some(app_v1::QueryIdentity {
                    contract_lineage: catalog.contract_lineage().to_owned(),
                    contract_version: catalog.contract_version(),
                    contract_bundle_hash: catalog.contract_bundle_hash().to_vec(),
                    query_name: Some(query_spec.symbol().to_owned()),
                    plan_hash: query_spec.plan_hash().unwrap_or([0x11; 32]).to_vec(),
                    module_hash: query_spec.module_hash().map(|hash| hash.to_vec()),
                }),
                outcome: "NotFound".to_owned(),
                application_head: 12,
                fields: Vec::new(),
                next_cursor: None,
                selected_result_encoding: app_v1::NamedResultEncoding::LegacyRecords as i32,
                compact_result: None,
                packed_result: None,
            }));

        let pool = DriverPool::from_clients(vec![primary.clone()], 4)
            .expect("pool")
            .with_standby_clients(vec![standby.clone()])
            .expect("standby attached")
            .with_read_replica_clients(vec![replica.clone()])
            .expect("replica attached");
        pool.verify_remote_identity(&catalog, &CallMetadata::default())
            .await
            .expect("verify remote identity");
        let host =
            DriverHost::new(catalog, pool, CallMetadata::default(), "00".repeat(32)).expect("host");

        let mut command_req = command_request(&host, "failover-command-1");
        if let DriverRequest::Invoke { options, .. } = &mut command_req {
            options.maximum_attempts = 2;
        }
        let command_resp = host.invoke(command_req).await;
        assert!(
            matches!(
                command_resp,
                DriverResponse::Result {
                    application_head: Some(12),
                    ..
                }
            ),
            "expected command failover result, got {command_resp:?}"
        );
        let primary_cmds = primary.scripted_command_inputs();
        let standby_cmds = standby.scripted_command_inputs();
        assert_eq!(primary_cmds.len(), 1);
        assert_eq!(standby_cmds.len(), 1);
        assert_eq!(primary_cmds, standby_cmds);

        let query_resp = host
            .invoke(DriverRequest::Invoke {
                request_id: "replica-query-1".to_owned(),
                operation: query_spec.public_name().to_owned(),
                input_schema_hash: query_spec.input_schema_hash(),
                input: BTreeMap::from([(
                    "item_id".to_owned(),
                    DriverValue::Uuid("018f0f8b-7c6d-7e31-8a4f-2c2d37a52b10".to_owned()),
                )]),
                options: InvokeOptions {
                    deadline_millis: 30_000,
                    maximum_attempts: 1,
                    read_after_commit: None,
                    cursor: None,
                    query_consistency: None,
                    accept_compact_result: false,
                    accept_packed_result: false,
                },
            })
            .await;
        assert!(
            matches!(
                query_resp,
                DriverResponse::Result {
                    application_head: Some(12),
                    ..
                }
            ),
            "expected replica query result, got {query_resp:?}"
        );
        assert_eq!(replica.scripted_queries().len(), 1);
        assert!(standby.scripted_queries().is_empty());
    }

    // req: DRV-001, DRV-003, DRV-005
    #[tokio::test]
    async fn live_credential_file_rotation_reloads_bearer_token_without_driver_restart() {
        let dir = std::env::temp_dir().join(format!(
            "riffdb-driver-live-cred-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("chmod 0700");
        let cred_path = dir.join("application.credential");
        let initial_token = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8";
        fs::write(&cred_path, initial_token.as_bytes()).expect("write initial token");
        fs::set_permissions(&cred_path, fs::Permissions::from_mode(0o600)).expect("chmod 0600");

        let database = DatabaseAlias::new("default").expect("database alias");
        let initial_cred =
            load_protected_bearer_credential(&cred_path).expect("load initial credential");
        let initial_meta =
            CallMetadata::authenticated(initial_cred).with_database(database.clone());
        let host = host()
            .with_credential_file(cred_path.clone(), database.clone())
            .expect("with credential file");

        assert!(
            host.resolve_call_metadata()
                .expect("initial metadata")
                .has_same_session_scope(&initial_meta)
        );

        // Atomically rotate the credential file via temp + rename, just as
        // `riffdb application deploy --replace-role-credential` does.
        let staging_path = dir.join("application.credential.tmp");
        let rotated_token = "BBECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8";
        fs::write(&staging_path, rotated_token.as_bytes()).expect("write staging token");
        fs::set_permissions(&staging_path, fs::Permissions::from_mode(0o600))
            .expect("chmod staging 0600");
        fs::rename(&staging_path, &cred_path).expect("atomic rename");

        let expected_rotated = CallMetadata::authenticated(
            load_protected_bearer_credential(&cred_path).expect("load rotated"),
        )
        .with_database(database);
        let resolved_after_rotation = host
            .resolve_call_metadata()
            .expect("rotated metadata resolved without restart");
        assert!(resolved_after_rotation.has_same_session_scope(&expected_rotated));
        assert!(!resolved_after_rotation.has_same_session_scope(&initial_meta));

        // Weakening file permissions to 0644 fails closed on subsequent resolves.
        fs::set_permissions(&cred_path, fs::Permissions::from_mode(0o644)).expect("chmod 0644");
        assert!(host.resolve_call_metadata().is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    // req: DRV-001, DRV-002, DRV-003, DRV-005
    #[tokio::test]
    async fn multi_application_driver_host_multiplexes_databases_and_roles_on_one_socket() {
        let catalog_todos = ApplicationCatalog::from_exact_artifacts(
            include_bytes!("../../../examples/agent-alpha/riffdb.application.lock.json"),
            include_bytes!("../../../examples/agent-alpha/generated/riffdb.application.exact.json"),
            include_bytes!("../../../examples/agent-alpha/generated/mcp/tools.json"),
            "todos",
            "AgentAlphaApplication",
        )
        .expect("todos catalog");
        let catalog_auth = ApplicationCatalog::from_exact_artifacts(
            include_bytes!("../../../examples/ticketdesk/riffdb.application.lock.json"),
            include_bytes!("../../../examples/ticketdesk/generated/riffdb.application.exact.json"),
            include_bytes!("../../../examples/ticketdesk/generated/mcp/tools.json"),
            "better_auth",
            "TicketDeskApplication",
        )
        .expect("auth catalog");

        let remote_hash = "ab".repeat(32);
        let pool = DriverPool::from_clients(
            vec![StableApplicationClient::scripted_for_test(
                riffdb_client_rust::v1::GetActiveContractResponse::default(),
            )],
            4,
        )
        .expect("pool");
        let meta_todos =
            CallMetadata::default().with_database(DatabaseAlias::new("todos").expect("db"));
        let meta_auth =
            CallMetadata::default().with_database(DatabaseAlias::new("better_auth").expect("db"));

        let host_todos = DriverHost::new(
            catalog_todos.clone(),
            pool.clone(),
            meta_todos.clone(),
            remote_hash.clone(),
        )
        .expect("todos host");
        let host_auth = DriverHost::new(
            catalog_auth.clone(),
            pool.clone(),
            meta_auth.clone(),
            remote_hash.clone(),
        )
        .expect("auth host");

        // Duplicate (database, role) registration fails closed.
        assert!(
            host_todos
                .clone()
                .with_additional_target(host_todos.clone())
                .is_err()
        );

        let mux_host = host_todos
            .with_additional_target(host_auth)
            .expect("multiplexed host");

        // Session 1: Handshake for AgentAlphaApplication with empty optional hashes and empty database
        // resolves uniquely to ("todos", "AgentAlphaApplication").
        let (resp1, session1) = mux_host.handshake_session(&DriverRequest::Handshake {
            request_id: "hs-1".to_owned(),
            protocol_version: DRIVER_PROTOCOL_VERSION,
            application_manifest_hash: String::new(),
            operation_catalog_hash: String::new(),
            contract_lineage: catalog_todos.contract_lineage().to_owned(),
            contract_version: catalog_todos.contract_version(),
            contract_bundle_hash: catalog_todos.contract_bundle_hash_hex(),
            value_registry_hash: DRIVER_VALUE_REGISTRY_HASH.to_owned(),
            error_registry_hash: DRIVER_ERROR_REGISTRY_HASH.to_owned(),
            database: String::new(),
            role: "AgentAlphaApplication".to_owned(),
            role_definition_hash: String::new(),
            remote_identity_hash: String::new(),
        });
        let session1 = session1.expect("session1 accepted");
        assert_eq!(
            resp1,
            DriverResponse::Handshake {
                request_id: "hs-1".to_owned(),
                protocol_version: DRIVER_PROTOCOL_VERSION,
                driver_identity: DRIVER_IDENTITY.to_owned(),
                application_manifest_hash: catalog_todos.application_manifest_hash(),
                operation_catalog_hash: catalog_todos.catalog_hash(),
                contract_lineage: catalog_todos.contract_lineage().to_owned(),
                contract_version: catalog_todos.contract_version(),
                contract_bundle_hash: catalog_todos.contract_bundle_hash_hex(),
                database: "todos".to_owned(),
                role: "AgentAlphaApplication".to_owned(),
                role_definition_hash: catalog_todos.role_definition_hash(),
                remote_identity_hash: remote_hash.clone(),
            }
        );
        assert!(
            session1
                .resolve_call_metadata()
                .expect("session1 meta")
                .has_same_session_scope(&meta_todos)
        );

        // Session 2: Handshake for TicketDeskApplication resolves to ("better_auth", "TicketDeskApplication")
        // and refuses operations from the "todos" catalog!
        let (resp2, session2) = mux_host.handshake_session(&DriverRequest::Handshake {
            request_id: "hs-2".to_owned(),
            protocol_version: DRIVER_PROTOCOL_VERSION,
            application_manifest_hash: String::new(),
            operation_catalog_hash: String::new(),
            contract_lineage: catalog_auth.contract_lineage().to_owned(),
            contract_version: catalog_auth.contract_version(),
            contract_bundle_hash: catalog_auth.contract_bundle_hash_hex(),
            value_registry_hash: DRIVER_VALUE_REGISTRY_HASH.to_owned(),
            error_registry_hash: DRIVER_ERROR_REGISTRY_HASH.to_owned(),
            database: "better_auth".to_owned(),
            role: "TicketDeskApplication".to_owned(),
            role_definition_hash: String::new(),
            remote_identity_hash: String::new(),
        });
        let session2 = session2.expect("session2 accepted");
        assert!(matches!(
            resp2,
            DriverResponse::Handshake {
                ref database,
                ref role,
                ..
            } if database == "better_auth" && role == "TicketDeskApplication"
        ));
        assert!(
            session2
                .resolve_call_metadata()
                .expect("session2 meta")
                .has_same_session_scope(&meta_auth)
        );
        let forbidden_mutate = session2
            .invoke(command_request(&session1, "reader-cannot-mutate"))
            .await;
        assert!(matches!(
            forbidden_mutate,
            DriverResponse::Error {
                ref code,
                ..
            } if code == "RDB-DRIVER-0004"
        ));

        // Omitting role when contract_lineage uniquely selects one target resolves role automatically.
        let (resp_role_omitted, session_role_omitted) =
            mux_host.handshake_session(&DriverRequest::Handshake {
                request_id: "hs-role-omitted".to_owned(),
                protocol_version: DRIVER_PROTOCOL_VERSION,
                application_manifest_hash: String::new(),
                operation_catalog_hash: String::new(),
                contract_lineage: catalog_todos.contract_lineage().to_owned(),
                contract_version: catalog_todos.contract_version(),
                contract_bundle_hash: catalog_todos.contract_bundle_hash_hex(),
                value_registry_hash: DRIVER_VALUE_REGISTRY_HASH.to_owned(),
                error_registry_hash: DRIVER_ERROR_REGISTRY_HASH.to_owned(),
                database: String::new(),
                role: String::new(),
                role_definition_hash: String::new(),
                remote_identity_hash: String::new(),
            });
        assert!(session_role_omitted.is_some());
        assert!(matches!(
            resp_role_omitted,
            DriverResponse::Handshake {
                ref database,
                ref role,
                ..
            } if database == "todos" && role == "AgentAlphaApplication"
        ));

        // Ambiguous handshake across multiple targets fails closed with RDB-DRIVER-0002.
        let (resp_ambiguous, session_ambiguous) =
            mux_host.handshake_session(&DriverRequest::Handshake {
                request_id: "hs-ambiguous".to_owned(),
                protocol_version: DRIVER_PROTOCOL_VERSION,
                application_manifest_hash: String::new(),
                operation_catalog_hash: String::new(),
                contract_lineage: String::new(),
                contract_version: 0,
                contract_bundle_hash: String::new(),
                value_registry_hash: DRIVER_VALUE_REGISTRY_HASH.to_owned(),
                error_registry_hash: DRIVER_ERROR_REGISTRY_HASH.to_owned(),
                database: String::new(),
                role: String::new(),
                role_definition_hash: String::new(),
                remote_identity_hash: String::new(),
            });
        assert!(session_ambiguous.is_none());
        assert!(matches!(
            resp_ambiguous,
            DriverResponse::Error {
                ref code,
                ..
            } if code == "RDB-DRIVER-0002"
        ));
    }

    // req: DRV-005, DRV-010, DRV-011
    #[tokio::test]
    async fn handshake_sessions_isolate_inflight_identities_and_cancellation() {
        let channel = Endpoint::from_static("http://127.0.0.1:9").connect_lazy();
        let clients = vec![
            StableApplicationClient::from_channel(channel.clone()),
            StableApplicationClient::from_channel(channel),
        ];
        let catalog = ApplicationCatalog::from_exact_artifacts(
            include_bytes!("../../../examples/agent-alpha/riffdb.application.lock.json"),
            include_bytes!("../../../examples/agent-alpha/generated/riffdb.application.exact.json"),
            include_bytes!("../../../examples/agent-alpha/generated/mcp/tools.json"),
            "default",
            "AgentAlphaApplication",
        )
        .expect("catalog");
        let pool = DriverPool::from_clients(clients, 2).expect("pool");
        let root =
            DriverHost::new(catalog, pool, CallMetadata::default(), "00".repeat(32)).expect("host");
        let handshake = DriverRequest::Handshake {
            request_id: "hs".to_owned(),
            protocol_version: DRIVER_PROTOCOL_VERSION,
            application_manifest_hash: String::new(),
            operation_catalog_hash: String::new(),
            contract_lineage: String::new(),
            contract_version: 0,
            contract_bundle_hash: String::new(),
            value_registry_hash: DRIVER_VALUE_REGISTRY_HASH.to_owned(),
            error_registry_hash: DRIVER_ERROR_REGISTRY_HASH.to_owned(),
            database: String::new(),
            role: String::new(),
            role_definition_hash: String::new(),
            remote_identity_hash: String::new(),
        };
        let (_, Some(session_a)) = root.handshake_session(&handshake) else {
            panic!("session_a handshake must succeed");
        };
        let (_, Some(session_b)) = root.handshake_session(&handshake) else {
            panic!("session_b handshake must succeed");
        };

        let mut invoke_a = Box::pin(session_a.invoke(command_request(&session_a, "shared-req-id")));
        assert!(poll_once(invoke_a.as_mut()).is_pending());

        // Session B cannot see or cancel Session A's in-flight request when idle.
        assert_eq!(
            session_b
                .cancel("probe-cancel-from-b".to_owned(), "shared-req-id".to_owned())
                .await,
            DriverResponse::Cancelled {
                request_id: "probe-cancel-from-b".to_owned(),
                target_request_id: "shared-req-id".to_owned(),
                terminal: true,
                outcome_uncertain: false,
            }
        );
        assert!(poll_once(invoke_a.as_mut()).is_pending());

        // Session B can concurrently register the exact same `request_id` without RDB-DRIVER-0005.
        let mut invoke_b = Box::pin(session_b.invoke(command_request(&session_b, "shared-req-id")));
        assert!(
            poll_once(invoke_b.as_mut()).is_pending(),
            "separate socket sessions must not collide on RDB-DRIVER-0005"
        );
        // Cancelling on Session B cancels only Session B's request, never Session A's.
        assert_eq!(
            session_b
                .cancel("cancel-from-b".to_owned(), "shared-req-id".to_owned())
                .await,
            DriverResponse::Cancelled {
                request_id: "cancel-from-b".to_owned(),
                target_request_id: "shared-req-id".to_owned(),
                terminal: false,
                outcome_uncertain: true,
            }
        );
        assert!(matches!(
            invoke_b.await,
            DriverResponse::Error { ref code, outcome_uncertain: true, .. } if code == "RDB-APP-0002"
        ));
        assert!(
            poll_once(invoke_a.as_mut()).is_pending(),
            "session B cancellation must not cancel session A's in-flight command"
        );
    }
}
