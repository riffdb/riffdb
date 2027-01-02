#![deny(unsafe_code)]

//! In-process Rust N-API v3 bridge for the TypeScript `@riffdb/client` runtime (`ADR-0454`).
//!
//! All TLS verification, protected credential loading, gRPC status trust,
//! retries, idempotency uncertainty recovery, value lowering/raising, and
//! structured error classification are delegated directly to `riffdb-driver-host`.
//! Zero hand-written `unsafe` code is permitted in this crate; `#[allow(unsafe_code)]`
//! appears solely on `#[napi]` macro-annotated FFI entry points.

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use napi::Result;
use napi::bindgen_prelude::{Error as NapiError, Status};
use napi_derive::napi;
use riffdb_config::{
    CanonicalHttpsEndpoint, ClientTrustRootConfig, ProtectedFilePath, TlsClientConfig,
    TlsServerIdentity,
};
use riffdb_driver_host::in_process::{
    ApplicationClientError, ApplicationCommand, ApplicationContextualReaction, ApplicationContract,
    ApplicationEventConsumer, ApplicationLiveQueryStream, ApplicationReactiveOperation,
    ApplicationValue, AttemptBudget, BearerCredential, CallMetadata, DatabaseAlias,
    EventConsumerOptions, LiveQueryCursor, NamedQuery, QueryOptions, StableApplicationClient,
    TraceParent, VectorStateInspection, VectorStateInspectionKind,
    application_error_to_driver_response, command_result_to_driver_response,
    compute_remote_identity_hash, is_saga_by_identity_input, load_protected_bearer_credential,
    local_driver_error, parse_event_checkpoint, parse_event_lease, parse_event_leases,
    query_dispatch_to_driver_response, raise_consumer_public_status, raise_contextual_batch,
    raise_event_acknowledgements, raise_event_batch, raise_event_mutation_result,
    raise_live_update, vector_inspection_to_driver_response,
};
use riffdb_driver_host::{
    DriverBatchItem, DriverBatchOutcome, DriverPool, DriverResponse, DriverValue, dispatch_command,
    dispatch_named_query, lower_driver_value,
};
use serde::Deserialize;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{oneshot, watch};
use tokio::task::{AbortHandle, JoinSet};

const MAX_BRIDGE_BYTES: usize = 4 * 1_024 * 1_024;
const MAX_IN_FLIGHT: usize = 256;
const MAX_WATCHES: usize = 64;
const MAX_BATCH_ITEMS: usize = 4_096;
const MAX_BATCH_CONCURRENCY: usize = 384;
const MAX_DEADLINE_MILLIS: u64 = 300_000;
const REACTIVE_PROCESSING_ALLOWANCE_MILLIS: u64 = 5_000;
const WORKER_THREADS: usize = 4;

static TOKIO_RUNTIME: OnceLock<Runtime> = OnceLock::new();

fn runtime() -> Result<&'static Runtime> {
    if let Some(rt) = TOKIO_RUNTIME.get() {
        return Ok(rt);
    }
    let built = Builder::new_multi_thread()
        .enable_all()
        .worker_threads(WORKER_THREADS)
        .thread_name("riffdb-node-native")
        .build()
        .map_err(|_| NapiError::new(Status::GenericFailure, "failed to start RiffDB runtime"))?;
    let _ = TOKIO_RUNTIME.set(built);
    TOKIO_RUNTIME
        .get()
        .ok_or_else(|| NapiError::new(Status::GenericFailure, "RiffDB runtime unavailable"))
}

fn invalid_input(message: &str) -> NapiError {
    NapiError::new(Status::InvalidArg, message.to_owned())
}

fn connection_error(message: &str) -> NapiError {
    NapiError::new(Status::GenericFailure, message.to_owned())
}

fn parse_bounded_json<T: for<'de> Deserialize<'de>>(raw: &str) -> Result<T> {
    if raw.is_empty() || raw.len() > MAX_BRIDGE_BYTES {
        return Err(invalid_input(
            "RiffDB native request exceeds bridge byte bound",
        ));
    }
    serde_json::from_str(raw).map_err(|_| invalid_input("invalid RiffDB native request payload"))
}

fn serialize_driver_response(response: &DriverResponse) -> Result<String> {
    let encoded = serde_json::to_string(response)
        .map_err(|_| NapiError::new(Status::GenericFailure, "failed to encode driver response"))?;
    if encoded.len() > MAX_BRIDGE_BYTES * 2 {
        return Err(NapiError::new(
            Status::GenericFailure,
            "RiffDB native response exceeds bridge byte bound",
        ));
    }
    Ok(encoded)
}

fn decode_hex_32(raw: &str) -> std::result::Result<[u8; 32], ()> {
    if raw.len() != 64 {
        return Err(());
    }
    let mut out = [0u8; 32];
    let bytes = raw.as_bytes();
    for (i, slot) in out.iter_mut().enumerate() {
        let hi = decode_hex_nibble(bytes[i * 2])?;
        let lo = decode_hex_nibble(bytes[i * 2 + 1])?;
        *slot = (hi << 4) | lo;
    }
    Ok(out)
}

fn decode_hex_nibble(byte: u8) -> std::result::Result<u8, ()> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(()),
    }
}

fn encode_hex_32(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for byte in bytes {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0xf)]));
    }
    out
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

fn loopback_http_authority_host(endpoint: &str) -> Option<&str> {
    let rest = endpoint.strip_prefix("http://")?;
    let authority = rest.split('/').next()?;
    if authority.starts_with("[::1]:") || authority == "[::1]" {
        return Some("::1");
    }
    let host = authority.split(':').next()?;
    (host == "127.0.0.1" || host == "localhost").then_some(host)
}

fn validate_tenant(value: &str) -> Result<String> {
    if value.is_empty() || value.len() > 128 || value.bytes().any(|b| b <= 0x20 || b > 0x7E) {
        return Err(invalid_input(
            "RiffDB tenant must be 1..128 visible ASCII characters",
        ));
    }
    Ok(value.to_owned())
}

fn lower_driver_record(
    record: BTreeMap<String, DriverValue>,
) -> std::result::Result<BTreeMap<String, ApplicationValue>, ApplicationClientError> {
    let mut out = BTreeMap::new();
    for (key, value) in record {
        let lowered =
            lower_driver_value(value).map_err(|_| ApplicationClientError::InvalidInput)?;
        out.insert(key, lowered);
    }
    Ok(out)
}

fn take_string(
    input: &mut BTreeMap<String, ApplicationValue>,
    name: &str,
) -> std::result::Result<String, ApplicationClientError> {
    match input.remove(name) {
        Some(ApplicationValue::String(value)) if !value.is_empty() => Ok(value),
        _ => Err(ApplicationClientError::InvalidInput),
    }
}

fn take_bounded_u64(
    input: &mut BTreeMap<String, ApplicationValue>,
    name: &str,
    default: u64,
    minimum: u64,
    maximum: u64,
) -> std::result::Result<u64, ApplicationClientError> {
    let value = match input.remove(name) {
        None | Some(ApplicationValue::Null) => default,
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

fn take_record(
    input: &mut BTreeMap<String, ApplicationValue>,
    name: &str,
) -> std::result::Result<BTreeMap<String, ApplicationValue>, ApplicationClientError> {
    match input.remove(name) {
        Some(ApplicationValue::Record(fields)) => Ok(fields),
        _ => Err(ApplicationClientError::InvalidInput),
    }
}

fn metadata_with_deadline(base: &CallMetadata, deadline_millis: u64) -> CallMetadata {
    let bounded = deadline_millis.clamp(1, MAX_DEADLINE_MILLIS);
    Instant::now()
        .checked_add(Duration::from_millis(bounded))
        .map_or_else(
            || base.clone(),
            |deadline| base.clone().with_request_deadline(deadline),
        )
}

fn outcome_unknown_error(request_id: String, operation: &str) -> DriverResponse {
    local_driver_error(
        Some(request_id),
        Some(operation.to_owned()),
        "RDB-UNCERTAIN-0101",
        "uncertainty",
        "command outcome is not yet known",
        true,
        "resolve_with_same_idempotency_key",
    )
}

fn cancelled_query_error(request_id: String, operation: &str) -> DriverResponse {
    local_driver_error(
        Some(request_id),
        Some(operation.to_owned()),
        "RDB-APP-0002",
        "control",
        "application request was cancelled",
        false,
        "none",
    )
}

fn deadline_error(request_id: String, operation: &str, is_command: bool) -> DriverResponse {
    if is_command {
        return outcome_unknown_error(request_id, operation);
    }
    local_driver_error(
        Some(request_id),
        Some(operation.to_owned()),
        "RDB-APP-0003",
        "control",
        "application request deadline elapsed",
        false,
        "retry",
    )
}

fn driver_response_to_batch_outcome(response: DriverResponse) -> DriverBatchOutcome {
    match response {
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
            operation: None,
            symbol_path: Vec::new(),
            authorization_diagnostic: None,
            idempotency_diagnostic: None,
            resource: None,
            contract_lineage: None,
            contract_version: None,
            trace_id: None,
            incident_id: None,
            message: "the RiffDB peer returned an invalid application response".to_owned(),
            recovery_action: "contact_operator".to_owned(),
            outcome_uncertain: true,
        },
    }
}

/// Opaque, redacted Rust-held bearer credential handle for Node.js (`ADR-0454`).
#[allow(unsafe_code)]
#[napi]
#[derive(Clone)]
pub struct NativeBearerCredential {
    inner: BearerCredential,
}

#[allow(unsafe_code)]
#[napi]
impl NativeBearerCredential {
    /// Validates and wraps a raw bearer token in opaque Rust memory.
    #[napi(constructor)]
    pub fn new(token: String) -> Result<Self> {
        BearerCredential::new(&token)
            .map(|inner| Self { inner })
            .map_err(|_| invalid_input("invalid RiffDB bearer credential"))
    }

    /// Loads and verifies a bearer credential from a permission-checked file.
    #[napi(factory)]
    pub fn from_protected_file(path: String) -> Result<Self> {
        load_protected_bearer_credential(Path::new(&path))
            .map(|inner| Self { inner })
            .map_err(|_| invalid_input("failed to load protected RiffDB bearer credential file"))
    }

    /// Constant-time comparison of two bearer credential handles.
    #[napi]
    pub fn has_same_presentation(&self, other: &NativeBearerCredential) -> bool {
        self.inner.has_same_presentation(&other.inner)
    }

    /// Always returns the redacted placeholder; never exposes credential material.
    #[napi(js_name = "toString")]
    pub fn redacted_string(&self) -> String {
        "BearerCredential([REDACTED])".to_owned()
    }

    /// Always returns the redacted placeholder for JSON serialization safety.
    #[napi(js_name = "toJSON")]
    pub fn to_json(&self) -> String {
        "BearerCredential([REDACTED])".to_owned()
    }
}

#[derive(Deserialize)]
struct ConnectConfig {
    endpoint: String,
    #[serde(default)]
    credential_file: Option<String>,
    #[serde(default)]
    tls_trust_root: Option<String>,
    #[serde(default)]
    tls_server_name: Option<String>,
    #[serde(default)]
    database: Option<String>,
    #[serde(default)]
    tenant: Option<String>,
    #[serde(default)]
    trace_parent: Option<String>,
    #[serde(default)]
    pool_connections: Option<u32>,
    #[serde(default)]
    streams_per_connection: Option<u32>,
}

#[derive(Deserialize)]
struct IdentityConstraintsJson {
    #[serde(default)]
    database: Option<String>,
    #[serde(default)]
    role: Option<String>,
    #[serde(default)]
    contract_lineage: Option<String>,
    #[serde(default)]
    contract_version: Option<u64>,
    #[serde(default)]
    contract_bundle_hash: Option<String>,
    #[serde(default)]
    application_manifest_hash: Option<String>,
    #[serde(default)]
    operation_catalog_hash: Option<String>,
    #[serde(default)]
    role_definition_hash: Option<String>,
    #[serde(default)]
    remote_identity_hash: Option<String>,
}

#[derive(Deserialize)]
struct CommandRequestJson {
    request_id: String,
    contract_lineage: String,
    contract_version: u64,
    command_name: String,
    plan_hash: String,
    input: BTreeMap<String, DriverValue>,
    #[serde(default)]
    by_identity: bool,
    #[serde(default = "default_attempts")]
    maximum_attempts: u32,
    #[serde(default = "default_deadline")]
    deadline_millis: u64,
}

#[derive(Deserialize)]
struct CommandBatchRequestJson {
    request_id: String,
    contract_lineage: String,
    contract_version: u64,
    command_name: String,
    plan_hash: String,
    items: Vec<BTreeMap<String, DriverValue>>,
    concurrency: usize,
    checkpoint: usize,
    #[serde(default = "default_attempts")]
    maximum_attempts: u32,
    #[serde(default = "default_deadline")]
    deadline_millis: u64,
}

#[derive(Deserialize)]
struct NamedQueryRequestJson {
    request_id: String,
    contract_lineage: String,
    contract_version: u64,
    contract_bundle_hash: String,
    module_hash: String,
    query_name: String,
    plan_hash: String,
    parameters: BTreeMap<String, DriverValue>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    read_after_commit: Option<u64>,
    #[serde(default)]
    query_consistency: Option<String>,
    #[serde(default = "default_attempts")]
    maximum_attempts: u32,
    #[serde(default = "default_deadline")]
    deadline_millis: u64,
    #[serde(default)]
    accept_compact_result: bool,
    #[serde(default)]
    accept_packed_result: bool,
}

#[derive(Deserialize)]
struct VectorInspectionRequestJson {
    request_id: String,
    contract_lineage: String,
    contract_version: u64,
    contract_bundle_hash: String,
    entity_name: String,
    field_name: String,
    kind: String,
    partition: DriverValue,
    limit: u32,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default = "default_deadline")]
    deadline_millis: u64,
}

#[derive(Deserialize)]
struct ReactiveRequestJson {
    request_id: String,
    action: String,
    reactive_module_hash: String,
    operation_name: String,
    #[serde(default)]
    consumer_name: Option<String>,
    input: BTreeMap<String, DriverValue>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default = "default_deadline")]
    deadline_millis: u64,
    #[serde(default)]
    contract_version: Option<u64>,
    #[serde(default)]
    reaction_name: Option<String>,
    #[serde(default)]
    reaction_command_name: Option<String>,
    #[serde(default)]
    reaction_command_id: Option<u32>,
    #[serde(default)]
    causation_token: Option<String>,
}

const fn default_attempts() -> u32 {
    3
}

const fn default_deadline() -> u64 {
    30_000
}

enum InFlightEntry {
    /// Synchronously reserved before the async N-API dispatch starts polling.
    Reserved { cancel_tx: watch::Sender<bool> },
    /// Spawned Tokio task with both cooperative watch signal and hard abort handle.
    Running {
        abort: AbortHandle,
        cancel_tx: watch::Sender<bool>,
    },
}

#[derive(Clone, Debug)]
struct VerifiedDirectIdentity {
    database_alias: String,
    contract_lineage: String,
    pinned_version: Option<u64>,
    pinned_bundle_hash: Option<String>,
}

struct InFlightCleanupGuard {
    inner: Arc<NativeTransportInner>,
    request_id: String,
}

impl Drop for InFlightCleanupGuard {
    fn drop(&mut self) {
        self.inner.finish_in_flight(&self.request_id);
    }
}

struct NativeTransportInner {
    pool: DriverPool,
    metadata: CallMetadata,
    database: Option<String>,
    tenant: Option<String>,
    remote_identity_hash: String,
    verified_identity: Mutex<Option<VerifiedDirectIdentity>>,
    in_flight: Mutex<BTreeMap<String, InFlightEntry>>,
    watches: Mutex<BTreeMap<String, (LiveQueryCursor, ApplicationLiveQueryStream)>>,
    closed: AtomicBool,
}

impl NativeTransportInner {
    fn ensure_open(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(connection_error("RiffDB native transport is closed"));
        }
        Ok(())
    }

    fn reserve_in_flight(
        &self,
        request_id: &str,
        operation: Option<String>,
    ) -> Result<Option<String>> {
        if request_id.is_empty() || request_id.len() > 128 {
            return Err(invalid_input("invalid RiffDB native request identity"));
        }
        self.ensure_open()?;
        let mut map = self
            .in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.closed.load(Ordering::Acquire) {
            return Err(connection_error("RiffDB native transport is closed"));
        }
        if map.len() >= MAX_IN_FLIGHT {
            let response = local_driver_error(
                Some(request_id.to_owned()),
                operation,
                "RDB-CAPACITY-0101",
                "capacity",
                "service is over capacity",
                false,
                "retry",
            );
            return Ok(Some(serialize_driver_response(&response)?));
        }
        if map.contains_key(request_id) {
            let response = local_driver_error(
                Some(request_id.to_owned()),
                operation,
                "RDB-DRIVER-0005",
                "input",
                "driver request identity is already in flight",
                false,
                "correct_request",
            );
            return Ok(Some(serialize_driver_response(&response)?));
        }
        let (cancel_tx, _) = watch::channel(false);
        map.insert(request_id.to_owned(), InFlightEntry::Reserved { cancel_tx });
        Ok(None)
    }

    fn finish_in_flight(&self, request_id: &str) {
        let mut map = self
            .in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.remove(request_id);
    }

    fn verified_identity(&self) -> Option<VerifiedDirectIdentity> {
        self.verified_identity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn check_operation_identity(
        &self,
        request_id: &str,
        operation: &str,
        contract_lineage: &str,
        expected_version: Option<u64>,
        expected_bundle_hash: Option<&str>,
    ) -> std::result::Result<(), Box<DriverResponse>> {
        let Some(verified) = self.verified_identity() else {
            return Err(Box::new(local_driver_error(
                Some(request_id.to_owned()),
                Some(operation.to_owned()),
                "RDB-DRIVER-0001",
                "protocol",
                "driver session handshake is required before invoking operations",
                false,
                "restart_handshake",
            )));
        };
        let mut mismatched = Vec::new();
        if contract_lineage != verified.contract_lineage {
            mismatched.push("contract_lineage");
        }
        if let (Some(pinned), Some(requested)) = (verified.pinned_version, expected_version)
            && pinned != requested
        {
            mismatched.push("contract_version");
        }
        if let (Some(pinned), Some(requested)) =
            (verified.pinned_bundle_hash.as_deref(), expected_bundle_hash)
            && pinned != requested
        {
            mismatched.push("contract_bundle_hash");
        }
        if !mismatched.is_empty() {
            return Err(Box::new(local_driver_error(
                Some(request_id.to_owned()),
                Some(operation.to_owned()),
                "RDB-DRIVER-0002",
                "identity",
                &format!(
                    "driver application identity does not match (mismatched: {})",
                    mismatched.join(", ")
                ),
                false,
                "regenerate_bindings",
            )));
        }
        Ok(())
    }

    fn watch_key(module_hash: &str, operation_name: &str) -> String {
        format!("{module_hash}:{operation_name}")
    }

    fn take_watch(
        &self,
        module_hash: &str,
        operation_name: &str,
        cursor: &LiveQueryCursor,
    ) -> Option<ApplicationLiveQueryStream> {
        let key = Self::watch_key(module_hash, operation_name);
        let mut watches = self
            .watches
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let matches = watches
            .get(&key)
            .is_some_and(|(stored, _)| stored == cursor);
        if matches {
            watches.remove(&key).map(|(_, stream)| stream)
        } else {
            None
        }
    }

    fn store_watch(
        &self,
        module_hash: &str,
        operation_name: &str,
        cursor: LiveQueryCursor,
        stream: ApplicationLiveQueryStream,
    ) {
        let key = Self::watch_key(module_hash, operation_name);
        let mut watches = self
            .watches
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if watches.len() >= MAX_WATCHES
            && !watches.contains_key(&key)
            && let Some(first_key) = watches.keys().next().cloned()
        {
            watches.remove(&first_key);
        }
        watches.insert(key, (cursor, stream));
    }

    async fn run_cancellable<M, F>(
        self: &Arc<Self>,
        request_id: String,
        operation: String,
        is_command: bool,
        deadline_millis: u64,
        make_future: M,
    ) -> Result<String>
    where
        M: FnOnce(watch::Receiver<bool>) -> F,
        F: std::future::Future<Output = DriverResponse> + Send + 'static,
    {
        let rt = runtime()?;
        let (tx, rx) = oneshot::channel::<DriverResponse>();
        let bounded_deadline = deadline_millis.clamp(
            1,
            MAX_DEADLINE_MILLIS + REACTIVE_PROCESSING_ALLOWANCE_MILLIS,
        );

        // Transition Reserved -> Running (or create Running) atomically while
        // holding `in_flight` BEFORE spawning any Tokio task, eliminating the
        // cancellation registration race.
        {
            let mut map = self
                .in_flight
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.closed.load(Ordering::Acquire) {
                map.remove(&request_id);
                return Err(connection_error("RiffDB native transport is closed"));
            }
            let cancel_tx = match map.remove(&request_id) {
                Some(InFlightEntry::Reserved { cancel_tx }) => {
                    if *cancel_tx.borrow() {
                        // Cancelled synchronously before dispatch; zero wire work.
                        return serialize_driver_response(&local_driver_error(
                            Some(request_id),
                            Some(operation),
                            "RDB-APP-0002",
                            "control",
                            "application request was cancelled before submission",
                            false,
                            "none",
                        ));
                    }
                    cancel_tx
                }
                Some(existing @ InFlightEntry::Running { .. }) => {
                    map.insert(request_id.clone(), existing);
                    return serialize_driver_response(&local_driver_error(
                        Some(request_id),
                        Some(operation),
                        "RDB-DRIVER-0005",
                        "input",
                        "driver request identity is already in flight",
                        false,
                        "correct_request",
                    ));
                }
                None => {
                    if map.len() >= MAX_IN_FLIGHT {
                        return serialize_driver_response(&local_driver_error(
                            Some(request_id),
                            Some(operation),
                            "RDB-CAPACITY-0101",
                            "capacity",
                            "service is over capacity",
                            false,
                            "retry",
                        ));
                    }
                    let (cancel_tx, _) = watch::channel(false);
                    cancel_tx
                }
            };

            let mut cancel_rx_outer = cancel_tx.subscribe();
            let cancel_rx_inner = cancel_tx.subscribe();
            let future = make_future(cancel_rx_inner);
            let cleanup = InFlightCleanupGuard {
                inner: Arc::clone(self),
                request_id: request_id.clone(),
            };
            let req_id_for_timeout = request_id.clone();
            let op_for_timeout = operation.clone();
            let join_handle = rt.spawn(async move {
                let _cleanup = cleanup;
                let response = tokio::select! {
                    biased;
                    _ = wait_cancelled(&mut cancel_rx_outer) => {
                        if is_command {
                            outcome_unknown_error(req_id_for_timeout, &op_for_timeout)
                        } else {
                            cancelled_query_error(req_id_for_timeout, &op_for_timeout)
                        }
                    }
                    timed = tokio::time::timeout(Duration::from_millis(bounded_deadline), future) => {
                        match timed {
                            Ok(resp) => resp,
                            Err(_) => deadline_error(req_id_for_timeout, &op_for_timeout, is_command),
                        }
                    }
                };
                let _ = tx.send(response);
            });

            map.insert(
                request_id.clone(),
                InFlightEntry::Running {
                    abort: join_handle.abort_handle(),
                    cancel_tx,
                },
            );
        }

        let response = match rx.await {
            Ok(response) => response,
            Err(_) => {
                self.finish_in_flight(&request_id);
                if is_command {
                    outcome_unknown_error(request_id, &operation)
                } else {
                    cancelled_query_error(request_id, &operation)
                }
            }
        };
        serialize_driver_response(&response)
    }
}

/// In-process Rust N-API transport backed by `riffdb-driver-host` (`ADR-0454`).
#[allow(unsafe_code)]
#[napi]
pub struct NativeTransport {
    inner: Arc<NativeTransportInner>,
}

#[allow(unsafe_code)]
#[napi]
impl NativeTransport {
    /// Connects a bounded, verified TLS (or local loopback) pool directly to `riffdbd`.
    #[napi(factory)]
    pub async fn connect(
        config_json: String,
        credential: Option<&NativeBearerCredential>,
    ) -> Result<NativeTransport> {
        let config: ConnectConfig = parse_bounded_json(&config_json)?;
        let pool_connections = config.pool_connections.unwrap_or(2);
        let streams_per_connection = config.streams_per_connection.unwrap_or(64);
        let pool_connections_nz = NonZeroU32::new(pool_connections)
            .filter(|v| v.get() <= 16)
            .ok_or_else(|| invalid_input("pool_connections must be in 1..=16"))?;
        let streams_nz = NonZeroU32::new(streams_per_connection)
            .filter(|v| v.get() <= 256)
            .ok_or_else(|| invalid_input("streams_per_connection must be in 1..=256"))?;

        let resolved_credential = match (credential, config.credential_file.as_deref()) {
            (Some(handle), None) => Some(handle.inner.clone()),
            (None, Some(path)) if !path.is_empty() => Some(
                load_protected_bearer_credential(Path::new(path)).map_err(|_| {
                    invalid_input("failed to load protected RiffDB bearer credential file")
                })?,
            ),
            (Some(_), Some(_)) => {
                return Err(invalid_input(
                    "provide either credential handle or credential_file, not both",
                ));
            }
            (None, _) => None,
        };

        let mut metadata = resolved_credential
            .map(CallMetadata::authenticated)
            .unwrap_or_default();
        let validated_db = if let Some(database) = config.database.filter(|d| !d.is_empty()) {
            let alias = DatabaseAlias::new(database.clone())
                .map_err(|_| invalid_input("invalid RiffDB database alias"))?;
            metadata = metadata.with_database(alias);
            Some(database)
        } else {
            None
        };
        if let Some(trace_parent) = config.trace_parent.filter(|t| !t.is_empty()) {
            let tp = TraceParent::new(&trace_parent)
                .map_err(|_| invalid_input("invalid RiffDB trace_parent"))?;
            metadata = metadata.with_trace_parent(tp);
        }
        let validated_tenant = config
            .tenant
            .as_deref()
            .filter(|t| !t.is_empty())
            .map(validate_tenant)
            .transpose()?;

        let endpoint = config.endpoint.trim().to_owned();
        let tls_trust_root = config.tls_trust_root.filter(|v| !v.is_empty());
        let tls_server_name = config.tls_server_name.filter(|v| !v.is_empty());

        let rt = runtime()?;
        let (tx, rx) = oneshot::channel::<Result<(DriverPool, String)>>();
        rt.spawn(async move {
            let pool_result = async {
                if endpoint.starts_with("https://") {
                    let parsed_endpoint = CanonicalHttpsEndpoint::parse(&endpoint)
                        .map_err(|_| invalid_input("invalid RiffDB HTTPS endpoint"))?;
                    let trust_root = match tls_trust_root {
                        Some(path) => ClientTrustRootConfig::ExplicitPemFile(
                            ProtectedFilePath::new(Path::new(&path).to_path_buf())
                                .map_err(|_| invalid_input("invalid RiffDB TLS trust root path"))?,
                        ),
                        None => ClientTrustRootConfig::SystemCaBundle,
                    };
                    let server_name = match tls_server_name {
                        Some(name) => TlsServerIdentity::parse(&name)
                            .map_err(|_| invalid_input("invalid RiffDB TLS server name"))?,
                        None => parsed_endpoint.identity().clone(),
                    };
                    let tls = TlsClientConfig::with_trust_root_config(
                        parsed_endpoint,
                        trust_root,
                        server_name,
                        Duration::from_secs(10),
                        Duration::from_secs(30),
                        pool_connections_nz,
                        streams_nz,
                    )
                    .map_err(|_| invalid_input("invalid RiffDB TLS configuration"))?;
                    let remote_identity_hash = compute_remote_identity_hash(
                        &endpoint,
                        &tls.expected_server_identity().as_str(),
                    );
                    let pool = DriverPool::connect_verified_tls(&tls)
                        .await
                        .map_err(|_| {
                            connection_error("failed to connect verified TLS RiffDB peer")
                        })?;
                    Ok((pool, remote_identity_hash))
                } else if let Some(host) = loopback_http_authority_host(&endpoint) {
                    if tls_trust_root.is_some() || tls_server_name.is_some() {
                        return Err(invalid_input(
                            "TLS trust root or server name requires an https:// RiffDB endpoint",
                        ));
                    }
                    let remote_identity_hash = compute_remote_identity_hash(&endpoint, host);
                    let count = usize::try_from(pool_connections_nz.get()).unwrap_or(1);
                    let streams = usize::try_from(streams_nz.get()).unwrap_or(64);
                    let mut clients = Vec::with_capacity(count);
                    for _ in 0..count {
                        let client = StableApplicationClient::connect_uri(endpoint.clone())
                            .await
                            .map_err(|_| {
                                connection_error("failed to connect loopback RiffDB peer")
                            })?;
                        clients.push(client);
                    }
                    let pool =
                        DriverPool::from_in_process_clients(clients, count.saturating_mul(streams))
                            .map_err(|_| invalid_input("invalid RiffDB pool configuration"))?;
                    Ok((pool, remote_identity_hash))
                } else {
                    Err(invalid_input(
                        "RiffDB endpoint must use https:// (or http:// on loopback for local development)",
                    ))
                }
            }
            .await;
            let _ = tx.send(pool_result);
        });

        let (pool, remote_identity_hash) = rx
            .await
            .map_err(|_| connection_error("RiffDB connect task aborted"))??;

        Ok(NativeTransport {
            inner: Arc::new(NativeTransportInner {
                pool,
                metadata,
                database: validated_db,
                tenant: validated_tenant,
                remote_identity_hash,
                verified_identity: Mutex::new(None),
                in_flight: Mutex::new(BTreeMap::new()),
                watches: Mutex::new(BTreeMap::new()),
                closed: AtomicBool::new(false),
            }),
        })
    }

    /// Verifies caller-supplied identity assertions against the authoritative
    /// remote contract (`GetActiveContract` / `GetContractVersion`) and fails
    /// closed with `RDB-DRIVER-0002` on any mismatch or unverifiable assertion.
    #[napi]
    pub async fn verify_identity(&self, constraints_json: String) -> Result<String> {
        let constraints: IdentityConstraintsJson = parse_bounded_json(&constraints_json)?;
        self.inner.ensure_open()?;
        let inner = Arc::clone(&self.inner);
        let rt = runtime()?;
        let (tx, rx) = oneshot::channel::<DriverResponse>();
        rt.spawn(async move {
            let response = async move {
                let mut unverified = Vec::new();
                if constraints
                    .role
                    .as_deref()
                    .is_some_and(|value| !value.is_empty())
                {
                    unverified.push("role");
                }
                if constraints
                    .role_definition_hash
                    .as_deref()
                    .is_some_and(|value| !value.is_empty())
                {
                    unverified.push("role_definition_hash");
                }
                if constraints
                    .application_manifest_hash
                    .as_deref()
                    .is_some_and(|value| !value.is_empty())
                {
                    unverified.push("application_manifest_hash");
                }
                if constraints
                    .operation_catalog_hash
                    .as_deref()
                    .is_some_and(|value| !value.is_empty())
                {
                    unverified.push("operation_catalog_hash");
                }

                let Ok((mut client, _permit)) = inner.pool.try_admit_in_process() else {
                    return local_driver_error(
                        Some("handshake".to_owned()),
                        None,
                        "RDB-CAPACITY-0101",
                        "capacity",
                        "service is over capacity",
                        false,
                        "retry",
                    );
                };
                let metadata = metadata_with_deadline(&inner.metadata, 10_000);
                let requested_version = constraints.contract_version.filter(|v| *v > 0);
                let active = match client
                    .describe_active_contract_identity(requested_version, &metadata)
                    .await
                {
                    Ok(Some(active)) => active,
                    Ok(None) => {
                        return local_driver_error(
                            Some("handshake".to_owned()),
                            None,
                            "RDB-DRIVER-0002",
                            "identity",
                            "driver application identity does not match (no active contract deployed)",
                            false,
                            "regenerate_bindings",
                        );
                    }
                    Err(err) => {
                        return application_error_to_driver_response(
                            "handshake".to_owned(),
                            "handshake",
                            err,
                            false,
                        );
                    }
                };

                let bundle_hash_hex = encode_hex_32(&active.bundle_hash);
                let mut mismatched = Vec::new();
                if let Some(expected_db) = constraints.database.as_deref().filter(|v| !v.is_empty())
                    && expected_db != active.database_alias
                {
                    mismatched.push("database");
                }
                if let Some(expected_db) = inner.database.as_deref().filter(|v| !v.is_empty())
                    && expected_db != active.database_alias
                    && !mismatched.contains(&"database")
                {
                    mismatched.push("database");
                }
                if let Some(expected_lineage) = constraints
                    .contract_lineage
                    .as_deref()
                    .filter(|v| !v.is_empty())
                    && expected_lineage != active.contract_lineage
                {
                    mismatched.push("contract_lineage");
                }
                if let Some(expected_version) = requested_version
                    && expected_version != active.contract_version
                {
                    mismatched.push("contract_version");
                }
                if let Some(expected_bundle) = constraints
                    .contract_bundle_hash
                    .as_deref()
                    .filter(|v| !v.is_empty())
                    && expected_bundle != bundle_hash_hex
                {
                    mismatched.push("contract_bundle_hash");
                }
                if let Some(expected_remote) = constraints
                    .remote_identity_hash
                    .as_deref()
                    .filter(|v| !v.is_empty())
                    && expected_remote != inner.remote_identity_hash
                {
                    mismatched.push("remote_identity_hash");
                }

                if !mismatched.is_empty() || !unverified.is_empty() {
                    let mut parts = Vec::new();
                    if !mismatched.is_empty() {
                        parts.push(format!("mismatched: {}", mismatched.join(", ")));
                    }
                    if !unverified.is_empty() {
                        parts.push(format!(
                            "unverified on direct connection without riffdb-driverd: {}",
                            unverified.join(", ")
                        ));
                    }
                    return local_driver_error(
                        Some("handshake".to_owned()),
                        None,
                        "RDB-DRIVER-0002",
                        "identity",
                        &format!(
                            "driver application identity does not match ({})",
                            parts.join("; ")
                        ),
                        false,
                        "regenerate_bindings",
                    );
                }

                let pinned_bundle_hash = constraints
                    .contract_bundle_hash
                    .as_deref()
                    .filter(|v| !v.is_empty())
                    .map(|_| bundle_hash_hex.clone());
                let verified = VerifiedDirectIdentity {
                    database_alias: active.database_alias.clone(),
                    contract_lineage: active.contract_lineage.clone(),
                    pinned_version: requested_version,
                    pinned_bundle_hash,
                };
                *inner
                    .verified_identity
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(verified);

                let fields = BTreeMap::from([
                    (
                        "database".to_owned(),
                        DriverValue::String(active.database_alias),
                    ),
                    (
                        "contract_lineage".to_owned(),
                        DriverValue::String(active.contract_lineage),
                    ),
                    (
                        "contract_version".to_owned(),
                        DriverValue::U64(active.contract_version.to_string()),
                    ),
                    (
                        "contract_bundle_hash".to_owned(),
                        DriverValue::String(bundle_hash_hex),
                    ),
                    (
                        "remote_identity_hash".to_owned(),
                        DriverValue::String(inner.remote_identity_hash.clone()),
                    ),
                ]);
                DriverResponse::Result {
                    request_id: "handshake".to_owned(),
                    value: DriverValue::Record(fields),
                    application_head: None,
                    cursor: None,
                    disposition: None,
                    replayed: false,
                }
            }
            .await;
            let _ = tx.send(response);
        });
        let response = rx
            .await
            .map_err(|_| connection_error("RiffDB handshake task aborted"))?;
        serialize_driver_response(&response)
    }

    /// Synchronously reserves a request slot before invoking an async operation
    /// so immediate `AbortController.abort()` calls can never race dispatch.
    ///
    /// Returns `None` on successful reservation, or `Some(driver_response_json)`
    /// carrying a typed structured refusal (such as `RDB-CAPACITY-0101` or
    /// `RDB-DRIVER-0005`).
    #[napi]
    pub fn begin_request(
        &self,
        request_id: String,
        operation: Option<String>,
    ) -> Result<Option<String>> {
        self.inner.reserve_in_flight(&request_id, operation)
    }

    /// Releases a reserved request slot if dispatch failed synchronously before
    /// reaching the async runtime.
    #[napi]
    pub fn abandon_request(&self, request_id: String) {
        let entry = {
            let mut map = self
                .inner
                .in_flight
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            map.remove(&request_id)
        };
        match entry {
            Some(InFlightEntry::Reserved { cancel_tx }) => {
                cancel_tx.send_replace(true);
            }
            Some(InFlightEntry::Running { abort, cancel_tx }) => {
                cancel_tx.send_replace(true);
                abort.abort();
            }
            None => {}
        }
    }

    /// Returns the validated tenant configured on this transport, if any.
    #[napi(getter)]
    pub fn tenant(&self) -> Option<String> {
        self.inner.tenant.clone()
    }

    /// Returns the verified database alias on this transport, if any.
    #[napi(getter)]
    pub fn database(&self) -> Option<String> {
        self.inner
            .verified_identity()
            .map(|id| id.database_alias)
            .or_else(|| self.inner.database.clone())
    }

    /// Returns the validated application role configured on this transport, if any.
    #[napi(getter)]
    pub fn role(&self) -> Option<String> {
        None
    }

    /// Executes one compiled command and returns the exact `DriverResponse` JSON.
    #[napi]
    pub async fn execute_command(&self, request_json: String) -> Result<String> {
        let req: CommandRequestJson = parse_bounded_json(&request_json)?;
        let inner = Arc::clone(&self.inner);
        let request_id = req.request_id.clone();
        let operation = req.command_name.clone();
        let deadline_millis = req.deadline_millis;

        self.inner
            .run_cancellable(
                request_id.clone(),
                operation.clone(),
                true,
                deadline_millis,
                move |_cancel_rx| async move {
                    if req.contract_lineage.is_empty() {
                        return application_error_to_driver_response(
                            request_id,
                            &operation,
                            ApplicationClientError::InvalidInput,
                            true,
                        );
                    }
                    if let Err(err_resp) = inner.check_operation_identity(
                        &request_id,
                        &operation,
                        &req.contract_lineage,
                        (!req.by_identity).then_some(req.contract_version),
                        None,
                    ) {
                        return *err_resp;
                    }
                    let Ok(plan_hash) = decode_hex_32(&req.plan_hash) else {
                        return application_error_to_driver_response(
                            request_id,
                            &operation,
                            ApplicationClientError::InvalidInput,
                            true,
                        );
                    };
                    let Some(attempts) = AttemptBudget::new(req.maximum_attempts) else {
                        return application_error_to_driver_response(
                            request_id,
                            &operation,
                            ApplicationClientError::InvalidInput,
                            true,
                        );
                    };
                    let Ok(lowered) = lower_driver_record(req.input) else {
                        return application_error_to_driver_response(
                            request_id,
                            &operation,
                            ApplicationClientError::InvalidInput,
                            true,
                        );
                    };
                    // Only a saga get, await, cancel, or resume may be sent by
                    // identity (`ADR-0409` Amendment 1).
                    if req.by_identity && !is_saga_by_identity_input(&lowered) {
                        return application_error_to_driver_response(
                            request_id,
                            &operation,
                            ApplicationClientError::InvalidInput,
                            true,
                        );
                    }
                    let expected_version = (!req.by_identity).then_some(req.contract_version);
                    let expected_identity =
                        (!req.by_identity).then_some((req.contract_version, plan_hash));
                    let command = match ApplicationCommand::new(
                        req.command_name.clone(),
                        expected_version,
                        lowered,
                    ) {
                        Ok(cmd) => cmd,
                        Err(err) => {
                            return application_error_to_driver_response(
                                request_id, &operation, err, true,
                            );
                        }
                    };
                    let Ok((mut client, _permit)) = inner.pool.try_admit_in_process() else {
                        return local_driver_error(
                            Some(request_id),
                            Some(operation),
                            "RDB-CAPACITY-0101",
                            "capacity",
                            "service is over capacity",
                            false,
                            "retry",
                        );
                    };
                    let metadata = metadata_with_deadline(&inner.metadata, req.deadline_millis);
                    match dispatch_command(
                        &mut client,
                        &metadata,
                        command,
                        attempts,
                        expected_identity,
                    )
                    .await
                    {
                        Ok(result) => {
                            command_result_to_driver_response(request_id, &operation, result)
                        }
                        Err(err) => {
                            application_error_to_driver_response(request_id, &operation, err, true)
                        }
                    }
                },
            )
            .await
    }

    /// Executes a bounded-concurrency, cancellation-aware command batch and returns
    /// the exact `DriverResponse::BatchResult` JSON.
    #[napi]
    pub async fn execute_command_batch(&self, request_json: String) -> Result<String> {
        let req: CommandBatchRequestJson = parse_bounded_json(&request_json)?;
        if req.contract_lineage.is_empty()
            || req.items.is_empty()
            || req.items.len() > MAX_BATCH_ITEMS
            || req.concurrency == 0
            || req.concurrency > MAX_BATCH_CONCURRENCY
            || req.checkpoint > req.items.len()
        {
            return Err(invalid_input("invalid RiffDB driver batch bounds"));
        }
        let inner = Arc::clone(&self.inner);
        let request_id = req.request_id.clone();
        let operation = req.command_name.clone();
        let deadline_millis = req.deadline_millis;

        self.inner
            .run_cancellable(
                request_id.clone(),
                operation.clone(),
                true,
                deadline_millis,
                move |mut cancel_rx| async move {
                    if req.contract_lineage.is_empty() {
                        return application_error_to_driver_response(
                            request_id,
                            &operation,
                            ApplicationClientError::InvalidInput,
                            true,
                        );
                    }
                    if let Err(err_resp) = inner.check_operation_identity(
                        &request_id,
                        &operation,
                        &req.contract_lineage,
                        Some(req.contract_version),
                        None,
                    ) {
                        return *err_resp;
                    }
                    let Ok(plan_hash) = decode_hex_32(&req.plan_hash) else {
                        return application_error_to_driver_response(
                            request_id,
                            &operation,
                            ApplicationClientError::InvalidInput,
                            true,
                        );
                    };
                    let Some(attempts) = AttemptBudget::new(req.maximum_attempts) else {
                        return application_error_to_driver_response(
                            request_id,
                            &operation,
                            ApplicationClientError::InvalidInput,
                            true,
                        );
                    };
                    let total = req.items.len();
                    let expected_count = total.saturating_sub(req.checkpoint);
                    let mut pending = req.items.into_iter().enumerate().skip(req.checkpoint);
                    // `JoinSet` automatically aborts every active child task if
                    // this future is dropped on parent abort, `close()`, or deadline.
                    let mut tasks: JoinSet<(usize, DriverBatchItem)> = JoinSet::new();
                    let mut completed: BTreeMap<usize, DriverBatchItem> = BTreeMap::new();

                    while completed.len() < expected_count {
                        while tasks.len() < req.concurrency {
                            if *cancel_rx.borrow() || inner.closed.load(Ordering::Acquire) {
                                tasks.abort_all();
                                return outcome_unknown_error(request_id, &operation);
                            }
                            let Some((index, item_input)) = pending.next() else {
                                break;
                            };
                            let index_u32 = u32::try_from(index).unwrap_or(u32::MAX);
                            let inner = Arc::clone(&inner);
                            let command_name = req.command_name.clone();
                            let contract_version = req.contract_version;
                            let item_req_id = format!("{request_id}.{index}");
                            let deadline_ms = req.deadline_millis;
                            let mut item_cancel_rx = cancel_rx.clone();
                            tasks.spawn(async move {
                                if *item_cancel_rx.borrow()
                                    || inner.closed.load(Ordering::Acquire)
                                {
                                    return (
                                        index,
                                        DriverBatchItem {
                                            index: index_u32,
                                            outcome: driver_response_to_batch_outcome(
                                                outcome_unknown_error(item_req_id, &command_name),
                                            ),
                                        },
                                    );
                                }
                                let response = match lower_driver_record(item_input).and_then(
                                    |lowered| {
                                        ApplicationCommand::new(
                                            command_name.clone(),
                                            Some(contract_version),
                                            lowered,
                                        )
                                    },
                                ) {
                                    Ok(command) => match inner.pool.try_admit_in_process() {
                                        Ok((mut client, _permit)) => {
                                            let metadata = metadata_with_deadline(
                                                &inner.metadata,
                                                deadline_ms,
                                            );
                                            tokio::select! {
                                                biased;
                                                _ = wait_cancelled(&mut item_cancel_rx) => {
                                                    outcome_unknown_error(item_req_id, &command_name)
                                                }
                                                dispatched = dispatch_command(
                                                    &mut client,
                                                    &metadata,
                                                    command,
                                                    attempts,
                                                    Some((contract_version, plan_hash)),
                                                ) => match dispatched {
                                                    Ok(result) => command_result_to_driver_response(
                                                        item_req_id,
                                                        &command_name,
                                                        result,
                                                    ),
                                                    Err(err) => application_error_to_driver_response(
                                                        item_req_id,
                                                        &command_name,
                                                        err,
                                                        true,
                                                    ),
                                                }
                                            }
                                        }
                                        Err(_) => local_driver_error(
                                            Some(item_req_id),
                                            Some(command_name),
                                            "RDB-CAPACITY-0101",
                                            "capacity",
                                            "service is over capacity",
                                            false,
                                            "retry",
                                        ),
                                    },
                                    Err(err) => application_error_to_driver_response(
                                        item_req_id,
                                        &command_name,
                                        err,
                                        true,
                                    ),
                                };
                                (
                                    index,
                                    DriverBatchItem {
                                        index: index_u32,
                                        outcome: driver_response_to_batch_outcome(response),
                                    },
                                )
                            });
                        }

                        if tasks.is_empty() {
                            break;
                        }

                        tokio::select! {
                            biased;
                            _ = wait_cancelled(&mut cancel_rx) => {
                                tasks.abort_all();
                                return outcome_unknown_error(request_id, &operation);
                            }
                            joined = tasks.join_next() => {
                                match joined {
                                    Some(Ok((index, item))) => {
                                        completed.insert(index, item);
                                    }
                                    Some(Err(_)) => {
                                        tasks.abort_all();
                                        return outcome_unknown_error(request_id, &operation);
                                    }
                                    None => break,
                                }
                            }
                        }
                    }

                    let mut items = Vec::with_capacity(expected_count);
                    for index in req.checkpoint..total {
                        let index_u32 = u32::try_from(index).unwrap_or(u32::MAX);
                        let item = completed.remove(&index).unwrap_or_else(|| DriverBatchItem {
                            index: index_u32,
                            outcome: driver_response_to_batch_outcome(outcome_unknown_error(
                                format!("{request_id}.{index}"),
                                &operation,
                            )),
                        });
                        items.push(item);
                    }
                    let mut next_checkpoint = req.checkpoint;
                    for item in &items {
                        if matches!(item.outcome, DriverBatchOutcome::Result { .. }) {
                            next_checkpoint += 1;
                        } else {
                            break;
                        }
                    }
                    DriverResponse::BatchResult {
                        request_id,
                        items,
                        checkpoint: u32::try_from(next_checkpoint).unwrap_or(u32::MAX),
                        total: u32::try_from(total).unwrap_or(u32::MAX),
                    }
                },
            )
            .await
    }

    /// Executes one compiled named query and returns the exact `DriverResponse` JSON.
    #[napi]
    pub async fn execute_named_query(&self, request_json: String) -> Result<String> {
        let req: NamedQueryRequestJson = parse_bounded_json(&request_json)?;
        let inner = Arc::clone(&self.inner);
        let request_id = req.request_id.clone();
        let operation = req.query_name.clone();
        let deadline_millis = req.deadline_millis;

        self.inner
            .run_cancellable(
                request_id.clone(),
                operation.clone(),
                false,
                deadline_millis,
                move |_cancel_rx| async move {
                    if let Err(err_resp) = inner.check_operation_identity(
                        &request_id,
                        &operation,
                        &req.contract_lineage,
                        Some(req.contract_version),
                        Some(&req.contract_bundle_hash),
                    ) {
                        return *err_resp;
                    }
                    let Ok(bundle_hash) = decode_hex_32(&req.contract_bundle_hash) else {
                        return application_error_to_driver_response(
                            request_id,
                            &operation,
                            ApplicationClientError::InvalidInput,
                            false,
                        );
                    };
                    let Ok(module_hash) = decode_hex_32(&req.module_hash) else {
                        return application_error_to_driver_response(
                            request_id,
                            &operation,
                            ApplicationClientError::InvalidInput,
                            false,
                        );
                    };
                    if req.contract_lineage.is_empty() {
                        return application_error_to_driver_response(
                            request_id,
                            &operation,
                            ApplicationClientError::InvalidInput,
                            true,
                        );
                    }
                    let Ok(plan_hash) = decode_hex_32(&req.plan_hash) else {
                        return application_error_to_driver_response(
                            request_id,
                            &operation,
                            ApplicationClientError::InvalidInput,
                            false,
                        );
                    };
                    let Some(attempts) = AttemptBudget::new(req.maximum_attempts) else {
                        return application_error_to_driver_response(
                            request_id,
                            &operation,
                            ApplicationClientError::InvalidInput,
                            false,
                        );
                    };
                    let Ok(lowered) = lower_driver_record(req.parameters) else {
                        return application_error_to_driver_response(
                            request_id,
                            &operation,
                            ApplicationClientError::InvalidInput,
                            false,
                        );
                    };
                    let contract = ApplicationContract::Exact {
                        lineage: req.contract_lineage,
                        version: req.contract_version,
                        bundle_hash: Some(bundle_hash),
                    };
                    let mut query_options = QueryOptions::new().with_maximum_attempts(attempts);
                    if let Some(cursor) = req.cursor {
                        query_options = query_options.after(cursor);
                    }
                    if let Some(frontier) = req.read_after_commit {
                        query_options = query_options.read_after_commit(frontier);
                    }
                    if let Some(consistency) = req.query_consistency.as_deref() {
                        if consistency == "admissionHead" || consistency == "admission_head" {
                            query_options = query_options.at_least_admission_head();
                        } else {
                            return application_error_to_driver_response(
                                request_id,
                                &operation,
                                ApplicationClientError::InvalidInput,
                                false,
                            );
                        }
                    }
                    let query = match NamedQuery::new(
                        contract,
                        req.query_name,
                        Some(module_hash),
                        lowered,
                        None,
                    )
                    .and_then(|q| {
                        let q = q.expect_plan_hash(plan_hash);
                        let q = if req.accept_packed_result {
                            q.accept_packed_result_v1()
                        } else {
                            q
                        };
                        q.with_options(query_options)
                    }) {
                        Ok(q) => q,
                        Err(err) => {
                            return application_error_to_driver_response(
                                request_id, &operation, err, false,
                            );
                        }
                    };
                    let Ok((mut client, _permit)) = inner.pool.try_admit_in_process() else {
                        return local_driver_error(
                            Some(request_id),
                            Some(operation),
                            "RDB-CAPACITY-0101",
                            "capacity",
                            "service is over capacity",
                            false,
                            "retry",
                        );
                    };
                    let metadata = metadata_with_deadline(&inner.metadata, req.deadline_millis);
                    let accept_compact_or_packed =
                        req.accept_compact_result || req.accept_packed_result;
                    let dispatched = dispatch_named_query(
                        &mut client,
                        &metadata,
                        query,
                        accept_compact_or_packed,
                    )
                    .await;
                    query_dispatch_to_driver_response(
                        request_id,
                        &operation,
                        dispatched,
                        accept_compact_or_packed,
                        req.accept_packed_result,
                    )
                },
            )
            .await
    }

    /// Executes one vector-state inspection and returns the exact `DriverResponse` JSON.
    #[napi]
    pub async fn execute_vector_inspection(&self, request_json: String) -> Result<String> {
        let req: VectorInspectionRequestJson = parse_bounded_json(&request_json)?;
        let inner = Arc::clone(&self.inner);
        let request_id = req.request_id.clone();
        let operation = format!("{}.{}.{}", req.entity_name, req.field_name, req.kind);
        let deadline_millis = req.deadline_millis;

        self.inner
            .run_cancellable(
                request_id.clone(),
                operation.clone(),
                false,
                deadline_millis,
                move |_cancel_rx| async move {
                    if let Err(err_resp) = inner.check_operation_identity(
                        &request_id,
                        &operation,
                        &req.contract_lineage,
                        Some(req.contract_version),
                        Some(&req.contract_bundle_hash),
                    ) {
                        return *err_resp;
                    }
                    let Ok(bundle_hash) = decode_hex_32(&req.contract_bundle_hash) else {
                        return application_error_to_driver_response(
                            request_id,
                            &operation,
                            ApplicationClientError::InvalidInput,
                            false,
                        );
                    };
                    let kind = match req.kind.as_str() {
                        "staleness" | "staleness_summary" | "stale_entities" | "stale" => {
                            VectorStateInspectionKind::Stale
                        }
                        "model_versions"
                        | "model_version_summary"
                        | "outdated_model_entities"
                        | "outdated_model" => VectorStateInspectionKind::OutdatedModel,
                        _ => {
                            return application_error_to_driver_response(
                                request_id,
                                &operation,
                                ApplicationClientError::InvalidInput,
                                false,
                            );
                        }
                    };
                    let Ok(partition) = lower_driver_value(req.partition) else {
                        return application_error_to_driver_response(
                            request_id,
                            &operation,
                            ApplicationClientError::InvalidInput,
                            false,
                        );
                    };
                    let cursor_bytes = match req.cursor {
                        Some(raw) => match BASE64.decode(raw) {
                            Ok(bytes) => Some(bytes),
                            Err(_) => {
                                return application_error_to_driver_response(
                                    request_id,
                                    &operation,
                                    ApplicationClientError::InvalidInput,
                                    false,
                                );
                            }
                        },
                        None => None,
                    };
                    let contract = ApplicationContract::Exact {
                        lineage: req.contract_lineage,
                        version: req.contract_version,
                        bundle_hash: Some(bundle_hash),
                    };
                    let mut inspection = VectorStateInspection::new(
                        contract,
                        req.entity_name,
                        req.field_name,
                        partition,
                        kind,
                        req.limit,
                    );
                    if let Some(cursor) = cursor_bytes {
                        inspection = inspection.after(cursor);
                    }
                    let Ok((mut client, _permit)) = inner.pool.try_admit_in_process() else {
                        return local_driver_error(
                            Some(request_id),
                            Some(operation),
                            "RDB-CAPACITY-0101",
                            "capacity",
                            "service is over capacity",
                            false,
                            "retry",
                        );
                    };
                    let metadata = metadata_with_deadline(&inner.metadata, req.deadline_millis);
                    match client.inspect_vector_state(inspection, &metadata).await {
                        Ok(result) => vector_inspection_to_driver_response(request_id, result),
                        Err(err) => {
                            application_error_to_driver_response(request_id, &operation, err, false)
                        }
                    }
                },
            )
            .await
    }

    /// Executes one reactive stream, contextual subscription, or live-query watch step.
    #[napi]
    pub async fn execute_reactive(&self, request_json: String) -> Result<String> {
        let req: ReactiveRequestJson = parse_bounded_json(&request_json)?;
        let inner = Arc::clone(&self.inner);
        let request_id = req.request_id.clone();
        let operation_label = format!("{}.{}", req.operation_name, req.action);
        let is_command = req.action == "subscription_react";
        let is_next = matches!(
            req.action.as_str(),
            "stream_next" | "subscription_next" | "watch_next"
        );
        let effective_deadline = if is_next {
            req.deadline_millis
                .saturating_add(REACTIVE_PROCESSING_ALLOWANCE_MILLIS)
        } else {
            req.deadline_millis
        };

        self.inner
            .run_cancellable(
                request_id.clone(),
                operation_label.clone(),
                is_command,
                effective_deadline,
                move |_cancel_rx| async move {
                    if inner.verified_identity().is_none() {
                        return local_driver_error(
                            Some(request_id),
                            Some(operation_label),
                            "RDB-DRIVER-0001",
                            "protocol",
                            "driver session handshake is required before invoking operations",
                            false,
                            "restart_handshake",
                        );
                    }
                    let Ok((mut client, _permit)) = inner.pool.try_admit_in_process() else {
                        return local_driver_error(
                            Some(request_id),
                            Some(operation_label),
                            "RDB-CAPACITY-0101",
                            "capacity",
                            "service is over capacity",
                            false,
                            "retry",
                        );
                    };
                    let result: std::result::Result<
                        (DriverValue, Option<u64>, Option<String>),
                        ApplicationClientError,
                    > = async {
                        let mut input = lower_driver_record(req.input)?;
                        let parameters = match input.remove("parameters") {
                            Some(ApplicationValue::Record(fields)) => fields,
                            None => BTreeMap::new(),
                            _ => return Err(ApplicationClientError::InvalidInput),
                        };
                        let watch_module_hash = req.reactive_module_hash.clone();
                        let watch_op_name = req.operation_name.clone();
                        let module_hash_bytes = decode_hex_32(&req.reactive_module_hash)
                            .map_err(|()| ApplicationClientError::InvalidInput)?;
                        let reactive_op = ApplicationReactiveOperation::new(
                            module_hash_bytes,
                            req.operation_name,
                            parameters,
                        )?;
                        let consumer_name = req
                            .consumer_name
                            .filter(|n| !n.is_empty())
                            .or_else(|| take_string(&mut input, "consumer_name").ok());
                        let metadata = metadata_with_deadline(&inner.metadata, effective_deadline);

                        match req.action.as_str() {
                            "stream_next" => {
                                let name =
                                    consumer_name.ok_or(ApplicationClientError::InvalidInput)?;
                                let consumer = ApplicationEventConsumer::new(reactive_op, name)?;
                                let batch_limit = u32::try_from(take_bounded_u64(
                                    &mut input,
                                    "batch_limit",
                                    1,
                                    1,
                                    64,
                                )?)
                                .map_err(|_| ApplicationClientError::InvalidInput)?;
                                let in_flight_limit = u32::try_from(take_bounded_u64(
                                    &mut input,
                                    "in_flight_limit",
                                    16,
                                    1,
                                    64,
                                )?)
                                .map_err(|_| ApplicationClientError::InvalidInput)?;
                                let lease_seconds = u32::try_from(take_bounded_u64(
                                    &mut input,
                                    "lease_seconds",
                                    60,
                                    5,
                                    900,
                                )?)
                                .map_err(|_| ApplicationClientError::InvalidInput)?;
                                let wait_nanos = req
                                    .deadline_millis
                                    .saturating_mul(1_000_000)
                                    .min(30_000_000_000);
                                let options = EventConsumerOptions {
                                    batch_limit,
                                    in_flight_limit,
                                    lease_seconds: u64::from(lease_seconds),
                                    maximum_wait_nanos: wait_nanos,
                                };
                                let batch = client
                                    .consume_event_stream(&consumer, options, &metadata)
                                    .await?;
                                Ok((raise_event_batch(batch), None, None))
                            }
                            "stream_ack" => {
                                let name =
                                    consumer_name.ok_or(ApplicationClientError::InvalidInput)?;
                                let consumer = ApplicationEventConsumer::new(reactive_op, name)?;
                                let evidence = parse_event_leases(&mut input)?;
                                let answers = client
                                    .acknowledge_event_leases(&consumer, &evidence, &metadata)
                                    .await?;
                                Ok((raise_event_acknowledgements(answers), None, None))
                            }
                            "stream_nack" => {
                                let name =
                                    consumer_name.ok_or(ApplicationClientError::InvalidInput)?;
                                let consumer = ApplicationEventConsumer::new(reactive_op, name)?;
                                let evidence = parse_event_lease(&mut input)?;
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
                                        &metadata,
                                    )
                                    .await?;
                                Ok((raise_event_mutation_result(outcome), None, None))
                            }
                            "stream_seek" => {
                                let name =
                                    consumer_name.ok_or(ApplicationClientError::InvalidInput)?;
                                let consumer = ApplicationEventConsumer::new(reactive_op, name)?;
                                let checkpoint = parse_event_checkpoint(&take_string(
                                    &mut input,
                                    "checkpoint",
                                )?)?;
                                let outcome = client
                                    .seek_event_consumer(&consumer, checkpoint, &metadata)
                                    .await?;
                                Ok((raise_event_mutation_result(outcome), None, None))
                            }
                            "stream_status" => {
                                let name =
                                    consumer_name.ok_or(ApplicationClientError::InvalidInput)?;
                                let consumer = ApplicationEventConsumer::new(reactive_op, name)?;
                                let status =
                                    client.event_consumer_status(&consumer, &metadata).await?;
                                Ok((
                                    status
                                        .map(raise_consumer_public_status)
                                        .unwrap_or(DriverValue::Null),
                                    None,
                                    None,
                                ))
                            }
                            "subscription_next" => {
                                let name =
                                    consumer_name.ok_or(ApplicationClientError::InvalidInput)?;
                                let consumer = ApplicationEventConsumer::new(reactive_op, name)?;
                                let wait = req
                                    .deadline_millis
                                    .saturating_mul(1_000_000)
                                    .min(30_000_000_000);
                                let batch = client
                                    .consume_contextual_subscription(&consumer, wait, &metadata)
                                    .await?;
                                Ok((raise_contextual_batch(batch), None, None))
                            }
                            "subscription_ack" => {
                                let name =
                                    consumer_name.ok_or(ApplicationClientError::InvalidInput)?;
                                let consumer = ApplicationEventConsumer::new(reactive_op, name)?;
                                let evidence = parse_event_lease(&mut input)?;
                                let outcome = client
                                    .acknowledge_contextual_lease(&consumer, &evidence, &metadata)
                                    .await?;
                                Ok((raise_event_mutation_result(outcome), None, None))
                            }
                            "subscription_nack" => {
                                let name =
                                    consumer_name.ok_or(ApplicationClientError::InvalidInput)?;
                                let consumer = ApplicationEventConsumer::new(reactive_op, name)?;
                                let evidence = parse_event_lease(&mut input)?;
                                let retry_delay_nanos = take_bounded_u64(
                                    &mut input,
                                    "retry_delay_nanos",
                                    0,
                                    0,
                                    300_000_000_000,
                                )?;
                                let outcome = client
                                    .negative_acknowledge_contextual_lease(
                                        &consumer,
                                        &evidence,
                                        retry_delay_nanos,
                                        &metadata,
                                    )
                                    .await?;
                                Ok((raise_event_mutation_result(outcome), None, None))
                            }
                            "subscription_status" => {
                                let name =
                                    consumer_name.ok_or(ApplicationClientError::InvalidInput)?;
                                let consumer = ApplicationEventConsumer::new(reactive_op, name)?;
                                let status = client
                                    .contextual_subscription_status(&consumer, &metadata)
                                    .await?;
                                Ok((
                                    status
                                        .map(raise_consumer_public_status)
                                        .unwrap_or(DriverValue::Null),
                                    None,
                                    None,
                                ))
                            }
                            "subscription_react" => {
                                let name =
                                    consumer_name.ok_or(ApplicationClientError::InvalidInput)?;
                                let consumer = ApplicationEventConsumer::new(reactive_op, name)?;
                                let reaction_name = req
                                    .reaction_name
                                    .ok_or(ApplicationClientError::InvalidInput)?;
                                let reaction_command_name = req
                                    .reaction_command_name
                                    .ok_or(ApplicationClientError::InvalidInput)?;
                                let reaction_command_id = req
                                    .reaction_command_id
                                    .ok_or(ApplicationClientError::InvalidInput)?;
                                let token_raw = req
                                    .causation_token
                                    .or_else(|| take_string(&mut input, "causation_token").ok())
                                    .ok_or(ApplicationClientError::InvalidInput)?;
                                let token = BASE64
                                    .decode(token_raw)
                                    .map_err(|_| ApplicationClientError::InvalidInput)?;
                                let reaction = ApplicationContextualReaction::checked(
                                    reaction_name,
                                    reaction_command_name.clone(),
                                    reaction_command_id,
                                    token,
                                )?;
                                let command = ApplicationCommand::new(
                                    reaction_command_name,
                                    req.contract_version,
                                    take_record(&mut input, "input")?,
                                )?;
                                let result = client
                                    .execute_contextual_reaction(
                                        &consumer, &reaction, command, &metadata,
                                    )
                                    .await?;
                                match command_result_to_driver_response(
                                    request_id.clone(),
                                    &operation_label,
                                    result,
                                ) {
                                    DriverResponse::Result {
                                        value,
                                        application_head,
                                        cursor,
                                        ..
                                    } => Ok((value, application_head, cursor)),
                                    _ => Err(ApplicationClientError::InvalidResponse),
                                }
                            }
                            "watch_next" => {
                                let cursor = match input.remove("cursor") {
                                    Some(ApplicationValue::String(value)) => {
                                        Some(LiveQueryCursor::from_standard_base64(&value)?)
                                    }
                                    Some(ApplicationValue::Null) | None => req
                                        .cursor
                                        .map(|value| LiveQueryCursor::from_standard_base64(&value))
                                        .transpose()?,
                                    _ => return Err(ApplicationClientError::InvalidInput),
                                };
                                if let Some(ref resume_cursor) = cursor
                                    && let Some(mut stream) = inner.take_watch(
                                        &watch_module_hash,
                                        &watch_op_name,
                                        resume_cursor,
                                    )
                                    && let Some(update) = stream.message().await?
                                {
                                    let (value, head, next_cursor) = raise_live_update(update);
                                    if let Some(ref next) = next_cursor
                                        && let Ok(parsed) =
                                            LiveQueryCursor::from_standard_base64(next)
                                    {
                                        inner.store_watch(
                                            &watch_module_hash,
                                            &watch_op_name,
                                            parsed,
                                            stream,
                                        );
                                    }
                                    return Ok((value, head, next_cursor));
                                }
                                let mut stream = client
                                    .watch_named_query(&reactive_op, cursor, &metadata)
                                    .await?;
                                let update = stream
                                    .message()
                                    .await?
                                    .ok_or(ApplicationClientError::InvalidResponse)?;
                                let (value, head, next_cursor) = raise_live_update(update);
                                if let Some(ref next) = next_cursor
                                    && let Ok(parsed) = LiveQueryCursor::from_standard_base64(next)
                                {
                                    inner.store_watch(
                                        &watch_module_hash,
                                        &watch_op_name,
                                        parsed,
                                        stream,
                                    );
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
                        Err(err) => application_error_to_driver_response(
                            request_id,
                            &operation_label,
                            err,
                            is_command,
                        ),
                    }
                },
            )
            .await
    }

    /// Cancels an in-flight or reserved native request by its request identifier.
    #[napi]
    pub fn cancel_request(&self, request_id: String) -> bool {
        let mut map = self
            .inner
            .in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match map.get(&request_id) {
            Some(InFlightEntry::Reserved { cancel_tx }) => {
                cancel_tx.send_replace(true);
                true
            }
            Some(InFlightEntry::Running { .. }) => {
                if let Some(InFlightEntry::Running { abort, cancel_tx }) = map.remove(&request_id) {
                    cancel_tx.send_replace(true);
                    abort.abort();
                }
                true
            }
            None => false,
        }
    }

    /// Marks the transport closed, cancels all in-flight and reserved RPCs, and drops cached streams.
    #[napi]
    pub fn close(&self) {
        self.inner.closed.store(true, Ordering::Release);
        let entries: Vec<InFlightEntry> = {
            let mut map = self
                .inner
                .in_flight
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::take(&mut *map).into_values().collect()
        };
        for entry in entries {
            match entry {
                InFlightEntry::Reserved { cancel_tx } => {
                    cancel_tx.send_replace(true);
                }
                InFlightEntry::Running { abort, cancel_tx } => {
                    cancel_tx.send_replace(true);
                    abort.abort();
                }
            }
        }
        let mut watches = self
            .inner
            .watches
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        watches.clear();
    }
}
