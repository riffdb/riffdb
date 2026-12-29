//! Boundary traits decoupling operator reconciliation from Kubernetes API I/O,
//! wall-clock time, and RiffDB gRPC administration calls (`ADR-0443`).
//!
//! Every secret-bearing type redacts its `Debug` implementation so credentials,
//! private keys, and tokens never enter structured logs, Kubernetes Events, or
//! CRD statuses.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::{SystemTime, UNIX_EPOCH};

use k8s_openapi::api::core::v1::{ConfigMap, PersistentVolumeClaim, Pod, Secret, Service};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use serde_json::Value;
use zeroize::Zeroizing;

use crate::crd::{RiffDBClusterStatus, RiffDBDatabaseStatus};

/// Boxed `Send` future returned by async boundary port methods.
pub type PortFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, PortError>> + Send + 'a>>;

/// Typed, redacted error returned by Kubernetes or RiffDB admin ports.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PortError {
    /// Target object was not found.
    NotFound(String),
    /// Transient transport or server-unavailable condition; safe to requeue.
    Transient(String),
    /// Permanent configuration, schema, or authorization refusal.
    Permanent(String),
}

impl fmt::Display for PortError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(msg) => write!(formatter, "not found: {msg}"),
            Self::Transient(msg) => write!(formatter, "transient error: {msg}"),
            Self::Permanent(msg) => write!(formatter, "permanent error: {msg}"),
        }
    }
}

impl std::error::Error for PortError {}

/// Time source used for certificate renewal windows, rotation, and conditions.
pub trait Clock: Send + Sync {
    /// Current wall-clock timestamp in Unix seconds.
    fn now_unix_seconds(&self) -> u64;

    /// Current RFC-3339 UTC timestamp string for Kubernetes `Condition.lastTransitionTime`.
    fn now_rfc3339(&self) -> String {
        let secs = i64::try_from(self.now_unix_seconds()).unwrap_or(0);
        k8s_openapi::jiff::Timestamp::from_second(secs)
            .unwrap_or(k8s_openapi::jiff::Timestamp::UNIX_EPOCH)
            .to_string()
    }
}

/// Production wall-clock implementation backed by `SystemTime::now()`.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_unix_seconds(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_secs())
    }
}

/// Result of executing a command inside a running `riffdbd` container (for example loopback bootstrap).
#[derive(Clone, Eq, PartialEq)]
pub struct ExecOutput {
    /// Standard output bytes (zeroized on drop because bootstrap prints a bearer token).
    pub stdout: Zeroizing<String>,
    /// Standard error bytes (redacted in `Debug`).
    pub stderr: Zeroizing<String>,
    /// Process exit code (`0` means success).
    pub exit_code: i32,
}

impl fmt::Debug for ExecOutput {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ExecOutput")
            .field("exit_code", &self.exit_code)
            .field("stdout", &"[REDACTED]")
            .field("stderr", &"[REDACTED]")
            .finish()
    }
}

/// Typed authenticated health summary returned by `RiffDbAdminPort::authenticated_health`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DatabaseHealthSnapshot {
    /// Whether RiffDB reports canonical `ready` status.
    pub ready: bool,
    /// Authoritative database ID if reported.
    pub database_id: Option<String>,
    /// Current `history_incarnation` if reported.
    pub history_incarnation: Option<u64>,
    /// Observed replication role (`"primary"` or `"follower"`).
    pub role: String,
}

/// Redacted credentials returned from lineage-preserving capability rotation.
#[derive(Clone, Eq, PartialEq)]
pub struct RotatedOperatorCredential {
    /// New capability UUIDv7 identifier.
    pub capability_id: String,
    /// New bearer token bytes (zeroized on drop; never logged).
    pub bearer_token: Zeroizing<String>,
    /// Unix timestamp at which the rotated capability expires.
    pub expires_at_unix_seconds: u64,
}

impl fmt::Debug for RotatedOperatorCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RotatedOperatorCredential")
            .field("capability_id", &self.capability_id)
            .field("bearer_token", &"[REDACTED]")
            .field("expires_at_unix_seconds", &self.expires_at_unix_seconds)
            .finish()
    }
}

/// Connection parameters for dialing one `riffdbd` pod over verified direct TLS.
#[derive(Clone)]
pub struct RiffDbDialTarget {
    /// Canonical `https://<host>:<port>` endpoint.
    pub endpoint: String,
    /// Expected TLS server DNS name or IP literal.
    pub tls_server_name: String,
    /// PEM trust root (`riffdb-ca.pem`).
    pub trust_root_pem: String,
    /// Canonical RiffDB database alias.
    pub database_alias: String,
    /// Bearer token for the authenticated call (zeroized on drop).
    pub bearer_token: Zeroizing<String>,
}

impl fmt::Debug for RiffDbDialTarget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RiffDbDialTarget")
            .field("endpoint", &self.endpoint)
            .field("tls_server_name", &self.tls_server_name)
            .field("database_alias", &self.database_alias)
            .field("bearer_token", &"[REDACTED]")
            .finish()
    }
}

/// Abstract Kubernetes resource persistence and pod-exec boundary.
pub trait KubeStore: Send + Sync {
    /// Reads a Secret if it exists.
    fn get_secret<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
    ) -> PortFuture<'a, Option<Secret>>;

    /// Creates or updates a Secret.
    fn upsert_secret<'a>(&'a self, namespace: &'a str, secret: Secret) -> PortFuture<'a, ()>;

    /// Reads a ConfigMap if it exists.
    fn get_config_map<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
    ) -> PortFuture<'a, Option<ConfigMap>>;

    /// Creates or updates a ConfigMap.
    fn upsert_config_map<'a>(&'a self, namespace: &'a str, cm: ConfigMap) -> PortFuture<'a, ()>;

    /// Reads a Pod if it exists.
    fn get_pod<'a>(&'a self, namespace: &'a str, name: &'a str) -> PortFuture<'a, Option<Pod>>;

    /// Creates a Pod if absent (pods are immutable and replaced deliberately, never silently patched).
    fn create_pod<'a>(&'a self, namespace: &'a str, pod: Pod) -> PortFuture<'a, ()>;

    /// Deletes a Pod gracefully (honoring `terminationGracePeriodSeconds`).
    fn delete_pod<'a>(&'a self, namespace: &'a str, name: &'a str) -> PortFuture<'a, ()>;

    /// Reads a PersistentVolumeClaim if it exists.
    fn get_pvc<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
    ) -> PortFuture<'a, Option<PersistentVolumeClaim>>;

    /// Creates a PersistentVolumeClaim if absent (never deletes PVCs automatically).
    fn create_pvc<'a>(
        &'a self,
        namespace: &'a str,
        pvc: PersistentVolumeClaim,
    ) -> PortFuture<'a, ()>;

    /// Creates or updates a Service.
    fn upsert_service<'a>(&'a self, namespace: &'a str, service: Service) -> PortFuture<'a, ()>;

    /// Creates or updates a `discovery.k8s.io/v1` EndpointSlice.
    fn upsert_endpoint_slice<'a>(
        &'a self,
        namespace: &'a str,
        slice: EndpointSlice,
    ) -> PortFuture<'a, ()>;

    /// Creates or updates a `cert-manager.io/v1` `Certificate` object (unstructured JSON).
    fn upsert_cert_manager_certificate<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        manifest: Value,
    ) -> PortFuture<'a, ()>;

    /// Executes a command inside a running Pod container (used only for `bootstrap.mode == managed`).
    fn exec_in_pod<'a>(
        &'a self,
        namespace: &'a str,
        pod_name: &'a str,
        container_name: &'a str,
        command: Vec<String>,
    ) -> PortFuture<'a, ExecOutput>;

    /// Updates the status subresource of a `RiffDBCluster`.
    fn patch_cluster_status<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        status: RiffDBClusterStatus,
    ) -> PortFuture<'a, ()>;

    /// Updates the status subresource of a `RiffDBDatabase`.
    fn patch_database_status<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        status: RiffDBDatabaseStatus,
    ) -> PortFuture<'a, ()>;
}

/// Abstract RiffDB administrative gRPC client boundary.
pub trait RiffDbAdminPort: Send + Sync {
    /// Checks authenticated health for the target database alias.
    fn authenticated_health<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
    ) -> PortFuture<'a, DatabaseHealthSnapshot>;

    /// Issues a successor operator capability keeping the predecessor's lineage (`rotates_capability_id`).
    fn rotate_operator_capability<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        predecessor_capability_id: &'a str,
        audience: &'a str,
        lifetime_seconds: u64,
    ) -> PortFuture<'a, RotatedOperatorCredential>;

    /// Revokes a superseded capability with reason `replaced` only after the successor has been proved.
    fn revoke_replaced_capability<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        capability_id: &'a str,
    ) -> PortFuture<'a, ()>;
}

/// Builds a Secret with `string_data` or `data` bytes cleanly from UTF-8 entries.
#[must_use]
pub fn build_secret(
    namespace: &str,
    name: &str,
    labels: BTreeMap<String, String>,
    entries: BTreeMap<String, Vec<u8>>,
) -> Secret {
    use k8s_openapi::ByteString;
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;

    Secret {
        metadata: ObjectMeta {
            name: Some(name.to_owned()),
            namespace: Some(namespace.to_owned()),
            labels: Some(labels),
            ..ObjectMeta::default()
        },
        data: Some(
            entries
                .into_iter()
                .map(|(key, bytes)| (key, ByteString(bytes)))
                .collect(),
        ),
        type_: Some("Opaque".to_owned()),
        ..Secret::default()
    }
}

/// Extracts a UTF-8 string value from a Kubernetes `Secret`'s `data` or `string_data` map.
#[must_use]
pub fn read_secret_utf8(secret: &Secret, key: &str) -> Option<String> {
    if let Some(bytes) = secret.data.as_ref().and_then(|map| map.get(key)) {
        return String::from_utf8(bytes.0.clone()).ok();
    }
    secret
        .string_data
        .as_ref()
        .and_then(|map| map.get(key))
        .cloned()
}
