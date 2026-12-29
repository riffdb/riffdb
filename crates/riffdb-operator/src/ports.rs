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
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use serde_json::Value;
use zeroize::Zeroizing;

use crate::crd::{
    CommitAcknowledgementMode, ObjectStoreSpec, RiffDBBackup, RiffDBBackupStatus,
    RiffDBClusterStatus, RiffDBDatabaseStatus, RiffDBRestoreStatus, RiffDBScheduledBackupStatus,
};
use crate::s3::S3Credentials;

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

/// One Raft member reported by `GetClusterStatus` / `ChangeCluster`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClusterMemberView {
    /// Nonzero Raft node identifier.
    pub node_id: u64,
    /// Member cluster-listener `https://` endpoint.
    pub endpoint: String,
    /// Canonical TLS identity bound to this member's leaf (`ADR-0393`).
    pub tls_identity: String,
    /// 16-byte registration hold (if recorded).
    pub registration_hold: [u8; 16],
    /// `true` if voter, `false` if learner.
    pub voter: bool,
}

/// Replicated control-plane acknowledgement and failover policy (`ADR-0387`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClusterPolicyView {
    /// Acknowledgement mode (`local` or `quorum`).
    pub mode: CommitAcknowledgementMode,
    /// Required distinct voter acknowledgements under `quorum` mode (0 under `local`).
    pub acknowledgement_count: u32,
    /// Whether automatic failover is enabled.
    pub auto_failover: bool,
}

/// Applied Raft membership and lineage snapshot returned by `AdminService`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClusterStatusView {
    /// 16-byte cluster ID.
    pub cluster_id: [u8; 16],
    /// Answering member's node ID.
    pub answering_node_id: u64,
    /// Current members sorted by `node_id`.
    pub members: Vec<ClusterMemberView>,
    /// True while a joint-consensus membership transition is in flight.
    pub membership_changing: bool,
    /// Currently designated primary node ID (`0` before first designation).
    pub designated_node_id: u64,
    /// Applied replicated policy.
    pub policy: ClusterPolicyView,
    /// 16-byte database ID of the answering node's store.
    pub database_id: [u8; 16],
    /// Current `history_incarnation` of the answering node's store.
    pub history_incarnation: u64,
}

/// Typed `AdminService` cluster refusal returned in-band by `riffdbd`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClusterRefusalKind {
    /// Control plane is not configured or not yet started (restart required after `cluster init`).
    NotConfigured,
    /// Answering node is not the current control-plane leader.
    NotLeader,
    /// Another membership or policy change is currently in flight.
    InProgress,
    /// Learner has not yet caught up with the control log (`cluster_learner_behind`).
    LearnerBehind,
    /// Switchover target is detached or did not acknowledge the hand-off tail in time.
    TargetBehind,
    /// `cluster init` was called on an already-initialized control store.
    AlreadyInitialised,
    /// Voter-drop barrier not yet covered by proposed configuration.
    BarrierNotCovered,
    /// Any other closed refusal code (carried with its numeric proto discriminant).
    Other(i32),
}

/// Outcome of a `GetClusterStatus` or `ChangeCluster` RPC.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClusterRpcOutcome {
    /// RPC succeeded and returned the resulting applied `ClusterStatusView`.
    Status(ClusterStatusView),
    /// Server returned a typed in-band `ClusterRefusal`.
    Refused(ClusterRefusalKind),
}

/// Outcome of starting or polling an offline maintenance operation (`ADR-0050`, `ADR-0389`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MaintenanceOpOutcome {
    /// Accepted or still running in progress.
    InProgress {
        /// Phase name (for example `Accepted`, `Offline`, `Validating`).
        phase: String,
    },
    /// Conflicted with an active maintenance custody holder (`ADR-0389` `MaintenanceBusy`).
    Busy {
        /// Holder kind name.
        holder: String,
        /// Conflicting holder operation ID if any.
        holder_operation_id: Option<String>,
    },
    /// Reached terminal success.
    Succeeded {
        /// Restored `history_incarnation` if applicable.
        restored_history_incarnation: Option<u64>,
        /// Restored application commit sequence if archive PITR restore.
        restored_application_sequence: Option<u64>,
    },
    /// Reached terminal failure (`failed_closed`).
    FailedClosed {
        /// Stable failure class name.
        failure_class: String,
    },
    /// No receipt exists for this operation ID (`GetOfflineMaintenanceOperation` `NotFound`).
    NotFound,
}

/// Verified upload receipt returned by `ObjectStoragePort::upload_backup`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UploadedBackupReceipt {
    /// SHA-256 hex digest of `manifest.riffdb`.
    pub manifest_sha256: String,
    /// Remote URI (`s3://<bucket>/<prefix>/<backup_name>`).
    pub object_store_uri: String,
}

/// Abstract S3-compatible off-cluster backup sync boundary (implemented by `S3HttpClient` + `backup_sync`).
pub trait ObjectStoragePort: Send + Sync {
    /// Verifies a published local backup directory read-only and uploads its closed inventory to S3.
    fn upload_backup<'a>(
        &'a self,
        spec: &'a ObjectStoreSpec,
        creds: &'a S3Credentials,
        backup_name: &'a str,
        local_backup_dir: &'a std::path::Path,
    ) -> PortFuture<'a, UploadedBackupReceipt>;

    /// Downloads a backup from S3, verifies every file's SHA-256 and `expected_manifest_sha256`,
    /// and atomically populates `destination_dir`.
    fn download_backup<'a>(
        &'a self,
        spec: &'a ObjectStoreSpec,
        creds: &'a S3Credentials,
        backup_name: &'a str,
        expected_manifest_sha256: Option<&'a str>,
        destination_dir: &'a std::path::Path,
    ) -> PortFuture<'a, String>;

    /// Deletes a retired backup prefix from S3.
    fn delete_backup<'a>(
        &'a self,
        spec: &'a ObjectStoreSpec,
        creds: &'a S3Credentials,
        backup_name: &'a str,
    ) -> PortFuture<'a, ()>;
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

    /// Monotonically expands an existing PersistentVolumeClaim storage request (`ADR-0445` Decision 3).
    fn patch_pvc_size<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        size: &'a str,
    ) -> PortFuture<'a, ()>;

    /// Creates or updates a Service.
    fn upsert_service<'a>(&'a self, namespace: &'a str, service: Service) -> PortFuture<'a, ()>;

    /// Creates or updates a `discovery.k8s.io/v1` EndpointSlice.
    fn upsert_endpoint_slice<'a>(
        &'a self,
        namespace: &'a str,
        slice: EndpointSlice,
    ) -> PortFuture<'a, ()>;

    /// Creates or updates a `networking.k8s.io/v1` NetworkPolicy.
    fn upsert_network_policy<'a>(
        &'a self,
        namespace: &'a str,
        policy: NetworkPolicy,
    ) -> PortFuture<'a, ()>;

    /// Creates or updates a `policy/v1` PodDisruptionBudget.
    fn upsert_pdb<'a>(&'a self, namespace: &'a str, pdb: PodDisruptionBudget)
    -> PortFuture<'a, ()>;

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

    /// Updates the status subresource of a `RiffDBBackup`.
    fn patch_backup_status<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        status: RiffDBBackupStatus,
    ) -> PortFuture<'a, ()>;

    /// Creates a `RiffDBBackup` custom resource (used by `RiffDBScheduledBackup`).
    fn create_backup<'a>(&'a self, namespace: &'a str, backup: RiffDBBackup) -> PortFuture<'a, ()>;

    /// Deletes a `RiffDBBackup` custom resource during scheduled-backup retention pruning.
    fn delete_backup<'a>(&'a self, namespace: &'a str, name: &'a str) -> PortFuture<'a, ()>;

    /// Updates the status subresource of a `RiffDBScheduledBackup`.
    fn patch_scheduled_backup_status<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        status: RiffDBScheduledBackupStatus,
    ) -> PortFuture<'a, ()>;

    /// Updates the status subresource of a `RiffDBRestore`.
    fn patch_restore_status<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        status: RiffDBRestoreStatus,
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

    /// Issues a `ReplicateChangelog` bearer credential for Raft follower streams.
    fn mint_replication_capability<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        audience: &'a str,
        lifetime_seconds: u64,
    ) -> PortFuture<'a, Zeroizing<String>>;

    /// Reads the applied Raft cluster status from a member (`GetClusterStatus`).
    fn get_cluster_status<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
    ) -> PortFuture<'a, ClusterRpcOutcome>;

    /// Initializes a one-voter Raft cluster on the seed node (`ChangeCluster(Initialize)`).
    fn cluster_initialize<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
    ) -> PortFuture<'a, ClusterRpcOutcome>;

    /// Adds a new learner (`ChangeCluster(AddLearner)`); primary mints its node ID & hold.
    fn cluster_add_learner<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
        member_endpoint: &'a str,
        tls_identity: &'a str,
    ) -> PortFuture<'a, ClusterRpcOutcome>;

    /// Promotes a caught-up learner to voter (`ChangeCluster(PromoteLearner)`).
    fn cluster_promote_learner<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
        node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome>;

    /// Replaces a voter with a caught-up learner (`ChangeCluster(ReplaceVoter)`).
    fn cluster_replace_voter<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
        voter_node_id: u64,
        learner_node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome>;

    /// Removes a non-primary member (`ChangeCluster(RemoveMember)`).
    fn cluster_remove_member<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
        node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome>;

    /// Updates replicated acknowledgement/failover policy (`ChangeCluster(SetPolicy)`).
    fn cluster_set_policy<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
        policy: ClusterPolicyView,
    ) -> PortFuture<'a, ClusterRpcOutcome>;

    /// Executes a lossless primary hand-over (`ChangeCluster(SwitchoverTo)`).
    fn cluster_switchover<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
        target_node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome>;

    /// Starts or retries `CreateOfflineBackup` with caller-stable UUIDv7 `operation_id`.
    fn create_offline_backup<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        operation_id: &'a [u8; 16],
        backup_name: &'a str,
    ) -> PortFuture<'a, MaintenanceOpOutcome>;

    /// Starts or retries `RetireOfflineBackup` with caller-stable UUIDv7 `operation_id`.
    fn retire_offline_backup<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        operation_id: &'a [u8; 16],
        backup_name: &'a str,
    ) -> PortFuture<'a, MaintenanceOpOutcome>;

    /// Starts or retries `RestoreOfflineBackup` with caller-stable UUIDv7 `operation_id`.
    fn restore_offline_backup<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        operation_id: &'a [u8; 16],
        backup_name: &'a str,
        confirm_replace_nonempty: bool,
    ) -> PortFuture<'a, MaintenanceOpOutcome>;

    /// Starts or retries `RestoreArchivedBackup` (PITR) with caller-stable UUIDv7 `operation_id`.
    fn restore_archived_backup<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        operation_id: &'a [u8; 16],
        backup_name: &'a str,
        archive_name: &'a str,
        stop_at_sequence: Option<u64>,
        confirm_replace_nonempty: bool,
    ) -> PortFuture<'a, MaintenanceOpOutcome>;

    /// Polls `GetOfflineMaintenanceOperation` for `operation_id`.
    fn get_offline_maintenance_operation<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        operation_id: &'a [u8; 16],
    ) -> PortFuture<'a, MaintenanceOpOutcome>;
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
