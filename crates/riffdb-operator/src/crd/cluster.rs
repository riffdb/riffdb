//! `RiffDBCluster` custom resource (`riffdb.dev/v1alpha1`).

use std::collections::BTreeMap;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::validation::{
    MAX_CLOCK_RATE_ERROR_PPM, MAX_CLUSTER_LEARNERS, MAX_CREDENTIAL_LIFETIME_SECONDS,
    MAX_LEASE_DURATION_MS, MAX_MEMBER_CERT_DURATION_HOURS, MAX_NETWORK_POLICY_PEERS,
    MAX_OPERATOR_HTTP2_STREAMS, MAX_OPERATOR_LISTENER_CONNECTIONS, MIN_CLOCK_RATE_ERROR_PPM,
    MIN_LEASE_DURATION_MS, ValidationError, ValidationIssue, is_forbidden_link_local_cidr,
    parse_positive_hours_duration, parse_storage_quantity_bytes, validate_database_alias,
    validate_immutable_image, validate_k8s_object_name,
};

/// Desired deployment mode of a `RiffDBCluster`.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ClusterMode {
    /// Standalone single-pod multi-database pool (`1..=512` databases, online reload).
    Standalone,
    /// Multi-node Raft control-plane cluster (`3` or `5` voters, bare `Pod` + `PVC` pairs).
    #[default]
    Raft,
}

/// Desired commit acknowledgement policy for Raft databases.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum CommitAcknowledgementMode {
    /// Release writes once a quorum of voters acknowledges them durably.
    #[default]
    Quorum,
    /// Release writes locally (automatic failover is refused in this mode).
    Local,
}

/// TLS provisioning mode for application and Raft member certificates (`ADR-0393`).
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ClusterTlsMode {
    /// Operator mints two strictly disjoint ECDSA P-256 CAs via `riffdb-config::x509`.
    #[default]
    Internal,
    /// Operator reconciles `cert-manager.io/v1` `Certificate` CRs against disjoint Issuers.
    CertManager,
    /// Operator mounts pre-created external Secrets without issuing certificates.
    External,
}

/// Rolling upgrade strategy.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum UpgradeStrategy {
    /// Follower-first pod upgrade followed by lossless `cluster switchover` (`raft` mode).
    #[default]
    RollingSwitchover,
    /// Controlled drain and pod recreation (`standalone` mode).
    Recreate,
}

/// Observed lifecycle phase of a `RiffDBCluster`.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub enum ClusterPhase {
    /// Resources have not yet been reconciled.
    #[default]
    Pending,
    /// Seed initialization or initial learner joins are in progress.
    Bootstrapping,
    /// Cluster is healthy and serving within its declared policy.
    Ready,
    /// Controlled rolling upgrade is in progress.
    Upgrading,
    /// One or more members are unavailable or lagging, though no manual intervention is mandated yet.
    Degraded,
    /// Explicit human action is required (for example rollback quarantine or lost voter PVC).
    ActionRequired,
}

/// Observed role of one member instance inside a `RiffDBCluster`.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum InstanceRole {
    /// Pod is starting or awaiting initial bootstrap/join.
    #[default]
    Initializing,
    /// Standalone server pod or Raft designated primary for at least one database.
    Primary,
    /// Attached Raft voter following the designated primary.
    Follower,
    /// Non-voting Raft learner catching up before promotion or serving read traffic.
    Learner,
    /// Quarantined due to detected out-of-band rollback (`control_plane_rollback_detected`).
    Quarantined,
}

/// Immutable container image reference for `riffdbd`.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageSpec {
    /// Container image repository (for example `ghcr.io/riffdb/riffdb`).
    pub repository: String,
    /// Immutable release tag (never `latest`, `main`, `master`, `edge`, or `nightly`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
    /// Optional immutable `sha256:<64-hex>` image digest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
    /// Kubernetes image pull policy (`IfNotPresent`, `Always`, `Never`).
    #[serde(default = "default_pull_policy")]
    pub pull_policy: String,
    /// Optional imagePullSecrets names.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pull_secrets: Vec<String>,
}

fn default_pull_policy() -> String {
    "IfNotPresent".to_owned()
}

/// Cluster topology parameters.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterTopologySpec {
    /// Deployment mode (`raft` or `standalone`).
    pub mode: ClusterMode,
    /// Voter count: `1` for `standalone`, or `3` / `5` for `raft`.
    #[serde(default = "default_voters")]
    pub voters: u16,
    /// Optional non-voting learner count (`0..=4`, `raft` mode only).
    #[serde(default)]
    pub learners: u16,
}

const fn default_voters() -> u16 {
    3
}

/// Control-plane replication and lease policy (`ADR-0387`).
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterReplicationPolicySpec {
    /// Commit acknowledgement mode (`quorum` or `local`).
    #[serde(default)]
    pub commit_acknowledgement: CommitAcknowledgementMode,
    /// Required distinct follower acknowledgements under `quorum` mode.
    #[serde(default = "default_quorum_ack_followers")]
    pub quorum_ack_followers: u16,
    /// Enables automatic failover (`raft` + `quorum` only).
    #[serde(default = "default_true")]
    pub auto_failover: bool,
    /// Control-plane lease duration `L` in milliseconds (`500..=30000`).
    #[serde(default = "default_lease_duration_ms")]
    pub lease_duration_milliseconds: u64,
    /// Clock-rate error bound `rho` in ppm (`1000..=100000`).
    #[serde(default = "default_clock_rate_ppm")]
    pub max_clock_rate_error_ppm: u32,
}

impl Default for ClusterReplicationPolicySpec {
    fn default() -> Self {
        Self {
            commit_acknowledgement: CommitAcknowledgementMode::Quorum,
            quorum_ack_followers: default_quorum_ack_followers(),
            auto_failover: true,
            lease_duration_milliseconds: default_lease_duration_ms(),
            max_clock_rate_error_ppm: default_clock_rate_ppm(),
        }
    }
}

const fn default_quorum_ack_followers() -> u16 {
    1
}
const fn default_true() -> bool {
    true
}
const fn default_lease_duration_ms() -> u64 {
    2_000
}
const fn default_clock_rate_ppm() -> u32 {
    50_000
}

/// Explicit listener connection, stream, timeout, and drain bounds.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ListenerBoundsSpec {
    /// Maximum concurrent TLS connections (`1..=MAX_LISTENER_CONNECTIONS`).
    #[serde(default = "default_max_connections")]
    pub max_connections: u32,
    /// Maximum concurrent HTTP/2 streams per connection (`1..=MAX_HTTP2_STREAMS`).
    #[serde(default = "default_max_streams")]
    pub max_streams_per_connection: u32,
    /// TLS handshake timeout in seconds (`1..=60`).
    #[serde(default = "default_handshake_timeout")]
    pub handshake_timeout_seconds: u32,
    /// Idle connection timeout in seconds (`5..=3600`).
    #[serde(default = "default_idle_timeout")]
    pub idle_timeout_seconds: u32,
    /// HTTP/2 keepalive interval in seconds (`5..=300`).
    #[serde(default = "default_keepalive_interval")]
    pub keepalive_interval_seconds: u32,
    /// Graceful drain timeout in seconds (`1..=300`; strictly less than pod termination grace).
    #[serde(default = "default_drain_timeout")]
    pub drain_timeout_seconds: u32,
    /// Optional per-peer cap on concurrent pre-authentication TLS connections (`1..=maxConnections`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_pre_auth_connections_per_peer: Option<u32>,
}

impl Default for ListenerBoundsSpec {
    fn default() -> Self {
        Self {
            max_connections: default_max_connections(),
            max_streams_per_connection: default_max_streams(),
            handshake_timeout_seconds: default_handshake_timeout(),
            idle_timeout_seconds: default_idle_timeout(),
            keepalive_interval_seconds: default_keepalive_interval(),
            drain_timeout_seconds: default_drain_timeout(),
            max_pre_auth_connections_per_peer: None,
        }
    }
}

const fn default_max_connections() -> u32 {
    256
}
const fn default_max_streams() -> u32 {
    128
}
const fn default_handshake_timeout() -> u32 {
    5
}
const fn default_idle_timeout() -> u32 {
    60
}
const fn default_keepalive_interval() -> u32 {
    20
}
const fn default_drain_timeout() -> u32 {
    15
}

/// Optional Direct-TLS auxiliary listener specification for HTTP REST or hosted MCP
/// (`ADR-0445` Decision 3).
#[derive(Clone, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AuxiliaryDirectTlsListenerSpec {
    /// Enables this Direct-TLS listener on `riffdbd`.
    #[serde(default)]
    pub enabled: bool,
    /// Unprivileged TCP port (`1024..=65535`, must not collide with any other listener port).
    #[serde(default = "default_aux_port")]
    pub port: u16,
    /// Optional allowed Origin headers (applicable to hosted MCP listener).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_origins: Vec<String>,
}

const fn default_aux_port() -> u16 {
    8443
}

/// Application and cluster listener settings.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ListenerSpec {
    /// Direct-TLS application gRPC listener port (`1024..=65535`).
    #[serde(default = "default_app_port")]
    pub port: u16,
    /// Dedicated Raft cluster mTLS listener port (`1024..=65535`, must differ from `port`).
    #[serde(default = "default_cluster_port")]
    pub cluster_port: u16,
    /// RiffDB server authentication audience string.
    pub audience: String,
    /// Pod termination grace period in seconds (must exceed `bounds.drain_timeout_seconds`).
    #[serde(default = "default_termination_grace")]
    pub termination_grace_period_seconds: u32,
    /// Explicit network and drain bounds.
    #[serde(default)]
    pub bounds: ListenerBoundsSpec,
    /// Optional Secret holding a PEM client CA (`client-ca.pem`) to enforce edge-to-pod mTLS on application listeners.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_ca_secret_ref: Option<String>,
    /// Optional Direct-TLS HTTP REST listener configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<AuxiliaryDirectTlsListenerSpec>,
    /// Optional Direct-TLS hosted MCP listener configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp: Option<AuxiliaryDirectTlsListenerSpec>,
}

const fn default_app_port() -> u16 {
    7443
}
const fn default_cluster_port() -> u16 {
    7444
}
const fn default_termination_grace() -> u32 {
    25
}

/// Reference to a cert-manager `Issuer` or `ClusterIssuer`.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IssuerReference {
    /// Kubernetes object name of the issuer.
    pub name: String,
    /// Issuer kind (`Issuer` or `ClusterIssuer`).
    #[serde(default = "default_issuer_kind")]
    pub kind: String,
    /// Optional API group (defaults to `cert-manager.io`).
    #[serde(default = "default_cert_manager_group")]
    pub group: String,
}

fn default_issuer_kind() -> String {
    "ClusterIssuer".to_owned()
}

fn default_cert_manager_group() -> String {
    "cert-manager.io".to_owned()
}

/// Operator-managed internal CA settings (`riffdb-config::x509`, `ADR-0443` Decision 3).
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InternalTlsSpec {
    /// Member leaf lifetime in hours (`24..=2160`, max 90 days per `ADR-0393`).
    #[serde(default = "default_member_cert_hours")]
    pub member_cert_duration_hours: u32,
    /// Renewal lead window for member leaves in hours (must be less than duration).
    #[serde(default = "default_member_renew_hours")]
    pub member_cert_renew_before_hours: u32,
    /// Application server leaf lifetime in hours (`24..=8760`).
    #[serde(default = "default_app_cert_hours")]
    pub app_cert_duration_hours: u32,
    /// Renewal lead window for application server leaves in hours.
    #[serde(default = "default_app_renew_hours")]
    pub app_cert_renew_before_hours: u32,
}

impl Default for InternalTlsSpec {
    fn default() -> Self {
        Self {
            member_cert_duration_hours: default_member_cert_hours(),
            member_cert_renew_before_hours: default_member_renew_hours(),
            app_cert_duration_hours: default_app_cert_hours(),
            app_cert_renew_before_hours: default_app_renew_hours(),
        }
    }
}

const fn default_member_cert_hours() -> u32 {
    720
}
const fn default_member_renew_hours() -> u32 {
    240
}
const fn default_app_cert_hours() -> u32 {
    2160
}
const fn default_app_renew_hours() -> u32 {
    480
}

/// cert-manager TLS integration settings (`ADR-0393` disjoint CAs).
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CertManagerTlsSpec {
    /// Issuer for application listener certificates.
    pub application_issuer_ref: IssuerReference,
    /// Separate issuer for Raft member certificates (required for `raft`; must differ from application issuer).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_issuer_ref: Option<IssuerReference>,
    /// Member certificate duration as whole hours (for example `"720h"`, max `"2160h"`).
    #[serde(default = "default_member_duration_str")]
    pub member_cert_duration: String,
    /// Renewal lead window as whole hours (for example `"240h"`).
    #[serde(default = "default_member_renew_str")]
    pub member_cert_renew_before: String,
}

fn default_member_duration_str() -> String {
    "720h".to_owned()
}

fn default_member_renew_str() -> String {
    "240h".to_owned()
}

/// External BYO TLS Secret references.
#[derive(Clone, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalTlsSpec {
    /// Secret holding `server-chain.pem`, `server-key.pem`, and `riffdb-ca.pem`.
    pub application_secret_ref: String,
    /// Secret holding `member-ca.pem` (and optional per-instance member leaf Secret prefix).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_ca_secret_ref: Option<String>,
    /// Optional Secret holding `member-ca.crl.pem` for live CRL revocation (`ADR-0393`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_crl_secret_ref: Option<String>,
}

/// Cluster TLS specification across all three supported modes.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterTlsSpec {
    /// Selected TLS issuance mode (`internal`, `certManager`, or `external`).
    #[serde(default)]
    pub mode: ClusterTlsMode,
    /// Settings when `mode == internal`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub internal: Option<InternalTlsSpec>,
    /// Settings when `mode == certManager`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cert_manager: Option<CertManagerTlsSpec>,
    /// Settings when `mode == external`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external: Option<ExternalTlsSpec>,
}

impl Default for ClusterTlsSpec {
    fn default() -> Self {
        Self {
            mode: ClusterTlsMode::Internal,
            internal: Some(InternalTlsSpec::default()),
            cert_manager: None,
            external: None,
        }
    }
}

/// Server digest keys Secret reference (`capability.keys` and `idempotency.keys`).
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DigestKeysSpec {
    /// Kubernetes Secret name holding `capability.keys` and `idempotency.keys`.
    pub secret_ref: String,
    /// If true, generates the Secret once from OS entropy when absent; never overwrites an existing Secret.
    #[serde(default = "default_true")]
    pub auto_generate: bool,
}

/// Persistent volume claim sizing specification.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VolumeClaimSpec {
    /// Requested storage capacity (for example `"50Gi"`).
    pub size: String,
    /// Optional explicit Kubernetes StorageClass name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_class_name: Option<String>,
}

/// Per-instance persistent storage configuration (`data` and `backups` are strictly separate RWO PVCs).
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageSpec {
    /// Authoritative database and projection volume claim spec.
    pub data: VolumeClaimSpec,
    /// Per-instance backup and `.maintenance/` volume claim spec (never shared across members).
    pub backups: VolumeClaimSpec,
}

/// Bounded pod resource requests and memory limit.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceRequirementsSpec {
    /// CPU request (for example `"1"` or `"500m"`).
    pub cpu_request: String,
    /// Memory request (for example `"2Gi"`).
    pub memory_request: String,
    /// Memory limit (for example `"4Gi"`). CPU limits are intentionally omitted by default.
    pub memory_limit: String,
    /// Optional explicit CPU limit when tenant isolation requires one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_limit: Option<String>,
}

/// Optional read-only `backup-sync-agent` sidecar configuration.
#[derive(Clone, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackupSyncSpec {
    /// Enables the read-only backup sync sidecar mounting `/var/lib/riffdb/backups` read-only.
    #[serde(default)]
    pub enabled: bool,
    /// Optional immutable image override; defaults to the operator's own image.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<ImageSpec>,
}

/// Pod-local loopback metrics settings.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TelemetryMetricsSpec {
    /// Enables loopback-only Prometheus metrics exposition on `127.0.0.1:<port>`.
    #[serde(default)]
    pub enabled: bool,
    /// Loopback metrics port (must differ from application and cluster ports).
    #[serde(default = "default_metrics_port")]
    pub port: u16,
}

impl Default for TelemetryMetricsSpec {
    fn default() -> Self {
        Self {
            enabled: false,
            port: default_metrics_port(),
        }
    }
}

const fn default_metrics_port() -> u16 {
    9464
}

/// Persistent flight-recorder settings inside the data volume.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TelemetryFlightRecorderSpec {
    /// Enables periodic NDJSON flight recording.
    #[serde(default)]
    pub enabled: bool,
    /// Recording interval in milliseconds (`1000..=300000`).
    #[serde(default = "default_flight_interval_ms")]
    pub interval_milliseconds: u64,
}

impl Default for TelemetryFlightRecorderSpec {
    fn default() -> Self {
        Self {
            enabled: false,
            interval_milliseconds: default_flight_interval_ms(),
        }
    }
}

const fn default_flight_interval_ms() -> u64 {
    10_000
}

/// Cluster telemetry settings.
#[derive(Clone, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TelemetrySpec {
    /// Loopback metrics settings.
    #[serde(default)]
    pub metrics: TelemetryMetricsSpec,
    /// Persistent flight recorder settings.
    #[serde(default)]
    pub flight_recorder: TelemetryFlightRecorderSpec,
}

/// Cluster upgrade behavior.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UpgradeSpec {
    /// Upgrade orchestration strategy.
    #[serde(default)]
    pub strategy: UpgradeStrategy,
    /// When true, takes and verifies a backup before rolling any pod.
    #[serde(default = "default_true")]
    pub require_backup_before_upgrade: bool,
}

impl Default for UpgradeSpec {
    fn default() -> Self {
        Self {
            strategy: UpgradeStrategy::RollingSwitchover,
            require_backup_before_upgrade: true,
        }
    }
}

/// Explicit human-authored intent to replace one failed or quarantined voter (`ADR-0387` Decision 8).
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VoterReplacementIntent {
    /// Instance name of the voter to replace (for example `prod-ha-01-2`).
    pub instance_name: String,
    /// Auditable non-secret reason for replacement (for example `pvc-lost` or `rollback-quarantined`).
    pub reason: String,
}

/// Automatic vs manual primary distribution policy for multi-database Raft clusters
/// (`ADR-0445` Decision 5).
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum PrimaryBalancingMode {
    /// Operator only executes primary switchovers requested via `preferredPrimaryByDatabase`.
    #[default]
    Manual,
    /// Operator spreads database primaries evenly across ready voters via lossless `SwitchoverTo`,
    /// rate-limited to at most one switchover in flight per cluster.
    Auto,
}

/// Explicit human-authored day-2 maintenance directives (never populated automatically by the controller).
#[derive(Clone, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MaintenanceSpec {
    /// Optional map of database alias -> preferred primary instance name for planned `cluster switchover`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub preferred_primary_by_database: BTreeMap<String, String>,
    /// Optional explicit voter replacement request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replace_voter: Option<VoterReplacementIntent>,
    /// Automatic vs manual primary balancing mode across multi-database Raft voters (`ADR-0445` Decision 5).
    #[serde(default)]
    pub primary_balancing: PrimaryBalancingMode,
}

/// Bounded peer selector for `NetworkPolicy` ingress/egress allowlists (`ADR-0445` Decision 3).
#[derive(Clone, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NetworkPolicyPeerSpec {
    /// Optional namespace match labels.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub namespace_selector: BTreeMap<String, String>,
    /// Optional pod match labels.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub pod_selector: BTreeMap<String, String>,
    /// Optional IP CIDR block (link-local metadata ranges such as `169.254.0.0/16` are rejected fail-closed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cidr: Option<String>,
}

/// Bounded egress allowlist rule emitted under strict default-deny `NetworkPolicy` egress.
#[derive(Clone, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NetworkEgressRuleSpec {
    /// Destination peer selector or CIDR.
    pub peer: NetworkPolicyPeerSpec,
    /// Allowed destination TCP ports (`1..=65535`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ports: Vec<u16>,
}

/// Ingress and default-deny egress `NetworkPolicy` controls applied to both standalone
/// and Raft clusters (`ADR-0445` Decision 3).
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterNetworkSpec {
    /// Optional bounded allowlist of peers permitted to connect to application listeners (port 7443 / HTTP / MCP).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_ingress_peers: Vec<NetworkPolicyPeerSpec>,
    /// When true (default), enforces default-deny egress allowing only DNS, intra-cluster member traffic, and explicit `allowedEgressRules` while always excluding `169.254.0.0/16`.
    #[serde(default = "default_true")]
    pub enforce_strict_egress: bool,
    /// Optional bounded egress destinations (for example S3/RustFS backup endpoints).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_egress_rules: Vec<NetworkEgressRuleSpec>,
}

impl Default for ClusterNetworkSpec {
    fn default() -> Self {
        Self {
            allowed_ingress_peers: Vec::new(),
            enforce_strict_egress: true,
            allowed_egress_rules: Vec::new(),
        }
    }
}

/// Opt-in automated zero-restart rotation of `capability.keys` and `idempotency.keys`
/// (`ADR-0445` Decision 4).
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DigestKeyRotationSpec {
    /// Enables automated rotation of `capability.keys` and `idempotency.keys` without pod restarts.
    #[serde(default)]
    pub enabled: bool,
    /// Rotation cadence in hours (`24..=8760`, default `720` = 30 days).
    #[serde(default = "default_key_rotation_interval_hours")]
    pub rotate_every_hours: u32,
    /// Maximum capability lifetime in seconds used to guard retirement (`3600..=2592000`, default 30 days).
    #[serde(default = "default_max_capability_lifetime_seconds")]
    pub max_capability_lifetime_seconds: u64,
    /// Additional grace hours after `maxCapabilityLifetimeSeconds` before retiring an inactive verifying key (`1..=720`, default `24`).
    #[serde(default = "default_key_retire_grace_hours")]
    pub retire_grace_hours: u32,
}

impl Default for DigestKeyRotationSpec {
    fn default() -> Self {
        Self {
            enabled: false,
            rotate_every_hours: default_key_rotation_interval_hours(),
            max_capability_lifetime_seconds: default_max_capability_lifetime_seconds(),
            retire_grace_hours: default_key_retire_grace_hours(),
        }
    }
}

const fn default_key_rotation_interval_hours() -> u32 {
    720
}
const fn default_max_capability_lifetime_seconds() -> u64 {
    2_592_000
}
const fn default_key_retire_grace_hours() -> u32 {
    24
}

/// Cluster-wide security automation settings (`ADR-0445` Decision 4).
#[derive(Clone, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterSecuritySpec {
    /// Opt-in automated rotation of capability and idempotency digest keys.
    #[serde(default)]
    pub key_rotation: DigestKeyRotationSpec,
}

/// Specification of a `RiffDBCluster` custom resource (`riffdb.dev/v1alpha1`).
#[derive(CustomResource, Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[kube(
    group = "riffdb.dev",
    version = "v1alpha1",
    kind = "RiffDBCluster",
    plural = "riffdbclusters",
    shortname = "rdbcluster",
    namespaced,
    status = "RiffDBClusterStatus",
    printcolumn = r#"{"name":"Mode","type":"string","jsonPath":".spec.topology.mode"}"#,
    printcolumn = r#"{"name":"Voters","type":"integer","jsonPath":".spec.topology.voters"}"#,
    printcolumn = r#"{"name":"Phase","type":"string","jsonPath":".status.phase"}"#,
    printcolumn = r#"{"name":"Primary","type":"string","jsonPath":".status.designatedPrimaryInstance"}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct RiffDBClusterSpec {
    /// Immutable `riffdbd` container image reference.
    pub image: ImageSpec,
    /// Cluster mode and member counts.
    pub topology: ClusterTopologySpec,
    /// Default Raft replication policy (`raft` mode).
    #[serde(default)]
    pub replication: ClusterReplicationPolicySpec,
    /// Network listeners, audience, and bounds.
    pub listener: ListenerSpec,
    /// TLS certificate issuance mode (`internal`, `certManager`, or `external`).
    #[serde(default)]
    pub tls: ClusterTlsSpec,
    /// Server digest keys Secret configuration.
    pub digest_keys: DigestKeysSpec,
    /// Per-instance persistent storage specs.
    pub storage: StorageSpec,
    /// Explicit container resource requests and memory limit.
    pub resources: ResourceRequirementsSpec,
    /// Optional read-only S3 backup sync sidecar.
    #[serde(default)]
    pub backup_sync: BackupSyncSpec,
    /// Optional loopback metrics and flight recorder settings.
    #[serde(default)]
    pub telemetry: TelemetrySpec,
    /// Upgrade orchestration settings.
    #[serde(default)]
    pub upgrade: UpgradeSpec,
    /// Explicit day-2 maintenance actions (never auto-populated).
    #[serde(default)]
    pub maintenance: MaintenanceSpec,
    /// Strict Ingress and default-deny Egress `NetworkPolicy` controls.
    #[serde(default)]
    pub network: ClusterNetworkSpec,
    /// Cluster-wide security automation (for example automated digest-key rotation).
    #[serde(default)]
    pub security: ClusterSecuritySpec,
}

/// Observed status of one managed `riffdbd` instance (`Pod` + `PVC` pair).
#[derive(Clone, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InstanceStatus {
    /// Monotonic instance name (for example `prod-ha-01-1`).
    pub name: String,
    /// Monotonic integer sequence allocated to this instance.
    pub sequence: u64,
    /// Current Kubernetes Pod phase.
    pub pod_phase: String,
    /// Whether authenticated RiffDB health reports `ready`.
    pub ready: bool,
    /// Observed aggregate instance role (`Primary` if primary for any database).
    pub role: InstanceRole,
    /// Raft node ID as unsigned 64-bit decimal string (avoids Kubernetes OpenAPI signed int64 overflow).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Per-database Raft node IDs as unsigned 64-bit decimal strings (`ADR-0444`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub node_ids_by_database: BTreeMap<String, String>,
    /// Per-database observed Raft roles for multi-database Raft clusters (`ADR-0444`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub roles_by_database: BTreeMap<String, InstanceRole>,
    /// Canonical TLS identity recorded for this member (`ADR-0393`).
    pub tls_identity: String,
    /// Image reference currently running on this pod.
    pub running_image: String,
}

/// Observed status subresource of a `RiffDBCluster`.
#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RiffDBClusterStatus {
    /// High-level cluster phase.
    #[serde(default)]
    pub phase: ClusterPhase,
    /// Last reconciled `metadata.generation`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    /// Raft cluster ID (32 lowercase hex characters once initialized; first database convenience field).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_id: Option<String>,
    /// Per-database Raft cluster IDs (canonical alias -> 32 lowercase hex characters, `ADR-0444`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub cluster_ids_by_database: BTreeMap<String, String>,
    /// Current designated primary instance name (for single-DB Raft, first DB, or standalone).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub designated_primary_instance: Option<String>,
    /// Per-database designated primary instance names (canonical alias -> instance name, `ADR-0444`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub designated_primary_by_database: BTreeMap<String, String>,
    /// Strictly monotonic counter used to mint never-reused instance names and `tls_identity` values.
    #[serde(default)]
    pub next_instance_sequence: u64,
    /// Persisted UUIDv7 `request_id` for an in-flight `ChangeCluster` RPC to guarantee idempotent retry across controller restarts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_flight_cluster_request_id: Option<String>,
    /// Per-database persisted UUIDv7 `request_id` for in-flight `ChangeCluster` RPCs (`ADR-0444`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub in_flight_cluster_request_ids_by_database: BTreeMap<String, String>,
    /// Inventory of active managed instances.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub instances: Vec<InstanceStatus>,
    /// Standard Kubernetes status conditions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
}

impl RiffDBClusterSpec {
    /// Validates every structural, bounds, CA-separation, and safety invariant (`ADR-0443`).
    pub fn validate(&self) -> Result<(), ValidationError> {
        let mut issues = Vec::new();

        validate_immutable_image(
            "spec.image",
            &self.image.repository,
            self.image.tag.as_deref(),
            self.image.digest.as_deref(),
            &mut issues,
        );
        if !matches!(
            self.image.pull_policy.as_str(),
            "IfNotPresent" | "Always" | "Never"
        ) {
            issues.push(ValidationIssue::new(
                "spec.image.pullPolicy",
                "invalid_pull_policy",
                "pullPolicy must be IfNotPresent, Always, or Never",
            ));
        }

        self.validate_topology_and_replication(&mut issues);
        self.validate_listener_and_telemetry(&mut issues);
        self.validate_tls(&mut issues);
        self.validate_storage_and_maintenance(&mut issues);

        ValidationError::from_issues(issues)
    }

    fn validate_topology_and_replication(&self, issues: &mut Vec<ValidationIssue>) {
        match self.topology.mode {
            ClusterMode::Standalone => {
                if self.topology.voters != 1 {
                    issues.push(ValidationIssue::new(
                        "spec.topology.voters",
                        "invalid_standalone_voters",
                        "standalone clusters must set topology.voters to 1",
                    ));
                }
                if self.topology.learners != 0 {
                    issues.push(ValidationIssue::new(
                        "spec.topology.learners",
                        "learners_not_supported_standalone",
                        "standalone clusters must set topology.learners to 0",
                    ));
                }
            }
            ClusterMode::Raft => {
                if !matches!(self.topology.voters, 3 | 5) {
                    issues.push(ValidationIssue::new(
                        "spec.topology.voters",
                        "invalid_raft_voters",
                        "raft clusters must configure 3 or 5 voters for fault-tolerant quorum",
                    ));
                }
                if self.topology.learners > MAX_CLUSTER_LEARNERS {
                    issues.push(ValidationIssue::new(
                        "spec.topology.learners",
                        "learners_limit_exceeded",
                        format!("topology.learners must be at most {MAX_CLUSTER_LEARNERS}"),
                    ));
                }
                let rep = &self.replication;
                if !(MIN_LEASE_DURATION_MS..=MAX_LEASE_DURATION_MS)
                    .contains(&rep.lease_duration_milliseconds)
                {
                    issues.push(ValidationIssue::new(
                        "spec.replication.leaseDurationMilliseconds",
                        "lease_duration_out_of_range",
                        format!(
                            "leaseDurationMilliseconds must be within {MIN_LEASE_DURATION_MS}..={MAX_LEASE_DURATION_MS}"
                        ),
                    ));
                }
                if !(MIN_CLOCK_RATE_ERROR_PPM..=MAX_CLOCK_RATE_ERROR_PPM)
                    .contains(&rep.max_clock_rate_error_ppm)
                {
                    issues.push(ValidationIssue::new(
                        "spec.replication.maxClockRateErrorPpm",
                        "clock_rate_ppm_out_of_range",
                        format!(
                            "maxClockRateErrorPpm must be within {MIN_CLOCK_RATE_ERROR_PPM}..={MAX_CLOCK_RATE_ERROR_PPM}"
                        ),
                    ));
                }
                match rep.commit_acknowledgement {
                    CommitAcknowledgementMode::Local => {
                        if rep.auto_failover {
                            issues.push(ValidationIssue::new(
                                "spec.replication.autoFailover",
                                "auto_failover_requires_quorum",
                                "autoFailover requires commitAcknowledgement=quorum under a Raft control plane",
                            ));
                        }
                    }
                    CommitAcknowledgementMode::Quorum => {
                        let min_k = self.topology.voters.div_ceil(2).saturating_sub(1);
                        let max_k = self.topology.voters.saturating_sub(1);
                        if !(min_k..=max_k).contains(&rep.quorum_ack_followers) {
                            issues.push(ValidationIssue::new(
                                "spec.replication.quorumAckFollowers",
                                "quorum_ack_out_of_range",
                                format!(
                                    "quorumAckFollowers must be within {min_k}..={max_k} for {} voters",
                                    self.topology.voters
                                ),
                            ));
                        }
                    }
                }
            }
        }
    }

    fn validate_listener_and_telemetry(&self, issues: &mut Vec<ValidationIssue>) {
        if self.listener.port < 1024 {
            issues.push(ValidationIssue::new(
                "spec.listener.port",
                "privileged_port_forbidden",
                "listener.port must be an unprivileged port (>= 1024)",
            ));
        }
        if self.topology.mode == ClusterMode::Raft {
            if self.listener.cluster_port < 1024 {
                issues.push(ValidationIssue::new(
                    "spec.listener.clusterPort",
                    "privileged_port_forbidden",
                    "listener.clusterPort must be an unprivileged port (>= 1024)",
                ));
            }
            if self.listener.cluster_port == self.listener.port {
                issues.push(ValidationIssue::new(
                    "spec.listener.clusterPort",
                    "port_collision",
                    "listener.clusterPort must differ from listener.port",
                ));
            }
        }
        if self.listener.audience.trim().is_empty()
            || self.listener.audience.len() > 128
            || self.listener.audience.chars().any(char::is_whitespace)
        {
            issues.push(ValidationIssue::new(
                "spec.listener.audience",
                "invalid_audience",
                "listener.audience must be 1..=128 non-whitespace characters",
            ));
        }
        if self.listener.termination_grace_period_seconds
            <= self.listener.bounds.drain_timeout_seconds
        {
            issues.push(ValidationIssue::new(
                "spec.listener.terminationGracePeriodSeconds",
                "grace_period_too_short",
                "terminationGracePeriodSeconds must strictly exceed bounds.drainTimeoutSeconds",
            ));
        }
        let b = &self.listener.bounds;
        if b.max_connections == 0 || b.max_connections > MAX_OPERATOR_LISTENER_CONNECTIONS {
            issues.push(ValidationIssue::new(
                "spec.listener.bounds.maxConnections",
                "max_connections_out_of_range",
                format!("maxConnections must be within 1..={MAX_OPERATOR_LISTENER_CONNECTIONS}"),
            ));
        }
        if b.max_streams_per_connection == 0
            || b.max_streams_per_connection > MAX_OPERATOR_HTTP2_STREAMS
        {
            issues.push(ValidationIssue::new(
                "spec.listener.bounds.maxStreamsPerConnection",
                "max_streams_out_of_range",
                format!("maxStreamsPerConnection must be within 1..={MAX_OPERATOR_HTTP2_STREAMS}"),
            ));
        }
        if let Some(per_peer) = b.max_pre_auth_connections_per_peer
            && (per_peer == 0 || per_peer > b.max_connections)
        {
            issues.push(ValidationIssue::new(
                "spec.listener.bounds.maxPreAuthConnectionsPerPeer",
                "max_pre_auth_out_of_range",
                "maxPreAuthConnectionsPerPeer must be within 1..=bounds.maxConnections",
            ));
        }
        if let Some(client_ca) = self.listener.client_ca_secret_ref.as_deref() {
            validate_k8s_object_name("spec.listener.clientCaSecretRef", client_ca, issues);
        }

        let mut used_ports = vec![self.listener.port];
        if self.topology.mode == ClusterMode::Raft {
            used_ports.push(self.listener.cluster_port);
        }
        if let Some(http) = self.listener.http.as_ref().filter(|l| l.enabled) {
            if http.port < 1024 || used_ports.contains(&http.port) {
                issues.push(ValidationIssue::new(
                    "spec.listener.http.port",
                    "invalid_http_port",
                    "http.port must be >= 1024 and distinct from all other listener ports",
                ));
            }
            used_ports.push(http.port);
        }
        if let Some(mcp) = self.listener.mcp.as_ref().filter(|l| l.enabled) {
            if mcp.port < 1024 || used_ports.contains(&mcp.port) {
                issues.push(ValidationIssue::new(
                    "spec.listener.mcp.port",
                    "invalid_mcp_port",
                    "mcp.port must be >= 1024 and distinct from all other listener ports",
                ));
            }
            used_ports.push(mcp.port);
        }
        if self.telemetry.metrics.enabled {
            let mport = self.telemetry.metrics.port;
            if mport < 1024 || used_ports.contains(&mport) {
                issues.push(ValidationIssue::new(
                    "spec.telemetry.metrics.port",
                    "invalid_metrics_port",
                    "metrics port must be >= 1024 and distinct from application, HTTP, MCP, and cluster ports",
                ));
            }
        }
        self.validate_network_policy(issues);
        self.validate_security(issues);
    }

    fn validate_security(&self, issues: &mut Vec<ValidationIssue>) {
        let kr = &self.security.key_rotation;
        if kr.enabled {
            if !(24..=8_760).contains(&kr.rotate_every_hours) {
                issues.push(ValidationIssue::new(
                    "spec.security.keyRotation.rotateEveryHours",
                    "key_rotation_interval_out_of_range",
                    "rotateEveryHours must be within 24..=8760",
                ));
            }
            if !(3_600..=MAX_CREDENTIAL_LIFETIME_SECONDS)
                .contains(&kr.max_capability_lifetime_seconds)
            {
                issues.push(ValidationIssue::new(
                    "spec.security.keyRotation.maxCapabilityLifetimeSeconds",
                    "key_rotation_lifetime_out_of_range",
                    format!(
                        "maxCapabilityLifetimeSeconds must be within 3600..={MAX_CREDENTIAL_LIFETIME_SECONDS}"
                    ),
                ));
            }
            if !(1..=720).contains(&kr.retire_grace_hours) {
                issues.push(ValidationIssue::new(
                    "spec.security.keyRotation.retireGraceHours",
                    "key_rotation_grace_out_of_range",
                    "retireGraceHours must be within 1..=720",
                ));
            }
        }
    }

    fn validate_network_policy(&self, issues: &mut Vec<ValidationIssue>) {
        if self.network.allowed_ingress_peers.len() > MAX_NETWORK_POLICY_PEERS {
            issues.push(ValidationIssue::new(
                "spec.network.allowedIngressPeers",
                "network_peer_limit_exceeded",
                format!("at most {MAX_NETWORK_POLICY_PEERS} allowedIngressPeers may be configured"),
            ));
        }
        for (idx, peer) in self.network.allowed_ingress_peers.iter().enumerate() {
            validate_network_peer(
                &format!("spec.network.allowedIngressPeers[{idx}]"),
                peer,
                issues,
            );
        }
        if self.network.allowed_egress_rules.len() > MAX_NETWORK_POLICY_PEERS {
            issues.push(ValidationIssue::new(
                "spec.network.allowedEgressRules",
                "network_peer_limit_exceeded",
                format!("at most {MAX_NETWORK_POLICY_PEERS} allowedEgressRules may be configured"),
            ));
        }
        for (idx, rule) in self.network.allowed_egress_rules.iter().enumerate() {
            validate_network_peer(
                &format!("spec.network.allowedEgressRules[{idx}].peer"),
                &rule.peer,
                issues,
            );
            if rule.ports.contains(&0) {
                issues.push(ValidationIssue::new(
                    format!("spec.network.allowedEgressRules[{idx}].ports"),
                    "invalid_egress_port",
                    "egress ports must be within 1..=65535",
                ));
            }
        }
    }

    fn validate_tls(&self, issues: &mut Vec<ValidationIssue>) {
        match self.tls.mode {
            ClusterTlsMode::Internal => {
                let cfg = self.tls.internal.clone().unwrap_or_default();
                if cfg.member_cert_duration_hours < 24
                    || cfg.member_cert_duration_hours > MAX_MEMBER_CERT_DURATION_HOURS
                {
                    issues.push(ValidationIssue::new(
                        "spec.tls.internal.memberCertDurationHours",
                        "member_cert_duration_out_of_range",
                        format!(
                            "memberCertDurationHours must be within 24..={MAX_MEMBER_CERT_DURATION_HOURS} (max 90 days per ADR-0393)"
                        ),
                    ));
                }
                if cfg.member_cert_renew_before_hours == 0
                    || cfg.member_cert_renew_before_hours >= cfg.member_cert_duration_hours
                {
                    issues.push(ValidationIssue::new(
                        "spec.tls.internal.memberCertRenewBeforeHours",
                        "invalid_renew_before",
                        "memberCertRenewBeforeHours must be positive and strictly less than memberCertDurationHours",
                    ));
                }
                if cfg.app_cert_duration_hours < 24 || cfg.app_cert_duration_hours > 8760 {
                    issues.push(ValidationIssue::new(
                        "spec.tls.internal.appCertDurationHours",
                        "app_cert_duration_out_of_range",
                        "appCertDurationHours must be within 24..=8760",
                    ));
                }
                if cfg.app_cert_renew_before_hours == 0
                    || cfg.app_cert_renew_before_hours >= cfg.app_cert_duration_hours
                {
                    issues.push(ValidationIssue::new(
                        "spec.tls.internal.appCertRenewBeforeHours",
                        "invalid_renew_before",
                        "appCertRenewBeforeHours must be positive and strictly less than appCertDurationHours",
                    ));
                }
            }
            ClusterTlsMode::CertManager => {
                let Some(cm) = &self.tls.cert_manager else {
                    issues.push(ValidationIssue::new(
                        "spec.tls.certManager",
                        "missing_cert_manager_config",
                        "spec.tls.certManager is required when tls.mode is certManager",
                    ));
                    return;
                };
                validate_k8s_object_name(
                    "spec.tls.certManager.applicationIssuerRef.name",
                    &cm.application_issuer_ref.name,
                    issues,
                );
                if self.topology.mode == ClusterMode::Raft {
                    let Some(member_issuer) = &cm.member_issuer_ref else {
                        issues.push(ValidationIssue::new(
                            "spec.tls.certManager.memberIssuerRef",
                            "missing_member_issuer",
                            "raft mode with certManager requires a dedicated memberIssuerRef distinct from applicationIssuerRef",
                        ));
                        return;
                    };
                    validate_k8s_object_name(
                        "spec.tls.certManager.memberIssuerRef.name",
                        &member_issuer.name,
                        issues,
                    );
                    if member_issuer == &cm.application_issuer_ref {
                        issues.push(ValidationIssue::new(
                            "spec.tls.certManager.memberIssuerRef",
                            "shared_application_and_member_ca",
                            "memberIssuerRef must be distinct from applicationIssuerRef (ADR-0393 CA separation)",
                        ));
                    }
                    match parse_positive_hours_duration(&cm.member_cert_duration) {
                        Some(hours) if (24..=MAX_MEMBER_CERT_DURATION_HOURS).contains(&hours) => {
                            match parse_positive_hours_duration(&cm.member_cert_renew_before) {
                                Some(renew) if renew < hours => {}
                                _ => issues.push(ValidationIssue::new(
                                    "spec.tls.certManager.memberCertRenewBefore",
                                    "invalid_renew_before",
                                    "memberCertRenewBefore must be a positive '<N>h' duration strictly less than memberCertDuration",
                                )),
                            }
                        }
                        _ => issues.push(ValidationIssue::new(
                            "spec.tls.certManager.memberCertDuration",
                            "member_cert_duration_out_of_range",
                            format!(
                                "memberCertDuration must be '<N>h' within 24h..={MAX_MEMBER_CERT_DURATION_HOURS}h (ADR-0393)"
                            ),
                        )),
                    }
                }
            }
            ClusterTlsMode::External => {
                let Some(ext) = &self.tls.external else {
                    issues.push(ValidationIssue::new(
                        "spec.tls.external",
                        "missing_external_tls_config",
                        "spec.tls.external is required when tls.mode is external",
                    ));
                    return;
                };
                validate_k8s_object_name(
                    "spec.tls.external.applicationSecretRef",
                    &ext.application_secret_ref,
                    issues,
                );
                if self.topology.mode == ClusterMode::Raft {
                    match ext.member_ca_secret_ref.as_deref() {
                        Some(member_ca) => {
                            validate_k8s_object_name(
                                "spec.tls.external.memberCaSecretRef",
                                member_ca,
                                issues,
                            );
                            if member_ca == ext.application_secret_ref {
                                issues.push(ValidationIssue::new(
                                    "spec.tls.external.memberCaSecretRef",
                                    "shared_application_and_member_ca",
                                    "memberCaSecretRef must be distinct from applicationSecretRef (ADR-0393)",
                                ));
                            }
                        }
                        None => issues.push(ValidationIssue::new(
                            "spec.tls.external.memberCaSecretRef",
                            "missing_member_ca_secret",
                            "raft mode with external TLS requires memberCaSecretRef",
                        )),
                    }
                }
            }
        }
    }

    fn validate_storage_and_maintenance(&self, issues: &mut Vec<ValidationIssue>) {
        validate_k8s_object_name(
            "spec.digestKeys.secretRef",
            &self.digest_keys.secret_ref,
            issues,
        );
        if parse_storage_quantity_bytes(&self.storage.data.size).is_err() {
            issues.push(ValidationIssue::new(
                "spec.storage.data.size",
                "empty_storage_size",
                "storage.data.size must be a valid positive Kubernetes quantity (for example 50Gi)",
            ));
        }
        if parse_storage_quantity_bytes(&self.storage.backups.size).is_err() {
            issues.push(ValidationIssue::new(
                "spec.storage.backups.size",
                "empty_storage_size",
                "storage.backups.size must be a valid positive Kubernetes quantity (for example 20Gi)",
            ));
        }
        if self.resources.cpu_request.trim().is_empty()
            || self.resources.memory_request.trim().is_empty()
            || self.resources.memory_limit.trim().is_empty()
        {
            issues.push(ValidationIssue::new(
                "spec.resources",
                "missing_resource_bounds",
                "cpuRequest, memoryRequest, and memoryLimit must all be explicitly set",
            ));
        }
        if let Some(backup_image) = &self.backup_sync.image {
            validate_immutable_image(
                "spec.backupSync.image",
                &backup_image.repository,
                backup_image.tag.as_deref(),
                backup_image.digest.as_deref(),
                issues,
            );
        }
        for (alias, target_instance) in &self.maintenance.preferred_primary_by_database {
            validate_database_alias(
                &format!("spec.maintenance.preferredPrimaryByDatabase.{alias}"),
                alias,
                issues,
            );
            validate_k8s_object_name(
                &format!("spec.maintenance.preferredPrimaryByDatabase.{alias}"),
                target_instance,
                issues,
            );
        }
        if let Some(replace) = &self.maintenance.replace_voter {
            if self.topology.mode != ClusterMode::Raft {
                issues.push(ValidationIssue::new(
                    "spec.maintenance.replaceVoter",
                    "replace_voter_requires_raft",
                    "replaceVoter is valid only for raft clusters",
                ));
            }
            validate_k8s_object_name(
                "spec.maintenance.replaceVoter.instanceName",
                &replace.instance_name,
                issues,
            );
            if replace.reason.trim().is_empty() || replace.reason.len() > 128 {
                issues.push(ValidationIssue::new(
                    "spec.maintenance.replaceVoter.reason",
                    "invalid_replacement_reason",
                    "replaceVoter.reason must be 1..=128 characters",
                ));
            }
        }
    }
}

fn validate_network_peer(
    path: &str,
    peer: &NetworkPolicyPeerSpec,
    issues: &mut Vec<ValidationIssue>,
) {
    let has_selector = !peer.namespace_selector.is_empty() || !peer.pod_selector.is_empty();
    let has_cidr = peer.cidr.as_deref().is_some_and(|c| !c.trim().is_empty());
    if !has_selector && !has_cidr {
        issues.push(ValidationIssue::new(
            path,
            "empty_network_peer",
            "network peer must set cidr and/or namespaceSelector/podSelector",
        ));
    }
    if let Some(cidr) = peer.cidr.as_deref() {
        if has_selector {
            issues.push(ValidationIssue::new(
                format!("{path}.cidr"),
                "conflicting_cidr_and_selector",
                "Kubernetes NetworkPolicyPeer cannot combine cidr with podSelector/namespaceSelector",
            ));
        }
        if is_forbidden_link_local_cidr(cidr) {
            issues.push(ValidationIssue::new(
                format!("{path}.cidr"),
                "forbidden_link_local_metadata_cidr",
                "CIDR is malformed or targets forbidden link-local metadata range (169.254.0.0/16, 169.254.169.254, fe80::/10)",
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_raft_spec() -> RiffDBClusterSpec {
        RiffDBClusterSpec {
            image: ImageSpec {
                repository: "ghcr.io/riffdb/riffdb".to_owned(),
                tag: Some("0.3.0".to_owned()),
                digest: None,
                pull_policy: "IfNotPresent".to_owned(),
                pull_secrets: Vec::new(),
            },
            topology: ClusterTopologySpec {
                mode: ClusterMode::Raft,
                voters: 3,
                learners: 0,
            },
            replication: ClusterReplicationPolicySpec::default(),
            listener: ListenerSpec {
                port: 7443,
                cluster_port: 7444,
                audience: "riffdb-prod".to_owned(),
                termination_grace_period_seconds: 25,
                bounds: ListenerBoundsSpec::default(),
                client_ca_secret_ref: None,
                http: None,
                mcp: None,
            },
            tls: ClusterTlsSpec::default(),
            digest_keys: DigestKeysSpec {
                secret_ref: "prod-digest-keys".to_owned(),
                auto_generate: true,
            },
            storage: StorageSpec {
                data: VolumeClaimSpec {
                    size: "50Gi".to_owned(),
                    storage_class_name: Some("gp3".to_owned()),
                },
                backups: VolumeClaimSpec {
                    size: "100Gi".to_owned(),
                    storage_class_name: Some("gp3".to_owned()),
                },
            },
            resources: ResourceRequirementsSpec {
                cpu_request: "2".to_owned(),
                memory_request: "4Gi".to_owned(),
                memory_limit: "8Gi".to_owned(),
                cpu_limit: None,
            },
            backup_sync: BackupSyncSpec::default(),
            telemetry: TelemetrySpec::default(),
            upgrade: UpgradeSpec::default(),
            maintenance: MaintenanceSpec::default(),
            network: ClusterNetworkSpec::default(),
            security: ClusterSecuritySpec::default(),
        }
    }

    #[test]
    fn valid_raft_cluster_spec_passes_validation() {
        assert!(valid_raft_spec().validate().is_ok());
    }

    #[test]
    fn rejects_mutable_latest_image_tag() {
        let mut spec = valid_raft_spec();
        spec.image.tag = Some("latest".to_owned());
        let err = spec.validate().expect_err("must reject :latest");
        assert!(
            err.issues()
                .iter()
                .any(|i| i.code == "mutable_or_invalid_image_tag")
        );
    }

    #[test]
    fn rejects_shared_cert_manager_application_and_member_issuer() {
        let mut spec = valid_raft_spec();
        let shared = IssuerReference {
            name: "shared-ca".to_owned(),
            kind: "ClusterIssuer".to_owned(),
            group: "cert-manager.io".to_owned(),
        };
        spec.tls = ClusterTlsSpec {
            mode: ClusterTlsMode::CertManager,
            internal: None,
            cert_manager: Some(CertManagerTlsSpec {
                application_issuer_ref: shared.clone(),
                member_issuer_ref: Some(shared),
                member_cert_duration: "720h".to_owned(),
                member_cert_renew_before: "240h".to_owned(),
            }),
            external: None,
        };
        let err = spec.validate().expect_err("must reject shared CA");
        assert!(
            err.issues()
                .iter()
                .any(|i| i.code == "shared_application_and_member_ca")
        );
    }

    #[test]
    fn rejects_member_cert_over_ninety_days() {
        let mut spec = valid_raft_spec();
        spec.tls.internal = Some(InternalTlsSpec {
            member_cert_duration_hours: 2161,
            member_cert_renew_before_hours: 240,
            app_cert_duration_hours: 2160,
            app_cert_renew_before_hours: 480,
        });
        let err = spec
            .validate()
            .expect_err("must reject > 90 day member leaf");
        assert!(
            err.issues()
                .iter()
                .any(|i| i.code == "member_cert_duration_out_of_range")
        );
    }

    #[test]
    fn rejects_auto_failover_with_local_acknowledgement() {
        let mut spec = valid_raft_spec();
        spec.replication.commit_acknowledgement = CommitAcknowledgementMode::Local;
        spec.replication.auto_failover = true;
        let err = spec
            .validate()
            .expect_err("must reject autoFailover + local");
        assert!(
            err.issues()
                .iter()
                .any(|i| i.code == "auto_failover_requires_quorum")
        );
    }
}
