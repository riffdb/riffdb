//! `RiffDBDatabase` custom resource (`riffdb.dev/v1alpha1`).

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::crd::cluster::{ClusterMode, ClusterReplicationPolicySpec};
use crate::validation::{
    MAX_CREDENTIAL_LIFETIME_SECONDS, MAX_DATABASE_ARCHIVES, ValidationError, ValidationIssue,
    validate_archive_name, validate_database_alias, validate_k8s_object_name,
};

/// Reference to a target `RiffDBCluster` in the same namespace.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterReference {
    /// Metadata name of the parent `RiffDBCluster`.
    pub name: String,
}

/// Outbox configuration for a `RiffDBDatabase`.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseOutboxSpec {
    /// Enables the `durable_local` outbox directory inside the database's data volume.
    #[serde(default)]
    pub enabled: bool,
    /// Maximum encoded outbox quota in bytes (`1 MiB..=16 GiB`).
    #[serde(default = "default_outbox_quota_bytes")]
    pub quota_encoded_bytes: u64,
}

impl Default for DatabaseOutboxSpec {
    fn default() -> Self {
        Self {
            enabled: false,
            quota_encoded_bytes: default_outbox_quota_bytes(),
        }
    }
}

const fn default_outbox_quota_bytes() -> u64 {
    268_435_456
}

/// Standalone resource-packing limits for a `RiffDBDatabase`.
#[derive(Clone, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseLimitsSpec {
    /// Idle hibernation threshold in seconds (standalone multi-database pools only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_hibernate_seconds: Option<u64>,
}

/// Continuous changelog archive specification attached to a database.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseArchiveSpec {
    /// Canonical `ArchiveNameV1` identifier.
    pub name: String,
    /// Optional retention window label (for example `"168h"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention: Option<String>,
}

/// How the database's initial operator capability is provisioned.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum DatabaseBootstrapMode {
    /// Operator executes loopback `riffdb capability bootstrap --operator` once inside the pod and writes the Secret.
    #[default]
    Managed,
    /// Operator consumes a pre-created operator credential Secret without using `pods/exec`.
    External,
}

/// Lineage-preserving automatic capability rotation policy (`rotates_capability_id`).
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialRotationSpec {
    /// Enables automatic rotation before expiry while preserving capability lineage.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Requested capability lifetime in seconds (`3600..=2592000`, max 30 days).
    #[serde(default = "default_credential_lifetime_seconds")]
    pub lifetime_seconds: u64,
    /// Lead time before expiry to issue, prove, switch, and revoke the predecessor.
    #[serde(default = "default_renew_before_seconds")]
    pub renew_before_seconds: u64,
}

impl Default for CredentialRotationSpec {
    fn default() -> Self {
        Self {
            enabled: true,
            lifetime_seconds: default_credential_lifetime_seconds(),
            renew_before_seconds: default_renew_before_seconds(),
        }
    }
}

const fn default_true() -> bool {
    true
}
const fn default_credential_lifetime_seconds() -> u64 {
    2_592_000
}
const fn default_renew_before_seconds() -> u64 {
    604_800
}

/// Optional seed source when provisioning a brand-new database from an existing verified backup.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FromBackupSeedSpec {
    /// Name of an existing `RiffDBBackup` CR in the same namespace.
    pub backup_ref: String,
    /// Optional archive name for point-in-time recovery (`RestoreArchivedBackup`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_name: Option<String>,
    /// Optional exact application commit sequence stop boundary for archive PITR.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_at_sequence: Option<u64>,
}

/// Bootstrap and operator-credential lifecycle settings for one `RiffDBDatabase`.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseBootstrapSpec {
    /// Bootstrap mode (`managed` or `external`).
    #[serde(default)]
    pub mode: DatabaseBootstrapMode,
    /// Secret holding the database's operator bearer credential.
    pub operator_secret_name: String,
    /// Secret holding the database's least-authority readiness bearer credential.
    pub readiness_secret_name: String,
    /// Optional verified backup/archive seed for bootstrapping a new database.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_backup: Option<FromBackupSeedSpec>,
    /// Automatic lineage-preserving rotation settings.
    #[serde(default)]
    pub credential_rotation: CredentialRotationSpec,
}

/// Policy when a `RiffDBDatabase` CR is deleted.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub enum DeprovisionPolicy {
    /// Removes the alias from `riffdbd.toml` (online clean close) while retaining its durable files on PVC.
    #[default]
    Retain,
    /// Takes a final S3 backup before removing the alias from active configuration.
    ArchiveThenRetain,
}

/// Specification of a `RiffDBDatabase` custom resource (`riffdb.dev/v1alpha1`).
#[derive(CustomResource, Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[kube(
    group = "riffdb.dev",
    version = "v1alpha1",
    kind = "RiffDBDatabase",
    plural = "riffdbdatabases",
    shortname = "rdb",
    namespaced,
    status = "RiffDBDatabaseStatus",
    printcolumn = r#"{"name":"Cluster","type":"string","jsonPath":".spec.clusterRef.name"}"#,
    printcolumn = r#"{"name":"Alias","type":"string","jsonPath":".spec.alias"}"#,
    printcolumn = r#"{"name":"Primary","type":"string","jsonPath":".status.designatedPrimaryInstance"}"#,
    printcolumn = r#"{"name":"Ready","type":"boolean","jsonPath":".status.ready"}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct RiffDBDatabaseSpec {
    /// Parent `RiffDBCluster` hosting this database.
    pub cluster_ref: ClusterReference,
    /// Canonical RiffDB database alias (`[a-z][a-z0-9_-]{0,63}`).
    pub alias: String,
    /// Environment name recorded in `[databases.<alias>]` (for example `production`).
    pub environment: String,
    /// Optional local outbox configuration.
    #[serde(default)]
    pub outbox: DatabaseOutboxSpec,
    /// Optional standalone resource-packing limits.
    #[serde(default)]
    pub limits: DatabaseLimitsSpec,
    /// Optional per-database Raft replication policy override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replication: Option<ClusterReplicationPolicySpec>,
    /// Optional named continuous archives (at most 8).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub archives: Vec<DatabaseArchiveSpec>,
    /// Bootstrap and credential rotation policy.
    pub bootstrap: DatabaseBootstrapSpec,
    /// Deletion behavior.
    #[serde(default)]
    pub deprovision_policy: DeprovisionPolicy,
}

/// Observed status subresource of a `RiffDBDatabase`.
#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RiffDBDatabaseStatus {
    /// Whether authenticated health for this database alias reports `ready`.
    #[serde(default)]
    pub ready: bool,
    /// Last reconciled `metadata.generation`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    /// Authoritative `DatabaseId` (UUID string once bootstrapped).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database_id: Option<String>,
    /// Current `history_incarnation`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_incarnation: Option<u64>,
    /// Instance currently serving as designated primary for this database.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub designated_primary_instance: Option<String>,
    /// Primary Service DNS name backed by the database's `EndpointSlice`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary_service_name: Option<String>,
    /// Followers Service DNS name backed by the database's `EndpointSlice`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub followers_service_name: Option<String>,
    /// Standard Kubernetes status conditions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
}

impl RiffDBDatabaseSpec {
    /// Validates database spec fields independently of its parent cluster.
    pub fn validate(&self) -> Result<(), ValidationError> {
        let mut issues = Vec::new();
        validate_k8s_object_name("spec.clusterRef.name", &self.cluster_ref.name, &mut issues);
        validate_database_alias("spec.alias", &self.alias, &mut issues);

        if self.environment.trim().is_empty()
            || self.environment.len() > 64
            || self.environment.chars().any(char::is_whitespace)
        {
            issues.push(ValidationIssue::new(
                "spec.environment",
                "invalid_environment",
                "environment must be 1..=64 non-whitespace characters",
            ));
        }

        if self.outbox.enabled
            && !(1_048_576..=17_179_869_184).contains(&self.outbox.quota_encoded_bytes)
        {
            issues.push(ValidationIssue::new(
                "spec.outbox.quotaEncodedBytes",
                "outbox_quota_out_of_range",
                "outbox quotaEncodedBytes must be within 1 MiB..=16 GiB",
            ));
        }

        if self.archives.len() > MAX_DATABASE_ARCHIVES {
            issues.push(ValidationIssue::new(
                "spec.archives",
                "archive_limit_exceeded",
                format!("at most {MAX_DATABASE_ARCHIVES} archives may be configured per database"),
            ));
        }
        for (index, archive) in self.archives.iter().enumerate() {
            validate_archive_name(
                &format!("spec.archives[{index}].name"),
                &archive.name,
                &mut issues,
            );
        }

        validate_k8s_object_name(
            "spec.bootstrap.operatorSecretName",
            &self.bootstrap.operator_secret_name,
            &mut issues,
        );
        validate_k8s_object_name(
            "spec.bootstrap.readinessSecretName",
            &self.bootstrap.readiness_secret_name,
            &mut issues,
        );
        if self.bootstrap.operator_secret_name == self.bootstrap.readiness_secret_name {
            issues.push(ValidationIssue::new(
                "spec.bootstrap.readinessSecretName",
                "overlapping_credential_secrets",
                "readinessSecretName must be distinct from operatorSecretName",
            ));
        }

        let rot = &self.bootstrap.credential_rotation;
        if rot.enabled {
            if !(3_600..=MAX_CREDENTIAL_LIFETIME_SECONDS).contains(&rot.lifetime_seconds) {
                issues.push(ValidationIssue::new(
                    "spec.bootstrap.credentialRotation.lifetimeSeconds",
                    "credential_lifetime_out_of_range",
                    format!(
                        "lifetimeSeconds must be within 3600..={MAX_CREDENTIAL_LIFETIME_SECONDS} (max 30 days)"
                    ),
                ));
            }
            if rot.renew_before_seconds == 0 || rot.renew_before_seconds >= rot.lifetime_seconds {
                issues.push(ValidationIssue::new(
                    "spec.bootstrap.credentialRotation.renewBeforeSeconds",
                    "invalid_renew_before",
                    "renewBeforeSeconds must be positive and strictly less than lifetimeSeconds",
                ));
            }
        }

        if let Some(seed) = &self.bootstrap.from_backup {
            validate_k8s_object_name(
                "spec.bootstrap.fromBackup.backupRef",
                &seed.backup_ref,
                &mut issues,
            );
            if let Some(archive_name) = &seed.archive_name {
                validate_archive_name(
                    "spec.bootstrap.fromBackup.archiveName",
                    archive_name,
                    &mut issues,
                );
            }
            if seed.stop_at_sequence.is_some() && seed.archive_name.is_none() {
                issues.push(ValidationIssue::new(
                    "spec.bootstrap.fromBackup.stopAtSequence",
                    "stop_sequence_requires_archive",
                    "stopAtSequence requires archiveName to be set",
                ));
            }
            if seed.stop_at_sequence == Some(0) {
                issues.push(ValidationIssue::new(
                    "spec.bootstrap.fromBackup.stopAtSequence",
                    "invalid_stop_sequence",
                    "stopAtSequence must be positive (>= 1)",
                ));
            }
        }

        ValidationError::from_issues(issues)
    }

    /// Validates compatibility between this database and its parent cluster's mode.
    pub fn validate_for_cluster_mode(&self, mode: ClusterMode) -> Result<(), ValidationError> {
        let mut issues = Vec::new();
        if mode == ClusterMode::Raft && self.limits.idle_hibernate_seconds.is_some() {
            issues.push(ValidationIssue::new(
                "spec.limits.idleHibernateSeconds",
                "hibernation_not_supported_in_raft",
                "idleHibernateSeconds is supported only on standalone pools, never on Raft clusters",
            ));
        }
        if mode == ClusterMode::Standalone && self.replication.is_some() {
            issues.push(ValidationIssue::new(
                "spec.replication",
                "replication_override_requires_raft",
                "per-database replication overrides apply only to raft clusters",
            ));
        }
        ValidationError::from_issues(issues)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_db_spec() -> RiffDBDatabaseSpec {
        RiffDBDatabaseSpec {
            cluster_ref: ClusterReference {
                name: "pool-01".to_owned(),
            },
            alias: "billing".to_owned(),
            environment: "production".to_owned(),
            outbox: DatabaseOutboxSpec {
                enabled: true,
                quota_encoded_bytes: 268_435_456,
            },
            limits: DatabaseLimitsSpec {
                idle_hibernate_seconds: Some(300),
            },
            replication: None,
            archives: Vec::new(),
            bootstrap: DatabaseBootstrapSpec {
                mode: DatabaseBootstrapMode::Managed,
                operator_secret_name: "billing-operator".to_owned(),
                readiness_secret_name: "billing-readiness".to_owned(),
                from_backup: None,
                credential_rotation: CredentialRotationSpec::default(),
            },
            deprovision_policy: DeprovisionPolicy::Retain,
        }
    }

    #[test]
    fn valid_database_spec_passes() {
        let spec = valid_db_spec();
        assert!(spec.validate().is_ok());
        assert!(
            spec.validate_for_cluster_mode(ClusterMode::Standalone)
                .is_ok()
        );
    }

    #[test]
    fn rejects_invalid_alias_and_overlapping_secrets() {
        let mut spec = valid_db_spec();
        spec.alias = "BadAlias!".to_owned();
        spec.bootstrap.readiness_secret_name = spec.bootstrap.operator_secret_name.clone();
        let err = spec
            .validate()
            .expect_err("must reject invalid alias and overlap");
        assert!(
            err.issues()
                .iter()
                .any(|i| i.code == "invalid_database_alias")
        );
        assert!(
            err.issues()
                .iter()
                .any(|i| i.code == "overlapping_credential_secrets")
        );
    }

    #[test]
    fn rejects_idle_hibernation_on_raft_cluster() {
        let spec = valid_db_spec();
        let err = spec
            .validate_for_cluster_mode(ClusterMode::Raft)
            .expect_err("must reject hibernation on raft");
        assert!(
            err.issues()
                .iter()
                .any(|i| i.code == "hibernation_not_supported_in_raft")
        );
    }
}
