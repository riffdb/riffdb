//! `RiffDBRestore` custom resource (`riffdb.dev/v1alpha1`).

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::crd::backup::{DatabaseReference, ObjectStoreSpec};
use crate::crd::cluster::ClusterMode;
use crate::crd::database::ClusterReference;
use crate::validation::{
    ValidationError, ValidationIssue, validate_archive_name, validate_backup_name,
    validate_k8s_object_name,
};

/// Where a `RiffDBRestore` restores data.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum RestoreTargetMode {
    /// Restores into a fresh cluster or database seed (mandatory for Raft clusters).
    #[default]
    NewCluster,
    /// Destructively replaces an existing standalone database (requires `confirmReplaceCurrentDatabase: true`).
    InPlace,
}

/// Observed phase of one immutable `RiffDBRestore`.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub enum RestorePhase {
    /// Restore has not yet begun.
    #[default]
    Pending,
    /// Downloading and verifying backup/archive artifacts from object storage.
    Downloading,
    /// `RestoreOfflineBackup` or `RestoreArchivedBackup` is executing on the target server.
    Restoring,
    /// Restore succeeded and target database verified readiness.
    Succeeded,
    /// Restore failed closed.
    FailedClosed,
}

/// Source backup (and optional PITR archive) for a `RiffDBRestore`.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RestoreSourceSpec {
    /// Optional reference to a `RiffDBBackup` CR in the same namespace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backup_ref: Option<String>,
    /// Explicit backup name (`BackupNameV1`) when restoring directly from object storage or local PVC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backup_name: Option<String>,
    /// Optional explicit S3-compatible object storage source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_store: Option<ObjectStoreSpec>,
    /// Optional expected `manifest.riffdb` SHA-256 hex digest pinned for tamper detection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_manifest_sha256: Option<String>,
    /// Optional configured archive name to execute `RestoreArchivedBackup` (PITR).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_name: Option<String>,
    /// Optional exact positive commit sequence stop point for archive PITR.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_at_sequence: Option<u64>,
}

/// Target destination for a `RiffDBRestore`.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RestoreTargetSpec {
    /// Target mode (`newCluster` or `inPlace`).
    #[serde(default)]
    pub mode: RestoreTargetMode,
    /// Target `RiffDBDatabase` (required for `inPlace`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database_ref: Option<DatabaseReference>,
    /// Target `RiffDBCluster` being seeded (required for `newCluster`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_ref: Option<ClusterReference>,
    /// Explicit destructive confirmation required for `inPlace` restores (`ADR-0050`).
    #[serde(default)]
    pub confirm_replace_current_database: bool,
}

/// Specification of one immutable `RiffDBRestore` custom resource (`riffdb.dev/v1alpha1`).
#[derive(CustomResource, Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[kube(
    group = "riffdb.dev",
    version = "v1alpha1",
    kind = "RiffDBRestore",
    plural = "riffdbrestores",
    shortname = "rdbrestore",
    namespaced,
    status = "RiffDBRestoreStatus",
    printcolumn = r#"{"name":"Mode","type":"string","jsonPath":".spec.target.mode"}"#,
    printcolumn = r#"{"name":"Phase","type":"string","jsonPath":".status.phase"}"#,
    printcolumn = r#"{"name":"Incarnation","type":"integer","jsonPath":".status.restoredHistoryIncarnation"}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct RiffDBRestoreSpec {
    /// Backup and optional PITR archive source.
    pub source: RestoreSourceSpec,
    /// Restore target and explicit destructive confirmation.
    pub target: RestoreTargetSpec,
}

/// Observed status subresource of a `RiffDBRestore`.
#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RiffDBRestoreStatus {
    /// Current restore phase.
    #[serde(default)]
    pub phase: RestorePhase,
    /// Caller-stable UUIDv7 `OfflineMaintenanceOperationId` persisted before submitting restore RPC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
    /// Restored `history_incarnation` after terminal success.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restored_history_incarnation: Option<u64>,
    /// Restored application commit sequence (for archive PITR restores).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restored_application_sequence: Option<u64>,
    /// Failure class if `phase == FailedClosed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_class: Option<String>,
    /// Standard Kubernetes status conditions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
}

impl RiffDBRestoreSpec {
    /// Validates restore source, confirmation, and PITR constraints.
    pub fn validate(&self) -> Result<(), ValidationError> {
        let mut issues = Vec::new();

        if self.source.backup_ref.is_none() && self.source.backup_name.is_none() {
            issues.push(ValidationIssue::new(
                "spec.source",
                "missing_backup_source",
                "either source.backupRef or source.backupName must be specified",
            ));
        }
        if let Some(backup_ref) = &self.source.backup_ref {
            validate_k8s_object_name("spec.source.backupRef", backup_ref, &mut issues);
        }
        if let Some(backup_name) = &self.source.backup_name {
            validate_backup_name("spec.source.backupName", backup_name, &mut issues);
        }
        if let Some(object_store) = &self.source.object_store {
            object_store.validate("spec.source.objectStore", &mut issues);
        }
        if let Some(sha) = &self.source.expected_manifest_sha256
            && !(sha.len() == 64 && sha.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            issues.push(ValidationIssue::new(
                "spec.source.expectedManifestSha256",
                "invalid_manifest_sha256",
                "expectedManifestSha256 must be a 64-hex-character SHA-256 digest",
            ));
        }
        if let Some(archive) = &self.source.archive_name {
            validate_archive_name("spec.source.archiveName", archive, &mut issues);
        }
        if let Some(stop) = self.source.stop_at_sequence {
            if self.source.archive_name.is_none() {
                issues.push(ValidationIssue::new(
                    "spec.source.stopAtSequence",
                    "stop_sequence_requires_archive",
                    "stopAtSequence requires source.archiveName",
                ));
            }
            if stop == 0 {
                issues.push(ValidationIssue::new(
                    "spec.source.stopAtSequence",
                    "invalid_stop_sequence",
                    "stopAtSequence must be positive (>= 1)",
                ));
            }
        }

        match self.target.mode {
            RestoreTargetMode::InPlace => {
                if !self.target.confirm_replace_current_database {
                    issues.push(ValidationIssue::new(
                        "spec.target.confirmReplaceCurrentDatabase",
                        "missing_destructive_confirmation",
                        "inPlace restore requires confirmReplaceCurrentDatabase=true (ADR-0050)",
                    ));
                }
                match &self.target.database_ref {
                    Some(db) => {
                        validate_k8s_object_name(
                            "spec.target.databaseRef.name",
                            &db.name,
                            &mut issues,
                        );
                    }
                    None => issues.push(ValidationIssue::new(
                        "spec.target.databaseRef",
                        "missing_target_database",
                        "inPlace restore requires target.databaseRef",
                    )),
                }
            }
            RestoreTargetMode::NewCluster => match &self.target.cluster_ref {
                Some(cluster) => {
                    validate_k8s_object_name(
                        "spec.target.clusterRef.name",
                        &cluster.name,
                        &mut issues,
                    );
                }
                None => issues.push(ValidationIssue::new(
                    "spec.target.clusterRef",
                    "missing_target_cluster",
                    "newCluster restore requires target.clusterRef",
                )),
            },
        }

        ValidationError::from_issues(issues)
    }

    /// Enforces `ADR-0443` Decision 4: live Raft clusters never perform in-place destructive restores.
    pub fn validate_for_target_cluster_mode(
        &self,
        mode: ClusterMode,
    ) -> Result<(), ValidationError> {
        let mut issues = Vec::new();
        if mode == ClusterMode::Raft && self.target.mode == RestoreTargetMode::InPlace {
            issues.push(ValidationIssue::new(
                "spec.target.mode",
                "in_place_restore_forbidden_on_raft",
                "in-place destructive restore is forbidden on a live Raft cluster; restore into a new cluster/database instead (ADR-0387, ADR-0443)",
            ));
        }
        ValidationError::from_issues(issues)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn in_place_restore(confirmed: bool) -> RiffDBRestoreSpec {
        RiffDBRestoreSpec {
            source: RestoreSourceSpec {
                backup_ref: Some("billing-20261228-01".to_owned()),
                backup_name: None,
                object_store: None,
                expected_manifest_sha256: None,
                archive_name: None,
                stop_at_sequence: None,
            },
            target: RestoreTargetSpec {
                mode: RestoreTargetMode::InPlace,
                database_ref: Some(DatabaseReference {
                    name: "billing".to_owned(),
                }),
                cluster_ref: None,
                confirm_replace_current_database: confirmed,
            },
        }
    }

    #[test]
    fn refuses_unconfirmed_in_place_restore() {
        let err = in_place_restore(false)
            .validate()
            .expect_err("must refuse unconfirmed inPlace restore");
        assert!(
            err.issues()
                .iter()
                .any(|i| i.code == "missing_destructive_confirmation")
        );
    }

    #[test]
    fn refuses_in_place_restore_on_raft_cluster() {
        let spec = in_place_restore(true);
        assert!(spec.validate().is_ok());
        let err = spec
            .validate_for_target_cluster_mode(ClusterMode::Raft)
            .expect_err("must forbid inPlace restore on Raft");
        assert!(
            err.issues()
                .iter()
                .any(|i| i.code == "in_place_restore_forbidden_on_raft")
        );
    }
}
