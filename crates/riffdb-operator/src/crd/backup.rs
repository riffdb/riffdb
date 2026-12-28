//! `RiffDBBackup` custom resource (`riffdb.dev/v1alpha1`).

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::validation::{
    ValidationError, ValidationIssue, validate_backup_name, validate_k8s_object_name,
    validate_s3_endpoint,
};

/// Reference to a target `RiffDBDatabase` in the same namespace.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseReference {
    /// Metadata name of the `RiffDBDatabase` CR.
    pub name: String,
}

/// S3-compatible object storage destination (AWS S3, Cloudflare R2, RustFS, MinIO).
#[derive(Clone, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ObjectStoreSpec {
    /// Enables verified off-cluster upload after local backup publication succeeds.
    #[serde(default)]
    pub enabled: bool,
    /// Target bucket name.
    #[serde(default)]
    pub bucket: String,
    /// Optional key prefix inside the bucket (no `..` segments).
    #[serde(default)]
    pub prefix: String,
    /// S3-compatible endpoint URL (must be `https://` unless `allowInsecureHttp` is true).
    #[serde(default)]
    pub endpoint: String,
    /// Region identifier (for example `us-east-1`).
    #[serde(default = "default_region")]
    pub region: String,
    /// Use path-style addressing (`<endpoint>/<bucket>/<key>`, needed for RustFS/MinIO).
    #[serde(default)]
    pub force_path_style: bool,
    /// Permits `http://` endpoints strictly for in-cluster testing (for example ephemeral RustFS).
    #[serde(default)]
    pub allow_insecure_http: bool,
    /// Secret holding `access_key_id` and `secret_access_key` (and optional `ca.pem`).
    #[serde(default)]
    pub credentials_secret_ref: String,
}

fn default_region() -> String {
    "us-east-1".to_owned()
}

/// Local PVC retention behavior after a verified off-cluster upload.
#[derive(Clone, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalBackupRetentionSpec {
    /// If true, invokes `RetireOfflineBackup` via gRPC after verified S3 upload to reclaim local PVC space.
    #[serde(default)]
    pub retire_after_upload: bool,
}

/// Observed phase of one immutable `RiffDBBackup`.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub enum BackupPhase {
    /// Operation has not been started yet.
    #[default]
    Pending,
    /// `CreateOfflineBackup` is running on the designated primary.
    Creating,
    /// Read-only `backup-sync-agent` is verifying `manifest.riffdb` and uploading to S3.
    Uploading,
    /// `RetireOfflineBackup` is reclaiming the local PVC copy after verified upload.
    RetiringLocal,
    /// Backup reached terminal success.
    Succeeded,
    /// Backup failed closed; inspect `failureClass` / `formatRefusal` and create a new backup.
    FailedClosed,
}

/// Specification of one immutable `RiffDBBackup` custom resource (`riffdb.dev/v1alpha1`).
#[derive(CustomResource, Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[kube(
    group = "riffdb.dev",
    version = "v1alpha1",
    kind = "RiffDBBackup",
    plural = "riffdbbackups",
    shortname = "rdbbackup",
    namespaced,
    status = "RiffDBBackupStatus",
    printcolumn = r#"{"name":"Database","type":"string","jsonPath":".spec.databaseRef.name"}"#,
    printcolumn = r#"{"name":"BackupName","type":"string","jsonPath":".spec.backupName"}"#,
    printcolumn = r#"{"name":"Phase","type":"string","jsonPath":".status.phase"}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct RiffDBBackupSpec {
    /// Target `RiffDBDatabase` to back up.
    pub database_ref: DatabaseReference,
    /// Checked `BackupNameV1` (`1..=64` ASCII `[a-z0-9][a-z0-9_-]*`).
    pub backup_name: String,
    /// Optional off-cluster S3-compatible upload settings.
    #[serde(default)]
    pub object_store: ObjectStoreSpec,
    /// Local PVC retirement settings.
    #[serde(default)]
    pub local_retention: LocalBackupRetentionSpec,
}

/// Observed status subresource of a `RiffDBBackup`.
#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RiffDBBackupStatus {
    /// Current backup phase.
    #[serde(default)]
    pub phase: BackupPhase,
    /// Caller-stable UUIDv7 `OfflineMaintenanceOperationId` persisted before submitting `CreateOfflineBackup`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
    /// Caller-stable UUIDv7 `OfflineMaintenanceOperationId` persisted before submitting `RetireOfflineBackup`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retire_operation_id: Option<String>,
    /// Instance name of the primary pod that created the local backup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_instance: Option<String>,
    /// SHA-256 hex digest of `manifest.riffdb` verified before upload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_sha256: Option<String>,
    /// Verified remote object-store URI (`s3://<bucket>/<prefix>/<backup_name>`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_store_uri: Option<String>,
    /// Terminal failure class if `phase == FailedClosed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_class: Option<String>,
    /// Standard Kubernetes status conditions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
}

impl ObjectStoreSpec {
    /// Validates S3 object-store fields when `enabled == true`.
    pub fn validate(&self, path_prefix: &str, issues: &mut Vec<ValidationIssue>) {
        if !self.enabled {
            return;
        }
        if self.bucket.trim().is_empty()
            || self.bucket.len() > 63
            || !self
                .bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'.'))
        {
            issues.push(ValidationIssue::new(
                format!("{path_prefix}.bucket"),
                "invalid_s3_bucket",
                "bucket must be a valid 1..=63 lowercase S3 bucket name",
            ));
        }
        if self.prefix.contains("..")
            || self.prefix.starts_with('/')
            || self.prefix.chars().any(char::is_control)
        {
            issues.push(ValidationIssue::new(
                format!("{path_prefix}.prefix"),
                "invalid_s3_prefix",
                "prefix must not start with '/', contain '..', or contain control characters",
            ));
        }
        validate_s3_endpoint(
            &format!("{path_prefix}.endpoint"),
            &self.endpoint,
            self.allow_insecure_http,
            issues,
        );
        if self.region.trim().is_empty() || self.region.len() > 64 {
            issues.push(ValidationIssue::new(
                format!("{path_prefix}.region"),
                "invalid_s3_region",
                "region must be 1..=64 characters",
            ));
        }
        validate_k8s_object_name(
            &format!("{path_prefix}.credentialsSecretRef"),
            &self.credentials_secret_ref,
            issues,
        );
    }
}

impl RiffDBBackupSpec {
    /// Validates backup name, object-store settings, and retention invariants.
    pub fn validate(&self) -> Result<(), ValidationError> {
        let mut issues = Vec::new();
        validate_k8s_object_name(
            "spec.databaseRef.name",
            &self.database_ref.name,
            &mut issues,
        );
        validate_backup_name("spec.backupName", &self.backup_name, &mut issues);
        self.object_store.validate("spec.objectStore", &mut issues);
        if self.local_retention.retire_after_upload && !self.object_store.enabled {
            issues.push(ValidationIssue::new(
                "spec.localRetention.retireAfterUpload",
                "retire_requires_object_store",
                "retireAfterUpload requires objectStore.enabled=true so local backups are never discarded without an off-cluster copy",
            ));
        }
        ValidationError::from_issues(issues)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_retire_after_upload_without_object_store() {
        let spec = RiffDBBackupSpec {
            database_ref: DatabaseReference {
                name: "billing".to_owned(),
            },
            backup_name: "billing-20261228-01".to_owned(),
            object_store: ObjectStoreSpec::default(),
            local_retention: LocalBackupRetentionSpec {
                retire_after_upload: true,
            },
        };
        let err = spec
            .validate()
            .expect_err("must reject unsafe local retire");
        assert!(
            err.issues()
                .iter()
                .any(|i| i.code == "retire_requires_object_store")
        );
    }

    #[test]
    fn accepts_rustfs_http_endpoint_only_when_explicitly_allowed() {
        let mut spec = RiffDBBackupSpec {
            database_ref: DatabaseReference {
                name: "billing".to_owned(),
            },
            backup_name: "billing-20261228-01".to_owned(),
            object_store: ObjectStoreSpec {
                enabled: true,
                bucket: "riffdb-test-backups".to_owned(),
                prefix: "tenant-a/billing".to_owned(),
                endpoint: "http://rustfs.default.svc:9000".to_owned(),
                region: "us-east-1".to_owned(),
                force_path_style: true,
                allow_insecure_http: false,
                credentials_secret_ref: "rustfs-creds".to_owned(),
            },
            local_retention: LocalBackupRetentionSpec {
                retire_after_upload: true,
            },
        };
        assert!(spec.validate().is_err());
        spec.object_store.allow_insecure_http = true;
        assert!(spec.validate().is_ok());
    }
}
