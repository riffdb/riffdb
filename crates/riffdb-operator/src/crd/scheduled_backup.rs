//! `RiffDBScheduledBackup` custom resource (`riffdb.dev/v1alpha1`).

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::crd::backup::{DatabaseReference, LocalBackupRetentionSpec, ObjectStoreSpec};
use crate::validation::{ValidationError, ValidationIssue, validate_k8s_object_name};

/// Retention window for scheduled backups (local retirement uses `RetireOfflineBackup`).
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackupRetentionPolicySpec {
    /// Minimum number of newest verified backups to retain (`1..=365`).
    #[serde(default = "default_retain_count")]
    pub retain_count: u16,
    /// Optional retention age in whole hours (`1..=87600`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retain_hours: Option<u32>,
}

impl Default for BackupRetentionPolicySpec {
    fn default() -> Self {
        Self {
            retain_count: default_retain_count(),
            retain_hours: None,
        }
    }
}

const fn default_retain_count() -> u16 {
    7
}

/// Specification of a `RiffDBScheduledBackup` custom resource (`riffdb.dev/v1alpha1`).
#[derive(CustomResource, Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[kube(
    group = "riffdb.dev",
    version = "v1alpha1",
    kind = "RiffDBScheduledBackup",
    plural = "riffdbscheduledbackups",
    shortname = "rdbschedbackup",
    namespaced,
    status = "RiffDBScheduledBackupStatus",
    printcolumn = r#"{"name":"Database","type":"string","jsonPath":".spec.databaseRef.name"}"#,
    printcolumn = r#"{"name":"Schedule","type":"string","jsonPath":".spec.schedule"}"#,
    printcolumn = r#"{"name":"Suspended","type":"boolean","jsonPath":".spec.suspend"}"#,
    printcolumn = r#"{"name":"LastBackup","type":"string","jsonPath":".status.lastBackupName"}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct RiffDBScheduledBackupSpec {
    /// Target `RiffDBDatabase`.
    pub database_ref: DatabaseReference,
    /// Standard 5-field UTC cron expression (for example `"0 2 * * *"`).
    pub schedule: String,
    /// Pauses new scheduled backups without deleting existing backups.
    #[serde(default)]
    pub suspend: bool,
    /// Optional off-cluster S3-compatible destination.
    #[serde(default)]
    pub object_store: ObjectStoreSpec,
    /// Local PVC retirement policy per generated backup.
    #[serde(default)]
    pub local_retention: LocalBackupRetentionSpec,
    /// Retention policy for pruning older verified backups.
    #[serde(default)]
    pub retention: BackupRetentionPolicySpec,
}

/// Observed status subresource of a `RiffDBScheduledBackup`.
#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RiffDBScheduledBackupStatus {
    /// Most recent `RiffDBBackup` name created by this schedule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_backup_name: Option<String>,
    /// RFC-3339 UTC timestamp of the last scheduled trigger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_schedule_time: Option<String>,
    /// RFC-3339 UTC timestamp of the next computed trigger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_schedule_time: Option<String>,
    /// Standard Kubernetes status conditions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
}

impl RiffDBScheduledBackupSpec {
    /// Validates cron shape, retention bounds, and object-store settings.
    pub fn validate(&self) -> Result<(), ValidationError> {
        let mut issues = Vec::new();
        validate_k8s_object_name(
            "spec.databaseRef.name",
            &self.database_ref.name,
            &mut issues,
        );

        let fields: Vec<&str> = self.schedule.split_whitespace().collect();
        if fields.len() != 5 || self.schedule.len() > 128 {
            issues.push(ValidationIssue::new(
                "spec.schedule",
                "invalid_cron_expression",
                "schedule must be a standard 5-field UTC cron expression (min hour dom mon dow)",
            ));
        }
        if !(1..=365).contains(&self.retention.retain_count) {
            issues.push(ValidationIssue::new(
                "spec.retention.retainCount",
                "retain_count_out_of_range",
                "retainCount must be within 1..=365",
            ));
        }
        if let Some(hours) = self.retention.retain_hours
            && !(1..=87_600).contains(&hours)
        {
            issues.push(ValidationIssue::new(
                "spec.retention.retainHours",
                "retain_hours_out_of_range",
                "retainHours must be within 1..=87600",
            ));
        }
        self.object_store.validate("spec.objectStore", &mut issues);
        if self.local_retention.retire_after_upload && !self.object_store.enabled {
            issues.push(ValidationIssue::new(
                "spec.localRetention.retireAfterUpload",
                "retire_requires_object_store",
                "retireAfterUpload requires objectStore.enabled=true",
            ));
        }
        ValidationError::from_issues(issues)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_five_field_cron_and_retention() {
        let mut spec = RiffDBScheduledBackupSpec {
            database_ref: DatabaseReference {
                name: "billing".to_owned(),
            },
            schedule: "0 2 * * *".to_owned(),
            suspend: false,
            object_store: ObjectStoreSpec::default(),
            local_retention: LocalBackupRetentionSpec::default(),
            retention: BackupRetentionPolicySpec::default(),
        };
        assert!(spec.validate().is_ok());

        spec.schedule = "* * *".to_owned();
        assert!(spec.validate().is_err());
    }
}
