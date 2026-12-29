//! `RiffDBRestore` reconciler (`ADR-0050`, `ADR-0387`, `ADR-0443` Decision 2 & 4, `WP-1047`).
//!
//! Enforces:
//! - Live Raft clusters NEVER perform in-place destructive restore (`newCluster` mandatory).
//! - Standalone `inPlace` restore requires explicit `confirmReplaceCurrentDatabase: true`.
//! - Object-storage downloads verify every file's SHA-256 and optional pinned
//!   `expectedManifestSha256` before atomic placement into `backup_root`.
//! - Caller-stable UUIDv7 `status.operation_id` is persisted BEFORE invoking
//!   `RestoreOfflineBackup` or `RestoreArchivedBackup` (PITR with `stopAtSequence`).

use std::fmt;
use std::path::Path;

use crate::backup_sync::load_s3_credentials_from_secret;
use crate::crd::{
    ClusterMode, ObjectStoreSpec, RestorePhase, RestoreTargetMode, RiffDBBackup, RiffDBRestore,
    RiffDBRestoreStatus,
};
use crate::ports::{
    Clock, KubeStore, MaintenanceOpOutcome, ObjectStoragePort, PortError, RiffDbAdminPort,
    RiffDbDialTarget,
};
use crate::reconcile::backup::{generate_operation_id, parse_operation_id_bytes};
use crate::reconcile::make_condition;

/// Action returned by `reconcile_restore`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RestoreReconcileAction {
    /// Restore reached terminal `Succeeded` or `FailedClosed`.
    Done,
    /// Restore is still executing or waiting on `MaintenanceBusy`; requeue after N seconds.
    RequeueAfterSeconds(u64),
}

/// Errors emitted while reconciling one `RiffDBRestore`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RestoreReconcileError {
    /// Spec failed validation or violated Raft in-place restore prohibition.
    Validation(String),
    /// Referenced source `RiffDBBackup` CR is missing or not ready.
    MissingSourceBackup(String),
    /// Underlying Kubernetes, RiffDB admin, or object-storage port error.
    Port(PortError),
}

impl fmt::Display for RestoreReconcileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation(msg) => write!(formatter, "restore validation failed: {msg}"),
            Self::MissingSourceBackup(msg) => write!(formatter, "restore source missing: {msg}"),
            Self::Port(err) => err.fmt(formatter),
        }
    }
}

impl std::error::Error for RestoreReconcileError {}

impl From<PortError> for RestoreReconcileError {
    fn from(err: PortError) -> Self {
        Self::Port(err)
    }
}

/// Reconciles one immutable `RiffDBRestore` CR for either `newCluster` DR/PITR
/// or confirmed standalone `inPlace` restore.
#[allow(clippy::too_many_arguments)]
pub async fn reconcile_restore(
    store: &dyn KubeStore,
    admin: &dyn RiffDbAdminPort,
    object_store: &dyn ObjectStoragePort,
    clock: &dyn Clock,
    restore: &RiffDBRestore,
    target_cluster_mode: ClusterMode,
    referenced_backup: Option<&RiffDBBackup>,
    dial_target: &RiffDbDialTarget,
    destination_backup_dir: &Path,
) -> Result<(RiffDBRestoreStatus, RestoreReconcileAction), RestoreReconcileError> {
    let namespace = restore.metadata.namespace.as_deref().unwrap_or("default");
    let restore_cr_name = restore.metadata.name.as_deref().ok_or_else(|| {
        RestoreReconcileError::Validation("RiffDBRestore missing metadata.name".to_owned())
    })?;
    let observed_gen = restore.metadata.generation;

    restore
        .spec
        .validate()
        .map_err(|err| RestoreReconcileError::Validation(err.to_string()))?;
    restore
        .spec
        .validate_for_target_cluster_mode(target_cluster_mode)
        .map_err(|err| RestoreReconcileError::Validation(err.to_string()))?;

    let mut status = restore.status.clone().unwrap_or_default();
    if matches!(
        status.phase,
        RestorePhase::Succeeded | RestorePhase::FailedClosed
    ) {
        return Ok((status, RestoreReconcileAction::Done));
    }

    // Resolve backup_name, object_store spec, and expected manifest SHA-256.
    let (backup_name, effective_object_store, expected_sha) =
        resolve_restore_source(restore, referenced_backup)?;

    // Phase 1: Pending -> Downloading (if object storage enabled) or directly to Restoring.
    if status.phase == RestorePhase::Pending {
        if effective_object_store.as_ref().is_some_and(|os| os.enabled) {
            status.phase = RestorePhase::Downloading;
            status.conditions = vec![make_condition(
                clock,
                "Ready",
                false,
                "DownloadingBackup",
                format!("downloading and verifying backup '{backup_name}' from object storage"),
                observed_gen,
            )];
            store
                .patch_restore_status(namespace, restore_cr_name, status.clone())
                .await?;
        } else {
            let (_, op_str) = match &status.operation_id {
                Some(existing) => (parse_operation_id_bytes(existing)?, existing.clone()),
                None => generate_operation_id(clock)?,
            };
            status.operation_id = Some(op_str);
            status.phase = RestorePhase::Restoring;
            status.conditions = vec![make_condition(
                clock,
                "Ready",
                false,
                "RestoreStarting",
                format!("persisted operationId before restoring backup '{backup_name}'"),
                observed_gen,
            )];
            store
                .patch_restore_status(namespace, restore_cr_name, status.clone())
                .await?;
        }
    }

    // Phase 2: Downloading -> verified S3 download with strict manifest SHA-256 verification.
    if status.phase == RestorePhase::Downloading {
        let os_spec = effective_object_store.as_ref().ok_or_else(|| {
            RestoreReconcileError::MissingSourceBackup(
                "Downloading phase requires objectStore configuration".to_owned(),
            )
        })?;
        let secret = store
            .get_secret(namespace, &os_spec.credentials_secret_ref)
            .await?
            .ok_or_else(|| {
                PortError::Permanent(format!(
                    "S3 credentials Secret '{}' not found",
                    os_spec.credentials_secret_ref
                ))
            })?;
        let creds = load_s3_credentials_from_secret(&secret)?;

        match object_store
            .download_backup(
                os_spec,
                &creds,
                &backup_name,
                expected_sha.as_deref(),
                destination_backup_dir,
            )
            .await
        {
            Ok(_verified_manifest_sha) => {
                let (_, op_str) = match &status.operation_id {
                    Some(existing) => (parse_operation_id_bytes(existing)?, existing.clone()),
                    None => generate_operation_id(clock)?,
                };
                status.operation_id = Some(op_str);
                status.phase = RestorePhase::Restoring;
                status.conditions = vec![make_condition(
                    clock,
                    "Ready",
                    false,
                    "RestoreStarting",
                    "verified backup downloaded; submitting restore operation",
                    observed_gen,
                )];
                store
                    .patch_restore_status(namespace, restore_cr_name, status.clone())
                    .await?;
            }
            Err(PortError::Permanent(msg)) => {
                status.phase = RestorePhase::FailedClosed;
                status.failure_class = Some("BackupVerificationFailed".to_owned());
                status.conditions = vec![make_condition(
                    clock,
                    "Ready",
                    false,
                    "BackupVerificationFailed",
                    msg,
                    observed_gen,
                )];
                store
                    .patch_restore_status(namespace, restore_cr_name, status.clone())
                    .await?;
                return Ok((status, RestoreReconcileAction::Done));
            }
            Err(transient) => return Err(RestoreReconcileError::Port(transient)),
        }
    }

    // Phase 3: Restoring -> submit or poll RestoreOfflineBackup / RestoreArchivedBackup.
    if status.phase == RestorePhase::Restoring {
        let op_str = status.operation_id.clone().ok_or_else(|| {
            RestoreReconcileError::Port(PortError::Permanent(
                "Restoring phase missing persisted operation_id".to_owned(),
            ))
        })?;
        let op_bytes = parse_operation_id_bytes(&op_str)?;

        let confirm_replace = restore.spec.target.mode == RestoreTargetMode::InPlace
            && restore.spec.target.confirm_replace_current_database;

        let polled = admin
            .get_offline_maintenance_operation(dial_target, &op_bytes)
            .await?;
        let outcome = match polled {
            MaintenanceOpOutcome::NotFound => match &restore.spec.source.archive_name {
                Some(archive_name) => {
                    admin
                        .restore_archived_backup(
                            dial_target,
                            &op_bytes,
                            &backup_name,
                            archive_name,
                            restore.spec.source.stop_at_sequence,
                            confirm_replace,
                        )
                        .await?
                }
                None => {
                    admin
                        .restore_offline_backup(
                            dial_target,
                            &op_bytes,
                            &backup_name,
                            confirm_replace,
                        )
                        .await?
                }
            },
            other => other,
        };

        match outcome {
            MaintenanceOpOutcome::InProgress { phase } => {
                status.conditions = vec![make_condition(
                    clock,
                    "Ready",
                    false,
                    "RestoreInProgress",
                    format!("restore running in phase {phase}"),
                    observed_gen,
                )];
                store
                    .patch_restore_status(namespace, restore_cr_name, status.clone())
                    .await?;
                return Ok((status, RestoreReconcileAction::RequeueAfterSeconds(5)));
            }
            MaintenanceOpOutcome::Busy { holder, .. } => {
                status.conditions = vec![make_condition(
                    clock,
                    "Ready",
                    false,
                    "MaintenanceBusy",
                    format!("restore waiting on custody holder {holder}"),
                    observed_gen,
                )];
                store
                    .patch_restore_status(namespace, restore_cr_name, status.clone())
                    .await?;
                return Ok((status, RestoreReconcileAction::RequeueAfterSeconds(15)));
            }
            MaintenanceOpOutcome::FailedClosed { failure_class } => {
                status.phase = RestorePhase::FailedClosed;
                status.failure_class = Some(failure_class.clone());
                status.conditions = vec![make_condition(
                    clock,
                    "Ready",
                    false,
                    "RestoreFailedClosed",
                    format!("restore failed closed: {failure_class}"),
                    observed_gen,
                )];
                store
                    .patch_restore_status(namespace, restore_cr_name, status.clone())
                    .await?;
                return Ok((status, RestoreReconcileAction::Done));
            }
            MaintenanceOpOutcome::Succeeded {
                restored_history_incarnation,
                restored_application_sequence,
            } => {
                // Verify target database readiness via authenticated health and record incarnation.
                let health = admin.authenticated_health(dial_target).await?;
                status.restored_history_incarnation =
                    restored_history_incarnation.or(health.history_incarnation);
                status.restored_application_sequence = restored_application_sequence;
                status.phase = RestorePhase::Succeeded;
                status.conditions = vec![make_condition(
                    clock,
                    "Ready",
                    health.ready,
                    "RestoreSucceeded",
                    format!("backup '{backup_name}' restored successfully"),
                    observed_gen,
                )];
                store
                    .patch_restore_status(namespace, restore_cr_name, status.clone())
                    .await?;
                return Ok((status, RestoreReconcileAction::Done));
            }
            MaintenanceOpOutcome::NotFound => {
                return Ok((status, RestoreReconcileAction::RequeueAfterSeconds(5)));
            }
        }
    }

    Ok((status, RestoreReconcileAction::Done))
}

fn resolve_restore_source(
    restore: &RiffDBRestore,
    referenced_backup: Option<&RiffDBBackup>,
) -> Result<(String, Option<ObjectStoreSpec>, Option<String>), RestoreReconcileError> {
    if let Some(backup_ref) = &restore.spec.source.backup_ref {
        let backup = referenced_backup.ok_or_else(|| {
            RestoreReconcileError::MissingSourceBackup(format!(
                "referenced RiffDBBackup '{backup_ref}' not found"
            ))
        })?;
        let backup_name = restore
            .spec
            .source
            .backup_name
            .clone()
            .unwrap_or_else(|| backup.spec.backup_name.clone());
        let os_spec = restore.spec.source.object_store.clone().or_else(|| {
            backup
                .spec
                .object_store
                .enabled
                .then(|| backup.spec.object_store.clone())
        });
        let expected_sha = restore
            .spec
            .source
            .expected_manifest_sha256
            .clone()
            .or_else(|| {
                backup
                    .status
                    .as_ref()
                    .and_then(|st| st.manifest_sha256.clone())
            });
        Ok((backup_name, os_spec, expected_sha))
    } else {
        let backup_name = restore.spec.source.backup_name.clone().ok_or_else(|| {
            RestoreReconcileError::Validation("missing source.backupName".to_owned())
        })?;
        Ok((
            backup_name,
            restore.spec.source.object_store.clone(),
            restore.spec.source.expected_manifest_sha256.clone(),
        ))
    }
}
