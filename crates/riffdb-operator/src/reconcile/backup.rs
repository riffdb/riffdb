//! `RiffDBBackup` reconciler (`ADR-0050`, `ADR-0389`, `ADR-0443` Decision 2, `WP-1047`).
//!
//! Lifecycle:
//! 1. Persist a caller-stable UUIDv7 `status.operation_id` BEFORE submitting
//!    `CreateOfflineBackup` so operator restarts replay the identical ID.
//! 2. Poll `GetOfflineMaintenanceOperation`, backing off cleanly on
//!    `MaintenanceBusy` (`ADR-0389`) and failing closed on `FailedClosed`.
//! 3. When `spec.objectStore.enabled == true`, verify the closed backup
//!    inventory read-only and upload it via `ObjectStoragePort`.
//! 4. When `spec.localRetention.retireAfterUpload == true`, persist a second
//!    caller-stable UUIDv7 `status.retire_operation_id` and reclaim local PVC
//!    storage strictly via `RetireOfflineBackup` (never deleting files directly).

use std::fmt;
use std::path::Path;

use riffdb_types::OfflineMaintenanceOperationId;

use crate::backup_sync::load_s3_credentials_from_secret;
use crate::crd::{BackupPhase, RiffDBBackup, RiffDBBackupStatus};
use crate::ports::{
    Clock, KubeStore, MaintenanceOpOutcome, ObjectStoragePort, PortError, RiffDbAdminPort,
    RiffDbDialTarget,
};
use crate::reconcile::make_condition;

/// Action returned by `reconcile_backup`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BackupReconcileAction {
    /// Backup reached terminal `Succeeded` or `FailedClosed`; no further work needed.
    Done,
    /// Backup is in progress or encountered transient `MaintenanceBusy`; requeue after N seconds.
    RequeueAfterSeconds(u64),
}

/// Errors emitted while reconciling a `RiffDBBackup`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BackupReconcileError {
    /// Spec failed validation.
    Validation(String),
    /// Underlying Kubernetes, RiffDB admin, or object-storage port error.
    Port(PortError),
}

impl fmt::Display for BackupReconcileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation(msg) => write!(formatter, "backup validation failed: {msg}"),
            Self::Port(err) => err.fmt(formatter),
        }
    }
}

impl std::error::Error for BackupReconcileError {}

impl From<PortError> for BackupReconcileError {
    fn from(err: PortError) -> Self {
        Self::Port(err)
    }
}

/// Reconciles one immutable `RiffDBBackup` CR through creation, verified S3 upload,
/// and optional `RetireOfflineBackup` local reclamation.
#[allow(clippy::too_many_arguments)]
pub async fn reconcile_backup(
    store: &dyn KubeStore,
    admin: &dyn RiffDbAdminPort,
    object_store: &dyn ObjectStoragePort,
    clock: &dyn Clock,
    backup: &RiffDBBackup,
    target_instance: &str,
    dial_target: &RiffDbDialTarget,
    local_backup_dir: &Path,
) -> Result<(RiffDBBackupStatus, BackupReconcileAction), BackupReconcileError> {
    let namespace = backup.metadata.namespace.as_deref().unwrap_or("default");
    let backup_cr_name = backup.metadata.name.as_deref().ok_or_else(|| {
        BackupReconcileError::Validation("RiffDBBackup missing metadata.name".to_owned())
    })?;
    let observed_gen = backup.metadata.generation;

    backup
        .spec
        .validate()
        .map_err(|err| BackupReconcileError::Validation(err.to_string()))?;

    let mut status = backup.status.clone().unwrap_or_default();

    // Terminal states are immutable.
    if matches!(
        status.phase,
        BackupPhase::Succeeded | BackupPhase::FailedClosed
    ) {
        return Ok((status, BackupReconcileAction::Done));
    }

    // Phase 1: Pending -> persist UUIDv7 operation_id BEFORE issuing CreateOfflineBackup.
    if status.phase == BackupPhase::Pending {
        let (_, op_str) = match &status.operation_id {
            Some(existing) => (parse_operation_id_bytes(existing)?, existing.clone()),
            None => generate_operation_id(clock)?,
        };
        status.operation_id = Some(op_str);
        status.target_instance = Some(target_instance.to_owned());
        status.phase = BackupPhase::Creating;
        status.conditions = vec![make_condition(
            clock,
            "Ready",
            false,
            "BackupCreating",
            format!(
                "persisted operationId before creating backup '{}'",
                backup.spec.backup_name
            ),
            observed_gen,
        )];
        store
            .patch_backup_status(namespace, backup_cr_name, status.clone())
            .await?;
    }

    // Phase 2: Creating -> poll or submit CreateOfflineBackup with persisted operation_id.
    if status.phase == BackupPhase::Creating {
        let op_str = status.operation_id.clone().ok_or_else(|| {
            BackupReconcileError::Port(PortError::Permanent(
                "Creating phase missing persisted operation_id".to_owned(),
            ))
        })?;
        let op_bytes = parse_operation_id_bytes(&op_str)?;

        let polled = admin
            .get_offline_maintenance_operation(dial_target, &op_bytes)
            .await?;
        let outcome = match polled {
            MaintenanceOpOutcome::NotFound => {
                admin
                    .create_offline_backup(dial_target, &op_bytes, &backup.spec.backup_name)
                    .await?
            }
            other => other,
        };

        match outcome {
            MaintenanceOpOutcome::InProgress { phase } => {
                status.conditions = vec![make_condition(
                    clock,
                    "Ready",
                    false,
                    "BackupInProgress",
                    format!("CreateOfflineBackup running in phase {phase}"),
                    observed_gen,
                )];
                store
                    .patch_backup_status(namespace, backup_cr_name, status.clone())
                    .await?;
                return Ok((status, BackupReconcileAction::RequeueAfterSeconds(5)));
            }
            MaintenanceOpOutcome::Busy {
                holder,
                holder_operation_id,
            } => {
                let holder_desc = holder_operation_id
                    .map(|id| format!("{holder} ({id})"))
                    .unwrap_or(holder);
                status.conditions = vec![make_condition(
                    clock,
                    "Ready",
                    false,
                    "MaintenanceBusy",
                    format!("primary maintenance custody held by {holder_desc}; backing off"),
                    observed_gen,
                )];
                store
                    .patch_backup_status(namespace, backup_cr_name, status.clone())
                    .await?;
                return Ok((status, BackupReconcileAction::RequeueAfterSeconds(15)));
            }
            MaintenanceOpOutcome::FailedClosed { failure_class } => {
                status.phase = BackupPhase::FailedClosed;
                status.failure_class = Some(failure_class.clone());
                status.conditions = vec![make_condition(
                    clock,
                    "Ready",
                    false,
                    "BackupFailedClosed",
                    format!("CreateOfflineBackup failed closed: {failure_class}"),
                    observed_gen,
                )];
                store
                    .patch_backup_status(namespace, backup_cr_name, status.clone())
                    .await?;
                return Ok((status, BackupReconcileAction::Done));
            }
            MaintenanceOpOutcome::Succeeded { .. } => {
                if backup.spec.object_store.enabled {
                    status.phase = BackupPhase::Uploading;
                    status.conditions = vec![make_condition(
                        clock,
                        "Ready",
                        false,
                        "UploadingToObjectStore",
                        "local backup published; verifying and uploading to object storage",
                        observed_gen,
                    )];
                    store
                        .patch_backup_status(namespace, backup_cr_name, status.clone())
                        .await?;
                } else {
                    status.phase = BackupPhase::Succeeded;
                    status.conditions = vec![make_condition(
                        clock,
                        "Ready",
                        true,
                        "BackupSucceeded",
                        format!("local backup '{}' published", backup.spec.backup_name),
                        observed_gen,
                    )];
                    store
                        .patch_backup_status(namespace, backup_cr_name, status.clone())
                        .await?;
                    return Ok((status, BackupReconcileAction::Done));
                }
            }
            MaintenanceOpOutcome::NotFound => {
                return Ok((status, BackupReconcileAction::RequeueAfterSeconds(5)));
            }
        }
    }

    // Phase 3: Uploading -> read-only inventory verification + S3 upload.
    if status.phase == BackupPhase::Uploading {
        let secret = store
            .get_secret(namespace, &backup.spec.object_store.credentials_secret_ref)
            .await?
            .ok_or_else(|| {
                PortError::Permanent(format!(
                    "S3 credentials Secret '{}' not found",
                    backup.spec.object_store.credentials_secret_ref
                ))
            })?;
        let creds = load_s3_credentials_from_secret(&secret)?;

        match object_store
            .upload_backup(
                &backup.spec.object_store,
                &creds,
                &backup.spec.backup_name,
                local_backup_dir,
            )
            .await
        {
            Ok(receipt) => {
                status.manifest_sha256 = Some(receipt.manifest_sha256);
                status.object_store_uri = Some(receipt.object_store_uri);
                if backup.spec.local_retention.retire_after_upload {
                    let (_, retire_op) = match &status.retire_operation_id {
                        Some(existing) => (parse_operation_id_bytes(existing)?, existing.clone()),
                        None => generate_operation_id(clock)?,
                    };
                    status.retire_operation_id = Some(retire_op);
                    status.phase = BackupPhase::RetiringLocal;
                    status.conditions = vec![make_condition(
                        clock,
                        "Ready",
                        false,
                        "RetiringLocalBackup",
                        "verified S3 upload complete; retiring local PVC copy via RetireOfflineBackup",
                        observed_gen,
                    )];
                    store
                        .patch_backup_status(namespace, backup_cr_name, status.clone())
                        .await?;
                } else {
                    status.phase = BackupPhase::Succeeded;
                    status.conditions = vec![make_condition(
                        clock,
                        "Ready",
                        true,
                        "BackupSucceeded",
                        "backup published and verified in object storage",
                        observed_gen,
                    )];
                    store
                        .patch_backup_status(namespace, backup_cr_name, status.clone())
                        .await?;
                    return Ok((status, BackupReconcileAction::Done));
                }
            }
            Err(PortError::Permanent(msg)) => {
                status.phase = BackupPhase::FailedClosed;
                status.failure_class = Some("ObjectStoreUploadFailed".to_owned());
                status.conditions = vec![make_condition(
                    clock,
                    "Ready",
                    false,
                    "ObjectStoreUploadFailed",
                    msg,
                    observed_gen,
                )];
                store
                    .patch_backup_status(namespace, backup_cr_name, status.clone())
                    .await?;
                return Ok((status, BackupReconcileAction::Done));
            }
            Err(transient) => return Err(BackupReconcileError::Port(transient)),
        }
    }

    // Phase 4: RetiringLocal -> invoke RetireOfflineBackup via gRPC (never rm -rf).
    if status.phase == BackupPhase::RetiringLocal {
        let retire_op_str = status.retire_operation_id.clone().ok_or_else(|| {
            BackupReconcileError::Port(PortError::Permanent(
                "RetiringLocal phase missing persisted retire_operation_id".to_owned(),
            ))
        })?;
        let retire_bytes = parse_operation_id_bytes(&retire_op_str)?;

        let polled = admin
            .get_offline_maintenance_operation(dial_target, &retire_bytes)
            .await?;
        let outcome = match polled {
            MaintenanceOpOutcome::NotFound => {
                admin
                    .retire_offline_backup(dial_target, &retire_bytes, &backup.spec.backup_name)
                    .await?
            }
            other => other,
        };

        match outcome {
            MaintenanceOpOutcome::InProgress { phase } => {
                status.conditions = vec![make_condition(
                    clock,
                    "Ready",
                    false,
                    "RetiringLocalBackup",
                    format!("RetireOfflineBackup running in phase {phase}"),
                    observed_gen,
                )];
                store
                    .patch_backup_status(namespace, backup_cr_name, status.clone())
                    .await?;
                return Ok((status, BackupReconcileAction::RequeueAfterSeconds(5)));
            }
            MaintenanceOpOutcome::Busy { holder, .. } => {
                status.conditions = vec![make_condition(
                    clock,
                    "Ready",
                    false,
                    "MaintenanceBusy",
                    format!("RetireOfflineBackup waiting for custody holder {holder}"),
                    observed_gen,
                )];
                store
                    .patch_backup_status(namespace, backup_cr_name, status.clone())
                    .await?;
                return Ok((status, BackupReconcileAction::RequeueAfterSeconds(15)));
            }
            MaintenanceOpOutcome::FailedClosed { failure_class } => {
                status.phase = BackupPhase::FailedClosed;
                status.failure_class = Some(failure_class.clone());
                status.conditions = vec![make_condition(
                    clock,
                    "Ready",
                    false,
                    "RetireFailedClosed",
                    format!("RetireOfflineBackup failed closed: {failure_class}"),
                    observed_gen,
                )];
                store
                    .patch_backup_status(namespace, backup_cr_name, status.clone())
                    .await?;
                return Ok((status, BackupReconcileAction::Done));
            }
            MaintenanceOpOutcome::Succeeded { .. } => {
                status.phase = BackupPhase::Succeeded;
                status.conditions = vec![make_condition(
                    clock,
                    "Ready",
                    true,
                    "BackupSucceeded",
                    "backup uploaded to object storage and local copy retired via RetireOfflineBackup",
                    observed_gen,
                )];
                store
                    .patch_backup_status(namespace, backup_cr_name, status.clone())
                    .await?;
                return Ok((status, BackupReconcileAction::Done));
            }
            MaintenanceOpOutcome::NotFound => {
                return Ok((status, BackupReconcileAction::RequeueAfterSeconds(5)));
            }
        }
    }

    Ok((status, BackupReconcileAction::Done))
}

/// Generates a fresh RFC 9562 UUIDv7 `OfflineMaintenanceOperationId`.
pub fn generate_operation_id(clock: &dyn Clock) -> Result<([u8; 16], String), PortError> {
    use ring::rand::SecureRandom as _;
    let rng = riffdb_config::SystemRandom::new();
    let mut rand_bytes = [0u8; 10];
    rng.fill(&mut rand_bytes)
        .map_err(|_| PortError::Transient("OS entropy unavailable for operation_id".to_owned()))?;
    let unix_ms = clock.now_unix_seconds().saturating_mul(1_000).max(1);
    let op_id =
        OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(unix_ms, rand_bytes)
            .map_err(|_| PortError::Transient("failed to mint UUIDv7 operation_id".to_owned()))?;
    Ok((op_id.into_bytes(), op_id.to_string()))
}

/// Parses a hyphenated or compact 32-hex UUIDv7 string into `[u8; 16]`.
pub fn parse_operation_id_bytes(raw: &str) -> Result<[u8; 16], PortError> {
    let hex: String = raw.trim().chars().filter(|ch| *ch != '-').collect();
    if hex.len() != 32 {
        return Err(PortError::Permanent(
            "invalid operation_id UUID length".to_owned(),
        ));
    }
    let mut bytes = [0u8; 16];
    for (idx, chunk) in hex.as_bytes().chunks_exact(2).enumerate() {
        let pair = std::str::from_utf8(chunk)
            .map_err(|_| PortError::Permanent("invalid UTF-8 in operation_id".to_owned()))?;
        bytes[idx] = u8::from_str_radix(pair, 16)
            .map_err(|_| PortError::Permanent("invalid hex in operation_id".to_owned()))?;
    }
    let parsed = OfflineMaintenanceOperationId::from_bytes(bytes)
        .map_err(|_| PortError::Permanent("operation_id is not a valid UUIDv7".to_owned()))?;
    Ok(parsed.into_bytes())
}
