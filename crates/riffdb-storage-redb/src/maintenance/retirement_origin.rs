//! The origin a backup retirement binds: the succeeded create that published
//! the backup, or the succeeded contract migration that published its
//! `pre-migration-<operation-id>` backup (ADR-0050 pre-migration backup
//! retirement amendment). Receipt V2 records only the origin's operation
//! identity; durable receipts decide which origin it is.
use super::*;

/// The fixed prefix of a contract migration's retained backup name.
const PRE_MIGRATION_BACKUP_PREFIX: &str = "pre-migration-";

impl RedbMaintenanceStorage {
    /// The succeeded contract migration that published `backup_name` as its
    /// `pre-migration-<operation-id>` backup, with the manifest identity its
    /// receipt records. A staged migration counts once `Succeeded`, an online
    /// one once `Complete`; any other phase, or another name, is no origin.
    pub(super) fn succeeded_migration_origin(
        &self,
        backup_name: &BackupNameV1,
    ) -> Result<
        Option<(
            OfflineMaintenanceOperationId,
            OfflineBackupManifestIdentityV1,
        )>,
        StorageError,
    > {
        let Some(operation) = backup_name
            .as_str()
            .strip_prefix(PRE_MIGRATION_BACKUP_PREFIX)
            .and_then(parse_contract_migration_operation_id)
        else {
            return Ok(None);
        };
        let staged = self
            .read_contract_migration_receipt(operation)?
            .filter(|receipt| {
                receipt.current_phase()
                    == riffdb_storage_api::ContractMigrationReceiptPhaseV1::Succeeded
                    && receipt.backup_name() == Some(backup_name)
            })
            .map(|receipt| receipt.backup_manifest().cloned());
        let online = self
            .read_online_contract_migration_receipt(operation)?
            .filter(|receipt| {
                receipt.current_phase() == riffdb_storage_api::OnlineMigrationPhaseV1::Complete
                    && receipt.backup_name() == Some(backup_name)
            })
            .map(|receipt| receipt.backup_manifest().cloned());
        let manifest = match (staged, online) {
            (None, None) => return Ok(None),
            (Some(manifest), None) | (None, Some(manifest)) => manifest.ok_or_else(corrupt)?,
            // One operation identity is one migration.
            (Some(_), Some(_)) => return Err(corrupt()),
        };
        let origin = OfflineMaintenanceOperationId::from_bytes(operation.into_bytes())
            .map_err(|_| corrupt())?;
        Ok(Some((origin, manifest)))
    }

    /// Requires `retirement` to bind exactly one origin: a succeeded create
    /// receipt in `creates`, or a succeeded migration, with the same backup
    /// name and manifest identity. None, or both, is corrupt.
    pub(super) fn check_retirement_origin(
        &self,
        creates: &OfflineMaintenanceReceiptInventoryV1,
        retirement: &OfflineMaintenanceReceiptV2,
    ) -> Result<(), StorageError> {
        let origin = retirement.retirement().originating_create_operation_id();
        let manifest = retirement.retirement().manifest_identity();
        let create = creates
            .receipts()
            .iter()
            .find(|receipt| receipt.operation_id() == origin);
        let create_binds = create.is_some_and(|create| {
            create.operation_kind() == OfflineMaintenanceOperationKind::CreateBackup
                && create.current_phase() == OfflineMaintenanceReceiptPhaseV1::Succeeded
                && create.backup_name() == retirement.backup_name()
                && create.manifest_identity() == Some(manifest)
        });
        let migration_binds = self
            .succeeded_migration_origin(retirement.backup_name())?
            .is_some_and(|(migration, recorded)| migration == origin && &recorded == manifest);
        // A receipt under the origin's identity that does not bind it is
        // corrupt, whatever else matches.
        if (create.is_some() && !create_binds) || create_binds == migration_binds {
            return Err(corrupt());
        }
        Ok(())
    }
}
