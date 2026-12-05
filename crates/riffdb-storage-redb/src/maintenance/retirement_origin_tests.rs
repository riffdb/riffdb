//! Startup fails closed on a retirement whose receipts were altered to bind
//! no origin, or two (ADR-0050 pre-migration backup retirement amendment,
//! decision 3). Admission never writes either state, so these tests forge the
//! receipts with the unchecked writers; the public-boundary tests prove the
//! admission refusals.
// req: REC-001
use super::*;
use crate::test_path::ScopedDirectory;
use riffdb_storage_api::{
    AuditPrincipalV1, BackupBuildMetadataV1, ContractMigrationAdmissionV1,
    ContractMigrationArtifactFileV1, ContractMigrationArtifactsV1,
    ContractMigrationOperationArtifactsV1, ContractMigrationReceiptPhaseV1,
    ContractMigrationReceiptTransitionV1, OfflineBackupRetirementEvidenceV2,
    OfflineMaintenanceAdmissionV1, OfflineMaintenanceReceiptFailureV1,
    OfflineMaintenanceReceiptTransitionV1,
};
use riffdb_types::{
    ActorId, ActorKind, CapabilityId, ContractBundleHash, ContractMigrationInputHash, DatabaseId,
    MigrationBundleHash, OfflineMaintenanceReplacementConfirmation, RequestId,
    ServiceIngressKindV1, Timestamp, offline_maintenance_input_hash,
};
use sha2::Sha256;

fn database_id() -> DatabaseId {
    DatabaseId::from_unix_milliseconds_and_random(2, [0x22; 10]).unwrap()
}

fn admission() -> OfflineMaintenanceAdmissionV1 {
    OfflineMaintenanceAdmissionV1::new(
        ActorId::new("operator-1").unwrap(),
        ActorKind::Human,
        CapabilityId::from_unix_milliseconds_and_random(3, [0x33; 10]).unwrap(),
        None,
    )
}

fn build_metadata() -> BackupBuildMetadataV1 {
    BackupBuildMetadataV1::new("0.1.0", "0123456789abcdef", "rustc", 1, vec![]).unwrap()
}

/// A fresh initialized store and its maintenance storage.
fn store(scope: &ScopedDirectory) -> (PathBuf, PathBuf, RedbMaintenanceStorage) {
    let database = scope.join("database.redb");
    let backup_root = scope.join("backups");
    let mut redb = crate::RedbStore::open(&database).unwrap();
    redb.initialize_database(database_id()).unwrap();
    drop(redb);
    let (storage, _) = RedbMaintenanceStorage::open(&database, &backup_root).unwrap();
    (database, backup_root, storage)
}

/// Runs a staged contract migration to `Succeeded` and returns it.
fn succeeded_migration(storage: &RedbMaintenanceStorage) -> ContractMigrationReceiptV1 {
    let file = |bytes: &[u8]| {
        ContractMigrationArtifactFileV1::new(
            u64::try_from(bytes.len()).unwrap(),
            Sha256::digest(bytes).into(),
        )
        .unwrap()
    };
    let accepted = ContractMigrationReceiptV1::from_canonical_parts(
        database_id(),
        ContractMigrationOperationId::from_unix_milliseconds_and_random(4, [0x47; 10]).unwrap(),
        ContractMigrationInputHash::from_bytes([1; 32]),
        ContractMigrationArtifactsV1::new(
            ContractBundleHash::from_bytes([2; 32]),
            ContractBundleHash::from_bytes([3; 32]),
            MigrationBundleHash::from_bytes([4; 32]),
        ),
        ContractMigrationOperationArtifactsV1::new(file(b"candidate"), file(b"migration")),
        ContractMigrationAdmissionV1::new(
            AuditPrincipalV1::new(
                ActorId::new("migration-operator").unwrap(),
                ActorKind::Human,
                CapabilityId::from_unix_milliseconds_and_random(5, [0x55; 10]).unwrap(),
                std::num::NonZeroU64::new(1).unwrap(),
            ),
            None,
            RequestId::from_unix_milliseconds_and_random(6, [0x66; 10]).unwrap(),
            Timestamp::new(1_700_000_000, 0).unwrap(),
            ServiceIngressKindV1::Grpc,
        ),
        None,
        None,
        None,
        vec![ContractMigrationReceiptTransitionV1::phase(
            ContractMigrationReceiptPhaseV1::Accepted,
        )],
    )
    .unwrap();
    storage
        .accept_contract_migration(&accepted, b"candidate", b"migration")
        .unwrap();
    let persist = |current: &ContractMigrationReceiptV1, next: ContractMigrationReceiptV1| {
        storage
            .replace_contract_migration_receipt(current, &next)
            .unwrap();
        next
    };
    let mut current = accepted;
    for phase in [
        ContractMigrationReceiptPhaseV1::Draining,
        ContractMigrationReceiptPhaseV1::Preflight,
    ] {
        current = persist(&current, current.advance(phase).unwrap());
    }
    let (name, _, identity) = storage
        .create_contract_migration_backup(current.operation_id(), &build_metadata())
        .unwrap();
    current = persist(&current, current.publish_backup(name, identity).unwrap());
    current = persist(
        &current,
        current
            .advance(ContractMigrationReceiptPhaseV1::Staging)
            .unwrap(),
    );
    let (_, stage) = storage
        .materialize_contract_migration_stage(current.operation_id())
        .unwrap();
    current = persist(&current, current.begin_transforming(stage).unwrap());
    for phase in [
        ContractMigrationReceiptPhaseV1::RebuildingProjections,
        ContractMigrationReceiptPhaseV1::ValidatingStage,
        ContractMigrationReceiptPhaseV1::Publishing,
    ] {
        current = persist(&current, current.advance(phase).unwrap());
    }
    storage
        .publish_contract_migration_stage(current.operation_id())
        .unwrap();
    for phase in [
        ContractMigrationReceiptPhaseV1::ValidatingPublished,
        ContractMigrationReceiptPhaseV1::Succeeded,
    ] {
        current = persist(&current, current.advance(phase).unwrap());
    }
    current
}

/// A retirement of `name` bound to `origin` that failed closed while
/// draining, before any move.
fn failed_unmoved_retirement(
    seed: u8,
    name: &BackupNameV1,
    origin: OfflineMaintenanceOperationId,
    manifest: OfflineBackupManifestIdentityV1,
) -> OfflineMaintenanceReceiptV2 {
    let mut retirement = OfflineMaintenanceReceiptV2::accepted_retirement(
        OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1, [seed; 10]).unwrap(),
        name.clone(),
        offline_maintenance_input_hash(
            OfflineMaintenanceOperationKind::RetireBackup,
            name,
            OfflineMaintenanceReplacementConfirmation::NotProvided,
        ),
        admission(),
        OfflineBackupRetirementEvidenceV2::new(origin, manifest),
    )
    .unwrap();
    retirement
        .advance(OfflineMaintenanceReceiptTransitionV1::phase(
            OfflineMaintenanceReceiptPhaseV1::Draining,
        ))
        .unwrap();
    retirement
        .advance(OfflineMaintenanceReceiptTransitionV1::failed(
            OfflineMaintenanceReceiptFailureV1::QuiescenceFailed,
        ))
        .unwrap();
    retirement
}

fn open_error(database: &Path, backup_root: &Path) -> StorageErrorKind {
    RedbMaintenanceStorage::open(database, backup_root)
        .map(drop)
        .expect_err("startup must fail closed")
        .kind()
}

#[test]
fn startup_fails_closed_on_a_retirement_that_binds_no_origin() {
    let scope = ScopedDirectory::new("retirement-no-origin");
    let (database, backup_root, storage) = store(&scope);
    let migration = succeeded_migration(&storage);
    let name = migration.backup_name().unwrap().clone();
    let manifest = migration.backup_manifest().unwrap().clone();
    // An origin identity no create receipt and no migration carries.
    let nobody =
        OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1, [0x99; 10]).unwrap();
    storage
        .write_retire_receipt(&failed_unmoved_retirement(0x91, &name, nobody, manifest))
        .unwrap();
    drop(storage);
    assert_eq!(
        open_error(&database, &backup_root),
        StorageErrorKind::CorruptData
    );
}

#[test]
fn startup_fails_closed_on_a_retirement_that_binds_two_origins() {
    let scope = ScopedDirectory::new("retirement-two-origins");
    let (database, backup_root, storage) = store(&scope);
    let migration = succeeded_migration(&storage);
    let name = migration.backup_name().unwrap().clone();
    let manifest = migration.backup_manifest().unwrap().clone();
    let origin =
        OfflineMaintenanceOperationId::from_bytes(migration.operation_id().into_bytes()).unwrap();

    // A succeeded create receipt under the migration's identity binding the
    // same name and manifest: the backup now has two origins.
    let mut create = OfflineMaintenanceReceiptV1::accepted(
        origin,
        OfflineMaintenanceOperationKind::CreateBackup,
        name.clone(),
        offline_maintenance_input_hash(
            OfflineMaintenanceOperationKind::CreateBackup,
            &name,
            OfflineMaintenanceReplacementConfirmation::NotProvided,
        ),
        OfflineMaintenanceReplacementConfirmation::NotProvided,
        admission(),
    )
    .unwrap();
    create.record_source_database_id(database_id()).unwrap();
    for phase in [
        OfflineMaintenanceReceiptPhaseV1::Draining,
        OfflineMaintenanceReceiptPhaseV1::Offline,
    ] {
        create
            .advance(OfflineMaintenanceReceiptTransitionV1::phase(phase))
            .unwrap();
    }
    create.record_manifest_identity(manifest.clone()).unwrap();
    for phase in [
        OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
        OfflineMaintenanceReceiptPhaseV1::Validating,
        OfflineMaintenanceReceiptPhaseV1::Succeeded,
    ] {
        create
            .advance(OfflineMaintenanceReceiptTransitionV1::phase(phase))
            .unwrap();
    }
    storage.write_receipt(&create).unwrap();
    drop(storage);
    let (mut storage, _) = RedbMaintenanceStorage::open(&database, &backup_root)
        .expect("with no retirement, the two origins are never resolved");
    assert_eq!(
        storage
            .prepare_backup_retirement(&name)
            .expect_err("retire admission resolves two origins")
            .kind(),
        StorageErrorKind::CorruptData
    );

    storage
        .write_retire_receipt(&failed_unmoved_retirement(0x92, &name, origin, manifest))
        .unwrap();
    drop(storage);
    assert_eq!(
        open_error(&database, &backup_root),
        StorageErrorKind::CorruptData
    );
}
