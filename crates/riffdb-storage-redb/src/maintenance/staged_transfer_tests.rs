//! Real native ordinary publication through the receipt-owning storage boundary.
// req: REC-001, REC-004, REC-005, REC-006, REC-008, END-001
use super::*;
use riffdb_storage_api::*;
use riffdb_types::{
    ActorId, ActorKind, CapabilityId, DigestKeyId, OfflineMaintenanceOperationKind,
    OfflineMaintenanceReplacementConfirmation, Timestamp, offline_maintenance_input_hash,
};
use std::os::unix::fs::MetadataExt;

pub(in crate::maintenance) struct NativeTransferFixture {
    pub(in crate::maintenance) storage: crate::RedbMaintenanceStorage,
    pub(in crate::maintenance) sealed: RedbSealedStagedRestore,
    pub(in crate::maintenance) immutable:
        (OfflineBackupManifestV1, OfflineBackupManifestIdentityV1),
    pub(in crate::maintenance) configured: PathBuf,
    pub(in crate::maintenance) named: PathBuf,
    pub(in crate::maintenance) operation: OfflineMaintenanceOperationId,
}

pub(in crate::maintenance) fn native_transfer_fixture(scope: &Path) -> NativeTransferFixture {
    native_transfer_fixture_with_history(scope, false)
}

pub(in crate::maintenance) fn native_transfer_fixture_with_history(
    scope: &Path,
    sealed_history: bool,
) -> NativeTransferFixture {
    native_transfer_fixture_inner(scope, sealed_history, false, drop, None)
}

pub(in crate::maintenance) fn native_transfer_fixture_with_prepared_source(
    scope: &Path,
    sealed_history: bool,
    prepare: fn(crate::RedbStore),
    observe_materialization: Option<fn(usize)>,
) -> NativeTransferFixture {
    native_transfer_fixture_inner(
        scope,
        sealed_history,
        true,
        prepare,
        observe_materialization,
    )
}

fn native_transfer_fixture_inner(
    scope: &Path,
    sealed_history: bool,
    prepared_source: bool,
    prepare: fn(crate::RedbStore),
    observe_materialization: Option<fn(usize)>,
) -> NativeTransferFixture {
    let source = scope.join("source.redb");
    let mut store = crate::RedbStore::open(&source).unwrap();
    store
        .initialize_database(
            DatabaseId::from_unix_milliseconds_and_random(1234, [0x78; 10]).unwrap(),
        )
        .unwrap();
    prepare(store);
    if prepared_source {
        let database = redb::Database::open(&source).unwrap();
        assert!(
            crate::startup::private_restore_image_supports_bounded_readiness(&database).unwrap(),
            "retained-owner fixture must complete the actual ordinary source startup"
        );
        drop(database);
        let journal = crate::journal::journal_path(&source);
        if !journal.exists() {
            // Immediate-only sources have no active journal. Use the genuine
            // public backup's bound empty extent, as the readiness fixtures do.
            let initial = scope.join("prepared-source-backup");
            crate::RedbOfflineBackup::bind(&source, &initial)
                .create_offline_backup(
                    &BackupBuildMetadataV1::new("0.1.0", "abc", "rustc", 1, vec![]).unwrap(),
                )
                .unwrap();
            fs::copy(
                initial.join(crate::backup::JOURNAL_ARTIFACT_FILE_NAME),
                &journal,
            )
            .unwrap();
            fs::remove_dir_all(initial).unwrap();
        }
        assert!(
            crate::journal::extent_uses_configured_capacity_with_media(
                &crate::media::RealJournalMedia,
                &crate::journal::journal_path(&source),
            )
            .unwrap()
        );
    }
    if sealed_history {
        let id = DatabaseId::from_unix_milliseconds_and_random(1234, [0x78; 10]).unwrap();
        let journal = crate::journal::journal_path(&source);
        if !prepared_source {
            crate::journal::reset_journal(
                &journal,
                &crate::journal::JournalFileHeader::new(id, None, [0; 32]),
            )
            .unwrap();
        }
        fs::rename(&journal, crate::journal::sealing_journal_path(&source)).unwrap();
        crate::journal::seal_extent_with_media(&crate::media::RealJournalMedia, &source, id)
            .unwrap()
            .unwrap();
        crate::journal::recreate_missing_active_with_media(
            &crate::media::RealJournalMedia,
            &source,
        )
        .unwrap();
    }
    let backup = scope.join("backup");
    crate::RedbOfflineBackup::bind(&source, &backup)
        .create_offline_backup(
            &BackupBuildMetadataV1::new("0.1.0", "abc", "rustc", 1, vec![]).unwrap(),
        )
        .unwrap();
    let backups = scope.join("backups");
    fs::create_dir(&backups).unwrap();
    let backup_name = BackupNameV1::new("ordinary-transfer").unwrap();
    let named = backups.join(backup_name.as_str());
    fs::rename(&backup, &named).unwrap();
    let immutable = validate_immutable_backup(&named).unwrap();
    let configured = scope.join("configured.redb");
    let (mut storage, _) = crate::RedbMaintenanceStorage::open(&configured, &backups).unwrap();
    let operation =
        OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1234, [0x69; 10]).unwrap();
    let key = ReadableDigestKey::v1(DigestKeyId::new(1).unwrap());
    let inputs = StartupValidationInputs::new(
        Timestamp::new(1, 0).unwrap(),
        ReadableCapabilityDigestInventory::new(vec![key]).unwrap(),
        ReadableIdempotencyDigestInventory::new(vec![key]).unwrap(),
    );
    let before_materialization = crate::backup::BACKUP_CONTENT_PASSES.with(std::cell::Cell::get);
    let mut stage = storage
        .stage_owned_recovery_restore_candidate(operation, &backup_name, inputs)
        .unwrap();
    if let Some(observe) = observe_materialization {
        observe(
            crate::backup::BACKUP_CONTENT_PASSES.with(std::cell::Cell::get)
                - before_materialization,
        );
    }
    drop(stage.take_owned_authorization_evidence().unwrap());
    let database = stage.manifest_identity().database_id();
    let manifest = stage.manifest_identity().clone();
    let mut sealed = stage.prepare_receipt_authorized_stamp(database).unwrap();
    let confirmation = OfflineMaintenanceReplacementConfirmation::NotProvided;
    let kind = OfflineMaintenanceOperationKind::RestoreBackup;
    let mut receipt = OfflineMaintenanceReceiptV1::accepted(
        operation,
        kind,
        backup_name.clone(),
        offline_maintenance_input_hash(kind, &backup_name, confirmation),
        confirmation,
        OfflineMaintenanceAdmissionV1::new(
            ActorId::new("operator").unwrap(),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(1234, [0x6a; 10]).unwrap(),
            None,
        ),
    )
    .unwrap();
    storage.create_or_read_receipt(&receipt).unwrap();
    for phase in [
        OfflineMaintenanceReceiptPhaseV1::Draining,
        OfflineMaintenanceReceiptPhaseV1::Offline,
    ] {
        receipt
            .advance(OfflineMaintenanceReceiptTransitionV1::phase(phase))
            .unwrap();
        storage.replace_receipt(&receipt).unwrap();
    }
    receipt.record_staged_database_id(database).unwrap();
    receipt.record_manifest_identity(manifest).unwrap();
    receipt.record_published_incarnation(2).unwrap();
    storage.replace_receipt(&receipt).unwrap();
    sealed
        .apply_published_history_incarnation(
            2,
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )
        .unwrap();
    NativeTransferFixture {
        storage,
        sealed,
        immutable,
        configured,
        named,
        operation,
    }
}

#[test]
fn native_empty_restore_publication_transfers_original_sealed_artifacts() {
    let scope = crate::test_path::ScopedDirectory::new("native-publication-transfer");
    let root = scope.join("fixture");
    fs::create_dir(&root).unwrap();
    let NativeTransferFixture {
        mut storage,
        sealed,
        immutable,
        configured,
        named,
        operation,
    } = native_transfer_fixture(&root);
    let backups = root.join("backups");
    let originals = [
        sealed.staged_database_file.clone(),
        sealed.staged_journal_file.clone(),
        sealed.staged_format_marker_file.clone(),
    ];
    let target_paths = [
        configured.clone(),
        crate::journal::journal_path(&configured),
        crate::durable_format_marker_path(&configured),
    ];
    let expected: Vec<_> = originals
        .iter()
        .map(|path| {
            let metadata = fs::metadata(path).unwrap();
            (
                (metadata.dev(), metadata.ino(), metadata.len()),
                sha256_file(path).unwrap(),
            )
        })
        .collect();
    assert!(matches!(
        storage
            .publish_sealed_restore(sealed, OfflineRestoreOverwritePolicyV1::RefuseNonEmpty)
            .unwrap(),
        OfflineRestoreResultV1::Restored { .. }
    ));
    assert_eq!(validate_immutable_backup(&named).unwrap(), immutable);
    let intent_path = backups
        .join(".maintenance/receipts")
        .join(format!("{operation}.publication-intent-v1"));
    let intent =
        crate::maintenance::PublicationIntent::decode(&fs::read(&intent_path).unwrap()).unwrap();
    assert_eq!(
        intent.phase,
        crate::maintenance::codec::publication_intent::PublicationPhase::Published
    );
    assert_eq!(intent.operation_id, operation);
    assert_eq!(intent.manifest, immutable.1);
    assert_eq!(intent.incarnation, 2);
    assert_eq!(intent.history.lineage().history_incarnation(), 2);
    let inventory = storage.validate_receipt_inventory().unwrap();
    assert_eq!(
        inventory.receipts()[0].current_phase(),
        OfflineMaintenanceReceiptPhaseV1::Offline,
        "Published intent never advances the ordinary receipt or grants readiness"
    );
    for (((original, target), (identity, seal)), durable_seal) in originals
        .iter()
        .zip(&target_paths)
        .zip(expected)
        .zip(&intent.artifacts)
    {
        let metadata = fs::metadata(target).unwrap();
        assert_eq!(
            (metadata.dev(), metadata.ino(), metadata.len()),
            identity,
            "native publication must transfer the original sealed artifact without copying"
        );
        assert_eq!(sha256_file(target).unwrap(), seal);
        assert_eq!(durable_seal.checksum, seal);
        assert_eq!(durable_seal.length, metadata.len());
        assert!(
            !original.exists(),
            "each transferred artifact has one owned location"
        );
        assert_eq!(
            metadata.nlink(),
            1,
            "transfer cannot leave a writable hard-link alias"
        );
    }
    assert!(
        backups
            .join(".maintenance/receipts")
            .join(format!("{operation}.publication-intent-v1"))
            .is_file()
    );
}

#[test]
fn native_transfer_reconciliation_resumes_owned_partial_transfer_without_copy_proof() {
    let scope = crate::test_path::ScopedDirectory::new("native-transfer-reconciliation");
    let root = scope.join("fixture");
    fs::create_dir(&root).unwrap();
    let NativeTransferFixture {
        mut storage,
        mut sealed,
        configured,
        operation,
        ..
    } = native_transfer_fixture(&root);
    let original = sealed.staged_database_file.clone();
    sealed.test_controller = Some(RedbMaintenanceTestController::return_at(
        RedbMaintenanceFailpoint::BeforeTargetPublication,
    ));
    assert_eq!(
        storage
            .publish_native_transfer_for_qualification(sealed)
            .unwrap_err()
            .kind(),
        StorageErrorKind::CommitStatusUnknown
    );
    // This is the exact allowed position after the first durable transfer move.
    let temporary = configured.parent().unwrap().join(target_temporary_name(
        configured.file_name().unwrap(),
        operation,
    ));
    fs::rename(&original, &temporary).unwrap();
    let bytes = sha256_file(&temporary).unwrap();
    let before = fs::metadata(&temporary).unwrap();
    let result = storage.reconcile().unwrap();
    assert!(!temporary.exists());
    assert_eq!(sha256_file(&configured).unwrap(), bytes);
    let after = fs::metadata(&configured).unwrap();
    assert_eq!((before.dev(), before.ino()), (after.dev(), after.ino()));
    let evidence = result
        .operations()
        .iter()
        .find(|r| r.operation_id() == operation)
        .unwrap();
    assert!(evidence.native_publication_target_owned());
    assert!(
        !evidence.configured_target_matches(),
        "native ownership cannot certify copied-stage validation or readiness"
    );
}

/// CVT-013: a foreign fence beside the configured target refuses the native
/// transfer as an unsupported format before its Prepared intent exists, so
/// nothing is left uncertain and recovery has nothing to finish. `ADR-0404`
/// Amendment 1 decision 3: the target's fence is not the backup's identity,
/// so the refusal carries no format identities and the restore keeps its
/// existing class, `artifact_invalid`.
// req: CVT-013, AFC-016
#[test]
fn native_transfer_refuses_a_foreign_target_fence_before_its_prepared_intent() {
    let scope = crate::test_path::ScopedDirectory::new("native-transfer-foreign-fence");
    let root = scope.join("fixture");
    fs::create_dir(&root).unwrap();
    let NativeTransferFixture {
        mut storage,
        sealed,
        configured,
        operation,
        ..
    } = native_transfer_fixture(&root);
    let fence = crate::format_preflight::durable_format_fence_marker_path(&configured);
    let current = current_durable_format_fence_marker();
    let foreign = encode_durable_format_marker_v1(DurableFormatMarkerV1::new(
        DurableFormatIdentity::new(
            current.identity().epoch(),
            DurableFormatWriter::new(current.identity().writer().get() + 1),
        ),
        current.registry_digest(),
        current.compatibility_fixture_digest(),
    ));
    fs::write(&fence, foreign).unwrap();
    assert!(sealed.permits_native_transfer().unwrap());
    let error = storage
        .publish_sealed_restore(sealed, OfflineRestoreOverwritePolicyV1::RefuseNonEmpty)
        .unwrap_err();
    assert_eq!(error.kind(), StorageErrorKind::IncompatibleFormat);
    assert!(
        error.format_refusal().is_none(),
        "a target fence names no identity: {error:?}"
    );
    let intent = root
        .join("backups/.maintenance/receipts")
        .join(format!("{operation}.publication-intent-v1"));
    assert!(!intent.exists(), "no Prepared intent precedes the refusal");
    for path in [
        configured.clone(),
        crate::journal::journal_path(&configured),
        crate::durable_format_marker_path(&configured),
    ] {
        assert!(!path.exists(), "nothing is published: {}", path.display());
    }
    assert_eq!(fs::read(&fence).unwrap(), foreign, "the fence is unchanged");
    // Nothing is uncertain, so every later recovery succeeds.
    storage.reconcile().unwrap();
    storage.reconcile().unwrap();
}

pub(in crate::maintenance) fn prepared_transfer_fixture(
    root: &Path,
) -> (
    crate::RedbMaintenanceStorage,
    PathBuf,
    PathBuf,
    OfflineMaintenanceOperationId,
) {
    let NativeTransferFixture {
        storage,
        mut sealed,
        configured,
        named,
        operation,
        ..
    } = native_transfer_fixture(root);
    sealed.test_controller = Some(RedbMaintenanceTestController::return_at(
        RedbMaintenanceFailpoint::BeforeTargetPublication,
    ));
    assert_eq!(
        storage
            .publish_native_transfer_for_qualification(sealed)
            .unwrap_err()
            .kind(),
        StorageErrorKind::CommitStatusUnknown
    );
    (storage, configured, named, operation)
}

pub(in crate::maintenance) fn arm_native_transfer_fixture(
    fixture: &mut NativeTransferFixture,
    controller: RedbMaintenanceTestController,
) {
    fixture.sealed.test_controller = Some(controller);
}

#[test]
fn retirement_deletes_sealed_journal_extent_artifacts_and_recovers_partial_stage() {
    for (ordinal, failpoint) in [
        RedbMaintenanceFailpoint::AfterRetirementDatabaseDelete,
        RedbMaintenanceFailpoint::AfterRetirementFormatDelete,
        RedbMaintenanceFailpoint::AfterRetirementJournalDelete,
        RedbMaintenanceFailpoint::AfterRetirementManifestDelete,
        RedbMaintenanceFailpoint::AfterRetirementStageDelete,
        RedbMaintenanceFailpoint::AfterRetirementDeleteParentSync,
    ]
    .into_iter()
    .enumerate()
    {
        let scope = crate::test_path::ScopedDirectory::new(&format!("retire-sealed-{ordinal}"));
        let source = scope.join("database.redb");
        let backups = scope.join("backups");
        let id = DatabaseId::from_unix_milliseconds_and_random(1234, [0x78; 10]).unwrap();
        let mut store = crate::RedbStore::open(&source).unwrap();
        store.initialize_database(id).unwrap();
        drop(store);

        let journal = crate::journal::journal_path(&source);
        crate::journal::reset_journal(
            &journal,
            &crate::journal::JournalFileHeader::new(id, None, [0; 32]),
        )
        .unwrap();
        fs::rename(&journal, crate::journal::sealing_journal_path(&source)).unwrap();
        crate::journal::seal_extent_with_media(&crate::media::RealJournalMedia, &source, id)
            .unwrap()
            .unwrap();
        crate::journal::recreate_missing_active_with_media(
            &crate::media::RealJournalMedia,
            &source,
        )
        .unwrap();

        let controller = RedbMaintenanceTestController::return_at(failpoint);
        let (mut storage, _) =
            crate::RedbMaintenanceStorage::open_with_test_controller(&source, &backups, controller)
                .unwrap();
        let backup_name = BackupNameV1::new("with-sealed-extents").unwrap();
        let create_id =
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1234, [0x81; 10])
                .unwrap();
        let confirmation = OfflineMaintenanceReplacementConfirmation::NotProvided;
        let admission = OfflineMaintenanceAdmissionV1::new(
            ActorId::new("operator").unwrap(),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(1234, [0x82; 10]).unwrap(),
            None,
        );
        let mut create = OfflineMaintenanceReceiptV1::accepted(
            create_id,
            OfflineMaintenanceOperationKind::CreateBackup,
            backup_name.clone(),
            offline_maintenance_input_hash(
                OfflineMaintenanceOperationKind::CreateBackup,
                &backup_name,
                confirmation,
            ),
            confirmation,
            admission.clone(),
        )
        .unwrap();
        create.record_source_database_id(id).unwrap();
        for phase in [
            OfflineMaintenanceReceiptPhaseV1::Draining,
            OfflineMaintenanceReceiptPhaseV1::Offline,
        ] {
            create
                .advance(OfflineMaintenanceReceiptTransitionV1::phase(phase))
                .unwrap();
        }
        storage.create_or_read_receipt(&create).unwrap();
        let build = BackupBuildMetadataV1::new("0.1.0", "abc", "rustc", 1, vec![]).unwrap();
        let (_, identity) = storage
            .create_named_backup(create_id, &backup_name, &build)
            .unwrap();
        assert_eq!(
            crate::backup::sealed_artifact_names(&backups.join(backup_name.as_str()))
                .unwrap()
                .len(),
            1
        );
        create.record_manifest_identity(identity.clone()).unwrap();
        for phase in [
            OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
            OfflineMaintenanceReceiptPhaseV1::Validating,
            OfflineMaintenanceReceiptPhaseV1::Succeeded,
        ] {
            create
                .advance(OfflineMaintenanceReceiptTransitionV1::phase(phase))
                .unwrap();
        }
        storage.replace_receipt(&create).unwrap();

        let (originating_create, prepared_identity) =
            storage.prepare_backup_retirement(&backup_name).unwrap();
        assert_eq!(originating_create, create_id);
        assert_eq!(prepared_identity, identity);
        let retire_id =
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1234, [0x83; 10])
                .unwrap();
        let mut retirement = OfflineMaintenanceReceiptV2::accepted_retirement(
            retire_id,
            backup_name.clone(),
            offline_maintenance_input_hash(
                OfflineMaintenanceOperationKind::RetireBackup,
                &backup_name,
                confirmation,
            ),
            admission,
            OfflineBackupRetirementEvidenceV2::new(originating_create, identity),
        )
        .unwrap();
        storage.create_or_read_retire_receipt(&retirement).unwrap();
        for phase in [
            OfflineMaintenanceReceiptPhaseV1::Draining,
            OfflineMaintenanceReceiptPhaseV1::Offline,
        ] {
            retirement
                .advance(OfflineMaintenanceReceiptTransitionV1::phase(phase))
                .unwrap();
        }
        storage.replace_retire_receipt(&retirement).unwrap();
        storage.publish_backup_retirement(retire_id).unwrap();
        for phase in [
            OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
            OfflineMaintenanceReceiptPhaseV1::Validating,
        ] {
            retirement
                .advance(OfflineMaintenanceReceiptTransitionV1::phase(phase))
                .unwrap();
        }
        storage.replace_retire_receipt(&retirement).unwrap();

        assert!(
            storage
                .delete_published_backup_retirement(retire_id)
                .is_err(),
            "armed deletion boundary at {failpoint:?} must return uncertainty"
        );
        storage.reconcile().unwrap_or_else(|error| {
            panic!(
                "partial deletion with sealed extents at {failpoint:?} must reconcile: {error:?}"
            )
        });
        storage
            .delete_published_backup_retirement(retire_id)
            .unwrap();
        retirement
            .advance(OfflineMaintenanceReceiptTransitionV1::phase(
                OfflineMaintenanceReceiptPhaseV1::Succeeded,
            ))
            .unwrap();
        storage.replace_retire_receipt(&retirement).unwrap();
        storage.reconcile().unwrap();
        assert!(!backups.join(backup_name.as_str()).exists());
        assert!(
            !backups
                .join(".maintenance/retired")
                .join(retire_id.to_string())
                .exists()
        );
    }
}

// req: MIG-021
#[test]
fn online_migration_snapshot_and_stage_materialization_avoids_redundant_content_passes() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("database.redb");
    let backups = temp.path().join("backups");
    let db_id = DatabaseId::from_unix_milliseconds_and_random(1234, [0x91; 10]).unwrap();
    {
        let mut store = crate::RedbStore::open(&database).unwrap();
        store.initialize_database(db_id).unwrap();
    }
    let store = crate::RedbStore::open(&database).unwrap();
    let key = ReadableDigestKey::v1(DigestKeyId::new(1).unwrap());
    let inputs = StartupValidationInputs::new(
        Timestamp::new(1, 0).unwrap(),
        ReadableCapabilityDigestInventory::new(vec![key]).unwrap(),
        ReadableIdempotencyDigestInventory::new(vec![key]).unwrap(),
    );
    let mut session = store.begin_structural_evidence(inputs).unwrap();
    let open_session_id = session.open_session_id();
    let limit = EvidencePageLimit::new(64).unwrap();
    let mut cursor = StructuralEvidenceCursor::start(db_id, open_session_id);
    let structural_end = loop {
        match session.read_structural_evidence(cursor, limit).unwrap() {
            StructuralEvidencePage::Page { next, .. } => cursor = next,
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let mut historical_cursor = HistoricalEvidenceCursor::start(db_id, open_session_id);
    let historical_end = loop {
        match session
            .read_historical_evidence(historical_cursor, limit)
            .unwrap()
        {
            HistoricalEvidencePage::Page { next, .. } => historical_cursor = next,
            HistoricalEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_, _, _, dormant) = session
        .finish(structural_end, historical_end)
        .unwrap()
        .into_parts();
    let ports = dormant.into_operational_after_catalog_validation().unwrap();
    let shared = ports.shared_ports();
    let (storage, _) = crate::RedbMaintenanceStorage::open(&database, &backups).unwrap();

    let op_id = riffdb_types::ContractMigrationOperationId::from_unix_milliseconds_and_random(
        1234, [0x92; 10],
    )
    .unwrap();
    let candidate = b"candidate-bundle-bytes";
    let migration = b"migration-bundle-bytes";
    let op_artifacts =
        crate::RedbMaintenanceStorage::contract_migration_operation_artifacts(candidate, migration)
            .unwrap();
    let receipt = OnlineContractMigrationReceiptV1::accept(
        db_id,
        op_id,
        riffdb_types::ContractMigrationInputHash::from_bytes([0x11; 32]),
        ContractMigrationArtifactsV1::new(
            riffdb_types::ContractBundleHash::from_bytes([0x22; 32]),
            riffdb_types::ContractBundleHash::from_bytes([0x33; 32]),
            riffdb_types::MigrationBundleHash::from_bytes([0x44; 32]),
        ),
        op_artifacts,
        ContractMigrationAdmissionV1::new(
            AuditPrincipalV1::new(
                ActorId::new("operator").unwrap(),
                ActorKind::Human,
                CapabilityId::from_unix_milliseconds_and_random(1234, [0x94; 10]).unwrap(),
                std::num::NonZeroU64::MIN,
            ),
            None,
            riffdb_types::RequestId::from_unix_milliseconds_and_random(1234, [0x95; 10]).unwrap(),
            Timestamp::new(1, 0).unwrap(),
            riffdb_types::ServiceIngressKindV1::Grpc,
        ),
    );
    storage
        .accept_online_contract_migration(&receipt, candidate, migration)
        .unwrap();
    let build = BackupBuildMetadataV1::new("0.3.0", "abc", "rustc", 1, vec![]).unwrap();

    let before_passes = crate::backup::BACKUP_CONTENT_PASSES.with(std::cell::Cell::get);
    let (backup_name, _, identity, history) = storage
        .snapshot_online_contract_migration_backup(&shared, op_id, &build)
        .unwrap();
    let updated = receipt
        .clone()
        .with_pinned_anchor(Some(history.lineage()), Some(history.tail()))
        .and_then(|r| r.with_backup(backup_name.clone(), identity))
        .unwrap();
    storage
        .replace_online_contract_migration_receipt(&updated, &receipt)
        .unwrap();
    let (stage_path, _) = storage
        .materialize_online_contract_migration_stage_paced(
            op_id,
            crate::DEFAULT_ONLINE_STAGE_COPY_CHUNK_BYTES,
            |_, _| Ok(()),
        )
        .unwrap();
    let after_passes = crate::backup::BACKUP_CONTENT_PASSES.with(std::cell::Cell::get);
    assert_eq!(
        after_passes - before_passes,
        0,
        "fresh online migration snapshot + stage copy must not re-hash the full backup via validate_immutable_backup"
    );
    assert!(stage_path.is_file());

    // Tampering with the backup database artifact must still fail closed on stage copy.
    storage
        .discard_online_contract_migration_stage(op_id)
        .unwrap();
    let backup_db = backups
        .join(backup_name.as_str())
        .join(crate::backup::DATABASE_ARTIFACT_FILE_NAME);
    let mut bytes = fs::read(&backup_db).unwrap();
    bytes[0] ^= 0xFF;
    fs::write(&backup_db, &bytes).unwrap();
    let err = storage
        .materialize_online_contract_migration_stage_paced(
            op_id,
            crate::DEFAULT_ONLINE_STAGE_COPY_CHUNK_BYTES,
            |_, _| Ok(()),
        )
        .expect_err("tampered backup artifact must fail closed during single-pass copy");
    assert_eq!(err.kind(), StorageErrorKind::CorruptData);
    assert!(
        !stage_path.exists(),
        "corrupt stage must never be published"
    );
}
