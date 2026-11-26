//! V3 archive receipts use the real exclusive maintenance lifecycle.
// req: REP-007, AFC-007
use super::tests::fixture_admission;
use super::*;
use riffdb_storage_api::{OfflineArchiveReceiptPersistencePort, OfflineMaintenanceReceiptV3};
use riffdb_types::*;

fn archive_receipt(seed: u8, source: Option<DatabaseId>) -> OfflineMaintenanceReceiptV3 {
    let backup = BackupNameV1::new("baseline").unwrap();
    let archive = ArchiveNameV1::new("daily").unwrap();
    let stop = ArchiveRestoreStopV1::LastArchived;
    let confirmation = OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget;
    OfflineMaintenanceReceiptV3::accepted_archive_restore(
        OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1000, [seed; 10]).unwrap(),
        backup.clone(),
        archive.clone(),
        stop,
        archive_restore_input_hash(&backup, &archive, stop, confirmation),
        confirmation,
        fixture_admission(seed),
        source,
    )
    .unwrap()
}

#[test]
fn archive_driver_persists_drain_and_offline_before_replay() {
    let root = tempfile::tempdir().unwrap();
    let (mut storage, _) =
        RedbMaintenanceStorage::open(root.path().join("target.redb"), root.path().join("backups"))
            .unwrap();
    let receipt = archive_receipt(
        87,
        Some(DatabaseId::from_unix_milliseconds_and_random(1000, [88; 10]).unwrap()),
    );
    storage.create_or_read_archive_receipt(&receipt).unwrap();
    let lifecycle = MaintenanceLifecycle::ready();
    lifecycle.begin(receipt.operation_id()).unwrap();
    mark_draining(&mut storage, &lifecycle, receipt.operation_id()).unwrap();
    assert_eq!(
        storage
            .read_archive_receipt(receipt.operation_id())
            .unwrap()
            .unwrap()
            .current_phase(),
        OfflineMaintenanceReceiptPhaseV1::Draining
    );
    mark_offline(&mut storage, &lifecycle, receipt.operation_id()).unwrap();
    assert_eq!(lifecycle.stage(), MaintenanceLifecycleStage::Offline);
    assert_eq!(
        storage
            .read_archive_receipt(receipt.operation_id())
            .unwrap()
            .unwrap()
            .current_phase(),
        OfflineMaintenanceReceiptPhaseV1::Offline
    );
    assert!(!storage.configured_database_file().exists());
}

struct ArchiveFixture {
    _root: tempfile::TempDir,
    storage: RedbMaintenanceStorage,
    receipt: OfflineMaintenanceReceiptV3,
    archives: Vec<(std::path::PathBuf, crate::config::ConfiguredArchive)>,
    token: [u8; 43],
}

fn restore_fixture(
    dependencies: &MaintenanceDriverDependencies<'_>,
    approval_required: bool,
) -> ArchiveFixture {
    restore_fixture_inner(dependencies, approval_required, true)
}

fn restore_fixture_inner(
    dependencies: &MaintenanceDriverDependencies<'_>,
    approval_required: bool,
    admit: bool,
) -> ArchiveFixture {
    use riffdb_auth::{SystemEntropy, issue_capability_token};
    use riffdb_storage_api::*;
    use std::num::{NonZeroU16, NonZeroU32};
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("target.redb");
    let backups = root.path().join("backups");
    let archive = root.path().join("archive");
    let startup = open_redb_startup_with_commit_profile(
        &target,
        dependencies.startup_inputs.clone(),
        &dependencies.database_ids,
        dependencies.application_commit_profile,
    )
    .unwrap();
    let database = startup.database_id();
    drop(startup);
    std::fs::create_dir(&backups).unwrap();
    riffdb_storage_redb::RedbOfflineBackup::bind(&target, backups.join("baseline"))
        .create_offline_backup(&production_backup_build_metadata().unwrap())
        .unwrap();
    let binding =
        riffdb_storage_redb::RedbVerifiedArchiveBackup::open(&backups.join("baseline")).unwrap();
    let history = binding.history();
    let repository = binding
        .open_archive(&archive, ArchiveEncryptionPostureV1::Unencrypted)
        .unwrap();
    drop(binding);
    let startup = open_redb_startup_with_commit_profile(
        &target,
        dependencies.startup_inputs.clone(),
        &dependencies.database_ids,
        dependencies.application_commit_profile,
    )
    .unwrap();
    let (_, _, _, _, _, mut ports) = startup.into_parts();
    let issued = issue_capability_token(&SystemEntropy, &dependencies.capability_keys).unwrap();
    let token = issued.text().expose_secret().to_owned();
    let capability = CapabilityId::from_unix_milliseconds_and_random(1000, [91; 10]).unwrap();
    let intent = CapabilityBootstrapIntentV1::new(
        capability,
        CapabilityRequestedRecordV1::new(
            database,
            dependencies.environment.clone(),
            ActorId::new("restore-operator").unwrap(),
            ActorKind::Human,
            NonZeroU32::new(3600).unwrap(),
            vec![dependencies.grpc_audience.clone()],
            CapabilityGrantV1::new(
                TenantScope::Global,
                PartitionScopeV1::All,
                CapabilityPermissionsV1::new(vec![
                    CapabilityPermissionV1::unparameterized(
                        CapabilityPermissionKindV1::AdministerCapabilities,
                    )
                    .unwrap(),
                ])
                .unwrap(),
                vec![],
                NonZeroU16::new(10).unwrap(),
                if approval_required {
                    vec![CapabilityPermissionKindV1::AdministerCapabilities]
                } else {
                    vec![]
                },
            )
            .unwrap(),
        )
        .unwrap(),
        BootstrapDigestCandidatesV1::new(vec![issued.digest()], issued.digest()).unwrap(),
        Timestamp::new(1_700_000_000, 0).unwrap(),
        Timestamp::new(1_700_003_600, 0).unwrap(),
        BootstrapServiceAuditStartV1::new(
            RequestId::from_unix_milliseconds_and_random(1000, [92; 10]).unwrap(),
            Timestamp::new(1_700_000_000, 0).unwrap(),
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::new([ServiceAuditTargetV1::Capability(capability)]).unwrap(),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert!(matches!(
        ports.bootstrap_capability(&intent).unwrap(),
        CapabilityBootstrapResult::BootstrapCreated { .. }
    ));
    // The backup predates the grant: successful staged authorization proves
    // the driver really replayed this original administrative suffix.
    let snapshot = ports.published_changelog_snapshot_v3().unwrap();
    let mut receipts = snapshot
        .changelog_receipts_v3(history.lineage(), history.tail())
        .unwrap();
    let mut consumer = ArchiveConsumerV1::new(repository, history.lineage(), history.tail());
    let mut before = history.tail();
    let mut count = 0;
    while let Some(receipt) = receipts.next_receipt().unwrap() {
        count += 1;
        assert!(count <= 4);
        let frame = ChangelogFrameV3::new(
            ChangelogFrameBindingV3::new(
                database,
                history.lineage().history_incarnation(),
                history.lineage().leadership_epoch().get(),
                history.lineage().catalog_digest(),
                before.history_hash(),
            )
            .unwrap(),
            vec![receipt],
        )
        .unwrap();
        consumer.begin_stream().unwrap();
        before = consumer.append(frame.encode().unwrap()).unwrap();
    }
    assert!(count >= 1);
    drop(consumer);
    drop(receipts);
    drop(snapshot);
    drop(ports);
    let document = root.path().join("config.toml");
    std::fs::write(&document, format!("[server]\ndatabase = '{}'\n[maintenance]\nbackup_root = '{}'\n[[maintenance.archives]]\nname = 'daily'\npath = '{}'\nencryption = 'unencrypted'\n", target.display(), backups.display(), archive.display())).unwrap();
    let config =
        crate::config::ServerConfig::parse(["--config".into(), document.into_os_string()]).unwrap();
    let (mut storage, _) = RedbMaintenanceStorage::open(&target, &backups).unwrap();
    let receipt = archive_receipt(93, Some(database));
    if admit {
        storage.create_or_read_archive_receipt(&receipt).unwrap();
    }
    ArchiveFixture {
        _root: root,
        storage,
        receipt,
        archives: config.archive_bindings().unwrap(),
        token,
    }
}

fn offline(fixture: &mut ArchiveFixture) -> MaintenanceLifecycle {
    let lifecycle = MaintenanceLifecycle::ready();
    lifecycle.begin(fixture.receipt.operation_id()).unwrap();
    mark_draining(
        &mut fixture.storage,
        &lifecycle,
        fixture.receipt.operation_id(),
    )
    .unwrap();
    mark_offline(
        &mut fixture.storage,
        &lifecycle,
        fixture.receipt.operation_id(),
    )
    .unwrap();
    lifecycle
}

#[test]
fn archive_driver_authorizes_frozen_stage_and_validates_published_database() {
    let clocks =
        ProductionWallClocks::settable(Arc::new(std::sync::atomic::AtomicI64::new(1_700_000_001)));
    let recovery = MaintenanceRecoveryController::disabled();
    let mut dependencies = super::tests::fixture_dependencies(&clocks, &recovery, None);
    let mut fixture = restore_fixture(&dependencies, false);
    dependencies.archives = fixture.archives.clone();
    let lifecycle = offline(&mut fixture);
    let id = fixture.receipt.operation_id();
    let success = run_offline_maintenance(
        &mut fixture.storage,
        &lifecycle,
        &dependencies,
        MaintenanceDriverRequest::restore_backup(
            id,
            RetainedOpaqueCredential::new(&fixture.token).unwrap(),
        ),
    )
    .unwrap();
    let MaintenanceTerminalReceipt::V3(receipt) = success.receipt else {
        panic!("V3 receipt required");
    };
    assert_eq!(
        receipt.current_phase(),
        OfflineMaintenanceReceiptPhaseV1::Succeeded
    );
    assert!(receipt.selection().is_some());
    assert_eq!(receipt.published_history_incarnation(), Some(2));
    assert_eq!(
        success.startup.database_id(),
        receipt.staged_database_id().unwrap()
    );
    assert_eq!(success.startup.retained_metadata().history_incarnation(), 2);
    assert_eq!(
        fixture.storage.read_archive_receipt(id).unwrap().unwrap(),
        receipt
    );
}

#[test]
fn archive_driver_refuses_unknown_archive_missing_credential_and_required_approval() {
    for mode in [
        "unknown-archive",
        "missing-archive",
        "no-credential",
        "required-approval",
    ] {
        let clocks = ProductionWallClocks::settable(Arc::new(std::sync::atomic::AtomicI64::new(
            1_700_000_001,
        )));
        let recovery = MaintenanceRecoveryController::disabled();
        let mut dependencies = super::tests::fixture_dependencies(&clocks, &recovery, None);
        let mut fixture = restore_fixture(&dependencies, mode == "required-approval");
        if mode != "unknown-archive" {
            dependencies.archives = fixture.archives.clone();
        }
        if mode == "missing-archive" {
            std::fs::remove_dir_all(fixture.archives[0].1.path()).unwrap();
        }
        let before = std::fs::read(fixture.storage.configured_database_file()).unwrap();
        let lifecycle = offline(&mut fixture);
        let id = fixture.receipt.operation_id();
        let request = if mode == "no-credential" {
            MaintenanceDriverRequest::resume_published_restore(id)
        } else {
            MaintenanceDriverRequest::restore_backup(
                id,
                RetainedOpaqueCredential::new(&fixture.token).unwrap(),
            )
        };
        assert!(
            run_offline_maintenance(&mut fixture.storage, &lifecycle, &dependencies, request)
                .is_err(),
            "{mode}"
        );
        assert_eq!(
            std::fs::read(fixture.storage.configured_database_file()).unwrap(),
            before,
            "{mode}"
        );
        let receipt = fixture.storage.read_archive_receipt(id).unwrap().unwrap();
        assert_eq!(
            receipt.current_phase(),
            OfflineMaintenanceReceiptPhaseV1::FailedClosed
        );
        assert_eq!(receipt.selection().is_some(), mode == "required-approval");
        assert!(receipt.published_history_incarnation().is_none());
        if mode == "missing-archive" {
            assert!(!fixture.archives[0].1.path().exists());
        }
    }
}

fn publish_before_phase_record(
    fixture: &mut ArchiveFixture,
    dependencies: &MaintenanceDriverDependencies<'_>,
) {
    use riffdb_storage_api::*;
    let id = fixture.receipt.operation_id();
    let archive = &fixture.archives[0].1;
    let repository = fixture
        .storage
        .open_archive_restore_repository(id, archive.path(), archive.encryption())
        .unwrap();
    let stage = fixture
        .storage
        .stage_archive_restore(id, dependencies.startup_inputs.clone())
        .unwrap()
        .begin_archive_replay(repository, &std::sync::atomic::AtomicBool::new(false))
        .unwrap();
    let mut receipt = fixture.storage.read_archive_receipt(id).unwrap().unwrap();
    receipt.record_selection(stage.selection().clone()).unwrap();
    fixture.storage.replace_archive_receipt(&receipt).unwrap();
    let prepared = stage
        .prepare_restore(
            receipt.stop(),
            dependencies.startup_inputs.clone(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .unwrap();
    let database = prepared.selection().lineage().database_id();
    authorize_staged_restore(
        prepared.authorization_snapshot().unwrap(),
        database,
        RetainedOpaqueCredential::new(&fixture.token).unwrap(),
        id,
        receipt.input_hash(),
        dependencies,
    )
    .unwrap();
    receipt
        .record_validated_restore(database, prepared.restored_frontier())
        .unwrap();
    receipt.record_published_incarnation(2).unwrap();
    fixture.storage.replace_archive_receipt(&receipt).unwrap();
    let sealed = prepared.seal_after_authorization(database).unwrap();
    fixture
        .storage
        .publish_sealed_archive_restore(
            sealed,
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )
        .unwrap();
    assert!(fixture.storage.archive_restore_target_matches(id).unwrap());
}

#[test]
fn archive_driver_resumes_exact_publication_without_credential_or_archive_access() {
    check_archive_driver_resumes_exact_publication(OfflineMaintenanceReceiptPhaseV1::Offline);
}

#[test]
fn archive_driver_resumes_artifact_published_without_credential_or_archive_access() {
    check_archive_driver_resumes_exact_publication(
        OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
    );
}

#[test]
fn archive_driver_resumes_validating_without_credential_or_archive_access() {
    check_archive_driver_resumes_exact_publication(OfflineMaintenanceReceiptPhaseV1::Validating);
}

fn check_archive_driver_resumes_exact_publication(phase: OfflineMaintenanceReceiptPhaseV1) {
    let clocks =
        ProductionWallClocks::settable(Arc::new(std::sync::atomic::AtomicI64::new(1_700_000_001)));
    let recovery = MaintenanceRecoveryController::disabled();
    let dependencies = super::tests::fixture_dependencies(&clocks, &recovery, None);
    let mut fixture = restore_fixture(&dependencies, false);
    let _previous_lifecycle = offline(&mut fixture);
    publish_before_phase_record(&mut fixture, &dependencies);
    let id = fixture.receipt.operation_id();
    let mut receipt = fixture.storage.read_archive_receipt(id).unwrap().unwrap();
    for next in [
        OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
        OfflineMaintenanceReceiptPhaseV1::Validating,
    ] {
        if receipt.current_phase() == phase {
            break;
        }
        receipt
            .advance(OfflineMaintenanceReceiptTransitionV1::phase(next))
            .unwrap();
        fixture.storage.replace_archive_receipt(&receipt).unwrap();
    }
    // Exact publication evidence survives archive loss; no credential-free
    // replay is possible because dependencies have no archive bindings.
    std::fs::remove_dir_all(fixture.archives[0].1.path()).unwrap();
    let root = fixture._root.path().to_path_buf();
    drop(fixture.storage);
    let (storage, reconciliation) =
        RedbMaintenanceStorage::open(root.join("target.redb"), root.join("backups")).unwrap();
    fixture.storage = storage;
    let request =
        crate::daemon::archive_restart_request_for_test(&mut fixture.storage, &reconciliation);
    let lifecycle = offline(&mut fixture);
    let success =
        run_offline_maintenance(&mut fixture.storage, &lifecycle, &dependencies, request).unwrap();
    assert_eq!(success.startup.retained_metadata().history_incarnation(), 2);
    assert_eq!(
        fixture
            .storage
            .read_archive_receipt(id)
            .unwrap()
            .unwrap()
            .current_phase(),
        OfflineMaintenanceReceiptPhaseV1::Succeeded
    );
}

#[cfg(feature = "test-fixtures")]
#[test]
fn archive_driver_validation_crash_child() {
    let Ok(root) = std::env::var("RIFFDB_ARCHIVE_DRIVER_CRASH_ROOT") else {
        return;
    };
    let root = std::path::Path::new(&root);
    let clocks =
        ProductionWallClocks::settable(Arc::new(std::sync::atomic::AtomicI64::new(1_700_000_001)));
    let recovery =
        MaintenanceRecoveryController::armed(MaintenanceRecoveryBoundary::FreshValidationComplete);
    let dependencies = super::tests::fixture_dependencies(&clocks, &recovery, None);
    let (mut storage, reconciliation) =
        RedbMaintenanceStorage::open(root.join("target.redb"), root.join("backups")).unwrap();
    let id = archive_receipt(93, None).operation_id();
    let request = crate::daemon::archive_restart_request_for_test(&mut storage, &reconciliation);
    let lifecycle = MaintenanceLifecycle::ready();
    lifecycle.begin(id).unwrap();
    mark_draining(&mut storage, &lifecycle, id).unwrap();
    mark_offline(&mut storage, &lifecycle, id).unwrap();
    let result = run_offline_maintenance(&mut storage, &lifecycle, &dependencies, request);
    panic!("expected process abort, got {result:?}");
}

#[cfg(feature = "test-fixtures")]
#[test]
fn archive_driver_recovers_after_process_crash_in_fresh_validation() {
    let clocks =
        ProductionWallClocks::settable(Arc::new(std::sync::atomic::AtomicI64::new(1_700_000_001)));
    let recovery = MaintenanceRecoveryController::disabled();
    let dependencies = super::tests::fixture_dependencies(&clocks, &recovery, None);
    let mut fixture = restore_fixture(&dependencies, false);
    let _previous_lifecycle = offline(&mut fixture);
    publish_before_phase_record(&mut fixture, &dependencies);
    let id = fixture.receipt.operation_id();
    let root = fixture._root.path().to_path_buf();
    drop(fixture.storage);
    // Repeated completed-validation crashes must preserve exact receipt
    // preimages and the original published restore frontier.
    for _ in 0..2 {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "maintenance_driver::archive_tests::archive_driver_validation_crash_child",
                "--nocapture",
            ])
            .env("RIFFDB_ARCHIVE_DRIVER_CRASH_ROOT", &root)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(status.signal(), Some(6));
        }
        #[cfg(not(unix))]
        assert!(!status.success());
    }
    let (mut storage, reconciliation) =
        RedbMaintenanceStorage::open(root.join("target.redb"), root.join("backups")).unwrap();
    assert_eq!(
        storage
            .read_archive_receipt(id)
            .unwrap()
            .unwrap()
            .current_phase(),
        OfflineMaintenanceReceiptPhaseV1::Validating
    );
    let request = crate::daemon::archive_restart_request_for_test(&mut storage, &reconciliation);
    let lifecycle = MaintenanceLifecycle::ready();
    lifecycle.begin(id).unwrap();
    mark_draining(&mut storage, &lifecycle, id).unwrap();
    mark_offline(&mut storage, &lifecycle, id).unwrap();
    let success =
        run_offline_maintenance(&mut storage, &lifecycle, &dependencies, request).unwrap();
    assert_eq!(success.startup.retained_metadata().history_incarnation(), 2);
    assert_eq!(
        storage
            .read_archive_receipt(id)
            .unwrap()
            .unwrap()
            .current_phase(),
        OfflineMaintenanceReceiptPhaseV1::Succeeded
    );
}

#[test]
fn archive_driver_refuses_non_startup_receipts_after_publication() {
    let clocks =
        ProductionWallClocks::settable(Arc::new(std::sync::atomic::AtomicI64::new(1_700_000_001)));
    let recovery = MaintenanceRecoveryController::disabled();
    let dependencies = super::tests::fixture_dependencies(&clocks, &recovery, None);
    let mut fixture = restore_fixture(&dependencies, false);
    let _previous_lifecycle = offline(&mut fixture);
    publish_before_phase_record(&mut fixture, &dependencies);
    let id = fixture.receipt.operation_id();
    let mut receipt = fixture.storage.read_archive_receipt(id).unwrap().unwrap();
    receipt
        .advance(OfflineMaintenanceReceiptTransitionV1::phase(
            OfflineMaintenanceReceiptPhaseV1::ArtifactPublished,
        ))
        .unwrap();
    fixture.storage.replace_archive_receipt(&receipt).unwrap();
    let startup = open_redb_startup_with_commit_profile(
        fixture.storage.configured_database_file(),
        dependencies.startup_inputs.clone(),
        &dependencies.database_ids,
        dependencies.application_commit_profile,
    )
    .unwrap();
    let (_, _, _, _, _, ports) = startup.into_parts();
    ports.write_clean_close_lifecycle().unwrap();
    drop(ports);
    let lifecycle = offline(&mut fixture);
    assert!(
        run_offline_maintenance(
            &mut fixture.storage,
            &lifecycle,
            &dependencies,
            MaintenanceDriverRequest::resume_published_restore(id)
        )
        .is_err()
    );
    assert_eq!(
        fixture
            .storage
            .read_archive_receipt(id)
            .unwrap()
            .unwrap()
            .current_phase(),
        OfflineMaintenanceReceiptPhaseV1::FailedClosed
    );
}

#[test]
fn archive_recovery_authenticates_replayed_state_before_admission() {
    let clocks =
        ProductionWallClocks::settable(Arc::new(std::sync::atomic::AtomicI64::new(1_700_000_001)));
    let recovery = MaintenanceRecoveryController::disabled();
    let mut dependencies = super::tests::fixture_dependencies(&clocks, &recovery, None);
    let mut fixture = restore_fixture_inner(&dependencies, false, false);
    dependencies.archives = fixture.archives.clone();
    let id = fixture.receipt.operation_id();
    let request = riffdb_service::RestoreArchivedBackupRequest::new(
        id,
        fixture.receipt.backup_name().clone(),
        fixture.receipt.archive_name().clone(),
        fixture.receipt.stop(),
        fixture.receipt.replacement_confirmation(),
    )
    .unwrap();
    std::fs::remove_file(fixture.storage.configured_database_file()).unwrap();
    let lifecycle = MaintenanceLifecycle::failed_closed();
    lifecycle.begin_recovery_restore(id).unwrap();
    let success = archive::run_recovery(
        &mut fixture.storage,
        &lifecycle,
        &dependencies,
        request,
        Some(RetainedOpaqueCredential::new(&fixture.token).unwrap()),
    )
    .unwrap();
    let MaintenanceTerminalReceipt::V3(receipt) = success.receipt else {
        panic!("V3 required")
    };
    assert_eq!(
        receipt.current_phase(),
        OfflineMaintenanceReceiptPhaseV1::Succeeded
    );
    assert!(receipt.source_database_id().is_none());
    assert!(receipt.selection().is_some());
    assert_eq!(
        receipt.admission().principal_id().as_str(),
        "restore-operator"
    );
    assert_eq!(
        success.startup.database_id(),
        receipt.staged_database_id().unwrap()
    );
    assert_eq!(success.startup.retained_metadata().history_incarnation(), 2);
}

fn recovery_request(fixture: &ArchiveFixture) -> riffdb_service::RestoreArchivedBackupRequest {
    riffdb_service::RestoreArchivedBackupRequest::new(
        fixture.receipt.operation_id(),
        fixture.receipt.backup_name().clone(),
        fixture.receipt.archive_name().clone(),
        fixture.receipt.stop(),
        fixture.receipt.replacement_confirmation(),
    )
    .unwrap()
}

#[test]
fn archive_recovery_denial_leaves_no_receipt_or_target_changes() {
    for required_approval in [false, true] {
        let clocks = ProductionWallClocks::settable(Arc::new(std::sync::atomic::AtomicI64::new(
            1_700_000_001,
        )));
        let recovery = MaintenanceRecoveryController::disabled();
        let mut dependencies = super::tests::fixture_dependencies(&clocks, &recovery, None);
        let mut fixture = restore_fixture_inner(&dependencies, required_approval, false);
        dependencies.archives = fixture.archives.clone();
        let request = recovery_request(&fixture);
        let target_before = std::fs::read(fixture.storage.configured_database_file()).unwrap();
        let lifecycle = MaintenanceLifecycle::failed_closed();
        lifecycle
            .begin_recovery_restore(request.operation_id())
            .unwrap();
        let token = if required_approval {
            fixture.token
        } else {
            [b'x'; 43]
        };
        let error = archive::run_recovery(
            &mut fixture.storage,
            &lifecycle,
            &dependencies,
            request.clone(),
            Some(RetainedOpaqueCredential::new(&token).unwrap()),
        )
        .unwrap_err();
        assert_eq!(
            error.failure(),
            OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed
        );
        assert!(error.archive_terminal_receipt().is_none());
        assert!(
            fixture
                .storage
                .validate_archive_receipt_inventory()
                .unwrap()
                .receipts()
                .is_empty()
        );
        assert_eq!(
            std::fs::read(fixture.storage.configured_database_file()).unwrap(),
            target_before
        );
        lifecycle
            .release_recovery_restore(request.operation_id())
            .unwrap();
        assert!(lifecycle.recovery_restore_available());
        if !required_approval {
            lifecycle
                .begin_recovery_restore(request.operation_id())
                .unwrap();
            archive::run_recovery(
                &mut fixture.storage,
                &lifecycle,
                &dependencies,
                request,
                Some(RetainedOpaqueCredential::new(&fixture.token).unwrap()),
            )
            .unwrap();
        }
    }
}

#[cfg(feature = "test-fixtures")]
#[test]
fn archive_recovery_crash_child() {
    use riffdb_storage_redb::{RedbMaintenanceFailpoint as F, RedbMaintenanceTestController};
    let Ok(root) = std::env::var("RIFFDB_ARCHIVE_RECOVERY_CRASH_ROOT") else {
        return;
    };
    let root = std::path::Path::new(&root);
    let boundary = std::env::var("RIFFDB_ARCHIVE_RECOVERY_BOUNDARY").unwrap();
    let recovery = match boundary.as_str() {
        "authorization" => MaintenanceRecoveryController::armed(
            MaintenanceRecoveryBoundary::StagedAuthorizationComplete,
        ),
        "validation" => MaintenanceRecoveryController::armed(
            MaintenanceRecoveryBoundary::FreshValidationComplete,
        ),
        _ => MaintenanceRecoveryController::disabled(),
    };
    let controller = match boundary.as_str() {
        "admission" => Some(RedbMaintenanceTestController::abort_at(
            F::AfterReceiptParentSync,
        )),
        "publication" => Some(RedbMaintenanceTestController::abort_at(
            F::AfterTargetPublication,
        )),
        "before-publication" => Some(RedbMaintenanceTestController::abort_at(
            F::BeforeTargetPublication,
        )),
        _ => None,
    };
    let config = crate::config::ServerConfig::parse([
        "--config".into(),
        root.join("config.toml").into_os_string(),
    ])
    .unwrap();
    let clocks =
        ProductionWallClocks::settable(Arc::new(std::sync::atomic::AtomicI64::new(1_700_000_001)));
    let mut dependencies = super::tests::fixture_dependencies(&clocks, &recovery, None);
    dependencies.archives = config.archive_bindings().unwrap();
    let (mut storage, _) = match controller {
        Some(controller) => RedbMaintenanceStorage::open_with_test_controller(
            root.join("target.redb"),
            root.join("backups"),
            controller,
        ),
        None => RedbMaintenanceStorage::open(root.join("target.redb"), root.join("backups")),
    }
    .unwrap();
    let receipt = archive_receipt(93, None);
    let request = riffdb_service::RestoreArchivedBackupRequest::new(
        receipt.operation_id(),
        receipt.backup_name().clone(),
        receipt.archive_name().clone(),
        receipt.stop(),
        receipt.replacement_confirmation(),
    )
    .unwrap();
    let lifecycle = MaintenanceLifecycle::failed_closed();
    lifecycle
        .begin_recovery_restore(request.operation_id())
        .unwrap();
    let token = std::fs::read(root.join("test-token")).unwrap();
    let result = archive::run_recovery(
        &mut storage,
        &lifecycle,
        &dependencies,
        request,
        Some(RetainedOpaqueCredential::new(&token).unwrap()),
    );
    panic!("expected process abort: {result:?}");
}

#[cfg(feature = "test-fixtures")]
fn archive_recovery_crash(boundary: &str) {
    let clocks =
        ProductionWallClocks::settable(Arc::new(std::sync::atomic::AtomicI64::new(1_700_000_001)));
    let recovery = MaintenanceRecoveryController::disabled();
    let mut dependencies = super::tests::fixture_dependencies(&clocks, &recovery, None);
    let fixture = restore_fixture_inner(&dependencies, false, false);
    dependencies.archives = fixture.archives.clone();
    let request = recovery_request(&fixture);
    let root = fixture._root.path();
    std::fs::write(root.join("test-token"), fixture.token).unwrap();
    std::fs::remove_file(fixture.storage.configured_database_file()).unwrap();
    drop(fixture.storage);
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "maintenance_driver::archive_tests::archive_recovery_crash_child",
            "--nocapture",
        ])
        .env("RIFFDB_ARCHIVE_RECOVERY_CRASH_ROOT", root)
        .env("RIFFDB_ARCHIVE_RECOVERY_BOUNDARY", boundary)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(6), "{boundary}");
    }
    #[cfg(not(unix))]
    assert!(!status.success());
    let (mut storage, reconciliation) =
        RedbMaintenanceStorage::open(root.join("target.redb"), root.join("backups")).unwrap();
    let before = storage
        .read_archive_receipt(request.operation_id())
        .unwrap();
    assert_eq!(before.is_some(), boundary != "authorization");
    let published = boundary == "validation"
        || before.as_ref().is_some_and(|receipt| {
            receipt.current_phase() == OfflineMaintenanceReceiptPhaseV1::Offline
                && storage
                    .archive_restore_target_matches(receipt.operation_id())
                    .unwrap()
        });
    if let Some(receipt) = &before {
        assert!(receipt.source_database_id().is_none());
        assert!(receipt.selection().is_some());
        crate::daemon::assert_archive_recovery_restart_for_test(
            &mut storage,
            &reconciliation,
            published,
        );
    }
    let credential = if published {
        std::fs::remove_dir_all(fixture.archives[0].1.path()).unwrap();
        dependencies.archives.clear();
        None
    } else {
        Some(RetainedOpaqueCredential::new(&fixture.token).unwrap())
    };
    let lifecycle = MaintenanceLifecycle::failed_closed();
    lifecycle
        .begin_recovery_restore(request.operation_id())
        .unwrap();
    let success =
        archive::run_recovery(&mut storage, &lifecycle, &dependencies, request, credential)
            .unwrap();
    let MaintenanceTerminalReceipt::V3(receipt) = success.receipt else {
        panic!("V3 required")
    };
    if let Some(before) = before {
        assert_eq!(receipt.selection(), before.selection());
    }
    assert_eq!(
        receipt.current_phase(),
        OfflineMaintenanceReceiptPhaseV1::Succeeded
    );
    assert_eq!(success.startup.retained_metadata().history_incarnation(), 2);
}

#[test]
fn archive_recovery_resumes_admitted_source_when_target_is_unreadable() {
    let clocks =
        ProductionWallClocks::settable(Arc::new(std::sync::atomic::AtomicI64::new(1_700_000_001)));
    let recovery = MaintenanceRecoveryController::disabled();
    let mut dependencies = super::tests::fixture_dependencies(&clocks, &recovery, None);
    let mut fixture = restore_fixture(&dependencies, false);
    dependencies.archives = fixture.archives.clone();
    let request = recovery_request(&fixture);
    let original = fixture.receipt.clone();
    std::fs::write(
        fixture.storage.configured_database_file(),
        b"unreadable old target",
    )
    .unwrap();
    let lifecycle = MaintenanceLifecycle::failed_closed();
    lifecycle
        .begin_recovery_restore(request.operation_id())
        .unwrap();
    let success = archive::run_recovery(
        &mut fixture.storage,
        &lifecycle,
        &dependencies,
        request,
        Some(RetainedOpaqueCredential::new(&fixture.token).unwrap()),
    )
    .unwrap();
    let MaintenanceTerminalReceipt::V3(receipt) = success.receipt else {
        panic!("V3 required")
    };
    assert_eq!(receipt.source_database_id(), original.source_database_id());
    assert_eq!(receipt.admission(), original.admission());
    assert_eq!(
        receipt.current_phase(),
        OfflineMaintenanceReceiptPhaseV1::Succeeded
    );
    assert_eq!(success.startup.retained_metadata().history_incarnation(), 2);
}

#[cfg(feature = "test-fixtures")]
#[test]
fn archive_recovery_crash_after_authorization() {
    archive_recovery_crash("authorization");
}
#[cfg(feature = "test-fixtures")]
#[test]
fn archive_recovery_crash_after_admission() {
    archive_recovery_crash("admission");
}
#[cfg(feature = "test-fixtures")]
#[test]
fn archive_recovery_crash_after_publication() {
    archive_recovery_crash("publication");
}
#[cfg(feature = "test-fixtures")]
#[test]
fn archive_recovery_crash_after_validation() {
    archive_recovery_crash("validation");
}

#[test]
fn archive_recovery_terminal_retry_returns_exact_durable_outcome_without_replacement() {
    let clocks =
        ProductionWallClocks::settable(Arc::new(std::sync::atomic::AtomicI64::new(1_700_000_001)));
    let recovery = MaintenanceRecoveryController::disabled();
    let dependencies = super::tests::fixture_dependencies(&clocks, &recovery, None);
    let mut fixture = restore_fixture(&dependencies, false);
    let request = recovery_request(&fixture);
    let mut terminal = fixture.receipt.clone();
    terminal
        .advance(OfflineMaintenanceReceiptTransitionV1::failed(
            OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed,
        ))
        .unwrap();
    fixture.storage.replace_archive_receipt(&terminal).unwrap();
    let before = std::fs::read(fixture.storage.configured_database_file()).unwrap();
    let lifecycle = MaintenanceLifecycle::failed_closed();
    lifecycle
        .begin_recovery_restore(request.operation_id())
        .unwrap();
    let error = archive::run_recovery(
        &mut fixture.storage,
        &lifecycle,
        &dependencies,
        request,
        None,
    )
    .unwrap_err();
    assert_eq!(error.archive_terminal_receipt(), Some(&terminal));
    assert_eq!(
        std::fs::read(fixture.storage.configured_database_file()).unwrap(),
        before
    );
}

#[cfg(feature = "test-fixtures")]
#[test]
fn archive_recovery_crash_before_publication() {
    archive_recovery_crash("before-publication");
}

// req: REC-004, REC-008, REP-007, STO-032
#[test]
fn online_staged_restore_verifies_while_ready_and_cuts_over_atomically() {
    let clocks =
        ProductionWallClocks::settable(Arc::new(std::sync::atomic::AtomicI64::new(1_700_000_001)));
    let recovery = MaintenanceRecoveryController::disabled();
    let base_dependencies = super::tests::fixture_dependencies(&clocks, &recovery, None);

    // 1. Pre-cutover verification/authorization failure keeps ordinary admission open
    //    and returns the lifecycle to Ready with a durable FailedClosed receipt.
    let mut failed_fixture = restore_fixture(&base_dependencies, false);
    let failed_dependencies = super::tests::fixture_dependencies(&clocks, &recovery, None)
        .with_archives(failed_fixture.archives.clone());
    let failed_id = failed_fixture.receipt.operation_id();
    let lifecycle = MaintenanceLifecycle::ready();
    lifecycle.set_online_execution_enabled(true);
    lifecycle.begin(failed_id).unwrap();
    assert!(
        lifecycle.ordinary_admission_available(),
        "online restore must keep ordinary read/write admission open before cutover"
    );
    mark_draining(&mut failed_fixture.storage, &lifecycle, failed_id).unwrap();
    assert!(
        lifecycle.ordinary_admission_available(),
        "draining receipt persistence for online restore must not close live admission"
    );
    let invalid_credential =
        RetainedOpaqueCredential::new(b"deliberately-invalid-restore-credential").unwrap();
    let failed_prep = prepare_online_restore_stage(
        &mut failed_fixture.storage,
        &lifecycle,
        &failed_dependencies,
        failed_id,
        invalid_credential,
    )
    .expect("pre-cutover failure returns FailedReady");
    assert!(matches!(failed_prep, OnlineRestorePreparation::FailedReady));
    assert_eq!(
        failed_fixture
            .storage
            .read_archive_receipt(failed_id)
            .unwrap()
            .unwrap()
            .current_phase(),
        OfflineMaintenanceReceiptPhaseV1::FailedClosed
    );
    assert_eq!(lifecycle.stage(), MaintenanceLifecycleStage::Ready);
    assert!(
        lifecycle.ordinary_admission_available(),
        "failed pre-cutover online restore leaves live database in Ready"
    );

    // 2. Valid online restore stages, replays archive, verifies scrub, pre-builds
    //    the locator snapshot, and authorizes while ordinary admission stays open,
    //    then closes admission at ReadyForCutover and atomically swaps + reopens
    //    with LocatorCapability::Complete immediately at startup readiness.
    let mut valid_fixture = restore_fixture(&base_dependencies, false);
    let valid_dependencies = super::tests::fixture_dependencies(&clocks, &recovery, None)
        .with_archives(valid_fixture.archives.clone());
    let valid_id = valid_fixture.receipt.operation_id();
    lifecycle.begin(valid_id).unwrap();
    assert!(lifecycle.ordinary_admission_available());
    mark_draining(&mut valid_fixture.storage, &lifecycle, valid_id).unwrap();
    assert!(lifecycle.ordinary_admission_available());
    let valid_credential = RetainedOpaqueCredential::new(&valid_fixture.token).unwrap();
    let prep = prepare_online_restore_stage(
        &mut valid_fixture.storage,
        &lifecycle,
        &valid_dependencies,
        valid_id,
        valid_credential,
    )
    .expect("online restore stage preparation succeeds");
    let OnlineRestorePreparation::ReadyForCutover(prepared) = prep else {
        panic!("expected ReadyForCutover");
    };
    assert!(
        !lifecycle.ordinary_admission_available(),
        "ReadyForCutover must close ordinary admission for the bounded atomic file swap"
    );

    let success = complete_prepared_online_restore(
        &mut valid_fixture.storage,
        &lifecycle,
        &valid_dependencies,
        *prepared,
    )
    .expect("atomic cutover and reopen succeed");
    lifecycle.finish_ready(valid_id).unwrap();
    assert_eq!(lifecycle.stage(), MaintenanceLifecycleStage::Ready);
    assert!(lifecycle.ordinary_admission_available());

    let locator_snapshot_path = {
        let mut os = valid_fixture
            .storage
            .configured_database_file()
            .as_os_str()
            .to_os_string();
        os.push(".locator.riffsnapshot");
        std::path::PathBuf::from(os)
    };
    assert!(
        locator_snapshot_path.is_file(),
        "cutover must atomically publish the pre-built locator snapshot alongside the database"
    );

    let (receipt, startup) = success.into_parts();
    assert!(matches!(
        receipt,
        MaintenanceTerminalReceipt::V3(ref r)
            if r.current_phase() == OfflineMaintenanceReceiptPhaseV1::Succeeded
    ));
    let (.., operational_ports) = startup.into_parts();
    assert!(
        operational_ports
            .initial_native_dependency()
            .unwrap()
            .is_none(),
        "restored database publishes LocatorCapability::Complete immediately at startup readiness"
    );
}
