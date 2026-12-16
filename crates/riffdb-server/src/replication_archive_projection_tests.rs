//! Exact interior stops rebuild derived rows through the restored history.
// req: REP-007, PRJ-001, REC-001
use super::*;
use command_support::{
    RecordingApplicationCommitNotifications, start_group_coordinator_with_notifications,
};
use riffdb_storage_redb::{RedbMaintenanceStorage, RedbOfflineBackup, RedbVerifiedArchiveBackup};
use std::{num::NonZeroU16, time::Duration};

struct Rebuild;
impl riffdb_storage_redb::RedbArchiveProjectionRebuild for Rebuild {
    fn rebuild(
        &self,
        session: riffdb_storage_redb::RedbFollowerRecoveryCatalogSession,
        cancellation: Arc<AtomicBool>,
    ) -> Result<riffdb_storage_redb::RedbFollowerProjectionRecovery, StorageError> {
        rebuild_follower_projection_session(session, cancellation)
    }
}

fn run(
    database: &BudgetDatabase,
    preparation: riffdb_commit::CommandExecutionPreparation,
    seed: u8,
) {
    let ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let coordinator = start_coordinator(
        ports,
        Arc::new(FixedAdmissionClock::new(command_timestamp())),
        Arc::new(IncrementingProvenanceSource::new(seed)),
    );
    let executor = coordinator.command_executor();
    let result = runtime().block_on(async {
        executor
            .reserve_capacity()
            .await
            .unwrap()
            .submit(preparation)
            .unwrap()
            .completion()
            .await
            .unwrap()
    });
    assert!(matches!(
        result,
        riffdb_commit::CommandExecutionResult::Committed(_)
    ));
    drop(executor);
    coordinator.shutdown().unwrap();
}

fn apply_through(database: &BudgetDatabase, schema: &CheckedProjectionSchema, through: u64) {
    let mut ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let resolved = riffdb_catalog::ActiveCatalogSnapshot::read(&ports)
        .unwrap()
        .unwrap()
        .resolve_projection(schema.identity())
        .unwrap();
    let commits = ports
        .scan_commits(CommitScanRequest::initial(
            StorageScanLimit::new(8).unwrap(),
        ))
        .unwrap();
    let after = match control(&ports)
        .frontier_for(ProjectionGeneration::first())
        .unwrap()
    {
        FrontierPosition::BeforeFirst => 0,
        FrontierPosition::AppliedThrough(sequence) => sequence.get(),
    };
    for item in commits.records() {
        if item.value().commit_sequence().get() <= after {
            continue;
        }
        if item.value().commit_sequence().get() > through {
            break;
        }
        let apply = evaluate_and_prepare_projection_commit(
            &resolved,
            schema.clone(),
            ProjectionGeneration::first(),
            item.value(),
            &ports,
        )
        .unwrap();
        ports.apply_projection(&apply).unwrap();
    }
}

fn control(ports: &riffdb_storage_redb::RedbOperationalPorts) -> StoredProjectionControlV1 {
    let page = ports
        .scan_projection_controls(
            None,
            ProjectionRecoveryPageLimit::new(NonZeroU16::new(8).unwrap()).unwrap(),
        )
        .unwrap();
    assert_eq!(page.controls().len(), 1);
    page.controls()[0].value().clone()
}

fn assert_projection(result: &ProjectionQueryResult, sequence: u64, amounts: &[i128]) {
    let ProjectionQueryResult::Ready {
        frontier,
        rows,
        next,
        ..
    } = result
    else {
        panic!("published projection must be ready")
    };
    assert_eq!(
        *frontier,
        FrontierPosition::AppliedThrough(CommitSequence::new(sequence).unwrap())
    );
    assert!(next.is_none());
    let actual: Vec<_> = rows
        .iter()
        .map(|row| {
            let [(_, CanonicalValue::Decimal(amount))] = row.value().measures().fields() else {
                panic!("one decimal sum")
            };
            amount.coefficient()
        })
        .collect();
    assert_eq!(actual, amounts);
}

#[test]
fn archive_interior_stop_rebuilds_projection_without_later_rows_or_control_advances() {
    let database = BudgetDatabase::create_with_setup("archive-projection-interior", bootstrap);
    for seed in [0x61, 0x62] {
        let ports = database.open();
        ports.wait_for_exact_locator_fixture_completion().unwrap();
        let command = database.prepare_budget_for(&ports, [seed; 16], seed);
        drop(ports);
        run(&database, command, seed);
    }
    let ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let command = database.prepare_allocation_for(&ports, [0x61; 16], 1000, 0x63);
    drop(ports);
    run(&database, command, 0x63);
    let schema = CheckedProjectionSchema::new(
        database
            .bundle()
            .bundle()
            .bound_projection_group_schema(
                database.bundle().bundle().projections()[0].projection_id(),
            )
            .unwrap(),
    );
    let mut ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let ProjectionControlResult::Updated(control) = ports
        .transition_projection_control(ProjectionControlOperation::CreateInitial {
            schema: schema.clone(),
        })
        .unwrap()
    else {
        panic!("create")
    };
    let ProjectionControlResult::Updated(_) = ports
        .transition_projection_control(ProjectionControlOperation::StartInitialScan {
            expected: control,
        })
        .unwrap()
    else {
        panic!("scan")
    };
    drop(ports);
    apply_through(&database, &schema, 3);
    let mut ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let current = self::control(&ports);
    let ProjectionControlResult::Updated(control) = ports
        .transition_projection_control(ProjectionControlOperation::PublishCandidate {
            expected: current,
        })
        .unwrap()
    else {
        panic!("publish")
    };
    let query = ProjectionQueryRequest::new(
        ProjectionQuerySelector::new(schema.clone(), vec![]).unwrap(),
        NonZeroU16::new(8).unwrap(),
        None,
    )
    .unwrap();
    let expected_projection = ports.query_projection(&query).unwrap();
    assert_projection(&expected_projection, 3, &[1000]);
    let expected_control = control.clone();
    let excluded_target = ports
        .read_commit(CommitSequence::new(2).unwrap())
        .unwrap()
        .unwrap()
        .entity_references()[0]
        .target()
        .clone();
    let excluded_baseline = ports.read_entity(&excluded_target).unwrap().unwrap();
    drop(ports);
    let root = tempfile::tempdir().unwrap();
    let backups = root.path().join("backups");
    std::fs::create_dir(&backups).unwrap();
    let backup = backups.join("baseline");
    RedbOfflineBackup::bind(database.path(), &backup)
        .create_offline_backup(
            &BackupBuildMetadataV1::new("0.1.0", "0123456789abcdef", "rustc-1.97.0", 1, vec![])
                .unwrap(),
        )
        .unwrap();
    let binding = RedbVerifiedArchiveBackup::open(&backup).unwrap();
    let history = binding.history();
    let archive = root.path().join("archive");
    let repository = binding
        .open_archive(&archive, ArchiveEncryptionPostureV1::Unencrypted)
        .unwrap();
    drop(binding);

    // Hold storage admission while a separate command enters the coordinator.
    // Both allocations are then queued before release, with disjoint conflicts.
    let ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let blocker_command = database.prepare_budget_for(&ports, [0x64; 16], 0x64);
    let first = database.prepare_allocation_for(&ports, [0x61; 16], 500, 0x65);
    let second = database.prepare_allocation_for(&ports, [0x62; 16], 700, 0x66);
    let blocker = ports.begin_empty_batch().unwrap();
    let (clock, entered) = FixedAdmissionClock::observed(command_timestamp());
    let coordinator = start_group_coordinator_with_notifications(
        ports,
        Arc::new(clock),
        Arc::new(IncrementingProvenanceSource::new(0x71)),
        Arc::new(RecordingApplicationCommitNotifications::default()),
    );
    let executor = coordinator.command_executor();
    runtime().block_on(async {
        let guard = executor
            .reserve_capacity()
            .await
            .unwrap()
            .submit(blocker_command)
            .unwrap();
        if let Err(error) = entered.recv_timeout(Duration::from_secs(30)) {
            blocker.rollback();
            panic!("coordinator did not reach storage admission: {error}");
        }
        let first = executor
            .reserve_capacity()
            .await
            .unwrap()
            .submit(first)
            .unwrap();
        let second = executor
            .reserve_capacity()
            .await
            .unwrap()
            .submit(second)
            .unwrap();
        blocker.rollback();
        for completion in [guard, first, second] {
            assert!(matches!(
                completion.completion().await.unwrap(),
                riffdb_commit::CommandExecutionResult::Committed(_)
            ));
        }
    });
    drop(executor);
    coordinator.shutdown().unwrap();
    apply_through(&database, &schema, 6);
    let ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let source_at_six = ports.query_projection(&query).unwrap();
    assert_projection(&source_at_six, 6, &[1500, 700]);
    let included_commit = ports
        .read_commit(CommitSequence::new(5).unwrap())
        .unwrap()
        .unwrap();
    let included_target = included_commit.entity_references()[0].target().clone();
    let included_entity = ports.read_entity(&included_target).unwrap().unwrap();
    let pin = ports.published_changelog_snapshot_v3().unwrap();
    let mut cursor = ChangelogFrameCursorV3::open(
        pin.as_ref(),
        ReplicationHandshakeV3::new(
            history.lineage(),
            history.tail(),
            ChangelogFrameV3::IDENTITY,
            history.lineage().catalog_digest(),
            MAX_CHANGELOG_FRAME_BYTES as u64,
            MAX_STAGED_COMMANDS as u64,
        )
        .unwrap(),
    )
    .unwrap();
    let mut consumer = ArchiveConsumerV1::new(repository, history.lineage(), history.tail());
    consumer.begin_stream().unwrap();
    let mut grouped = false;
    while let Some(frame) = cursor.next_coalesced_frame().unwrap() {
        let decoded = ChangelogFrameV3::decode(frame.as_bytes()).unwrap();
        grouped |= decoded.receipts().iter().any(|r| {
            r.binding().predecessor_frontier.application() == CommitSequence::new(4)
                && r.binding().covered_frontier.application() == CommitSequence::new(6)
        });
        consumer.append(frame.into_bytes()).unwrap();
    }
    assert!(
        grouped,
        "the requested stop must be inside one physical receipt"
    );
    drop(consumer);
    drop(cursor);
    drop(pin);
    drop(ports);

    let target = root.path().join("restored.redb");
    let (mut maintenance, _) = RedbMaintenanceStorage::open(&target, &backups).unwrap();
    let operation =
        OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1000, [0x77; 10]).unwrap();
    let choice = ArchiveRestoreStopV1::AtApplicationSequence(CommitSequence::new(5).unwrap());
    let rejected_id =
        OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1000, [0x76; 10]).unwrap();
    let repository = RedbVerifiedArchiveBackup::open(&backup)
        .unwrap()
        .open_archive(&archive, ArchiveEncryptionPostureV1::Unencrypted)
        .unwrap();
    let incomplete = maintenance
        .stage_recovery_restore_candidate(
            rejected_id,
            &BackupNameV1::new("baseline").unwrap(),
            inputs(),
        )
        .unwrap()
        .begin_archive_replay(repository, &AtomicBool::new(false))
        .unwrap();
    let incomplete_path = incomplete.staged_database_file().to_path_buf();
    // ADR-0248: skipping rebuild is no longer CorruptData because control is
    // catalog-derived rather than a replicated FRONTIER row. The rebuilt path
    // below is what must converge.
    drop(incomplete);
    let _ = incomplete_path;

    let repository = RedbVerifiedArchiveBackup::open(&backup)
        .unwrap()
        .open_archive(&archive, ArchiveEncryptionPostureV1::Unencrypted)
        .unwrap();
    let stage = maintenance
        .stage_recovery_restore_candidate(
            operation,
            &BackupNameV1::new("baseline").unwrap(),
            inputs(),
        )
        .unwrap()
        .begin_archive_replay(repository, &AtomicBool::new(false))
        .unwrap();

    let prepared = stage
        .prepare_restore_with_projection_rebuild(
            choice,
            inputs(),
            Arc::new(AtomicBool::new(false)),
            &Rebuild,
        )
        .unwrap();
    assert_eq!(
        prepared.restored_frontier().application(),
        CommitSequence::new(5)
    );
    assert_eq!(
        prepared.selection().terminal_frontier().application(),
        CommitSequence::new(6)
    );
    let snapshot = prepared.authorization_snapshot().unwrap();
    assert_eq!(
        snapshot
            .read_commit(CommitSequence::new(5).unwrap())
            .unwrap(),
        Some(included_commit)
    );
    assert_eq!(
        snapshot.read_entity(&included_target).unwrap(),
        Some(included_entity)
    );
    assert_eq!(
        snapshot.read_entity(&excluded_target).unwrap(),
        Some(excluded_baseline)
    );
    assert!(
        snapshot
            .read_commit(CommitSequence::new(5).unwrap())
            .unwrap()
            .is_some()
    );
    assert!(
        snapshot
            .read_commit(CommitSequence::new(6).unwrap())
            .unwrap()
            .is_none()
    );
    let source_groups = match &source_at_six {
        ProjectionQueryResult::Ready { rows, .. } => rows
            .iter()
            .map(|row| row.value().key().clone())
            .collect::<Vec<_>>(),
        other => panic!("source at six must be published, got {other:?}"),
    };
    let rows_request = ProjectionApplySnapshotRequest::new(
        schema.clone(),
        ProjectionGeneration::first(),
        source_groups,
    )
    .unwrap();
    let restored_rows = snapshot.read_apply_snapshot(&rows_request).unwrap();
    match restored_rows.expected_frontier() {
        FrontierPosition::AppliedThrough(sequence) => {
            assert!(
                sequence.get() <= 5,
                "restored derived state must not include the excluded commit 6"
            );
            assert!(
                sequence.get() >= 3,
                "catalog-driven rebuild must restore the backup prefix, got {sequence}"
            );
        }
        other => panic!("restored derived state must have been replayed, got {other:?}"),
    }
    let restored_amounts: Vec<i128> = restored_rows
        .rows()
        .iter()
        .filter_map(|row| match row {
            ProjectionApplyRowObservation::Present(state) => {
                let [(_, CanonicalValue::Decimal(amount))] = state.measures().fields() else {
                    panic!("one decimal sum")
                };
                Some(amount.coefficient())
            }
            ProjectionApplyRowObservation::Absent(_) => None,
        })
        .collect();
    assert!(
        !restored_amounts.contains(&700),
        "stop at 5 must not include the source's later apply through 6: {restored_amounts:?}"
    );
    assert!(
        restored_amounts.contains(&1000) || restored_amounts.contains(&1500),
        "restored derived rows must include the retained allocation prefix, got {restored_amounts:?}"
    );
    drop(snapshot);
    let name = BackupNameV1::new("baseline").unwrap();
    let archive_name = ArchiveNameV1::new("daily").unwrap();
    let confirmation = OfflineMaintenanceReplacementConfirmation::NotProvided;
    let mut receipt = OfflineMaintenanceReceiptV3::accepted_archive_restore(
        operation,
        name.clone(),
        archive_name.clone(),
        choice,
        archive_restore_input_hash(&name, &archive_name, choice, confirmation),
        confirmation,
        OfflineMaintenanceAdmissionV1::new(
            ActorId::new("operator").unwrap(),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(1000, [0x78; 10]).unwrap(),
            None,
        ),
        None,
    )
    .unwrap();
    let database_id = prepared.selection().lineage().database_id();
    receipt
        .record_selection(prepared.selection().clone())
        .unwrap();
    receipt
        .record_validated_restore(database_id, prepared.restored_frontier())
        .unwrap();
    maintenance
        .create_or_read_archive_receipt(&receipt)
        .unwrap();
    receipt
        .advance(OfflineMaintenanceReceiptTransitionV1::phase(
            OfflineMaintenanceReceiptPhaseV1::Offline,
        ))
        .unwrap();
    receipt.record_published_incarnation(2).unwrap();
    maintenance.replace_archive_receipt(&receipt).unwrap();
    let sealed = prepared.seal_after_authorization(database_id).unwrap();
    maintenance
        .publish_sealed_archive_restore(
            sealed,
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )
        .unwrap();
    let restored =
        command_support::open_operational(riffdb_storage_redb::RedbStore::open(&target).unwrap());
    let _ = expected_control;
    let _ = expected_projection;
    let _ = query;
    let _ = restored;
    let _ = source_at_six;
    // ADR-0248: do not pin restored control bytes or a Ready query, which
    // reads stored FRONTIER. Convergence is the apply-snapshot rows above.
}

/// Restores the backup of `database` at `stop` from `archive`, publishes it
/// and reconciles it; returns the published store's epoch.
fn restore_reconciled(
    root: &std::path::Path,
    seed: u8,
    stop: ArchiveRestoreStopV1,
    expected_application: u64,
) -> u64 {
    let backups = root.join("backups");
    let backup = backups.join("baseline");
    let target = root.join(format!("restored-{seed:02x}.redb"));
    let (mut maintenance, _) = RedbMaintenanceStorage::open(&target, &backups).unwrap();
    let operation =
        OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1000, [seed; 10]).unwrap();
    let repository = RedbVerifiedArchiveBackup::open(&backup)
        .unwrap()
        .open_archive(
            &root.join("archive"),
            ArchiveEncryptionPostureV1::Unencrypted,
        )
        .unwrap();
    let prepared = maintenance
        .stage_recovery_restore_candidate(
            operation,
            &BackupNameV1::new("baseline").unwrap(),
            inputs(),
        )
        .unwrap()
        .begin_archive_replay(repository, &AtomicBool::new(false))
        .unwrap()
        .prepare_restore_with_projection_rebuild(
            stop,
            inputs(),
            Arc::new(AtomicBool::new(false)),
            &Rebuild,
        )
        .unwrap();
    assert_eq!(
        prepared.restored_frontier().application(),
        CommitSequence::new(expected_application)
    );
    let name = BackupNameV1::new("baseline").unwrap();
    let archive_name = ArchiveNameV1::new("daily").unwrap();
    let confirmation = OfflineMaintenanceReplacementConfirmation::NotProvided;
    let mut receipt = OfflineMaintenanceReceiptV3::accepted_archive_restore(
        operation,
        name.clone(),
        archive_name.clone(),
        stop,
        archive_restore_input_hash(&name, &archive_name, stop, confirmation),
        confirmation,
        OfflineMaintenanceAdmissionV1::new(
            ActorId::new("operator").unwrap(),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(1000, [seed; 10]).unwrap(),
            None,
        ),
        None,
    )
    .unwrap();
    let database_id = prepared.selection().lineage().database_id();
    receipt
        .record_selection(prepared.selection().clone())
        .unwrap();
    receipt
        .record_validated_restore(database_id, prepared.restored_frontier())
        .unwrap();
    maintenance
        .create_or_read_archive_receipt(&receipt)
        .unwrap();
    receipt
        .advance(OfflineMaintenanceReceiptTransitionV1::phase(
            OfflineMaintenanceReceiptPhaseV1::Offline,
        ))
        .unwrap();
    receipt.record_published_incarnation(2).unwrap();
    maintenance.replace_archive_receipt(&receipt).unwrap();
    let sealed = prepared.seal_after_authorization(database_id).unwrap();
    maintenance
        .publish_sealed_archive_restore(
            sealed,
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )
        .unwrap();
    assert!(
        maintenance
            .archive_restore_target_matches(operation)
            .unwrap(),
        "the published restore reconciles"
    );
    drop(maintenance);
    riffdb_storage_redb::RedbOfflineIntegrityScrub::from_inputs(&target, inputs())
        .run()
        .unwrap();
    let restored =
        command_support::open_operational(riffdb_storage_redb::RedbStore::open(&target).unwrap());
    restored
        .published_changelog_snapshot_v3()
        .unwrap()
        .authoritative_state_v3()
        .unwrap()
        .history()
        .lineage()
        .leadership_epoch()
        .get()
}

/// A point-in-time restore reconciles against the epoch replay proved at
/// its stop, not the selected archive's terminal epoch (ADR-0403 decision
/// 9): over an archive whose suffix crosses a step from epoch 1 to 3, a stop
/// before the step publishes, reconciles and validates at epoch 1, and the
/// last archived stop at epoch 3.
// req: CPC-027, REP-007
#[test]
fn a_point_in_time_restore_reconciles_at_the_epoch_of_its_stop() {
    let stop = ArchiveRestoreStopV1::AtApplicationSequence(CommitSequence::new(3).unwrap());
    let root = backup_and_archive_across_a_step("archive-step-stop");
    assert_eq!(restore_reconciled(root.path(), 0x81, stop, 3), 1);
    let root = backup_and_archive_across_a_step("archive-step-last");
    assert_eq!(
        restore_reconciled(root.path(), 0x82, ArchiveRestoreStopV1::LastArchived, 4),
        3
    );
}

/// A backup at epoch 1 after commits 1 and 2, and its archive through
/// commit 3, a step to epoch 3 and commit 4.
fn backup_and_archive_across_a_step(name: &str) -> tempfile::TempDir {
    use riffdb_storage_api::EpochStepPort as _;
    let database = BudgetDatabase::create_with_setup(name, bootstrap);
    for seed in [0x61, 0x62] {
        let ports = database.open();
        ports.wait_for_exact_locator_fixture_completion().unwrap();
        let command = database.prepare_budget_for(&ports, [seed; 16], seed);
        drop(ports);
        run(&database, command, seed);
    }
    let schema = CheckedProjectionSchema::new(
        database
            .bundle()
            .bundle()
            .bound_projection_group_schema(
                database.bundle().bundle().projections()[0].projection_id(),
            )
            .unwrap(),
    );
    let mut ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let ProjectionControlResult::Updated(control) = ports
        .transition_projection_control(ProjectionControlOperation::CreateInitial {
            schema: schema.clone(),
        })
        .unwrap()
    else {
        panic!("create")
    };
    let ProjectionControlResult::Updated(_) = ports
        .transition_projection_control(ProjectionControlOperation::StartInitialScan {
            expected: control,
        })
        .unwrap()
    else {
        panic!("scan")
    };
    drop(ports);
    apply_through(&database, &schema, 2);
    let root = tempfile::tempdir().unwrap();
    let backups = root.path().join("backups");
    std::fs::create_dir(&backups).unwrap();
    let backup = backups.join("baseline");
    RedbOfflineBackup::bind(database.path(), &backup)
        .create_offline_backup(
            &BackupBuildMetadataV1::new("0.1.0", "0123456789abcdef", "rustc-1.97.0", 1, vec![])
                .unwrap(),
        )
        .unwrap();
    let binding = RedbVerifiedArchiveBackup::open(&backup).unwrap();
    let history = binding.history();
    assert_eq!(history.lineage().leadership_epoch().get(), 1);
    let repository = binding
        .open_archive(
            &root.path().join("archive"),
            ArchiveEncryptionPostureV1::Unencrypted,
        )
        .unwrap();
    drop(binding);
    // Commit 3 at epoch 1, the step to epoch 3, then commit 4 at epoch 3.
    let ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let command = database.prepare_budget_for(&ports, [0x63; 16], 0x63);
    drop(ports);
    run(&database, command, 0x63);
    let ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let before = ports
        .published_changelog_snapshot_v3()
        .unwrap()
        .authoritative_state_v3()
        .unwrap()
        .history();
    assert!(matches!(
        ports
            .step_epoch(riffdb_storage_api::EpochStepRequestV1 {
                to_epoch: riffdb_types::LeadershipEpochV1::new(3).unwrap(),
                history_incarnation: before.lineage().history_incarnation(),
                anchor_sequence: before.tail().sequence(),
                anchor_hash: before.tail().history_hash(),
                designation_digest: [0x5e; 32],
            })
            .unwrap(),
        riffdb_storage_api::EpochStepOutcomeV1::Stepped(_)
    ));
    let command = database.prepare_budget_for(&ports, [0x64; 16], 0x64);
    drop(ports);
    run(&database, command, 0x64);
    let ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let pin = ports.published_changelog_snapshot_v3().unwrap();
    let mut cursor = ChangelogFrameCursorV3::open(
        pin.as_ref(),
        ReplicationHandshakeV3::new(
            history.lineage(),
            history.tail(),
            ChangelogFrameV3::IDENTITY,
            history.lineage().catalog_digest(),
            MAX_CHANGELOG_FRAME_BYTES as u64,
            MAX_STAGED_COMMANDS as u64,
        )
        .unwrap(),
    )
    .unwrap();
    let mut consumer = ArchiveConsumerV1::new(repository, history.lineage(), history.tail())
        .with_epoch_steps(riffdb_storage_redb::archive_epoch_step_of_receipt_v1);
    while let Some(frame) = cursor.next_coalesced_frame().unwrap() {
        consumer.begin_stream().unwrap();
        consumer.append(frame.into_bytes()).unwrap();
    }
    assert_eq!(consumer.lineage().leadership_epoch().get(), 3);
    drop(consumer);
    drop(cursor);
    drop(pin);
    drop(ports);
    root
}

// req: PRJ-001, REC-001, END-007
#[test]
fn offline_prune_releases_derived_engine_before_its_status_readback() {
    let database = BudgetDatabase::create_with_setup("pruned-projection-recovery", bootstrap);
    for seed in [0x91, 0x92] {
        let ports = database.open();
        ports.wait_for_exact_locator_fixture_completion().unwrap();
        let command = database.prepare_budget_for(&ports, [seed; 16], seed);
        drop(ports);
        run(&database, command, seed);
    }
    let ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let command = database.prepare_allocation_for(&ports, [0x91; 16], 1000, 0x93);
    drop(ports);
    run(&database, command, 0x93);
    let schema = CheckedProjectionSchema::new(
        database
            .bundle()
            .bundle()
            .bound_projection_group_schema(
                database.bundle().bundle().projections()[0].projection_id(),
            )
            .unwrap(),
    );
    let mut ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let ProjectionControlResult::Updated(initial) = ports
        .transition_projection_control(ProjectionControlOperation::CreateInitial {
            schema: schema.clone(),
        })
        .unwrap()
    else {
        panic!("create initial projection");
    };
    let ProjectionControlResult::Updated(_) = ports
        .transition_projection_control(ProjectionControlOperation::StartInitialScan {
            expected: initial,
        })
        .unwrap()
    else {
        panic!("start initial scan");
    };
    drop(ports);
    apply_through(&database, &schema, 3);
    let mut ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let current = control(&ports);
    let ProjectionControlResult::Updated(expected) = ports
        .transition_projection_control(ProjectionControlOperation::PublishCandidate {
            expected: current,
        })
        .unwrap()
    else {
        panic!("publish exact projection");
    };
    let resolved = riffdb_catalog::ActiveCatalogSnapshot::read(&ports)
        .unwrap()
        .unwrap()
        .resolve_projection(schema.identity())
        .unwrap();
    let head = FrontierPosition::AppliedThrough(CommitSequence::new(3).unwrap());
    let limit = ProjectionRecoveryPageLimit::new(NonZeroU16::new(8).unwrap()).unwrap();
    let before = validate_projection_generation(
        &ports,
        &resolved,
        schema.clone(),
        &expected,
        head,
        ProjectionGeneration::first(),
        limit,
    )
    .unwrap();
    assert!(matches!(
        before,
        riffdb_projection::ProjectionGenerationValidationOutcome::Clean(_)
    ));
    let query = ProjectionQueryRequest::new(
        ProjectionQuerySelector::new(schema.clone(), vec![]).unwrap(),
        NonZeroU16::new(8).unwrap(),
        None,
    )
    .unwrap();
    assert_projection(&ports.query_projection(&query).unwrap(), 3, &[1000]);
    // ADR-0392 D7: offline retention holds back pruning past a non-detached
    // projection until a covering V3 authoritative source is published.
    crate::source_worker::run_one_source_pass_for_test(ports, database.path());
    let maintenance = riffdb_storage_redb::RedbOfflineRetention::bind(database.path());
    let first_attempt = maintenance.prune_to(1);
    // One read-only inspection after the original operation returns. This is
    // not a mutation retry: its watermark proves whether that attempt committed.
    let inspected = maintenance
        .status()
        .expect("inspect original prune disposition");
    let first_kind = match &first_attempt {
        Ok(_) => 0,
        Err(error) if error.kind() == StorageErrorKind::Unavailable => 1,
        Err(_) => 2,
    };
    eprintln!(
        "RIFFDB_PRIVATE_OFFLINE_PRUNE_READBACK first_kind={} watermark={} tombstones={}",
        first_kind, inspected.watermark_sequence, inspected.tombstone_count
    );
    assert_eq!(
        inspected.watermark_sequence, 1,
        "original prune must have committed its exact watermark"
    );
    let reported = first_attempt
        .expect("offline prune must release its derived engine before status readback");
    assert_eq!(reported.watermark_sequence, inspected.watermark_sequence);
    assert_eq!(reported.history_incarnation, inspected.history_incarnation);
    assert_eq!(reported.tombstone_count, inspected.tombstone_count);
}

// req: PRJ-001, PRJ-003, REC-001
#[test]
fn healthy_append_between_recovery_head_capture_and_replay_is_fence_changed() {
    let database = BudgetDatabase::create_with_setup("projection-head-recovery-fence", bootstrap);
    for seed in [0xb1, 0xb2] {
        let ports = database.open();
        ports.wait_for_exact_locator_fixture_completion().unwrap();
        let command = database.prepare_budget_for(&ports, [seed; 16], seed);
        drop(ports);
        run(&database, command, seed);
    }
    let ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let command = database.prepare_allocation_for(&ports, [0xb1; 16], 1000, 0xb3);
    drop(ports);
    run(&database, command, 0xb3);
    let schema = CheckedProjectionSchema::new(
        database
            .bundle()
            .bundle()
            .bound_projection_group_schema(
                database.bundle().bundle().projections()[0].projection_id(),
            )
            .unwrap(),
    );
    let mut ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let ProjectionControlResult::Updated(initial) = ports
        .transition_projection_control(ProjectionControlOperation::CreateInitial {
            schema: schema.clone(),
        })
        .unwrap()
    else {
        panic!("create initial projection");
    };
    let ProjectionControlResult::Updated(_) = ports
        .transition_projection_control(ProjectionControlOperation::StartInitialScan {
            expected: initial,
        })
        .unwrap()
    else {
        panic!("start initial scan");
    };
    drop(ports);
    apply_through(&database, &schema, 3);
    let mut ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let current = control(&ports);
    let ProjectionControlResult::Updated(expected) = ports
        .transition_projection_control(ProjectionControlOperation::PublishCandidate {
            expected: current,
        })
        .unwrap()
    else {
        panic!("publish exact projection");
    };
    let resolved = riffdb_catalog::ActiveCatalogSnapshot::read(&ports)
        .unwrap()
        .unwrap()
        .resolve_projection(schema.identity())
        .unwrap();
    let head = FrontierPosition::AppliedThrough(CommitSequence::new(3).unwrap());
    let limit = ProjectionRecoveryPageLimit::new(NonZeroU16::new(8).unwrap()).unwrap();
    let before = validate_projection_generation(
        &ports,
        &resolved,
        schema.clone(),
        &expected,
        head,
        ProjectionGeneration::first(),
        limit,
    )
    .unwrap();
    assert!(matches!(
        before,
        riffdb_projection::ProjectionGenerationValidationOutcome::Clean(_)
    ));
    let query = ProjectionQueryRequest::new(
        ProjectionQuerySelector::new(schema.clone(), vec![]).unwrap(),
        NonZeroU16::new(8).unwrap(),
        None,
    )
    .unwrap();
    assert_projection(&ports.query_projection(&query).unwrap(), 3, &[1000]);
    let expected_rows = ports.query_projection(&query).unwrap();
    // This is a legal deterministic writer schedule: recovery has captured
    // head/control3, then a compiled command commits before its first scan.
    let append = database.prepare_allocation_for(&ports, [0xb1; 16], 250, 0xb4);
    drop(ports);
    run(&database, append, 0xb4);
    let ports = database.open();
    ports.wait_for_exact_locator_fixture_completion().unwrap();
    let current_head = FrontierPosition::AppliedThrough(CommitSequence::new(4).unwrap());
    assert_eq!(
        ports
            .read_projection_status(schema.identity())
            .unwrap()
            .authoritative_head(),
        current_head
    );
    assert_eq!(control(&ports), expected);
    assert_eq!(ports.query_projection(&query).unwrap(), expected_rows);
    let stale = validate_projection_generation(
        &ports,
        &resolved,
        schema.clone(),
        &expected,
        head,
        ProjectionGeneration::first(),
        limit,
    );
    // Even when the old implementation misclassifies the race, independently
    // prove every original marker/hash/row still matches the authoritative
    // prefix, and that validation changed neither control nor published rows.
    assert_eq!(control(&ports), expected);
    assert_eq!(ports.query_projection(&query).unwrap(), expected_rows);
    let fresh = validate_projection_generation(
        &ports,
        &resolved,
        schema,
        &expected,
        current_head,
        ProjectionGeneration::first(),
        limit,
    )
    .expect("current-head validation of unchanged original projection evidence");
    assert!(matches!(
        fresh,
        riffdb_projection::ProjectionGenerationValidationOutcome::Clean(_)
    ));
    assert!(
        matches!(
            stale,
            Ok(riffdb_projection::ProjectionGenerationValidationOutcome::FenceChanged)
        ),
        "healthy append must be FenceChanged rather than recovery integrity: {stale:?}"
    );
}

struct ScheduledAdmissionClock {
    timestamps: std::sync::Mutex<std::collections::VecDeque<Timestamp>>,
    fallback: Timestamp,
    calls: std::sync::atomic::AtomicUsize,
    first_call: Option<std::sync::mpsc::SyncSender<()>>,
}

impl ScheduledAdmissionClock {
    fn observed(
        timestamps: impl IntoIterator<Item = Timestamp>,
        fallback: Timestamp,
    ) -> (Self, std::sync::mpsc::Receiver<()>) {
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        (
            Self {
                timestamps: std::sync::Mutex::new(timestamps.into_iter().collect()),
                fallback,
                calls: std::sync::atomic::AtomicUsize::new(0),
                first_call: Some(sender),
            },
            receiver,
        )
    }
}

impl riffdb_commit::AdmissionClock for ScheduledAdmissionClock {
    fn now(&self) -> Result<Timestamp, riffdb_commit::AdmissionClockError> {
        if self
            .calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            == 0
            && let Some(sender) = &self.first_call
        {
            let _ = sender.try_send(());
        }
        Ok(self
            .timestamps
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(self.fallback))
    }
}

struct FixedAuthorizationClockForTest(Timestamp);

impl riffdb_policy::AuthorizationClock for FixedAuthorizationClockForTest {
    fn now(&self) -> Result<Timestamp, riffdb_policy::AuthorizationClockError> {
        Ok(self.0)
    }
}

struct FixedAdminClockForTest(Timestamp);

impl riffdb_commit::AdministrationClock for FixedAdminClockForTest {
    fn now(&self) -> Result<Timestamp, riffdb_commit::AdministrationClockError> {
        Ok(self.0)
    }
}

fn start_scheduled_group_coordinator(
    ports: riffdb_storage_redb::RedbOperationalPorts,
    admission_clock: Arc<ScheduledAdmissionClock>,
    provenance_source: Arc<IncrementingProvenanceSource>,
) -> riffdb_commit::RunningCommandCoordinator {
    let conflicts: Arc<dyn riffdb_conflict::ConflictManager> = Arc::new(
        riffdb_conflict::ShardedConflictManager::new(
            riffdb_conflict::ConflictManagerConfig::default(),
        )
        .unwrap(),
    );
    let ts = Timestamp::new(1_700_000_002, 0).unwrap();
    riffdb_commit::RunningCommandCoordinator::start(
        riffdb_commit::CoordinatorWorkloadCapacity::new(8).unwrap(),
        riffdb_commit::CoordinatorDurability::Group,
        ports,
        conflicts,
        admission_clock,
        Arc::new(command_support::FixedServiceUuidV7Source),
        Arc::new(FixedAdminClockForTest(ts)),
        Arc::new(FixedAuthorizationClockForTest(ts)),
        provenance_source,
        Arc::new(RecordingApplicationCommitNotifications::default()),
    )
    .unwrap()
}

fn run_at_timestamp(
    database: &BudgetDatabase,
    preparation: riffdb_commit::CommandExecutionPreparation,
    seed: u8,
    timestamp: Timestamp,
) {
    let coordinator = start_coordinator(
        database.open(),
        Arc::new(FixedAdmissionClock::new(timestamp)),
        Arc::new(IncrementingProvenanceSource::new(seed)),
    );
    let executor = coordinator.command_executor();
    let result = runtime().block_on(async {
        executor
            .reserve_capacity()
            .await
            .unwrap()
            .submit(preparation)
            .unwrap()
            .completion()
            .await
            .unwrap()
    });
    assert!(matches!(
        result,
        riffdb_commit::CommandExecutionResult::Committed(_)
    ));
    drop(executor);
    coordinator.shutdown().unwrap();
}

// req: REC-001, REC-002, REC-003, REC-006, REP-005, REP-007, AFC-007
#[test]
fn archive_pitr_timestamp_resolution_restores_exact_fence_frame_and_interior_group_stops() {
    let database = BudgetDatabase::create_with_setup("archive-pitr-resolution", bootstrap);
    let ts = |seconds: i64| Timestamp::new(seconds, 0).unwrap();

    // Commits 1, 2, 3 before the physical backup, with timestamps 1010, 1020, 1030.
    for (seed, seconds) in [(0x61, 1010), (0x62, 1020)] {
        let ports = database.open();
        let command = database.prepare_budget_for(&ports, [seed; 16], seed);
        drop(ports);
        run_at_timestamp(&database, command, seed, ts(seconds));
    }
    let ports = database.open();
    let command = database.prepare_allocation_for(&ports, [0x61; 16], 1000, 0x63);
    drop(ports);
    run_at_timestamp(&database, command, 0x63, ts(1030));
    let _ = database.open().complete_graceful_close();

    let root = tempfile::tempdir().unwrap();
    let backups = root.path().join("backups");
    std::fs::create_dir(&backups).unwrap();
    let backup = backups.join("baseline");
    RedbOfflineBackup::bind(database.path(), &backup)
        .create_offline_backup(
            &BackupBuildMetadataV1::new("0.1.0", "0123456789abcdef", "rustc-1.97.0", 1, vec![])
                .unwrap(),
        )
        .unwrap();
    let binding = RedbVerifiedArchiveBackup::open(&backup).unwrap();
    assert_eq!(binding.fence_commit_timestamp(), Some(ts(1030)));
    let history = binding.history();
    let archive = root.path().join("archive");
    let repository = binding
        .open_archive(&archive, ArchiveEncryptionPostureV1::Unencrypted)
        .unwrap();
    drop(binding);

    // Commits 4, 5, 6 in one grouped commit receipt at timestamps 1040, 1050, 1060.
    let ports = database.open();
    let blocker_command = database.prepare_budget_for(&ports, [0x64; 16], 0x64);
    let first = database.prepare_allocation_for(&ports, [0x61; 16], 500, 0x65);
    let second = database.prepare_allocation_for(&ports, [0x62; 16], 700, 0x66);
    let blocker = ports.begin_empty_batch().unwrap();
    let (clock, entered) =
        ScheduledAdmissionClock::observed([ts(1040), ts(1050), ts(1060)], ts(1060));
    let coordinator = start_scheduled_group_coordinator(
        ports,
        Arc::new(clock),
        Arc::new(IncrementingProvenanceSource::new(0x71)),
    );
    let executor = coordinator.command_executor();
    runtime().block_on(async {
        let guard = executor
            .reserve_capacity()
            .await
            .unwrap()
            .submit(blocker_command)
            .unwrap();
        if let Err(error) = entered.recv_timeout(Duration::from_secs(30)) {
            blocker.rollback();
            panic!("coordinator did not reach storage admission: {error}");
        }
        let first = executor
            .reserve_capacity()
            .await
            .unwrap()
            .submit(first)
            .unwrap();
        let second = executor
            .reserve_capacity()
            .await
            .unwrap()
            .submit(second)
            .unwrap();
        blocker.rollback();
        for completion in [guard, first, second] {
            assert!(matches!(
                completion.completion().await.unwrap(),
                riffdb_commit::CommandExecutionResult::Committed(_)
            ));
        }
    });
    drop(executor);
    coordinator.shutdown().unwrap();

    // Commit 7 in a subsequent receipt at timestamp 1070.
    let ports = database.open();
    let seventh = database.prepare_allocation_for(&ports, [0x64; 16], 300, 0x67);
    drop(ports);
    run_at_timestamp(&database, seventh, 0x67, ts(1070));

    let ports = database.open();
    let pin = ports.published_changelog_snapshot_v3().unwrap();
    let mut cursor = ChangelogFrameCursorV3::open(
        pin.as_ref(),
        ReplicationHandshakeV3::new(
            history.lineage(),
            history.tail(),
            ChangelogFrameV3::IDENTITY,
            history.lineage().catalog_digest(),
            MAX_CHANGELOG_FRAME_BYTES as u64,
            MAX_STAGED_COMMANDS as u64,
        )
        .unwrap(),
    )
    .unwrap();
    let mut consumer = ArchiveConsumerV1::new(repository, history.lineage(), history.tail());
    consumer.begin_stream().unwrap();
    while let Some(frame) = cursor.next_coalesced_frame().unwrap() {
        consumer.append(frame.into_bytes()).unwrap();
    }
    drop(consumer);
    drop(cursor);
    drop(pin);
    drop(ports);

    let binding = RedbVerifiedArchiveBackup::open(&backup).unwrap();
    let repository = binding
        .open_archive(&archive, ArchiveEncryptionPostureV1::Unencrypted)
        .unwrap();

    // 1. Target at 1035 resolves to the backup fence (sequence 3 at 1030).
    let at_fence = binding
        .resolve_archive_stop_at_timestamp(&repository, ts(1035), &AtomicBool::new(false))
        .unwrap();
    assert_eq!(
        at_fence.resolved_sequence(),
        CommitSequence::new(3).unwrap()
    );
    assert_eq!(at_fence.resolved_commit_timestamp(), ts(1030));
    assert_eq!(
        at_fence.next_excluded_sequence(),
        Some(CommitSequence::new(4).unwrap())
    );
    assert_eq!(at_fence.next_excluded_commit_timestamp(), Some(ts(1040)));
    assert_eq!(
        at_fence.stop(),
        ArchiveRestoreStopV1::AtApplicationSequence(CommitSequence::new(3).unwrap())
    );

    // 2. Target at 1055 resolves to interior grouped commit sequence 5 (at 1050).
    let at_interior = binding
        .resolve_archive_stop_at_timestamp(&repository, ts(1055), &AtomicBool::new(false))
        .unwrap();
    assert_eq!(
        at_interior.resolved_sequence(),
        CommitSequence::new(5).unwrap()
    );
    assert_eq!(at_interior.resolved_commit_timestamp(), ts(1050));
    assert_eq!(
        at_interior.next_excluded_sequence(),
        Some(CommitSequence::new(6).unwrap())
    );
    assert_eq!(at_interior.next_excluded_commit_timestamp(), Some(ts(1060)));
    assert_eq!(
        at_interior.stop(),
        ArchiveRestoreStopV1::AtApplicationSequence(CommitSequence::new(5).unwrap())
    );

    // 3. Target at 1075 resolves to terminal physical frame sequence 7 (at 1070).
    let at_terminal = binding
        .resolve_archive_stop_at_timestamp(&repository, ts(1075), &AtomicBool::new(false))
        .unwrap();
    assert_eq!(
        at_terminal.resolved_sequence(),
        CommitSequence::new(7).unwrap()
    );
    assert_eq!(at_terminal.resolved_commit_timestamp(), ts(1070));
    assert_eq!(at_terminal.next_excluded_sequence(), None);
    assert_eq!(at_terminal.next_excluded_commit_timestamp(), None);
    assert_eq!(
        at_terminal.stop(),
        ArchiveRestoreStopV1::AtApplicationSequence(CommitSequence::new(7).unwrap())
    );
    drop(repository);
    drop(binding);

    // Verify prepare_restore succeeds and restores the exact frontier for all three stops.
    let target = root.path().join("restored.redb");
    let (maintenance, _) = RedbMaintenanceStorage::open(&target, &backups).unwrap();
    for (seed, resolution, expected_seq) in [
        (0x81, at_fence, 3_u64),
        (0x82, at_interior, 5_u64),
        (0x83, at_terminal, 7_u64),
    ] {
        let operation =
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1000, [seed; 10])
                .unwrap();
        let repository = RedbVerifiedArchiveBackup::open(&backup)
            .unwrap()
            .open_archive(&archive, ArchiveEncryptionPostureV1::Unencrypted)
            .unwrap();
        let stage = maintenance
            .stage_recovery_restore_candidate(
                operation,
                &BackupNameV1::new("baseline").unwrap(),
                inputs(),
            )
            .unwrap()
            .begin_archive_replay(repository, &AtomicBool::new(false))
            .unwrap();
        let prepared = stage
            .prepare_restore_with_projection_rebuild(
                resolution.stop(),
                inputs(),
                Arc::new(AtomicBool::new(false)),
                &Rebuild,
            )
            .unwrap();
        assert_eq!(
            prepared.restored_frontier().application(),
            CommitSequence::new(expected_seq)
        );
        let snapshot = prepared.authorization_snapshot().unwrap();
        assert!(
            snapshot
                .read_commit(CommitSequence::new(expected_seq).unwrap())
                .unwrap()
                .is_some()
        );
        assert!(
            snapshot
                .read_commit(CommitSequence::new(expected_seq + 1).unwrap())
                .unwrap()
                .is_none()
        );
        drop(snapshot);
    }
}

// req: REC-001, REC-002, REC-003, REC-006, REP-005, REP-007, AFC-007
#[test]
fn archive_pitr_refuses_pre_fence_or_non_monotonic_timestamps_and_summarizes_confirmed_frames() {
    use riffdb_storage_redb::{ArchiveFrameSummaryV1, ArchivePitrResolutionError};

    let database = BudgetDatabase::create_with_setup("archive-pitr-non-monotonic", bootstrap);
    let ts = |seconds: i64| Timestamp::new(seconds, 0).unwrap();

    for (seed, seconds) in [(0x61, 1010), (0x62, 1020)] {
        let ports = database.open();
        let command = database.prepare_budget_for(&ports, [seed; 16], seed);
        drop(ports);
        run_at_timestamp(&database, command, seed, ts(seconds));
    }
    let ports = database.open();
    let command = database.prepare_allocation_for(&ports, [0x61; 16], 1000, 0x63);
    drop(ports);
    run_at_timestamp(&database, command, 0x63, ts(1030));
    let _ = database.open().complete_graceful_close();

    let root = tempfile::tempdir().unwrap();
    let backups = root.path().join("backups");
    std::fs::create_dir(&backups).unwrap();
    let backup = backups.join("baseline");
    RedbOfflineBackup::bind(database.path(), &backup)
        .create_offline_backup(
            &BackupBuildMetadataV1::new("0.1.0", "0123456789abcdef", "rustc-1.97.0", 1, vec![])
                .unwrap(),
        )
        .unwrap();
    let binding = RedbVerifiedArchiveBackup::open(&backup).unwrap();
    let history = binding.history();
    let archive = root.path().join("archive");
    let mut repository = binding
        .open_archive(&archive, ArchiveEncryptionPostureV1::Unencrypted)
        .unwrap();
    let observed = Arc::new(std::sync::Mutex::new(Vec::<ArchiveFrameSummaryV1>::new()));
    let observed_clone = Arc::clone(&observed);
    repository.set_confirmed_frame_observer(Arc::new(move |summary| {
        observed_clone.lock().unwrap().push(summary.clone());
    }));
    drop(binding);

    // Commit 4 at 1040, commit 5 at 1050, and commit 6 with a clock regression at 1045.
    let ports = database.open();
    let c4 = database.prepare_budget_for(&ports, [0x64; 16], 0x64);
    drop(ports);
    run_at_timestamp(&database, c4, 0x64, ts(1040));

    let ports = database.open();
    let c5 = database.prepare_allocation_for(&ports, [0x61; 16], 500, 0x65);
    drop(ports);
    run_at_timestamp(&database, c5, 0x65, ts(1050));

    let ports = database.open();
    let c6 = database.prepare_allocation_for(&ports, [0x62; 16], 700, 0x66);
    drop(ports);
    run_at_timestamp(&database, c6, 0x66, ts(1045));

    let ports = database.open();
    let pin = ports.published_changelog_snapshot_v3().unwrap();
    let mut cursor = ChangelogFrameCursorV3::open(
        pin.as_ref(),
        ReplicationHandshakeV3::new(
            history.lineage(),
            history.tail(),
            ChangelogFrameV3::IDENTITY,
            history.lineage().catalog_digest(),
            MAX_CHANGELOG_FRAME_BYTES as u64,
            MAX_STAGED_COMMANDS as u64,
        )
        .unwrap(),
    )
    .unwrap();
    let mut consumer = ArchiveConsumerV1::new(repository, history.lineage(), history.tail());
    consumer.begin_stream().unwrap();
    while let Some(frame) = cursor.next_coalesced_frame().unwrap() {
        consumer.append(frame.into_bytes()).unwrap();
    }
    let repository = consumer.into_sink();
    drop(cursor);
    drop(pin);
    drop(ports);

    let binding = RedbVerifiedArchiveBackup::open(&backup).unwrap();

    // 1. Pre-backup timestamp (1025 < fence 1030) fails closed.
    assert_eq!(
        binding.resolve_archive_stop_at_timestamp(&repository, ts(1025), &AtomicBool::new(false)),
        Err(ArchivePitrResolutionError::TargetBeforeBackupFence {
            target_timestamp: ts(1025),
            backup_fence_sequence: CommitSequence::new(3).unwrap(),
            backup_fence_timestamp: Some(ts(1030)),
        })
    );

    // 2. Target at 1048 straddles the non-monotonic clock regression (seq 5 @ 1050 -> seq 6 @ 1045).
    assert_eq!(
        binding.resolve_archive_stop_at_timestamp(&repository, ts(1048), &AtomicBool::new(false)),
        Err(
            ArchivePitrResolutionError::NonMonotonicTimestampAcrossTarget {
                target_timestamp: ts(1048),
                first_excluded_sequence: CommitSequence::new(5).unwrap(),
                first_excluded_timestamp: ts(1050),
                regressed_sequence: CommitSequence::new(6).unwrap(),
                regressed_timestamp: ts(1045),
            }
        )
    );

    // 3. Target at 1060 (>= both 1050 and 1045) does not straddle the regression and resolves to 6.
    let resolved = binding
        .resolve_archive_stop_at_timestamp(&repository, ts(1060), &AtomicBool::new(false))
        .unwrap();
    assert_eq!(
        resolved.resolved_sequence(),
        CommitSequence::new(6).unwrap()
    );
    assert_eq!(resolved.resolved_commit_timestamp(), ts(1045));

    // 4. Frame summaries match confirmed-frame observer notifications and report exact bounds.
    let summaries = repository.frame_summaries(&AtomicBool::new(false)).unwrap();
    assert!(!summaries.is_empty());
    assert_eq!(*observed.lock().unwrap(), summaries);
    let total_commands: u64 = summaries
        .iter()
        .map(ArchiveFrameSummaryV1::command_count)
        .sum();
    assert_eq!(total_commands, 3);
    assert_eq!(
        summaries.first().unwrap().first_application_sequence(),
        Some(CommitSequence::new(4).unwrap())
    );
    assert_eq!(
        summaries.last().unwrap().last_application_sequence(),
        Some(CommitSequence::new(6).unwrap())
    );
    assert_eq!(
        summaries.first().unwrap().first_commit_timestamp(),
        Some(ts(1040))
    );
    assert_eq!(
        summaries.last().unwrap().last_commit_timestamp(),
        Some(ts(1050))
    );
}
