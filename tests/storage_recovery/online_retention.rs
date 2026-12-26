//! ADR-0182 section 6 online retention (WP-761) over the shared fixtures.
// req: STO-030, STO-031, STO-032, REC-001, REC-002
use super::*;
use riffdb_storage_redb::{OnlineRetentionHold, OnlineRetentionStep};
use std::num::NonZeroU64;

/// Commands per committed segment in these fixtures.
const GROUP: u64 = 8;
/// Whole segments committed by `prepare_segmented_history`.
const GROUPS: u64 = 4;

const ONLINE_RETENTION_CHILD_MODE: &str = "RIFFDB_ONLINE_RETENTION_CHILD_MODE";
const ONLINE_RETENTION_CHILD_PATH: &str = "RIFFDB_ONLINE_RETENTION_CHILD_PATH";

fn sequences(count: u64) -> NonZeroU64 {
    NonZeroU64::new(count).expect("nonzero sequence count")
}

/// Commits `GROUPS` whole segments of `GROUP` commands each, and marks every
/// event delivered when `deliver` is set.
fn prepare_segmented_history(path: &Path, deliver: bool) -> Vec<CommandFixture> {
    prepare_command_database(path);
    let ports =
        open_operational_completed_fixture(RedbStore::open(path).expect("open segmented source"));
    let mut fixtures = Vec::new();
    for group in 0..GROUPS {
        let batch = (1..=GROUP)
            .map(|ordinal| command_fixture_at(group * GROUP + ordinal))
            .collect::<Vec<_>>();
        commit_command_group(&ports, &batch);
        fixtures.extend(batch);
    }
    drop(ports);
    if deliver {
        let database = Database::open(path).expect("open delivery fixture");
        for sequence in 1..=GROUP * GROUPS {
            retention_deliver_outbox_status_at(&database, sequence);
        }
    }
    fixtures
}

fn assert_found(ports: &RedbOperationalPorts, fixture: &CommandFixture) {
    assert!(
        matches!(
            ports
                .lookup_admission(fixture.candidates.clone())
                .expect("lookup admission"),
            AdmissionLookupResultV1::Found(_)
        ),
        "a pruned or retained command's idempotency answer survives"
    );
}

fn assert_pruned(ports: &RedbOperationalPorts, sequence: u64) {
    assert_eq!(
        ports
            .read_commit(CommitSequence::new(sequence).expect("sequence"))
            .expect_err("below-watermark commit read is typed pruned")
            .kind(),
        riffdb_storage_api::StorageErrorKind::HistoryPruned
    );
}

/// ADR-0182 section 6 end to end on one live store: bounded whole-segment
/// steps through the ordered writer advance the watermark toward the
/// retained-sequence target, append a contiguous tombstone chain, delete the
/// validated-prefix checkpoint, rebuild nothing, keep every retained view, and leave a database that reopens
/// clean and keeps accepting commands.
#[test]
fn online_retention_prunes_whole_segments_through_the_ordered_writer() {
    let path = TestDatabasePath::new("online-retention-steps");
    let fixtures = prepare_segmented_history(&path.0, true);
    // A complete pass writes the validated-prefix checkpoint the first step
    // must delete.
    strip_checkpoint_meta(&path.0);
    complete_startup_pass(RedbStore::open(&path.0).expect("checkpoint pass"));
    assert!(retention_meta_present(
        &path.0,
        "validated_prefix_checkpoint/v1"
    ));

    let ports =
        open_operational_completed_fixture(RedbStore::open(&path.0).expect("open live store"));
    // Every event was delivered: no durable pending-outbox row remains.
    use riffdb_storage_api::OutboxRepository;
    assert!(
        !ports
            .has_undelivered_outbox()
            .expect("read the pending-outbox rows")
    );
    let retain = sequences(2 * GROUP);

    // A budget smaller than one whole segment removes that segment alone
    // rather than splitting it or wedging the lane.
    assert_eq!(
        ports
            .online_retention_step(retain, sequences(GROUP - 1))
            .expect("undersized step"),
        OnlineRetentionStep::Advanced {
            through: GROUP,
            sequences: GROUP,
        }
    );
    // A target inside the next segment is a row boundary, not a split.
    assert_eq!(
        ports
            .online_retention_step(
                sequences(GROUP * GROUPS - GROUP - GROUP / 2),
                sequences(256)
            )
            .expect("target inside a segment"),
        OnlineRetentionStep::Held(OnlineRetentionHold::RowBoundary)
    );
    assert_eq!(
        ports
            .online_retention_step(retain, sequences(GROUP))
            .expect("online step"),
        OnlineRetentionStep::Advanced {
            through: 2 * GROUP,
            sequences: GROUP,
        }
    );
    assert_eq!(
        ports
            .online_retention_step(retain, sequences(256))
            .expect("step at the target"),
        OnlineRetentionStep::Held(OnlineRetentionHold::TargetReached)
    );

    assert_pruned(&ports, 1);
    assert_pruned(&ports, 2 * GROUP);
    assert_eq!(
        ports
            .read_commit(CommitSequence::new(2 * GROUP + 1).expect("retained"))
            .expect("read retained commit"),
        Some(
            fixtures[usize::try_from(2 * GROUP).expect("index")]
                .records
                .commit()
                .clone()
        )
    );
    // Pruned commands answer from the materialized views; retained ones from
    // the trimmed index. Neither rebuilt the indexes.
    assert_found(&ports, &fixtures[0]);
    assert_found(
        &ports,
        &fixtures[usize::try_from(2 * GROUP - 1).expect("index")],
    );
    assert_found(
        &ports,
        &fixtures[usize::try_from(2 * GROUP).expect("index")],
    );
    // The writer keeps serving: a new command commits above the watermark.
    commit_command_fixture(&ports, &command_fixture_at(GROUP * GROUPS + 1));
    drop(ports);

    assert!(
        !retention_meta_present(&path.0, "validated_prefix_checkpoint/v1"),
        "the first step deleted the validated-prefix checkpoint"
    );
    let tombstones = retention_tombstones(&path.0);
    assert_eq!(
        tombstones
            .iter()
            .map(|tombstone| (tombstone.first_sequence(), tombstone.last_sequence()))
            .collect::<Vec<_>>(),
        vec![(1, GROUP), (GROUP + 1, 2 * GROUP)],
        "one contiguous tombstone per step"
    );
    let findings = collect_structural_findings(RedbStore::open(&path.0).expect("reopen pruned"));
    assert!(findings.is_empty(), "online-pruned reopen: {findings:?}");
}

/// ADR-0182 section 6 fencing on the online lane: an undelivered event and an
/// operator hold each stop advancement with their closed binding, and a
/// fenced step deletes nothing.
#[test]
fn online_retention_refuses_to_cross_a_fence() {
    // Undelivered outbox: nothing in the first segment was delivered.
    let path = TestDatabasePath::new("online-retention-outbox-fence");
    prepare_segmented_history(&path.0, false);
    let ports =
        open_operational_completed_fixture(RedbStore::open(&path.0).expect("open undelivered"));
    assert_eq!(
        ports
            .online_retention_step(sequences(1), sequences(256))
            .expect("fenced step"),
        OnlineRetentionStep::Held(OnlineRetentionHold::Fenced(
            riffdb_storage_api::RetentionFenceBinding::UndeliveredOutboxLowWater
        ))
    );
    drop(ports);
    assert!(retention_tombstones(&path.0).is_empty());

    // Operator hold below the first segment's end.
    let path = TestDatabasePath::new("online-retention-hold-fence");
    prepare_segmented_history(&path.0, true);
    riffdb_storage_redb::RedbOfflineRetention::bind(&path.0)
        .add_hold("online-cap", GROUP / 2, "fence the online lane")
        .expect("install hold");
    let ports = open_operational_completed_fixture(RedbStore::open(&path.0).expect("open held"));
    assert_eq!(
        ports
            .online_retention_step(sequences(1), sequences(256))
            .expect("held step"),
        OnlineRetentionStep::Held(OnlineRetentionHold::Fenced(
            riffdb_storage_api::RetentionFenceBinding::OperatorHold
        ))
    );
    drop(ports);
    assert!(retention_tombstones(&path.0).is_empty());
}

// req: STO-030
/// History still in the journal suffix is invisible to an engine snapshot.
/// When that stale head is all that holds a step, the step materializes the
/// suffix under the gate and plans again, so an otherwise idle lane still
/// reaches its target.
#[test]
fn online_retention_sees_history_still_in_the_journal_suffix() {
    let path = TestDatabasePath::new("online-retention-journal-suffix");
    prepare_segmented_history(&path.0, true);
    let ports = open_operational(RedbStore::open(&path.0).expect("open live store"));
    let retain = sequences(2 * GROUP);
    assert_eq!(
        ports
            .online_retention_step(retain, sequences(256))
            .expect("prune to the materialized target"),
        OnlineRetentionStep::Advanced {
            through: 2 * GROUP,
            sequences: 2 * GROUP,
        }
    );
    // Two more whole segments commit through deferred durability epochs, so
    // they are acknowledged in the journal suffix, not yet in the engine.
    for group in GROUPS..GROUPS + 2 {
        let batch = (1..=GROUP)
            .map(|ordinal| command_fixture_at(group * GROUP + ordinal))
            .collect::<Vec<_>>();
        fence_deferred_epoch(&ports, &batch);
    }
    assert_eq!(
        ports
            .online_retention_step(retain, sequences(256))
            .expect("step past the stale snapshot head"),
        OnlineRetentionStep::Advanced {
            through: 4 * GROUP,
            sequences: 2 * GROUP,
        }
    );
    assert_pruned(&ports, 4 * GROUP);
    drop(ports);
    let findings = open_operational(RedbStore::open(&path.0).expect("reopen"));
    drop(findings);
}

/// An unreadable fencing source refuses the online step with a typed error
/// and deletes nothing; the offline status refuses the same source.
#[test]
fn online_retention_refuses_an_unreadable_fencing_source() {
    let path = TestDatabasePath::new("online-retention-unreadable-fence");
    prepare_segmented_history(&path.0, true);
    riffdb_storage_redb::plant_unreadable_projection_frontier_fixture(&path.0)
        .expect("plant unreadable projection frontier");
    let ports =
        open_operational_completed_fixture(RedbStore::open(&path.0).expect("open unreadable"));
    let error = ports
        .online_retention_step(sequences(1), sequences(256))
        .expect_err("an unreadable fence refuses");
    assert_eq!(
        error.kind(),
        riffdb_storage_api::StorageErrorKind::InvariantViolation
    );
    assert!(
        ports
            .read_commit(CommitSequence::new(1).expect("sequence"))
            .expect("first commit retained")
            .is_some()
    );
    drop(ports);
    assert!(retention_tombstones(&path.0).is_empty());
    assert!(
        riffdb_storage_redb::RedbOfflineRetention::bind(&path.0)
            .status()
            .is_err()
    );
}

/// Plants an open staged contract migration whose frozen application
/// frontier is `frontier`, exactly as `retention_staged_migration_frontier_fences_prune`
/// does for the offline operation.
fn plant_staged_migration(path: &Path, frontier: u64) {
    use riffdb_storage_api::{
        ContractMigrationArtifactsV1, ContractMigrationJournalStepV1, MigrationScanCursor,
        StoredContractMigrationJournalV1,
    };
    use riffdb_types::{
        ContractBundleHash, ContractMigrationInputHash, ContractMigrationOperationId,
        MigrationBundleHash,
    };
    let operation_id =
        ContractMigrationOperationId::from_unix_milliseconds_and_random(2, [0x23; 10])
            .expect("operation id");
    let journal = StoredContractMigrationJournalV1::new(
        database_id(),
        operation_id,
        ContractMigrationInputHash::from_bytes([0x55; 32]),
        ContractMigrationArtifactsV1::new(
            ContractBundleHash::from_bytes([0x66; 32]),
            ContractBundleHash::from_bytes([0x77; 32]),
            MigrationBundleHash::from_bytes([0x88; 32]),
        ),
        ContractMigrationJournalStepV1::Transforming,
        MigrationScanCursor::start(),
        0,
        0,
        1,
        Some(CommitSequence::new(frontier).expect("frozen frontier")),
        Vec::new(),
        None,
    )
    .expect("staged journal with frozen frontier");
    let database = Database::open(path).expect("open raw");
    let write = database.begin_write().expect("write");
    {
        let mut table = write
            .open_table(TableDefinition::<&[u8], &[u8]>::new(
                "contract_migration_journal",
            ))
            .expect("journal table");
        let encoded =
            riffdb_storage_api::proto_codec::encode_contract_migration_journal_v1(&journal)
                .expect("encode journal");
        table
            .insert(operation_id.into_bytes().as_slice(), encoded.as_bytes())
            .expect("insert journal");
    }
    write.commit().expect("commit journal");
}

/// The online lane honors an open staged migration's frozen application
/// frontier with its closed binding and deletes nothing.
#[test]
fn online_retention_honors_a_staged_migration_frozen_frontier() {
    let path = TestDatabasePath::new("online-retention-staged-fence");
    prepare_segmented_history(&path.0, true);
    plant_staged_migration(&path.0, GROUP / 2);
    let ports = open_operational_completed_fixture(RedbStore::open(&path.0).expect("open staged"));
    assert_eq!(
        ports
            .online_retention_step(sequences(1), sequences(256))
            .expect("staged step"),
        OnlineRetentionStep::Held(OnlineRetentionHold::Fenced(
            riffdb_storage_api::RetentionFenceBinding::StagedMigrationFrozenFrontier
        ))
    );
    drop(ports);
    assert!(retention_tombstones(&path.0).is_empty());
}

/// Regression: a completed migration writes a terminal `Complete` V1 journal
/// row (and for online migrations, a `Cutover` sync row while the stage's V2
/// journal row remains in `CONTRACT_MIGRATION_JOURNAL`). Only *open*
/// migrations may fence retention; completed or aborted migrations must never
/// permanently pin online retention at their historical anchor frontier.
// req: STO-030, STO-031, MIG-023
#[test]
fn online_retention_advances_past_completed_offline_and_online_migration_journals() {
    use redb::TableDefinition;
    use riffdb_storage_api::{
        ContractMigrationArtifactsV1, ContractMigrationCutoverV1, ContractMigrationJournalStepV1,
        IncrementalMigrationWitnessV1, MigrationScanCursor, OnlineMigrationPhaseV1,
        OnlineMigrationReplicationEventV1, StoredContractMigrationJournalV1,
        StoredContractMigrationJournalV2, StoredContractMigrationJournalV2Parts,
    };
    use riffdb_types::{
        AdministrationSequence, ContractBundleHash, ContractMigrationInputHash,
        ContractMigrationOperationId, MigrationBundleHash,
    };
    let path = TestDatabasePath::new("online-retention-completed-migration");
    prepare_segmented_history(&path.0, true);

    let completed_op =
        ContractMigrationOperationId::from_unix_milliseconds_and_random(2, [0x25; 10])
            .expect("completed op id");
    let artifacts = ContractMigrationArtifactsV1::new(
        ContractBundleHash::from_bytes([0x66; 32]),
        ContractBundleHash::from_bytes([0x77; 32]),
        MigrationBundleHash::from_bytes([0x88; 32]),
    );
    let frozen = Some(CommitSequence::new(GROUP / 2).expect("frozen frontier"));
    let v1_complete = StoredContractMigrationJournalV1::new(
        database_id(),
        completed_op,
        ContractMigrationInputHash::from_bytes([0x55; 32]),
        artifacts,
        ContractMigrationJournalStepV1::Complete,
        MigrationScanCursor::start(),
        0,
        0,
        1,
        frozen,
        Vec::new(),
        None,
    )
    .expect("complete v1 journal");
    let v2_leftover =
        StoredContractMigrationJournalV2::new(StoredContractMigrationJournalV2Parts {
            database_id: database_id(),
            operation_id: completed_op,
            input_hash: ContractMigrationInputHash::from_bytes([0x55; 32]),
            artifacts,
            online_phase: OnlineMigrationPhaseV1::CuttingOver,
            step: ContractMigrationJournalStepV1::ReadyForCutover,
            source_hold_id: None,
            cursor: MigrationScanCursor::start(),
            checked_rows: 0,
            changed_rows: 0,
            batch_count: 1,
            delta_commits_applied: 0,
            frozen_application_frontier: frozen,
            required_projections: Vec::new(),
            witness: IncrementalMigrationWitnessV1::initial(None, 0, 0, 0),
            previous_hash: None,
        })
        .expect("leftover v2 journal");
    let cutover_sync = OnlineMigrationReplicationEventV1::Cutover(ContractMigrationCutoverV1::new(
        database_id(),
        completed_op,
        artifacts,
        AdministrationSequence::new(1).expect("admin seq"),
        frozen,
    ));
    {
        let database = Database::open(&path.0).expect("open raw");
        let write = database.begin_write().expect("write");
        {
            let mut table = write
                .open_table(TableDefinition::<&[u8], &[u8]>::new(
                    "contract_migration_journal",
                ))
                .expect("journal table");
            let v1_bytes =
                riffdb_storage_api::proto_codec::encode_contract_migration_journal_v1(&v1_complete)
                    .expect("encode v1");
            table
                .insert(completed_op.into_bytes().as_slice(), v1_bytes.as_bytes())
                .expect("insert v1");
            let mut v2_key = [0_u8; 17];
            v2_key[0] = 0x67;
            v2_key[1..].copy_from_slice(&completed_op.into_bytes());
            let v2_bytes = v2_leftover.encode_canonical().expect("encode v2");
            table
                .insert(v2_key.as_slice(), v2_bytes.as_slice())
                .expect("insert v2");
            let mut sync_key = [0_u8; 17];
            sync_key[0] = 0x68;
            sync_key[1..].copy_from_slice(&completed_op.into_bytes());
            let sync_bytes = cutover_sync.encode_canonical().expect("encode sync");
            table
                .insert(sync_key.as_slice(), sync_bytes.as_slice())
                .expect("insert sync");
        }
        write.commit().expect("commit completed migration rows");
    }

    let ports =
        open_operational_completed_fixture(RedbStore::open(&path.0).expect("open post-migration"));
    let step = ports
        .online_retention_step(sequences(1), sequences(256))
        .expect("retention step past completed migration");
    let OnlineRetentionStep::Advanced {
        through,
        sequences: pruned,
    } = step
    else {
        panic!("completed migration must not fence online retention, got {step:?}");
    };
    assert!(
        through > GROUP / 2 && pruned > 0,
        "retention must advance past the completed migration's historical frontier (through={through}, pruned={pruned})"
    );
    assert_pruned(&ports, 1);
    assert_pruned(&ports, GROUP / 2);
    drop(ports);
    assert_eq!(
        riffdb_storage_redb::RedbOfflineRetention::bind(&path.0)
            .status()
            .expect("retention status")
            .watermark_sequence,
        through,
    );
}

/// A database promoted from follower holds the previous primary's `Prepare`
/// with no receipt (`MIG-023`). That row pins retention at its anchor until
/// primary start-up replaces it with an `Abort`; then the lane advances.
// req: MIG-023, STO-031
#[test]
fn online_retention_is_released_when_an_unowned_migration_prepare_is_aborted() {
    use riffdb_storage_redb::{RedbMaintenanceStorage, RedbOnlineMigrationController};
    use riffdb_types::{
        ContractBundleHash, ContractMigrationInputHash, ContractMigrationOperationId,
        MigrationBundleHash,
    };
    let path = TestDatabasePath::new("online-retention-unowned-prepare");
    prepare_command_database(&path.0);
    let operation = ContractMigrationOperationId::from_unix_milliseconds_and_random(2, [0x24; 10])
        .expect("operation id");
    {
        let ports = open_operational_completed_fixture(
            RedbStore::open(&path.0).expect("open segmented source"),
        );
        let group = |group: u64| {
            (1..=GROUP)
                .map(|ordinal| command_fixture_at(group * GROUP + ordinal))
                .collect::<Vec<_>>()
        };
        commit_command_group(&ports, &group(0));
        // Anchored inside the history the lane would otherwise prune.
        ports
            .shared_ports()
            .emit_online_migration_prepare_v3(
                database_id(),
                operation,
                ContractMigrationInputHash::from_bytes([0x55; 32]),
                riffdb_storage_api::ContractMigrationArtifactsV1::new(
                    ContractBundleHash::from_bytes([0x66; 32]),
                    ContractBundleHash::from_bytes([0x77; 32]),
                    MigrationBundleHash::from_bytes([0x88; 32]),
                ),
                b"candidate",
                b"migration",
            )
            .expect("plant the replicated Prepare");
        for index in 1..GROUPS {
            commit_command_group(&ports, &group(index));
        }
    }
    {
        let database = Database::open(&path.0).expect("open delivery fixture");
        for sequence in 1..=GROUP * GROUPS {
            retention_deliver_outbox_status_at(&database, sequence);
        }
    }
    let backups = path.0.with_extension("backups");
    let ports = open_operational_completed_fixture(RedbStore::open(&path.0).expect("open source"));
    let (maintenance, _) =
        RedbMaintenanceStorage::open(&path.0, &backups).expect("open maintenance");
    let fenced = OnlineRetentionStep::Held(OnlineRetentionHold::Fenced(
        riffdb_storage_api::RetentionFenceBinding::StagedMigrationFrozenFrontier,
    ));
    // The anchor is commit `GROUP`; the next whole segment ends past it.
    let first = ports
        .online_retention_step(sequences(1), sequences(256))
        .expect("step below the anchor");
    let pinned = if first == fenced {
        first
    } else {
        ports
            .online_retention_step(sequences(1), sequences(256))
            .expect("step at the anchor")
    };
    assert_eq!(pinned, fenced, "the unowned Prepare pins retention");

    assert!(
        RedbOnlineMigrationController::reconcile_after_reopen(
            &maintenance,
            &ports.shared_ports(),
            &riffdb_storage_api::BackupBuildMetadataV1::new(
                "0.2.5",
                "abc1234",
                "1.88.0",
                1,
                vec![]
            )
            .expect("build metadata"),
        )
        .expect("reconcile after reopen")
        .is_none()
    );
    assert!(
        matches!(
            ports
                .online_retention_step(sequences(1), sequences(256))
                .expect("step after the abort"),
            OnlineRetentionStep::Advanced { through, .. } if through > GROUP
        ),
        "retention advances past the aborted migration's anchor"
    );
}

#[test]
fn online_retention_crash_child() {
    let Ok(mode) = std::env::var(ONLINE_RETENTION_CHILD_MODE) else {
        return;
    };
    let path = PathBuf::from(std::env::var_os(ONLINE_RETENTION_CHILD_PATH).expect("child path"));
    let controller = match mode.as_str() {
        "before-step-commit" => {
            RedbTestController::abort_before_commit(RedbTestOperation::OnlineRetentionStep)
        }
        "after-step-commit" => {
            RedbTestController::abort_after_commit(RedbTestOperation::OnlineRetentionStep)
        }
        _ => panic!("unknown online retention crash mode"),
    };
    let ports = open_operational_completed_fixture(
        RedbStore::open_with_test_controller(&path, controller).expect("open armed store"),
    );
    let _ = ports.online_retention_step(sequences(2 * GROUP), sequences(GROUP));
    panic!("the armed online retention step did not abort the process");
}

// req: STO-032, REC-001, REC-002
/// OBL-0182-5 proof (process arms; the riffdb-sim seeded schedules are in
/// `riffdb-sim`). A process killed immediately before or after one online
/// step's atomic transaction (its row deletes, tombstone append, watermark
/// advance, and first-step checkpoint deletion) reopens with a valid
/// watermark, a contiguous tombstone chain that ends at it, and allocator
/// agreement; repeated restart creates no command, event, outcome,
/// provenance, audit, projection, outbox, or allocator advance; and the lane
/// resumes to its target from wherever the crash left it.
#[test]
fn online_retention_crash_windows_recover_to_a_valid_watermark() {
    for (mode, expected_watermark) in [("before-step-commit", 0), ("after-step-commit", GROUP)] {
        let path = TestDatabasePath::new("online-retention-crash");
        let fixtures = prepare_segmented_history(&path.0, true);
        strip_checkpoint_meta(&path.0);
        complete_startup_pass(RedbStore::open(&path.0).expect("checkpoint pass"));
        let status = Command::new(std::env::current_exe().expect("current test executable"))
            .args(["--exact", "online_retention::online_retention_crash_child"])
            .env(ONLINE_RETENTION_CHILD_MODE, mode)
            .env(ONLINE_RETENTION_CHILD_PATH, &path.0)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("run online retention child");
        assert_child_aborted(status, mode);

        // Recover the journal before inspecting the engine checkpoint. A
        // fenced prune can be durable before its checkpoint materialization.
        drop(RedbStore::open(&path.0).expect("recover prune frame after kill"));
        // The step is one atomic transition: either wholly absent or present.
        let tombstones = retention_tombstones(&path.0);
        let watermark = tombstones
            .last()
            .map_or(0, |tombstone| tombstone.last_sequence());
        assert_eq!(watermark, expected_watermark, "{mode}");
        assert_eq!(
            retention_meta_present(&path.0, "validated_prefix_checkpoint/v1"),
            expected_watermark == 0,
            "{mode}: the checkpoint deletion is atomic with the first step"
        );
        let findings =
            collect_structural_findings(RedbStore::open(&path.0).expect("reopen after kill"));
        assert!(findings.is_empty(), "{mode}: {findings:?}");

        // Repeated restart advances nothing.
        let before =
            riffdb_storage_redb::benchmark_support::recovery_authority_snapshot_v1(&path.0)
                .expect("authority after first recovery");
        drop(open_operational_completed_fixture(
            RedbStore::open(&path.0).expect("second restart"),
        ));
        let after = riffdb_storage_redb::benchmark_support::recovery_authority_snapshot_v1(&path.0)
            .expect("authority after second restart");
        assert!(
            before.same_authority(&after),
            "{mode}: a repeated restart advanced authority"
        );

        // The lane resumes from the recovered watermark to its target.
        let ports =
            open_operational_completed_fixture(RedbStore::open(&path.0).expect("resume lane"));
        let mut through = expected_watermark;
        loop {
            match ports
                .online_retention_step(sequences(2 * GROUP), sequences(GROUP))
                .expect("resumed step")
            {
                OnlineRetentionStep::Advanced { through: next, .. } => {
                    assert_eq!(next, through + GROUP, "{mode}: contiguous resume");
                    through = next;
                }
                OnlineRetentionStep::Held(OnlineRetentionHold::TargetReached) => break,
                other => panic!("{mode}: unexpected resume outcome {other:?}"),
            }
        }
        assert_eq!(through, 2 * GROUP, "{mode}");
        assert_found(&ports, &fixtures[0]);
        assert_pruned(&ports, 2 * GROUP);
    }
}

// req: STO-032
/// ADR-0085 Amendment 2 keeps a pruned command's idempotency, provenance,
/// and audit views. The prune materializes them, and must also remove the
/// ADR-0165 locator rows that still named the deleted segment: lookups read
/// the locator first, so before this an idempotent retry of any pruned
/// command failed closed as corruption. Offline and online share the path.
#[test]
fn a_pruned_command_still_answers_its_idempotent_retry() {
    let path = TestDatabasePath::new("retention-pruned-idempotent-retry");
    let fixtures = prepare_segmented_history(&path.0, true);
    let retention = riffdb_storage_redb::RedbOfflineRetention::bind(&path.0);
    retention
        .add_hold("retry-cap", GROUP, "prune one segment")
        .expect("install hold");
    retention.prune_to(GROUP).expect("offline prune");
    let ports = open_operational(RedbStore::open(&path.0).expect("reopen pruned"));
    assert_found(&ports, &fixtures[0]);
    assert_found(
        &ports,
        &fixtures[usize::try_from(GROUP - 1).expect("index")],
    );
    assert_pruned(&ports, 1);
    drop(ports);
    assert!(
        collect_structural_findings(RedbStore::open(&path.0).expect("validate")).is_empty(),
        "removing the pruned locators keeps the database structurally valid"
    );
}

/// Asserts a commit scan starting at or below `watermark` is typed pruned and
/// one starting above it reads the retained history.
fn assert_scans_classify_pruned_history(
    reader: &impl riffdb_storage_api::AuthoritativeScanReader,
    watermark: u64,
) {
    use riffdb_storage_api::{CommitScanRequest, StorageScanLimit};
    let limit = StorageScanLimit::new(4).expect("scan limit");
    for request in [
        CommitScanRequest::initial(limit),
        CommitScanRequest::initial_after(CommitSequence::new(watermark - 1).expect("after"), limit),
    ] {
        assert_eq!(
            reader
                .scan_commits(request)
                .expect_err("a scan into pruned history is refused")
                .kind(),
            riffdb_storage_api::StorageErrorKind::HistoryPruned
        );
    }
    let page = reader
        .scan_commits(CommitScanRequest::initial_after(
            CommitSequence::new(watermark).expect("after"),
            limit,
        ))
        .expect("a scan from the watermark reads retained history");
    assert_eq!(
        page.records()[0].value().commit_sequence(),
        CommitSequence::new(watermark + 1).expect("first retained")
    );
}

// req: STO-032
/// A commit scan that starts in pruned history is typed `HistoryPruned`, as
/// a point read is, whether the prefix was pruned online or offline, and
/// through the live reader or an owned snapshot.
#[test]
fn commit_scans_into_pruned_history_are_typed_pruned() {
    use riffdb_storage_api::OwnedSnapshotReader;
    let path = TestDatabasePath::new("online-retention-scan-pruned");
    prepare_segmented_history(&path.0, true);
    let ports = open_operational(RedbStore::open(&path.0).expect("open"));
    ports
        .online_retention_step(sequences(2 * GROUP), sequences(256))
        .expect("online step");
    assert_scans_classify_pruned_history(&ports, 2 * GROUP);
    let snapshot = ports.open_owned_snapshot().expect("owned snapshot");
    assert_scans_classify_pruned_history(&snapshot, 2 * GROUP);
    drop(snapshot);
    drop(ports);

    riffdb_storage_redb::RedbOfflineRetention::bind(&path.0)
        .prune_to(3 * GROUP)
        .expect("offline prune");
    let ports = open_operational(RedbStore::open(&path.0).expect("reopen"));
    assert_scans_classify_pruned_history(&ports, 3 * GROUP);
}

fn replay_audit_pair(
    seed: u8,
    link: ServiceAuditLinkV1,
) -> (ServiceAuditAppendIntentV1, ServiceAuditAppendIntentV1) {
    let request = RequestId::from_bytes(uuid_bytes(seed)).expect("replay request ID");
    let intent = |seconds, phase, link| {
        ServiceAuditAppendIntentV1::new(
            request,
            Timestamp::new(seconds, 0).expect("audit timestamp"),
            ServiceOperationV1::ExecuteCommand,
            phase,
            catalog_principal(),
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::empty(),
            None,
            link,
        )
        .expect("replay audit")
    };
    (
        intent(
            1_700_000_020,
            ServiceAuditPhaseV1::Started,
            ServiceAuditLinkV1::None,
        ),
        intent(1_700_000_021, ServiceAuditPhaseV1::Succeeded, link),
    )
}

// req: STO-032
/// A pruned command keeps its outcome and provenance (ADR-0085 Amendment 2),
/// so a replay of it stays auditable: its succeeded audit may link the pruned
/// commit, proven by the retained provenance row, on both the direct and the
/// journaled audit paths. A link whose provenance does not match stays a
/// refused append. The command's events are typed pruned.
#[test]
fn a_pruned_command_replay_audit_links_its_retained_provenance() {
    use riffdb_storage_api::{AuthoritativePointReader, ServiceAuditGroupAppend};
    let path = TestDatabasePath::new("online-retention-replay-audit");
    let fixtures = prepare_segmented_history(&path.0, true);
    let mut ports = open_operational(RedbStore::open(&path.0).expect("open"));
    ports
        .online_retention_step(sequences(2 * GROUP), sequences(256))
        .expect("online step");
    let pruned = &fixtures[0];
    assert!(
        ports
            .read_stored_outcome(pruned.pending.identity())
            .expect("retained outcome")
            .is_some()
    );
    assert!(
        ports
            .read_provenance(pruned.records.provenance().provenance_id())
            .expect("retained provenance")
            .is_some()
    );
    assert_eq!(
        ports
            .read_durable_event(pruned.records.events()[0].event_id())
            .expect_err("pruned event")
            .kind(),
        riffdb_storage_api::StorageErrorKind::HistoryPruned
    );
    let link = |fixture: &CommandFixture| ServiceAuditLinkV1::Command {
        commit_sequence: pruned.records.commit().commit_sequence(),
        provenance_id: fixture.records.provenance().provenance_id(),
    };

    let (started, terminal) = replay_audit_pair(0xb0, link(pruned));
    ports
        .append_service_audit_fused_pair(&started, &terminal)
        .expect("a pruned command's replay audit links its retained provenance");
    let (started, terminal) = replay_audit_pair(0xb1, link(pruned));
    for intent in [started, terminal] {
        match ports
            .submit_service_audit_group(&[intent])
            .expect("journaled replay audit")
        {
            ServiceAuditGroupAppend::Complete(_) => {}
            ServiceAuditGroupAppend::Submitted(fence) => {
                fence.wait().expect("journaled replay audit durable");
            }
        }
    }
    let (started, terminal) = replay_audit_pair(0xb2, link(&fixtures[1]));
    assert_eq!(
        ports
            .append_service_audit_fused_pair(&started, &terminal)
            .expect_err("a mismatched pruned link is refused")
            .kind(),
        riffdb_storage_api::StorageErrorKind::InvariantViolation
    );
    drop(ports);
    let findings = collect_structural_findings(RedbStore::open(&path.0).expect("reopen"));
    assert!(
        findings.is_empty(),
        "replay audits reopen clean: {findings:?}"
    );
}

// req: STO-031
/// The retention lane's checkpoint signal: a journal checkpoint finished by
/// any direct write releases a waiting lane at once, and a wait with no
/// checkpoint returns the unchanged count after its timeout.
#[test]
fn a_finished_journal_checkpoint_releases_a_waiting_retention_lane() {
    let path = TestDatabasePath::new("online-retention-checkpoint-signal");
    prepare_segmented_history(&path.0, true);
    let (controller, schedule) = RedbTestController::checkpoint_schedule();
    let ports = open_operational_completed_fixture(
        RedbStore::open_with_test_controller(&path.0, controller).expect("open live store"),
    );
    let lane = ports.online_retention_lane();
    let seen = lane.journal_checkpoints_finished();
    assert_eq!(
        lane.wait_for_journal_checkpoint(seen, std::time::Duration::from_millis(1)),
        seen,
        "no checkpoint, no release"
    );
    // Journaled commands and pruning stay in the suffix until a scheduled
    // checkpoint materializes them through the existing checkpoint worker.
    let batch = (1..=GROUP)
        .map(|ordinal| command_fixture_at(GROUPS * GROUP + ordinal))
        .collect::<Vec<_>>();
    fence_deferred_epoch(&ports, &batch);
    ports
        .online_retention_step(sequences(2 * GROUP), sequences(256))
        .expect("journaled prune step");
    assert_eq!(
        lane.journal_checkpoints_finished(),
        seen,
        "pruning does not drain the command suffix"
    );
    schedule.arm(riffdb_storage_redb::RedbCheckpointTestPoint::Materialized);
    schedule.request_checkpoint();
    drop(
        ports
            .begin_deferred_command_epoch()
            .expect("start checkpoint"),
    );
    schedule.wait(riffdb_storage_redb::RedbCheckpointTestPoint::Materialized);
    schedule.release(riffdb_storage_redb::RedbCheckpointTestPoint::Materialized);
    drop(
        ports
            .begin_deferred_command_epoch()
            .expect("install checkpoint"),
    );
    let after = lane.wait_for_journal_checkpoint(seen, std::time::Duration::from_secs(5));
    assert!(after > seen, "the installed checkpoint releases the lane");
}

// req: STO-031, MIG-021
/// Regression: `CatalogRepository::read_active_catalog` (used by the online
/// migration driver's `reconstruct_online_plan`) and
/// `QueryModuleRepository::read_active_query_module` must read physical `AUDIT`
/// rows and derived `COMMAND_LOCATORS` from the exact same pinned snapshot so
/// concurrent online retention pruning (which materializes pruned service
/// audits into `AUDIT` while deleting their locator rows) never tears two
/// snapshots into a false `CorruptData` / `ArtifactMismatch` failure.
#[test]
fn read_active_catalog_never_tears_across_concurrent_online_retention_prunes() {
    use riffdb_storage_api::{CatalogRepository, QueryModuleRepository};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let path = TestDatabasePath::new("online-retention-catalog-read-no-tear");
    prepare_command_database(&path.0);
    let total_groups: u64 = 48;
    let ports = open_operational_completed_fixture(
        RedbStore::open(&path.0).expect("open segmented source"),
    );
    for group in 0..total_groups {
        let batch = (1..=GROUP)
            .map(|ordinal| command_fixture_at(group * GROUP + ordinal))
            .collect::<Vec<_>>();
        commit_command_group(&ports, &batch);
    }
    drop(ports);
    let database = Database::open(&path.0).expect("open delivery fixture");
    for sequence in 1..=GROUP * total_groups {
        retention_deliver_outbox_status_at(&database, sequence);
    }
    drop(database);

    let ports =
        open_operational_completed_fixture(RedbStore::open(&path.0).expect("open live store"));
    let shared = ports.shared_ports();
    let active = shared
        .read_active_catalog()
        .expect("baseline active catalog")
        .expect("active catalog pointer");
    let lineage = active.lineage().clone();
    let version = active.contract_version();
    let bundle_hash = active.bundle_hash();

    let stop = Arc::new(AtomicBool::new(false));
    let reader_stop = Arc::clone(&stop);
    let reader_ports = shared.clone();
    let reader = std::thread::spawn(move || -> Result<usize, riffdb_storage_api::StorageError> {
        let mut reads = 0usize;
        while !reader_stop.load(Ordering::Acquire) {
            let ptr = reader_ports.read_active_catalog()?;
            assert_eq!(ptr.as_ref().map(|p| p.bundle_hash()), Some(bundle_hash));
            let _ = reader_ports.read_active_query_module(&lineage, version, bundle_hash)?;
            reads += 1;
        }
        Ok(reads)
    });

    let retain = sequences(GROUP);
    let mut advanced_steps = 0usize;
    while let OnlineRetentionStep::Advanced { .. } = ports
        .online_retention_step(retain, sequences(GROUP))
        .expect("online retention step")
    {
        advanced_steps += 1;
    }
    assert!(
        advanced_steps >= 40,
        "expected many prune steps to overlap concurrent catalog reads, got {advanced_steps}"
    );

    stop.store(true, Ordering::Release);
    let reads = reader
        .join()
        .expect("reader thread panicked")
        .expect("concurrent read_active_catalog / read_active_query_module must never tear into CorruptData during online retention");
    assert!(
        reads > 0,
        "reader must have executed concurrent catalog reads"
    );
}

// req: STO-031, MIG-021, MIG-022
/// Regression: `CatalogRepository::read_active_catalog` (polled every 25 ms by
/// the background source worker while holding its cutover `WriterTurn`) and
/// `QueryModuleRepository::read_active_query_module` must validate only the
/// O(1) administration tail and exact pointer/bundle links on a live store
/// rather than rescanning `1..=N` administration sequences on every call.
#[test]
fn read_active_catalog_and_query_module_stay_bounded_as_audit_history_grows() {
    use riffdb_storage_api::{CatalogRepository, QueryModuleRepository};
    use std::time::{Duration, Instant};

    let path = TestDatabasePath::new("online-retention-catalog-read-constant");
    prepare_command_database(&path.0);
    let ports = open_operational_completed_fixture(
        RedbStore::open(&path.0).expect("open segmented source"),
    );

    let first_batch = (1..=GROUP).map(command_fixture_at).collect::<Vec<_>>();
    commit_command_group(&ports, &first_batch);

    let shared = ports.shared_ports();
    let active = shared
        .read_active_catalog()
        .expect("baseline active catalog")
        .expect("active catalog pointer");
    let lineage = active.lineage().clone();
    let version = active.contract_version();
    let bundle_hash = active.bundle_hash();

    let measure_ten = || {
        let started = Instant::now();
        for _ in 0..10 {
            let ptr = shared
                .read_active_catalog()
                .expect("read active catalog")
                .expect("active pointer");
            assert_eq!(ptr.bundle_hash(), bundle_hash);
            let _ = shared
                .read_active_query_module(&lineage, version, bundle_hash)
                .expect("read active query module");
        }
        started.elapsed()
    };

    let small_elapsed = measure_ten();

    // Grow administration/command audit history by >128x.
    let extra_groups: u64 = 128;
    for group in 1..=extra_groups {
        let batch = (1..=GROUP)
            .map(|ordinal| command_fixture_at(group * GROUP + ordinal))
            .collect::<Vec<_>>();
        commit_command_group(&ports, &batch);
    }

    let large_elapsed = measure_ten();
    let ceiling = small_elapsed.max(Duration::from_millis(20)) * 10;
    assert!(
        large_elapsed <= ceiling,
        "read_active_catalog / read_active_query_module scaled with audit history instead of O(1): small={small_elapsed:?}, large={large_elapsed:?}, ceiling={ceiling:?}"
    );
}
