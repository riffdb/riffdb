//! Storage-boundary harness for the cutover proposal of `ADR-0380` decisions
//! 7, 8, 10 and 12: compose on a real source stage, the proposal sidecar and
//! receipt phases, the withdrawal sync row, and commit of the composed bytes
//! on a source stage and on a real follower stage, with a process kill at
//! each new durable edge.
//!
//! The follower is bootstrapped from the primary, receives the primary's
//! frames through `P` (the `Prepare` among them) and backfills its own stage,
//! exactly as an attached follower stages the migration.
// req: CQA-001, MIG-022, MIG-023
use super::*;

use riffdb_storage_api::{
    AuthoritativeTransactionV3, ChangelogAttributionV3, ChangelogFrameBindingV3, ChangelogFrameV3,
    ChangelogHistoryPointV3, ChangelogLineageV3, ComposedCutoverV1, CutoverHeldNoticeV1,
    OnlineMigrationPreparedMarkerV1, OnlineMigrationProposalSidecarV1,
    OnlineMigrationReplicationEventV1, OnlineMigrationWithdrawalReasonV1,
    ReplicationSourceHoldIdV1, StructuralEvidencePage,
};
use riffdb_storage_redb::{
    RedbBootstrapMaterializer, RedbBootstrapStage, RedbFollowerApplier, RedbFollowerStore,
    complete_interrupted_follower_online_migration_cutover_if_needed,
    discard_follower_online_migration_stage, discard_follower_prepared_marker,
    follower_online_migration_stage_path, follower_prepared_marker_path,
    publish_follower_online_migration_stage, read_follower_prepared_marker,
    read_online_migration_sync_event_fixture, snapshot_follower_for_online_migration,
    sweep_orphaned_follower_online_migration_stages,
};
use riffdb_types::LeadershipEpochV1;

const KILL_ROOT_ENV: &str = "RIFFDB_ONLINE_CUTOVER_KILL_ROOT";
const KILL_ACTION_ENV: &str = "RIFFDB_ONLINE_CUTOVER_KILL_ACTION";
/// The `test-fixtures` failpoint of the storage crate's cutover edges.
const KILL_EDGE_ENV: &str = "RIFFDB_ONLINE_CUTOVER_EDGE";

fn follower_inputs() -> StartupValidationInputs {
    let key = ReadableDigestKey::v1(DigestKeyId::new(1).unwrap());
    StartupValidationInputs::new(
        Timestamp::new(1_700_000_000, 0).unwrap(),
        ReadableCapabilityDigestInventory::new(vec![key]).unwrap(),
        ReadableIdempotencyDigestInventory::new(vec![key]).unwrap(),
    )
}

/// Opens a follower store through the complete structural walk.
pub(super) fn open_follower_applier(path: &Path) -> RedbFollowerApplier {
    let mut session = RedbFollowerStore::open(path)
        .unwrap()
        .begin_structural_evidence(follower_inputs())
        .unwrap();
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let end = loop {
        match session
            .read_structural_evidence(cursor, EvidencePageLimit::new(64).unwrap())
            .unwrap()
        {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(findings.is_empty(), "{findings:?}");
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_catalog, historical) = validate_catalog_history(&mut session).unwrap().into_parts();
    session
        .finish(end, historical)
        .unwrap()
        .into_parts()
        .3
        .into_follower_after_catalog_validation()
        .unwrap()
}

/// Bootstraps a follower at `path` from the primary's current history.
pub(super) fn bootstrap_follower(
    ports: &RedbOperationalPorts,
    path: &Path,
) -> ChangelogHistoryPointV3 {
    let mut build = ports
        .begin_replication_bootstrap_v3(
            &path.with_extension("source-transfer"),
            ReplicationSourceHoldIdV1::new([0x73; 16]).unwrap(),
        )
        .unwrap();
    while !build.advance().unwrap() {}
    let held = build.finish().unwrap();
    let manifest = held.manifest();
    let mut stage =
        RedbBootstrapStage::create(&path.with_extension("receiver-transfer"), manifest).unwrap();
    for ordinal in 1..=manifest.page_count() {
        stage
            .append(&held.read_page(ordinal).unwrap().encode().unwrap())
            .unwrap();
    }
    let mut materializer = RedbBootstrapMaterializer::create(
        &path.with_extension("candidate"),
        stage.into_materialization_input().unwrap(),
    )
    .unwrap();
    while materializer.copy_next_page().unwrap().is_some() {}
    materializer
        .finish(
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5b; 10])
                .unwrap(),
        )
        .unwrap()
        .validate(follower_inputs())
        .unwrap()
        .publish(path)
        .unwrap()
        .release_for_startup()
        .unwrap();
    manifest.fence().history().tail()
}

/// Ships the primary's receipts after `from` through exactly `through` to
/// the follower as one frame, and returns the follower's applied point.
pub(super) fn ship_frames_through(
    ports: &RedbOperationalPorts,
    follower: &Path,
    from: ChangelogHistoryPointV3,
    through: ChangelogHistoryPointV3,
) -> ChangelogHistoryPointV3 {
    let pin = ports.published_changelog_snapshot_v3().unwrap();
    let mut applier = open_follower_applier(follower);
    let lineage = applier.journal_tail_history().unwrap().lineage();
    let mut cursor = pin.changelog_receipts_v3(lineage, from).unwrap();
    let mut receipts = Vec::new();
    while let Some(receipt) = cursor.next_receipt().unwrap() {
        assert!(receipts.len() < 64, "bounded frame");
        let sequence = receipt.binding().sequence;
        receipts.push(receipt);
        if sequence == through.sequence() {
            break;
        }
    }
    drop(cursor);
    drop(pin);
    let frame = ChangelogFrameV3::new(
        ChangelogFrameBindingV3::new(
            lineage.database_id(),
            lineage.history_incarnation(),
            lineage.leadership_epoch().get(),
            lineage.catalog_digest(),
            from.history_hash(),
        )
        .unwrap(),
        receipts,
    )
    .unwrap()
    .encode()
    .unwrap();
    let applied = applier.apply_frame(&frame).unwrap();
    let _ = applier.acknowledge_durable_position().unwrap();
    applied
}

pub(super) fn backfill_to_ready(
    stage: &mut RedbContractMigrationStage,
) -> ContractMigrationValidationDigest {
    let f = fixtures();
    for _ in 0..64 {
        let (done, digest) = drive_one_backfill_step(&f.plan, stage).expect("drive backfill");
        if done {
            return digest;
        }
    }
    panic!("backfill did not finish within its bound");
}

pub(super) fn migration_cutover(digest: ContractMigrationValidationDigest) -> MigrationCutover {
    let f = fixtures();
    MigrationCutover::new(
        f.plan.parent_bundle_hash(),
        f.plan.candidate().to_stored().expect("candidate stored"),
        f.plan.migration_bundle_hash(),
        vec![],
        f.plan.parent_lineage_hashes().to_vec(),
        digest,
    )
    .with_serving_floor_preservation(f.plan.preserves_serving_floor(), f_migration_bytes())
}

/// Where one harness keeps its primary, backups and follower.
pub(super) struct Layout {
    pub(super) database: PathBuf,
    pub(super) backups: PathBuf,
    pub(super) follower: PathBuf,
}

impl Layout {
    pub(super) fn under(directory: &Path) -> Self {
        Self {
            database: directory.join("database.redb"),
            backups: directory.join("backups"),
            follower: directory.join("follower.redb"),
        }
    }

    pub(super) fn maintenance(&self) -> RedbMaintenanceStorage {
        RedbMaintenanceStorage::open(&self.database, &self.backups)
            .expect("open maintenance")
            .0
    }

    pub(super) fn source_stage(
        &self,
        maintenance: &RedbMaintenanceStorage,
    ) -> RedbContractMigrationStage {
        RedbOnlineMigrationController::open_stage(
            maintenance,
            harness_operation(),
            RedbCommitProfile::Standard,
        )
        .expect("open source stage")
    }

    /// Opens the follower's stage for the `Prepare` its live `store` holds.
    pub(super) fn follower_stage(
        &self,
        anchor: ChangelogHistoryPointV3,
        store: &RedbFollowerApplier,
    ) -> RedbContractMigrationStage {
        let prepare = store
            .read_online_migration_prepare_sync(harness_operation())
            .expect("read the follower's sync row")
            .expect("the follower received the Prepare");
        let stage = follower_online_migration_stage_path(&self.follower, harness_operation());
        RedbContractMigrationStage::open_follower_online(
            RedbFollowerStore::open(&stage).expect("open follower stage store"),
            &prepare,
            anchor,
        )
        .expect("open follower stage")
    }
}

pub(super) fn harness_operation() -> ContractMigrationOperationId {
    operation_id(0x53)
}

/// What a built harness knows: `P`, and the validation digest of its stages.
pub(super) struct Built {
    pub(super) baseline: ChangelogHistoryPointV3,
    pub(super) predecessor: ChangelogHistoryPointV3,
    pub(super) digest: ContractMigrationValidationDigest,
}

/// Builds a primary with rows, a follower bootstrapped from it, an online
/// migration whose source stage is ready in `CatchingUp`, the follower at
/// `P` with its own ready stage, and closes everything. The primary's open
/// ports are returned when `keep_ports` asks for them.
pub(super) fn build_harness(
    layout: &Layout,
    keep_ports: bool,
) -> (Built, Option<RedbOperationalPorts>) {
    let f = fixtures();
    initialize_and_activate_v1(&layout.database, primary_database_id());
    let ports = open_operational_standard(&layout.database, primary_database_id());
    commit_v1_rows(&ports, 1..=5);
    let baseline = bootstrap_follower(&ports, &layout.follower);

    let shared = ports.shared_ports();
    let maintenance = layout.maintenance();
    let _ = RedbOnlineMigrationController::accept_and_snapshot(
        &maintenance,
        &shared,
        &build_online_receipt(primary_database_id(), harness_operation()),
        &f.candidate_bytes,
        &f.migration_bytes,
        &build_metadata(),
    )
    .expect("accept and snapshot");
    let (predecessor, digest) = {
        let mut stage = layout.source_stage(&maintenance);
        let digest = backfill_to_ready(&mut stage);
        let predecessor = stage.stage_v3_history().unwrap().unwrap().tail();
        (predecessor, digest)
    };
    let _ = RedbOnlineMigrationController::transition_phase(
        &maintenance,
        harness_operation(),
        OnlineMigrationPhaseV1::CatchingUp,
    )
    .expect("CatchingUp");

    // The follower receives every frame through `P`, then stages.
    let applied = ship_frames_through(&ports, &layout.follower, baseline, predecessor);
    assert_eq!(applied, predecessor, "the follower is exactly at P");
    let _ = snapshot_follower_for_online_migration(&layout.follower, harness_operation())
        .expect("snapshot follower stage");
    {
        let store = open_follower_applier(&layout.follower);
        let mut stage = layout.follower_stage(predecessor, &store);
        assert_eq!(backfill_to_ready(&mut stage), digest);
        assert_eq!(
            stage.stage_v3_history().unwrap().unwrap().tail(),
            predecessor
        );
    }
    let ports = if keep_ports {
        Some(ports)
    } else {
        let _ = ports.complete_graceful_close();
        None
    };
    (
        Built {
            baseline,
            predecessor,
            digest,
        },
        ports,
    )
}

/// The logical state of a stage that compose must leave unchanged.
pub(super) fn stage_state(
    stage: &RedbContractMigrationStage,
) -> (
    riffdb_storage_api::ChangelogHistoryStateV3,
    Option<riffdb_storage_api::StoredContractMigrationJournalV2>,
) {
    (
        stage.stage_v3_history().unwrap().unwrap(),
        stage.durable_online_journal().unwrap(),
    )
}

pub(super) fn sidecar(maintenance: &RedbMaintenanceStorage) -> OnlineMigrationProposalSidecarV1 {
    let path = maintenance.online_contract_migration_proposal_sidecar_path(harness_operation());
    OnlineMigrationProposalSidecarV1::decode_canonical(&std::fs::read(path).expect("sidecar"))
        .expect("sidecar decodes")
}

pub(super) fn receipt(maintenance: &RedbMaintenanceStorage) -> OnlineContractMigrationReceiptV1 {
    maintenance
        .read_online_contract_migration_receipt(harness_operation())
        .unwrap()
        .expect("receipt")
}

pub(super) fn marker(
    composed: &ComposedCutoverV1,
    attempt: u64,
    stage: &RedbContractMigrationStage,
) -> OnlineMigrationPreparedMarkerV1 {
    let lineage = stage.stage_v3_history().unwrap().unwrap().lineage();
    OnlineMigrationPreparedMarkerV1::new(
        harness_operation(),
        lineage,
        lineage.leadership_epoch(),
        NonZeroU64::new(attempt).unwrap(),
        composed.clone(),
    )
    .unwrap()
}

// req: CQA-001
#[test]
fn a_composed_and_withdrawn_cutover_leaves_the_stage_ready_and_commit_applies_the_same_bytes() {
    let root = TestRoot::new("cutover-compose-commit");
    let layout = Layout::under(&root.0);
    let (built, ports) = build_harness(&layout, true);
    let ports = ports.expect("ports kept");
    let shared = ports.shared_ports();
    let maintenance = layout.maintenance();
    let cutover = migration_cutover(built.digest);

    // A twin of the ready source stage finalizes the way a cutover does
    // today; its position is the one compose must reproduce.
    let twin = root.join("twin");
    std::fs::create_dir_all(&twin).unwrap();
    let stage_path = maintenance
        .online_contract_migration_stage_path(harness_operation())
        .unwrap();
    let twin_stage_path = twin.join("stage.redb");
    copy_store_files(&stage_path, &twin_stage_path);

    // Compose any number of times: the stage is unchanged and still ready.
    let stage = layout.source_stage(&maintenance);
    let before = stage_state(&stage);
    assert!(before.1.is_some(), "the journal row is present");
    let first = stage.compose_cutover(&cutover).expect("compose");
    assert_eq!(first.predecessor(), built.predecessor);
    for _ in 0..3 {
        let again = stage.compose_cutover(&cutover).expect("compose again");
        assert_eq!(again.encoded(), first.encoded(), "compose is deterministic");
        assert_eq!(stage_state(&stage), before, "compose changed the stage");
    }
    assert_eq!(
        stage
            .migration_journal_step(fixtures().plan.migration_bundle_hash())
            .unwrap(),
        Some(ContractMigrationJournalStepV1::ReadyForCutover)
    );
    assert_eq!(
        first.position().sequence(),
        built.predecessor.sequence().checked_next().unwrap()
    );

    // Propose attempt 1, then withdraw it: the withdrawal is a standalone
    // ContractMigrationBatch transaction on the primary, outside any batch,
    // and the stage is still at P and ready.
    let (proposed, composed) = RedbOnlineMigrationController::propose_cutover(
        &maintenance,
        &stage,
        harness_operation(),
        &cutover,
    )
    .expect("propose");
    assert_eq!(proposed.current_phase(), OnlineMigrationPhaseV1::Proposed);
    assert_eq!(proposed.proposal_attempt(), NonZeroU64::new(1));
    assert_eq!(composed.encoded(), first.encoded());
    assert_eq!(sidecar(&maintenance).cutover().encoded(), first.encoded());
    // Nothing commits a proposed cutover.
    assert!(
        RedbOnlineMigrationController::commit_activated_cutover(
            &maintenance,
            &stage,
            harness_operation(),
            &[],
        )
        .is_err()
    );
    let withdrawn = RedbOnlineMigrationController::withdraw_cutover(
        &maintenance,
        &shared,
        harness_operation(),
        OnlineMigrationWithdrawalReasonV1::Deadline,
    )
    .expect("withdraw");
    assert_eq!(
        withdrawn.current_phase(),
        OnlineMigrationPhaseV1::CatchingUp
    );
    assert_eq!(
        withdrawn.last_withdrawal(),
        Some(OnlineMigrationWithdrawalReasonV1::Deadline)
    );
    assert_eq!(stage_state(&stage), before, "withdrawal changed the stage");
    // A withdrawn attempt is not withdrawn twice.
    assert!(
        !shared
            .emit_online_migration_withdrawal_v3(harness_operation(), NonZeroU64::MIN)
            .unwrap()
    );

    // Attempt 2: proposed, activated, committed from the sidecar.
    let (_, second) = RedbOnlineMigrationController::propose_cutover(
        &maintenance,
        &stage,
        harness_operation(),
        &cutover,
    )
    .expect("propose again");
    assert_eq!(second.encoded(), first.encoded());
    let activating =
        RedbOnlineMigrationController::activate_cutover(&maintenance, harness_operation())
            .expect("activate");
    assert_eq!(
        activating.current_phase(),
        OnlineMigrationPhaseV1::Activating
    );
    assert_eq!(activating.proposal_attempt(), NonZeroU64::new(2));
    let source_reached = RedbOnlineMigrationController::commit_activated_cutover(
        &maintenance,
        &stage,
        harness_operation(),
        &[],
    )
    .expect("commit on the source stage");
    assert_eq!(source_reached, first.position());
    let (history, journal) = stage_state(&stage);
    assert_eq!(history.tail(), first.position());
    assert!(journal.is_none(), "commit cleared the journal row");
    let stage_ports = stage.into_ports();
    let committed = {
        let pin = stage_ports.published_changelog_snapshot_v3().unwrap();
        let mut cursor = pin
            .changelog_receipts_v3(history.lineage(), built.predecessor)
            .unwrap();
        let receipt = cursor.next_receipt().unwrap().expect("C is in history");
        assert!(cursor.next_receipt().unwrap().is_none(), "C alone after P");
        receipt
    };
    assert_eq!(
        committed.encode().unwrap(),
        first.encoded(),
        "commit applied C's bytes"
    );
    drop(stage_ports);

    // The twin finalizes as today and reaches the same position.
    {
        let store =
            RedbStore::open_with_commit_profile(&twin_stage_path, RedbCommitProfile::Standard)
                .unwrap();
        let mut twin_stage = RedbContractMigrationStage::open_online(store, &receipt(&maintenance))
            .expect("open twin stage");
        twin_stage
            .finalize_migration(migration_cutover(built.digest))
            .expect("finalize twin");
        assert_eq!(
            twin_stage.stage_v3_history().unwrap().unwrap().tail(),
            first.position(),
            "compose and commit match finalize"
        );
    }

    // The follower: trial-apply and the marker leave its stage at P; a held
    // notice naming another attempt or another C is refused; the notice for
    // the held attempt commits C and reaches the same position.
    let store = open_follower_applier(&layout.follower);
    let follower = layout.follower_stage(built.predecessor, &store);
    let follower_before = stage_state(&follower);
    let prepared = marker(&first, 2, &follower);
    follower
        .prepare_follower_cutover(&store, &[], &prepared)
        .expect("prepare follower");
    assert_eq!(
        stage_state(&follower),
        follower_before,
        "prepare changed the stage"
    );
    assert_eq!(
        read_follower_prepared_marker(&layout.follower, harness_operation()).unwrap(),
        Some(prepared.clone())
    );
    for wrong in [
        CutoverHeldNoticeV1::new(harness_operation(), NonZeroU64::MIN, first.position()),
        CutoverHeldNoticeV1::new(
            harness_operation(),
            NonZeroU64::new(2).unwrap(),
            built.predecessor,
        ),
    ] {
        assert!(
            follower
                .commit_prepared_follower_cutover(&store, &[], &wrong)
                .is_err()
        );
        assert_eq!(stage_state(&follower), follower_before);
    }
    let follower_reached = follower
        .commit_prepared_follower_cutover(
            &store,
            &[],
            &CutoverHeldNoticeV1::new(
                harness_operation(),
                NonZeroU64::new(2).unwrap(),
                first.position(),
            ),
        )
        .expect("commit on the follower stage");
    assert_eq!(
        follower_reached,
        first.position(),
        "both stage kinds reach C"
    );
    let (follower_history, follower_journal) = stage_state(&follower);
    assert_eq!(follower_history.tail(), first.position());
    assert!(follower_journal.is_none());
    drop(follower);
    drop(store);

    // The withdrawal row on the primary is sync event format 2.
    let _ = ports.complete_graceful_close();
    drop(shared);
    drop(ports);
    match read_online_migration_sync_event_fixture(&layout.database, harness_operation())
        .unwrap()
        .expect("sync row")
    {
        OnlineMigrationReplicationEventV1::Prepare(prepare) => {
            assert_eq!(prepare.withdrawn_attempt(), NonZeroU64::new(1));
        }
        other => panic!("withdrawal row is {other:?}"),
    }
}

/// A membership change settles the open cutover first (ADR-0387 annex
/// 4.10): with none open it finds nothing; a `Proposed` attempt is withdrawn
/// with reason `MembershipChange` through the same withdrawal sync row,
/// leaving the stage ready; an `Activating` attempt is reported and left
/// exactly as it was, to be quorum-acknowledged by the caller.
// req: CPC-017
#[test]
fn a_membership_change_withdraws_a_proposed_cutover_and_reports_an_activating_one() {
    use riffdb_storage_redb::MembershipCutoverSettlement as Settlement;
    let root = TestRoot::new("cutover-membership-settle");
    let layout = Layout::under(&root.0);
    let (built, ports) = build_harness(&layout, true);
    let ports = ports.expect("ports kept");
    let shared = ports.shared_ports();
    let maintenance = layout.maintenance();
    let cutover = migration_cutover(built.digest);
    let settle =
        || RedbOnlineMigrationController::settle_for_membership_change(&maintenance, &shared);

    // CatchingUp: no attempt is open, and nothing changes.
    let catching_up = receipt(&maintenance);
    assert_eq!(settle().expect("settle"), Settlement::Settled);
    assert_eq!(receipt(&maintenance), catching_up);

    // Proposed: withdrawn for the membership change; the stage is at P.
    let stage = layout.source_stage(&maintenance);
    let before = stage_state(&stage);
    let _ = RedbOnlineMigrationController::propose_cutover(
        &maintenance,
        &stage,
        harness_operation(),
        &cutover,
    )
    .expect("propose");
    assert_eq!(settle().expect("settle"), Settlement::Withdrawn);
    let withdrawn = receipt(&maintenance);
    assert_eq!(
        withdrawn.current_phase(),
        OnlineMigrationPhaseV1::CatchingUp
    );
    assert_eq!(
        withdrawn.last_withdrawal(),
        Some(OnlineMigrationWithdrawalReasonV1::MembershipChange)
    );
    assert_eq!(stage_state(&stage), before, "withdrawal changed the stage");
    // The withdrawn attempt is not withdrawn twice, and settling again
    // finds nothing open.
    assert!(
        !shared
            .emit_online_migration_withdrawal_v3(harness_operation(), NonZeroU64::MIN)
            .unwrap()
    );
    assert_eq!(settle().expect("settle"), Settlement::Settled);

    // Activating: reported, and left exactly as it was.
    let _ = RedbOnlineMigrationController::propose_cutover(
        &maintenance,
        &stage,
        harness_operation(),
        &cutover,
    )
    .expect("propose again");
    let activating =
        RedbOnlineMigrationController::activate_cutover(&maintenance, harness_operation())
            .expect("activate");
    assert_eq!(settle().expect("settle"), Settlement::Activating);
    assert_eq!(receipt(&maintenance), activating);
    assert_eq!(stage_state(&stage), before);
    drop(stage);
    let _ = ports.complete_graceful_close();
}

/// Copies a closed or idle store and the files it owns to `to`.
pub(super) fn copy_store_files(from: &Path, to: &Path) {
    let from_name = from.file_name().unwrap().to_string_lossy().into_owned();
    let to_name = to.file_name().unwrap().to_string_lossy().into_owned();
    for entry in std::fs::read_dir(from.parent().unwrap()).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        if entry.file_type().unwrap().is_file() && name.starts_with(&from_name) {
            let suffix = &name[from_name.len()..];
            std::fs::copy(
                entry.path(),
                to.with_file_name(format!("{to_name}{suffix}")),
            )
            .unwrap();
        }
    }
}

// --- process kill at each new durable edge ---------------------------------

/// The durable edges, the action whose child reaches each, in order.
const KILL_EDGES: [(&str, &str); 7] = [
    ("sidecar-durable", "source"),
    ("receipt-proposed", "source"),
    ("receipt-activating", "source"),
    ("source-committed", "source"),
    ("withdrawal-committed", "withdraw"),
    ("marker-durable", "follower"),
    ("follower-committed", "follower"),
];

// The store flag of a `Proposed` cutover (`ADR-0380` decisions 5 and 12): an
// unheld writer is refused retryably and moves nothing, the attempt's
// withdrawal still commits as the transaction after `P` and clears the flag,
// and once a held attempt is `Activating` its withdrawal is refused too.
// req: CQA-004, CQA-005
#[test]
fn a_proposed_store_flag_refuses_unheld_writes_and_the_withdrawal_clears_it() {
    let root = TestRoot::new("cutover-proposed-flag");
    let layout = Layout::under(&root.0);
    let (built, ports) = build_harness(&layout, true);
    let ports = ports.expect("ports kept");
    let shared = ports.shared_ports();
    let maintenance = layout.maintenance();
    let cutover = migration_cutover(built.digest);
    let stage = layout.source_stage(&maintenance);

    let (_, composed) = RedbOnlineMigrationController::propose_cutover(
        &maintenance,
        &stage,
        harness_operation(),
        &cutover,
    )
    .expect("propose");
    shared.seal_for_cutover_proposal();
    let p = shared.changelog_history_tail_v3().expect("tail");
    assert_eq!(p, composed.predecessor());
    let refused = shared
        .record_application_commit_sequence_for_test(riffdb_types::CommitSequence::new(1).unwrap())
        .expect_err("an unheld writer meets the Proposed store flag");
    assert_eq!(
        refused.kind(),
        riffdb_storage_api::StorageErrorKind::Unavailable
    );
    assert_eq!(shared.changelog_history_tail_v3().expect("tail"), p);

    RedbOnlineMigrationController::withdraw_cutover(
        &maintenance,
        &shared,
        harness_operation(),
        OnlineMigrationWithdrawalReasonV1::Deadline,
    )
    .expect("the withdrawal commits past the Proposed flag");
    assert!(
        !shared.is_cutover_sealed(),
        "the withdrawal cleared the flag"
    );
    let after = shared.changelog_history_tail_v3().expect("tail");
    assert_eq!(
        after.sequence(),
        p.sequence().checked_next().unwrap(),
        "the withdrawal is the transaction after P"
    );
    // The same writer is no longer refused by the flag (this fixture write
    // is past the store's allocator, so storage rejects it on its merits).
    let readmitted = shared
        .record_application_commit_sequence_for_test(riffdb_types::CommitSequence::new(1).unwrap());
    assert!(
        !matches!(&readmitted, Err(error) if error.kind() == riffdb_storage_api::StorageErrorKind::Unavailable),
        "the cleared flag still refused a write: {readmitted:?}"
    );

    // A held attempt is Activating: its withdrawal is refused.
    let _second = RedbOnlineMigrationController::propose_cutover(
        &maintenance,
        &stage,
        harness_operation(),
        &cutover,
    )
    .expect("propose again");

    shared.seal_for_cutover_proposal();
    let p2 = shared.changelog_history_tail_v3().expect("tail");
    assert!(matches!(
        shared
            .seal_for_held_cutover(p2, || -> Result<(), ()> { Ok(()) })
            .expect("seal"),
        riffdb_storage_redb::CutoverSealOutcome::Sealed(Ok(()))
    ));
    assert!(
        shared
            .emit_online_migration_withdrawal_v3(harness_operation(), NonZeroU64::new(2).unwrap())
            .is_err(),
        "an Activating store refuses the withdrawal"
    );
    assert_eq!(shared.changelog_history_tail_v3().expect("tail"), p2);
    shared.release_cutover_seal();
}

#[test]
fn online_cutover_kill_child() {
    let Some(root) = std::env::var_os(KILL_ROOT_ENV) else {
        return;
    };
    let layout = Layout::under(Path::new(&root));
    let maintenance = layout.maintenance();
    let cutover = migration_cutover(ready_digest(&layout, &maintenance));
    match std::env::var(KILL_ACTION_ENV).as_deref() {
        Ok("source") => {
            let stage = layout.source_stage(&maintenance);
            let _ = RedbOnlineMigrationController::propose_cutover(
                &maintenance,
                &stage,
                harness_operation(),
                &cutover,
            )
            .unwrap();
            let _ =
                RedbOnlineMigrationController::activate_cutover(&maintenance, harness_operation())
                    .unwrap();
            let _ = RedbOnlineMigrationController::commit_activated_cutover(
                &maintenance,
                &stage,
                harness_operation(),
                &[],
            )
            .unwrap();
        }
        Ok("withdraw") => {
            let ports = open_operational_standard(&layout.database, primary_database_id());
            let stage = layout.source_stage(&maintenance);
            let _ = RedbOnlineMigrationController::propose_cutover(
                &maintenance,
                &stage,
                harness_operation(),
                &cutover,
            )
            .unwrap();
            let _ = RedbOnlineMigrationController::withdraw_cutover(
                &maintenance,
                &ports.shared_ports(),
                harness_operation(),
                OnlineMigrationWithdrawalReasonV1::Paused,
            )
            .unwrap();
        }
        Ok("follower") => {
            let composed = layout
                .source_stage(&maintenance)
                .compose_cutover(&cutover)
                .unwrap();
            let store = open_follower_applier(&layout.follower);
            let follower = layout.follower_stage(composed.predecessor(), &store);
            follower
                .prepare_follower_cutover(&store, &[], &marker(&composed, 1, &follower))
                .unwrap();
            let _ = follower
                .commit_prepared_follower_cutover(
                    &store,
                    &[],
                    &CutoverHeldNoticeV1::new(
                        harness_operation(),
                        NonZeroU64::MIN,
                        composed.position(),
                    ),
                )
                .unwrap();
        }
        other => panic!("unknown cutover kill action {other:?}"),
    }
    panic!("the armed cutover edge was not reached");
}

/// The validation digest of the ready source stage, read the way the
/// driver reads it.
pub(super) fn ready_digest(
    layout: &Layout,
    maintenance: &RedbMaintenanceStorage,
) -> ContractMigrationValidationDigest {
    let mut stage = layout.source_stage(maintenance);
    let (done, digest) = drive_one_backfill_step(&fixtures().plan, &mut stage).unwrap();
    assert!(done);
    digest
}

fn run_kill_child(root: &Path, action: &str, edge: &str) -> std::process::ExitStatus {
    Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("online_cutover_compose_commit::online_cutover_kill_child")
        .env(KILL_ROOT_ENV, root)
        .env(KILL_ACTION_ENV, action)
        .env(KILL_EDGE_ENV, edge)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap()
}

// req: CQA-001, MIG-022, MIG-023
#[cfg(unix)]
#[test]
fn a_process_killed_at_each_cutover_edge_reopens_whole_and_finishes() {
    use std::os::unix::process::ExitStatusExt as _;
    let root = TestRoot::new("cutover-kill");
    let template = root.join("template");
    std::fs::create_dir_all(&template).unwrap();
    let (built, _) = build_harness(&Layout::under(&template), false);
    let cutover = migration_cutover(built.digest);
    for (ordinal, (edge, action)) in KILL_EDGES.into_iter().enumerate() {
        let case = root.join(&format!("case-{ordinal}"));
        copy_directory(&template, &case);
        let status = run_kill_child(&case, action, edge);
        assert_eq!(
            status.signal(),
            Some(6),
            "{edge}: the child was killed at its edge"
        );
        let layout = Layout::under(&case);
        let maintenance = layout.maintenance();
        let reopened = receipt(&maintenance);
        match edge {
            "sidecar-durable" => {
                // The sidecar is durable and the receipt is not yet
                // proposed: the attempt is proposed afresh over it.
                assert_eq!(reopened.current_phase(), OnlineMigrationPhaseV1::CatchingUp);
                assert_eq!(sidecar(&maintenance).attempt(), NonZeroU64::MIN);
                let stage = layout.source_stage(&maintenance);
                assert_eq!(
                    stage.stage_v3_history().unwrap().unwrap().tail(),
                    built.predecessor
                );
                let (proposed, _) = RedbOnlineMigrationController::propose_cutover(
                    &maintenance,
                    &stage,
                    harness_operation(),
                    &cutover,
                )
                .expect("propose after the kill");
                assert_eq!(proposed.proposal_attempt(), Some(NonZeroU64::MIN));
            }
            "receipt-proposed" | "receipt-activating" => {
                let stage = layout.source_stage(&maintenance);
                assert_eq!(
                    stage.stage_v3_history().unwrap().unwrap().tail(),
                    built.predecessor
                );
                assert!(stage.durable_online_journal().unwrap().is_some());
                if edge == "receipt-proposed" {
                    assert_eq!(reopened.current_phase(), OnlineMigrationPhaseV1::Proposed);
                    let _ = RedbOnlineMigrationController::activate_cutover(
                        &maintenance,
                        harness_operation(),
                    )
                    .expect("activate after the kill");
                } else {
                    assert_eq!(reopened.current_phase(), OnlineMigrationPhaseV1::Activating);
                }
                let reached = RedbOnlineMigrationController::commit_activated_cutover(
                    &maintenance,
                    &stage,
                    harness_operation(),
                    &[],
                )
                .expect("commit after the kill");
                assert_eq!(reached, sidecar(&maintenance).cutover().position());
            }
            "source-committed" => {
                // C is whole on the stage: its active catalog is the
                // successor, so it no longer opens as a stage (decision 16),
                // and the sync row C writes is there.
                assert_eq!(reopened.current_phase(), OnlineMigrationPhaseV1::Activating);
                assert!(
                    RedbOnlineMigrationController::open_stage(
                        &maintenance,
                        harness_operation(),
                        RedbCommitProfile::Standard,
                    )
                    .is_err()
                );
                let stage_path = maintenance
                    .online_contract_migration_stage_path(harness_operation())
                    .unwrap();
                assert!(matches!(
                    read_online_migration_sync_event_fixture(&stage_path, harness_operation())
                        .unwrap(),
                    Some(OnlineMigrationReplicationEventV1::Cutover(_))
                ));
            }
            "withdrawal-committed" => {
                // The row is withdrawn and the receipt still proposed: the
                // withdrawal finishes without writing the row again.
                assert_eq!(reopened.current_phase(), OnlineMigrationPhaseV1::Proposed);
                let ports = open_operational_standard(&layout.database, primary_database_id());
                let shared = ports.shared_ports();
                let finished = RedbOnlineMigrationController::withdraw_cutover(
                    &maintenance,
                    &shared,
                    harness_operation(),
                    OnlineMigrationWithdrawalReasonV1::Restart,
                )
                .expect("withdraw after the kill");
                assert_eq!(finished.current_phase(), OnlineMigrationPhaseV1::CatchingUp);
                drop(shared);
                let _ = ports.complete_graceful_close();
                drop(ports);
                match read_online_migration_sync_event_fixture(
                    &layout.database,
                    harness_operation(),
                )
                .unwrap()
                .expect("sync row")
                {
                    OnlineMigrationReplicationEventV1::Prepare(prepare) => {
                        assert_eq!(prepare.withdrawn_attempt(), NonZeroU64::new(1));
                    }
                    other => panic!("withdrawal row is {other:?}"),
                }
            }
            "marker-durable" | "follower-committed" => {
                let composed = layout
                    .source_stage(&maintenance)
                    .compose_cutover(&cutover)
                    .unwrap();
                let marker = read_follower_prepared_marker(&layout.follower, harness_operation())
                    .unwrap()
                    .expect("the marker is durable");
                assert_eq!(marker.cutover().encoded(), composed.encoded());
                let stage_path =
                    follower_online_migration_stage_path(&layout.follower, harness_operation());
                if edge == "marker-durable" {
                    let store = open_follower_applier(&layout.follower);
                    let follower = layout.follower_stage(built.predecessor, &store);
                    assert_eq!(
                        follower.stage_v3_history().unwrap().unwrap().tail(),
                        built.predecessor
                    );
                    let reached = follower
                        .commit_prepared_follower_cutover(
                            &store,
                            &[],
                            &CutoverHeldNoticeV1::new(
                                harness_operation(),
                                NonZeroU64::MIN,
                                composed.position(),
                            ),
                        )
                        .expect("commit after the kill");
                    assert_eq!(reached, composed.position());
                } else {
                    let applier = open_follower_applier(&stage_path);
                    assert_eq!(
                        applier.journal_tail_history().unwrap().tail(),
                        composed.position()
                    );
                }
            }
            other => panic!("unlisted edge {other}"),
        }
    }
}

// --- review fixes: the follower at P, the marker's place, commit guards ----

/// Ships every primary receipt after `from` to the follower as one frame and
/// returns the follower's applied point.
pub(super) fn ship_all_after(
    ports: &RedbOperationalPorts,
    follower: &Path,
    from: ChangelogHistoryPointV3,
) -> ChangelogHistoryPointV3 {
    let pin = ports.published_changelog_snapshot_v3().unwrap();
    let lineage = open_follower_applier(follower)
        .journal_tail_history()
        .unwrap()
        .lineage();
    let mut cursor = pin.changelog_receipts_v3(lineage, from).unwrap();
    let mut last = None;
    for _ in 0..64 {
        let Some(receipt) = cursor.next_receipt().unwrap() else {
            break;
        };
        last = Some(ChangelogHistoryPointV3::new(
            receipt.binding().sequence,
            receipt.history_hash().unwrap(),
            receipt.binding().covered_frontier,
        ));
    }
    drop(cursor);
    drop(pin);
    ship_frames_through(ports, follower, from, last.expect("a transaction after P"))
}

// req: CQA-001, MIG-023
#[test]
fn a_follower_store_past_p_or_on_another_lineage_is_refused_by_prepare_and_commit() {
    let root = TestRoot::new("cutover-follower-at-p");
    let layout = Layout::under(&root.0);
    let (built, ports) = build_harness(&layout, true);
    let ports = ports.expect("ports kept");
    let maintenance = layout.maintenance();
    let composed = layout
        .source_stage(&maintenance)
        .compose_cutover(&migration_cutover(built.digest))
        .expect("compose");
    let notice =
        CutoverHeldNoticeV1::new(harness_operation(), NonZeroU64::MIN, composed.position());

    {
        let store = open_follower_applier(&layout.follower);
        let follower = layout.follower_stage(built.predecessor, &store);
        // A marker under another primary epoch's lineage is refused.
        let lineage = follower.stage_v3_history().unwrap().unwrap().lineage();
        let other = ChangelogLineageV3::new_with_catalog(
            lineage.database_id(),
            lineage.history_incarnation(),
            LeadershipEpochV1::new(lineage.leadership_epoch().get() + 1).unwrap(),
            lineage.catalog_digest(),
        )
        .unwrap();
        let foreign = OnlineMigrationPreparedMarkerV1::new(
            harness_operation(),
            other,
            other.leadership_epoch(),
            NonZeroU64::MIN,
            composed.clone(),
        )
        .unwrap();
        assert!(
            follower
                .prepare_follower_cutover(&store, &[], &foreign)
                .is_err()
        );
        assert!(
            read_follower_prepared_marker(&layout.follower, harness_operation())
                .unwrap()
                .is_none()
        );
        // With the store at P, prepare succeeds.
        follower
            .prepare_follower_cutover(&store, &[], &marker(&composed, 1, &follower))
            .expect("prepare at P");
    }

    // The store applies one more primary transaction after P; the stage
    // is still at P, and renaming it over the store would lose it.
    commit_v1_rows(&ports, 6..=6);
    let past = ship_all_after(&ports, &layout.follower, built.predecessor);
    assert!(past.sequence() > built.predecessor.sequence());
    let store = open_follower_applier(&layout.follower);
    let follower = layout.follower_stage(built.predecessor, &store);
    assert_eq!(store.journal_tail_history().unwrap().tail(), past);
    let before = stage_state(&follower);
    assert!(
        follower
            .prepare_follower_cutover(&store, &[], &marker(&composed, 1, &follower))
            .is_err(),
        "prepare accepted a store past P"
    );
    assert!(
        follower
            .commit_prepared_follower_cutover(&store, &[], &notice)
            .is_err(),
        "commit accepted a store past P"
    );
    assert_eq!(stage_state(&follower), before);
    drop(follower);
    drop(store);
    let _ = ports.complete_graceful_close();
}

// req: CQA-001, MIG-023
#[test]
fn a_committed_follower_marker_survives_publication_and_the_startup_sweeps() {
    let root = TestRoot::new("cutover-marker-survives");
    let layout = Layout::under(&root.0);
    let (built, _) = build_harness(&layout, false);
    let maintenance = layout.maintenance();
    let composed = layout
        .source_stage(&maintenance)
        .compose_cutover(&migration_cutover(built.digest))
        .expect("compose");
    let store = open_follower_applier(&layout.follower);
    let follower = layout.follower_stage(built.predecessor, &store);
    let prepared = marker(&composed, 1, &follower);
    follower
        .prepare_follower_cutover(&store, &[], &prepared)
        .expect("prepare");
    let reached = follower
        .commit_prepared_follower_cutover(
            &store,
            &[],
            &CutoverHeldNoticeV1::new(harness_operation(), NonZeroU64::MIN, composed.position()),
        )
        .expect("commit");
    follower
        .checkpoint_for_cutover()
        .expect("checkpoint the stage");
    drop(follower.into_ports());
    store.close().expect("close the follower store");
    publish_follower_online_migration_stage(&layout.follower, harness_operation())
        .expect("publish the stage over the store");

    // Start-up: interrupted-cutover completion, the stale-stage sweep with
    // no active Prepare (as start-up after C and promotion run it), an
    // explicit discard of the operation's stage, and the reopen.
    let _ = complete_interrupted_follower_online_migration_cutover_if_needed(&layout.follower)
        .expect("complete an interrupted cutover");
    sweep_orphaned_follower_online_migration_stages(&layout.follower, &[])
        .expect("sweep stale stages");
    discard_follower_online_migration_stage(&layout.follower, harness_operation())
        .expect("discard the stage");
    let reopened = open_follower_applier(&layout.follower);
    assert_eq!(reopened.journal_tail_history().unwrap().tail(), reached);
    // The cutover commit recorded the acknowledged point with the applied
    // one, so the swap needs no second transaction (ADR-0415 decision 3).
    assert_eq!(reopened.recorded_acknowledgement().unwrap(), Some(reached));
    drop(reopened);
    assert_eq!(
        read_follower_prepared_marker(&layout.follower, harness_operation()).unwrap(),
        Some(prepared),
        "a sweep removed the committed follower's marker"
    );
    // Only the explicit discard removes it.
    discard_follower_prepared_marker(&layout.follower, harness_operation()).unwrap();
    assert!(
        read_follower_prepared_marker(&layout.follower, harness_operation())
            .unwrap()
            .is_none()
    );
}

// req: CQA-001, MIG-022
#[test]
fn commit_refuses_another_attempts_sidecar_a_stale_predecessor_and_a_foreign_stage() {
    let root = TestRoot::new("cutover-commit-guards");
    let layout = Layout::under(&root.0);
    let (built, ports) = build_harness(&layout, true);
    let ports = ports.expect("ports kept");
    let shared = ports.shared_ports();
    let maintenance = layout.maintenance();
    let cutover = migration_cutover(built.digest);
    let operation = harness_operation();
    let sidecar_path = maintenance.online_contract_migration_proposal_sidecar_path(operation);

    // A copy of the stage at another path is not the operation's stage.
    let stage_path = maintenance
        .online_contract_migration_stage_path(operation)
        .unwrap();
    let twin_dir = root.join("twin");
    std::fs::create_dir_all(&twin_dir).unwrap();
    let twin_path = twin_dir.join("stage.redb");
    copy_store_files(&stage_path, &twin_path);
    let twin = RedbContractMigrationStage::open_online(
        RedbStore::open_with_commit_profile(&twin_path, RedbCommitProfile::Standard).unwrap(),
        &receipt(&maintenance),
    )
    .expect("open the copy");
    assert!(
        RedbOnlineMigrationController::propose_cutover(&maintenance, &twin, operation, &cutover)
            .is_err()
    );
    assert_eq!(
        receipt(&maintenance).current_phase(),
        OnlineMigrationPhaseV1::CatchingUp
    );
    assert!(!sidecar_path.exists());

    let stage = layout.source_stage(&maintenance);
    let before = stage_state(&stage);
    let _ =
        RedbOnlineMigrationController::propose_cutover(&maintenance, &stage, operation, &cutover)
            .expect("propose attempt 1");
    let first_attempt = std::fs::read(&sidecar_path).unwrap();
    // Start-up reconciliation withdraws a proposed receipt (decision 16).
    let withdrawn = RedbOnlineMigrationController::reconcile_after_reopen(
        &maintenance,
        &shared,
        &build_metadata(),
    )
    .expect("reconcile withdraws")
    .expect("receipt");
    assert_eq!(
        withdrawn.current_phase(),
        OnlineMigrationPhaseV1::CatchingUp
    );
    assert_eq!(
        withdrawn.last_withdrawal(),
        Some(OnlineMigrationWithdrawalReasonV1::Restart)
    );
    let (_, composed) =
        RedbOnlineMigrationController::propose_cutover(&maintenance, &stage, operation, &cutover)
            .expect("propose attempt 2");
    let second_attempt = std::fs::read(&sidecar_path).unwrap();
    let _ = RedbOnlineMigrationController::activate_cutover(&maintenance, operation)
        .expect("activate attempt 2");
    // An activating receipt over a database that is not yet the successor
    // is refused and changes nothing: start-up resolves it before the
    // predecessor opens.
    assert!(
        RedbOnlineMigrationController::reconcile_after_reopen(
            &maintenance,
            &shared,
            &build_metadata()
        )
        .is_err()
    );
    assert_eq!(
        receipt(&maintenance).current_phase(),
        OnlineMigrationPhaseV1::Activating
    );

    // Attempt 1's sidecar holds the same C, but not the held attempt.
    std::fs::write(&sidecar_path, &first_attempt).unwrap();
    assert!(
        RedbOnlineMigrationController::commit_activated_cutover(
            &maintenance,
            &stage,
            operation,
            &[]
        )
        .is_err(),
        "committed attempt 1's sidecar under the activating attempt 2"
    );
    assert_eq!(stage_state(&stage), before);

    // A C bound to a predecessor other than the stage's tail is refused.
    let stale = {
        let pin = ports.published_changelog_snapshot_v3().unwrap();
        let mut cursor = pin
            .changelog_receipts_v3(before.0.lineage(), built.baseline)
            .unwrap();
        let mut at_p = None;
        for _ in 0..64 {
            let Some(receipt) = cursor.next_receipt().unwrap() else {
                break;
            };
            if receipt.binding().sequence == built.predecessor.sequence() {
                at_p = Some(receipt);
                break;
            }
        }
        let source = at_p.expect("the transaction that reached P");
        let binding = source.binding();
        let earlier = ChangelogHistoryPointV3::new(
            binding.predecessor.unwrap(),
            binding.prior_history_hash,
            binding.predecessor_frontier,
        );
        let receipt = AuthoritativeTransactionV3::new(
            binding,
            ChangelogAttributionV3::ContractMigrationCutover,
            source.mutations().to_vec(),
        )
        .unwrap();
        OnlineMigrationProposalSidecarV1::new(
            primary_database_id(),
            operation,
            NonZeroU64::new(2).unwrap(),
            ComposedCutoverV1::from_receipt(earlier, receipt).unwrap(),
        )
        .unwrap()
        .encode_canonical()
        .unwrap()
    };
    std::fs::write(&sidecar_path, &stale).unwrap();
    assert!(
        RedbOnlineMigrationController::commit_activated_cutover(
            &maintenance,
            &stage,
            operation,
            &[]
        )
        .is_err(),
        "committed a C bound to an earlier predecessor"
    );
    assert_eq!(stage_state(&stage), before);

    // The held attempt's own sidecar, on a stage the operation did not
    // stage, is refused; on its stage it commits.
    std::fs::write(&sidecar_path, &second_attempt).unwrap();
    assert!(
        RedbOnlineMigrationController::commit_activated_cutover(
            &maintenance,
            &twin,
            operation,
            &[]
        )
        .is_err()
    );
    assert_eq!(stage_state(&twin), before);
    let reached = RedbOnlineMigrationController::commit_activated_cutover(
        &maintenance,
        &stage,
        operation,
        &[],
    )
    .expect("commit attempt 2");
    assert_eq!(reached, composed.position());
    drop(twin);
    drop(stage);
    drop(shared);
    let _ = ports.complete_graceful_close();
}

// req: CQA-001, MIG-023
#[test]
fn a_follower_stage_is_refused_with_another_followers_store_at_the_same_p() {
    let root = TestRoot::new("cutover-follower-path");
    let layout = Layout::under(&root.0);
    let (built, _) = build_harness(&layout, false);
    let maintenance = layout.maintenance();
    let composed = layout
        .source_stage(&maintenance)
        .compose_cutover(&migration_cutover(built.digest))
        .expect("compose");
    let notice =
        CutoverHeldNoticeV1::new(harness_operation(), NonZeroU64::MIN, composed.position());

    // Follower B is an exact copy of follower A's closed store: the same
    // lineage, at the same P, with no stage of its own.
    let other = root.join("other");
    std::fs::create_dir_all(&other).unwrap();
    let other_store_path = other.join("follower.redb");
    copy_store_files(&layout.follower, &other_store_path);
    let other_store = open_follower_applier(&other_store_path);
    assert_eq!(
        other_store.journal_tail_history().unwrap().tail(),
        built.predecessor
    );

    let store = open_follower_applier(&layout.follower);
    let follower = layout.follower_stage(built.predecessor, &store);
    assert_eq!(
        other_store.journal_tail_history().unwrap().lineage(),
        follower.stage_v3_history().unwrap().unwrap().lineage()
    );
    let prepared = marker(&composed, 1, &follower);
    let before = stage_state(&follower);
    assert!(
        follower
            .prepare_follower_cutover(&other_store, &[], &prepared)
            .is_err(),
        "prepared A's stage against B's store"
    );
    assert!(
        read_follower_prepared_marker(&other_store_path, harness_operation())
            .unwrap()
            .is_none()
    );
    // Even with A's marker present beside B's store, commit is refused.
    follower
        .prepare_follower_cutover(&store, &[], &prepared)
        .expect("prepare A against its own store");
    std::fs::copy(
        follower_prepared_marker_path(&layout.follower, harness_operation()),
        follower_prepared_marker_path(&other_store_path, harness_operation()),
    )
    .unwrap();
    assert!(
        follower
            .commit_prepared_follower_cutover(&other_store, &[], &notice)
            .is_err(),
        "committed A's stage against B's store"
    );
    assert_eq!(stage_state(&follower), before);
    // A's own store commits.
    assert_eq!(
        follower
            .commit_prepared_follower_cutover(&store, &[], &notice)
            .expect("commit A against its own store"),
        composed.position()
    );
}

// req: MIG-021, MIG-022, MIG-023
#[test]
fn follower_online_stage_open_and_resume_do_not_full_scan_retained_history() {
    let dir = tempfile::tempdir().expect("tempdir");
    let layout = Layout::under(dir.path());
    let (built, _ports) = build_harness(&layout, false);
    let store = open_follower_applier(&layout.follower);
    let prepare = store
        .read_online_migration_prepare_sync(harness_operation())
        .expect("read follower prepare sync")
        .expect("follower prepare sync present");
    // Re-snapshot and backfill the follower stage with Hardened profile, matching
    // production `follower_online_migration` so `try_resume_follower_online_migration_stage`
    // opens the stage without a Standard journal sidecar mismatch.
    let stage_path = snapshot_follower_for_online_migration(&layout.follower, harness_operation())
        .expect("re-snapshot follower stage");
    {
        let stage_store =
            RedbFollowerStore::open_with_commit_profile(&stage_path, RedbCommitProfile::Hardened)
                .expect("open hardened follower stage store");
        let mut stage = RedbContractMigrationStage::open_follower_online(
            stage_store,
            &prepare,
            built.predecessor,
        )
        .expect("open hardened follower stage");
        assert_eq!(backfill_to_ready(&mut stage), built.digest);
    }

    riffdb_storage_redb::reset_complete_history_validations_for_test();
    let stage_store =
        RedbFollowerStore::open_with_commit_profile(&stage_path, RedbCommitProfile::Hardened)
            .expect("reopen hardened follower stage store");
    let stage =
        RedbContractMigrationStage::open_follower_online(stage_store, &prepare, built.predecessor)
            .expect("reopen follower stage");
    let _history = stage
        .stage_v3_history()
        .expect("follower stage_v3_history")
        .expect("follower stage history");
    stage
        .validate_migration_stage_structure()
        .expect("follower validate_migration_stage_structure");
    drop(stage);

    let (_stage_path, resumed_tail) =
        riffdb_storage_redb::try_resume_follower_online_migration_stage(&layout.follower, &prepare)
            .expect("try_resume_follower_online_migration_stage")
            .expect("resumed follower stage");
    assert_eq!(resumed_tail, built.predecessor);
    assert_eq!(
        riffdb_storage_redb::complete_history_validations_for_test(),
        0,
        "follower online stage open, validation, and resume must perform zero O(N) full-history scans"
    );
}
