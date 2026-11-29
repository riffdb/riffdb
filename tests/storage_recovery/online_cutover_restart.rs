//! Storage-boundary restart rules for a primary whose cutover is `Proposed`
//! or `Activating` (`ADR-0380` decisions 6, 12 and 16): the write-ahead audit
//! log in the proposal sidecar and its torn-tail recovery, the withdrawal a
//! restart commits while `Proposed`, and the start-up resolution of an
//! `Activating` cutover before the predecessor is opened as a source, each
//! with a process kill at its durable edges.
// req: MIG-022, MIG-023, REP-005
use super::online_cutover_compose_commit::{
    Layout, build_harness, harness_operation, migration_cutover, receipt, sidecar, stage_state,
};
use super::*;

use riffdb_storage_api::{
    ChangelogHistoryPointV3, OnlineMigrationProposalSidecarV1, OnlineMigrationReplicationEventV1,
    OnlineMigrationWithdrawalReasonV1, ProposalAuditIntentV1, ServiceAuditAppendIntentV1,
    ServiceAuditAppendRepository as _, ServiceAuditAppendResult,
};
use riffdb_storage_redb::{
    ActivatingCutoverResolution, OnlineSourceStageStanding, online_source_stage_standing,
    read_online_migration_sync_event_fixture,
};
use riffdb_types::{
    ActorId, ActorKind, CapabilityId, RequestId, ServiceAuditLinkV1, ServiceAuditPhaseV1,
    ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1,
};

const RESTART_ROOT_ENV: &str = "RIFFDB_ONLINE_CUTOVER_RESTART_ROOT";
const RESTART_ACTION_ENV: &str = "RIFFDB_ONLINE_CUTOVER_RESTART_ACTION";
const RESTART_EDGE_ENV: &str = "RIFFDB_ONLINE_CUTOVER_EDGE";

/// One stream-open audit admitted while the proposal is open.
fn stream_intent(seed: u8, phase: ServiceAuditPhaseV1) -> ProposalAuditIntentV1 {
    ProposalAuditIntentV1::new(
        ServiceAuditAppendIntentV1::new(
            RequestId::from_unix_milliseconds_and_random(1_700_000_000_000, [seed; 10]).unwrap(),
            Timestamp::new(1_700_000_010, u32::from(seed)).unwrap(),
            ServiceOperationV1::StreamChangelog,
            phase,
            AuditPrincipalV1::new(
                ActorId::new("replication-follower").unwrap(),
                ActorKind::Service,
                CapabilityId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x22; 10])
                    .unwrap(),
                NonZeroU64::MIN,
            ),
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::empty(),
            None,
            ServiceAuditLinkV1::None,
        )
        .unwrap(),
    )
}

fn sidecar_path(maintenance: &RedbMaintenanceStorage) -> PathBuf {
    maintenance.online_contract_migration_proposal_sidecar_path(harness_operation())
}

/// Every primary receipt after `from`, read from the open ports.
fn receipts_after(
    ports: &RedbOperationalPorts,
    lineage: riffdb_storage_api::ChangelogLineageV3,
    from: ChangelogHistoryPointV3,
) -> Vec<riffdb_storage_api::AuthoritativeTransactionV3> {
    let pin = ports.published_changelog_snapshot_v3().unwrap();
    let mut cursor = pin.changelog_receipts_v3(lineage, from).unwrap();
    let mut receipts = Vec::new();
    while let Some(receipt) = cursor.next_receipt().unwrap() {
        assert!(receipts.len() < 64, "bounded read");
        receipts.push(receipt);
    }
    receipts
}

fn proposed_harness(root: &TestRoot) -> (Layout, ChangelogHistoryPointV3) {
    let layout = Layout::under(&root.0);
    let (built, _) = build_harness(&layout, false);
    let maintenance = layout.maintenance();
    let stage = layout.source_stage(&maintenance);
    let _ = RedbOnlineMigrationController::propose_cutover(
        &maintenance,
        &stage,
        harness_operation(),
        &migration_cutover(built.digest),
    )
    .expect("propose");
    (layout, built.predecessor)
}

// req: MIG-022
#[test]
fn an_append_after_a_torn_sidecar_tail_truncates_to_the_whole_frames_first() {
    let root = TestRoot::new("cutover-audit-torn");
    let (layout, _) = proposed_harness(&root);
    let maintenance = layout.maintenance();
    let path = sidecar_path(&maintenance);
    {
        let mut log = RedbOnlineMigrationController::open_proposal_audit_log(
            &maintenance,
            harness_operation(),
        )
        .expect("open the audit log");
        for seed in [1, 2] {
            let _ = log
                .append(stream_intent(seed, ServiceAuditPhaseV1::Started))
                .expect("append");
        }
    }
    // A third append was cut short before it synced: its header and part of
    // its payload reached the file.
    let whole = std::fs::read(&path).unwrap();
    let mut probe = OnlineMigrationProposalSidecarV1::decode_canonical(&whole).unwrap();
    let torn_frame = probe
        .push_intent(stream_intent(3, ServiceAuditPhaseV1::Started))
        .unwrap();
    let mut torn = whole.clone();
    torn.extend_from_slice(&torn_frame[..torn_frame.len() / 2]);
    std::fs::write(&path, &torn).unwrap();

    // The next append recovers first: the torn bytes are cut off, the new
    // frame follows the whole ones, and the file decodes with nothing torn.
    let mut log =
        RedbOnlineMigrationController::open_proposal_audit_log(&maintenance, harness_operation())
            .expect("reopen the audit log");
    assert_eq!(
        log.sidecar().intents().len(),
        2,
        "the torn intent was dropped"
    );
    assert_eq!(
        std::fs::read(&path).unwrap(),
        whole,
        "the file was truncated"
    );
    let ordinal = log
        .append(stream_intent(4, ServiceAuditPhaseV1::Started))
        .expect("append after recovery");
    assert_eq!(ordinal.get(), 3);
    let after = OnlineMigrationProposalSidecarV1::decode_canonical(&std::fs::read(&path).unwrap())
        .expect("the sidecar decodes whole after the append");
    assert_eq!(after.intents().len(), 3);
    assert_eq!(
        after.intents()[2],
        stream_intent(4, ServiceAuditPhaseV1::Started)
    );
    // A repeated identity is refused and changes nothing.
    assert!(
        log.append(stream_intent(4, ServiceAuditPhaseV1::Started))
            .is_err()
    );
    assert_eq!(
        OnlineMigrationProposalSidecarV1::decode_canonical(&std::fs::read(&path).unwrap())
            .unwrap()
            .intents()
            .len(),
        3
    );
}

// req: MIG-022, MIG-023
#[test]
fn a_primary_restarted_while_proposed_withdraws_past_p_and_keeps_the_stage() {
    let root = TestRoot::new("cutover-restart-proposed");
    let (layout, predecessor) = proposed_harness(&root);
    let maintenance = layout.maintenance();
    {
        let mut log = RedbOnlineMigrationController::open_proposal_audit_log(
            &maintenance,
            harness_operation(),
        )
        .unwrap();
        for seed in [5, 6] {
            let _ = log
                .append(stream_intent(seed, ServiceAuditPhaseV1::Started))
                .unwrap();
        }
    }
    let stage_before = stage_state(&layout.source_stage(&maintenance));

    // The predecessor opens as usual: its activation commits a transaction
    // after P, which ended the attempt.
    let mut ports = open_operational_standard(&layout.database, primary_database_id());
    let lineage = stage_before.0.lineage();
    assert!(
        !receipts_after(&ports, lineage, predecessor).is_empty(),
        "opening the predecessor moved its tail past P"
    );
    let shared = ports.shared_ports();
    let reconciled = RedbOnlineMigrationController::reconcile_after_reopen(
        &maintenance,
        &shared,
        &build_metadata(),
    )
    .expect("reconcile a proposed receipt")
    .expect("an active receipt");
    assert_eq!(
        reconciled.current_phase(),
        OnlineMigrationPhaseV1::CatchingUp
    );
    assert_eq!(
        reconciled.last_withdrawal(),
        Some(OnlineMigrationWithdrawalReasonV1::Restart)
    );
    assert_eq!(reconciled.proposal_attempt(), NonZeroU64::new(1));
    // The stage is kept exactly at P with its journal row.
    assert_eq!(
        stage_state(&layout.source_stage(&maintenance)),
        stage_before
    );

    // The intents commit after the withdrawal, exactly once by identity: one
    // already in the log appends nothing, and a second drain finds none.
    let first = stream_intent(5, ServiceAuditPhaseV1::Started);
    assert!(matches!(
        ports.append_service_audit(first.intent()).unwrap(),
        ServiceAuditAppendResult::Appended(_)
    ));
    let appended = RedbOnlineMigrationController::commit_proposal_audit_intents(
        &maintenance,
        &mut ports,
        harness_operation(),
    )
    .expect("drain the intents");
    assert_eq!(
        appended, 1,
        "only the intent not yet committed was appended"
    );
    assert!(
        !sidecar_path(&maintenance).exists(),
        "the drained sidecar is gone"
    );
    assert_eq!(
        RedbOnlineMigrationController::commit_proposal_audit_intents(
            &maintenance,
            &mut ports,
            harness_operation(),
        )
        .unwrap(),
        0
    );
    drop(shared);
    let _ = ports.complete_graceful_close();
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

/// Builds a harness whose receipt is durably `Activating`, with `C` also
/// committed on the source stage when `commit_on_stage` asks for it.
fn activating_harness(root: &TestRoot, commit_on_stage: bool) -> (Layout, ChangelogHistoryPointV3) {
    let (layout, predecessor) = proposed_harness(root);
    let maintenance = layout.maintenance();
    let _ = stage_state(&layout.source_stage(&maintenance));
    let _ = RedbOnlineMigrationController::activate_cutover(&maintenance, harness_operation())
        .expect("activate");
    if commit_on_stage {
        let stage = layout.source_stage(&maintenance);
        let _ = RedbOnlineMigrationController::commit_activated_cutover(
            &maintenance,
            &stage,
            harness_operation(),
            &[],
        )
        .expect("commit C on the stage");
    }
    (layout, predecessor)
}

/// Opens the published successor and finishes the receipt, then checks the
/// database holds exactly `C` after `P`, followed only by its own opening.
fn open_successor_and_complete(layout: &Layout, predecessor: ChangelogHistoryPointV3) {
    let maintenance = layout.maintenance();
    let composed = sidecar(&maintenance).cutover().clone();
    let lineage = {
        let applier = super::online_cutover_compose_commit::open_follower_applier(&layout.follower);
        applier.durable_history().unwrap().lineage()
    };
    let ports = open_operational_standard(&layout.database, primary_database_id());
    let shared = ports.shared_ports();
    let completed = RedbOnlineMigrationController::reconcile_after_reopen(
        &maintenance,
        &shared,
        &build_metadata(),
    )
    .expect("reconcile the successor")
    .expect("an operation receipt");
    assert_eq!(completed.current_phase(), OnlineMigrationPhaseV1::Complete);
    assert!(!sidecar_path(&maintenance).exists());
    let after = receipts_after(&ports, lineage, predecessor);
    assert_eq!(
        after.first().map(|receipt| receipt.encode().unwrap()),
        Some(composed.encoded().to_vec()),
        "the successor's first transaction after P is C"
    );
    drop(shared);
    let _ = ports.complete_graceful_close();
}

// req: MIG-022, MIG-023, REP-005
#[test]
fn a_primary_restarted_while_activating_commits_c_before_the_predecessor_opens() {
    for commit_on_stage in [false, true] {
        let root = TestRoot::new(if commit_on_stage {
            "cutover-restart-activating-at-c"
        } else {
            "cutover-restart-activating-at-p"
        });
        let (layout, predecessor) = activating_harness(&root, commit_on_stage);
        let maintenance = layout.maintenance();
        let composed = sidecar(&maintenance).cutover().clone();
        let stage_path = maintenance
            .online_contract_migration_stage_path(harness_operation())
            .unwrap();
        let expected = if commit_on_stage {
            OnlineSourceStageStanding::AtCutover
        } else {
            OnlineSourceStageStanding::AtPredecessor
        };
        assert_eq!(
            online_source_stage_standing(&stage_path, harness_operation(), &composed).unwrap(),
            expected
        );
        if !commit_on_stage {
            // A node that may not commit C itself leaves the stage at P.
            assert_eq!(
                RedbOnlineMigrationController::resolve_activating_cutover_before_source_open(
                    &maintenance,
                    RedbCommitProfile::Standard,
                    false,
                )
                .unwrap(),
                ActivatingCutoverResolution::AwaitingDesignee
            );
            assert_eq!(
                online_source_stage_standing(&stage_path, harness_operation(), &composed).unwrap(),
                OnlineSourceStageStanding::AtPredecessor
            );
            assert_eq!(
                receipt(&maintenance).current_phase(),
                OnlineMigrationPhaseV1::Activating
            );
        }
        assert_eq!(
            RedbOnlineMigrationController::resolve_activating_cutover_before_source_open(
                &maintenance,
                RedbCommitProfile::Standard,
                true,
            )
            .expect("resolve"),
            ActivatingCutoverResolution::Published
        );
        assert_eq!(
            online_source_stage_standing(&stage_path, harness_operation(), &composed).unwrap(),
            OnlineSourceStageStanding::Absent
        );
        // Resolving again is a no-op.
        assert_eq!(
            RedbOnlineMigrationController::resolve_activating_cutover_before_source_open(
                &maintenance,
                RedbCommitProfile::Standard,
                true,
            )
            .unwrap(),
            ActivatingCutoverResolution::Published
        );
        drop(maintenance);
        open_successor_and_complete(&layout, predecessor);
    }
}

// --- process kill at each durable edge of the restart rules ----------------

const RESTART_KILL_EDGES: [(&str, &str); 3] = [
    // Resolution commits C on the stage, then is killed before the rename.
    ("source-committed", "resolve"),
    // The restart's withdrawal row is committed, the receipt not yet moved.
    ("withdrawal-committed", "reconcile"),
    // An intent frame is half written when the process dies.
    ("intent-torn", "append"),
];

#[test]
fn online_cutover_restart_kill_child() {
    let Some(root) = std::env::var_os(RESTART_ROOT_ENV) else {
        return;
    };
    let layout = Layout::under(Path::new(&root));
    let maintenance = layout.maintenance();
    match std::env::var(RESTART_ACTION_ENV).as_deref() {
        Ok("resolve") => {
            let _ = RedbOnlineMigrationController::resolve_activating_cutover_before_source_open(
                &maintenance,
                RedbCommitProfile::Standard,
                true,
            )
            .unwrap();
        }
        Ok("reconcile") => {
            let ports = open_operational_standard(&layout.database, primary_database_id());
            let _ = RedbOnlineMigrationController::reconcile_after_reopen(
                &maintenance,
                &ports.shared_ports(),
                &build_metadata(),
            )
            .unwrap();
        }
        Ok("append") => {
            let mut log = RedbOnlineMigrationController::open_proposal_audit_log(
                &maintenance,
                harness_operation(),
            )
            .unwrap();
            let _ = log
                .append(stream_intent(7, ServiceAuditPhaseV1::Started))
                .unwrap();
            // Write half of the next frame, as a write the kernel accepted
            // but never synced, and die without unwinding.
            let path = sidecar_path(&maintenance);
            let mut probe = log.sidecar().clone();
            let frame = probe
                .push_intent(stream_intent(8, ServiceAuditPhaseV1::Started))
                .unwrap();
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            std::io::Write::write_all(&mut file, &frame[..frame.len() / 2]).unwrap();
            drop(file);
            std::process::abort();
        }
        other => panic!("unknown restart kill action {other:?}"),
    }
    panic!("the armed restart edge was not reached");
}

fn run_restart_kill_child(root: &Path, action: &str, edge: &str) -> std::process::ExitStatus {
    Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("online_cutover_restart::online_cutover_restart_kill_child")
        .env(RESTART_ROOT_ENV, root)
        .env(RESTART_ACTION_ENV, action)
        .env(RESTART_EDGE_ENV, edge)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap()
}

// req: MIG-022, MIG-023, REP-005
#[cfg(unix)]
#[test]
fn a_process_killed_at_each_restart_edge_reopens_whole_and_converges() {
    use std::os::unix::process::ExitStatusExt as _;
    let root = TestRoot::new("cutover-restart-kill");
    for (ordinal, (edge, action)) in RESTART_KILL_EDGES.into_iter().enumerate() {
        let case = TestRoot::new(&format!("cutover-restart-kill-{ordinal}"));
        let (layout, predecessor) = if action == "resolve" {
            activating_harness(&case, false)
        } else {
            proposed_harness(&case)
        };
        let status = run_restart_kill_child(&case.0, action, edge);
        assert_eq!(
            status.signal(),
            Some(6),
            "{edge}: the child was killed at its edge"
        );
        let maintenance = layout.maintenance();
        match edge {
            "source-committed" => {
                let composed = sidecar(&maintenance).cutover().clone();
                let stage_path = maintenance
                    .online_contract_migration_stage_path(harness_operation())
                    .unwrap();
                assert_eq!(
                    online_source_stage_standing(&stage_path, harness_operation(), &composed)
                        .unwrap(),
                    OnlineSourceStageStanding::AtCutover,
                    "C is whole on the stage and the rename has not happened"
                );
                assert_eq!(
                    RedbOnlineMigrationController::resolve_activating_cutover_before_source_open(
                        &maintenance,
                        RedbCommitProfile::Standard,
                        true,
                    )
                    .unwrap(),
                    ActivatingCutoverResolution::Published
                );
                drop(maintenance);
                open_successor_and_complete(&layout, predecessor);
            }
            "withdrawal-committed" => {
                assert_eq!(
                    receipt(&maintenance).current_phase(),
                    OnlineMigrationPhaseV1::Proposed
                );
                let ports = open_operational_standard(&layout.database, primary_database_id());
                let reconciled = RedbOnlineMigrationController::reconcile_after_reopen(
                    &maintenance,
                    &ports.shared_ports(),
                    &build_metadata(),
                )
                .unwrap()
                .unwrap();
                assert_eq!(
                    reconciled.current_phase(),
                    OnlineMigrationPhaseV1::CatchingUp
                );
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
            "intent-torn" => {
                let mut log = RedbOnlineMigrationController::open_proposal_audit_log(
                    &maintenance,
                    harness_operation(),
                )
                .unwrap();
                assert_eq!(
                    log.sidecar().intents().len(),
                    1,
                    "the synced intent survives"
                );
                let _ = log
                    .append(stream_intent(9, ServiceAuditPhaseV1::Started))
                    .unwrap();
                let decoded = OnlineMigrationProposalSidecarV1::decode_canonical(
                    &std::fs::read(sidecar_path(&maintenance)).unwrap(),
                )
                .expect("no torn byte is left behind the new frame");
                assert_eq!(decoded.intents().len(), 2);
            }
            other => panic!("unlisted edge {other}"),
        }
    }
    drop(root);
}
