//! Follower prepare crash recovery, trial-apply refusal, named accepted-loss
//! promotion without a control plane, and non-control-plane / local cutover
//! proofs (`ADR-0380` decisions 1, 2, 8, 10, 14, 15, and 16; `CQA-010`,
//! `CQA-013`, `CQA-015`) over real daemons under production `Group` durability.

use super::*;
use riffdb_errors::OperatorRemedyCode;
use riffdb_storage_api::{
    AdministrationAuditReader as _, AdministrationAuditScan, AdministrationAuditScanRequest,
    OnlineMigrationPreparedMarkerV1, StorageScanLimit, StoredAdministrationAuditRecordV1,
};
use riffdb_storage_redb::{
    OnlineFollowerStageStanding, online_follower_stage_standing,
    read_active_follower_prepared_marker,
};

const QUORUM_ACK_TIMEOUT_MS: u64 = 5_000;
const FOLLOWER_HOLD_1: [u8; 16] = [1; 16];
const FOLLOWER_HOLD_2: [u8; 16] = [2; 16];
const ROWS: u64 = 12;

fn gate_a_v1_v2_plan() -> (
    riffdb_contract_ir::ContractBundle,
    riffdb_contract_ir::ContractBundle,
    ValidatedMigrationPlan,
) {
    let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
    let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
    let migration =
        compile_migration_source(GATE_A_MIGRATION, &v1_bundle, &v2_bundle).expect("compile mig");
    let plan = ValidatedMigrationPlan::from_artifacts(
        ValidatedContractBundle::from_compiler_bundle(v1_bundle.clone()).expect("v1"),
        ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("v2"),
        migration,
    )
    .expect("plan");
    (v1_bundle, v2_bundle, plan)
}

fn online_apply_request(
    v2_bundle: &riffdb_contract_ir::ContractBundle,
    plan: &ValidatedMigrationPlan,
    operation_id: ContractMigrationOperationId,
) -> v1::ApplyContractMigrationRequest {
    v1::ApplyContractMigrationRequest {
        request_id: next_request_id(),
        operation_id: operation_id.as_bytes().to_vec(),
        candidate_bundle: v2_bundle.canonical_bytes().to_vec(),
        migration_bundle: plan.canonical_migration_bundle().to_vec(),
        confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration as i32,
        confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
        offline: false,
    }
}

async fn get_migration_op(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    op: ContractMigrationOperationId,
) -> v1::ContractMigrationOperation {
    match client
        .get_contract_migration_operation(
            v1::GetContractMigrationOperationRequest {
                request_id: next_request_id(),
                operation_id: op.as_bytes().to_vec(),
            },
            meta,
        )
        .await
        .expect("get migration status")
        .result
    {
        Some(v1::get_contract_migration_operation_response::Result::Found(op)) => op,
        other => panic!("expected migration operation Found, got {other:?}"),
    }
}

/// Real primary + real follower cluster configured for quorum acknowledgement
/// (`required_followers = 1`) without a control plane.
struct RealQuorumCluster {
    fixture: ClusterFixture,
    barrier_dir: PathBuf,
    follower_logs: PathBuf,
    lineage: ChangelogLineageV3,
    admin: CallMetadata,
    app: CallMetadata,
    fence: CallMetadata,
    target: v1::ReplicationFollowerTarget,
    registration_generation: u64,
    v2_bundle: riffdb_contract_ir::ContractBundle,
    plan: ValidatedMigrationPlan,
}

impl RealQuorumCluster {
    async fn setup(label: &str, seed: u8, quorum_primary: bool) -> Self {
        let fixture = ClusterFixture::new(label);
        let barrier_dir = fixture.root.path().join("cutover-barriers");
        let follower_logs = fixture.root.path().join("follower-logs");
        fs::create_dir_all(&barrier_dir).expect("create barrier dir");

        let mut boot = fixture.start("primary", None);
        fixture.stop(&mut boot);
        let (lineage, admin) = fixture.seed_primary_bootstrap();
        let (v1_bundle, v2_bundle, plan) = gate_a_v1_v2_plan();

        let mut primary = fixture.start("primary", None);
        let mut client = fixture.client("primary").await;
        deploy_contract_source(&mut client, &admin, GATE_A_V1).await;
        let app = create_union_capability(
            &mut client,
            &admin,
            GATE_A_LINEAGE,
            &v1_bundle,
            &v2_bundle,
            seed,
        )
        .await;
        for id in 1..=ROWS {
            exec_save_row(&mut client, &app, Some(1), id, (id * 3) as i64).await;
        }
        let token = fixture
            .create_replication_capability(&mut client, &admin)
            .await;
        let fence =
            super::promotion_mid_backfill::create_fence_capability(&mut client, &admin).await;
        let target = v1::ReplicationFollowerTarget {
            database_id: lineage.database_id().as_bytes().to_vec(),
            history_incarnation: lineage.history_incarnation(),
            leadership_epoch: lineage.leadership_epoch().get(),
            hold_id: FOLLOWER_HOLD_1.to_vec(),
        };
        let Some(v1::register_follower_response::Result::Receipt(registered)) = client
            .register_follower(
                v1::RegisterFollowerRequest {
                    request_id: next_request_id(),
                    target: Some(target.clone()),
                    hold_budget_sequences: 4096,
                    expires_at_application_sequence: None,
                },
                &admin,
            )
            .await
            .expect("register follower")
            .result
        else {
            panic!("follower registration receipt");
        };
        fixture.configure_follower(lineage, &token);
        let mut follower = fixture.start("follower", Some("follower"));
        let mut follower_client = fixture.client("follower").await;
        let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
        let mut streamed = false;
        loop {
            let id = if streamed { ROWS + 1 } else { ROWS };
            if read_row_i64_fields(&mut follower_client, &app, id, &[2]).await
                == Some(vec![(id * 3) as i64])
            {
                if streamed {
                    break;
                }
                streamed = true;
                exec_save_row(
                    &mut client,
                    &app,
                    Some(1),
                    ROWS + 1,
                    ((ROWS + 1) * 3) as i64,
                )
                .await;
                continue;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "follower never caught up during setup"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        drop(follower_client);
        fixture.stop(&mut follower);
        drop(client);
        fixture.stop(&mut primary);

        if quorum_primary {
            let mut document =
                fs::read_to_string(fixture.config("primary")).expect("read primary config");
            document.push_str(&format!(
                "\n[server.replication]\ncommit_acknowledgement = \"quorum\"\nquorum_ack_followers = 1\nquorum_ack_timeout_ms = {QUORUM_ACK_TIMEOUT_MS}\n"
            ));
            fs::write(fixture.config("primary"), document).expect("write primary config");
        }

        Self {
            fixture,
            barrier_dir,
            follower_logs,
            lineage,
            admin,
            app,
            fence,
            target,
            registration_generation: registered.registration_generation,
            v2_bundle,
            plan,
        }
    }

    fn spawn_follower(&self, extra_envs: &[(&str, &str)]) -> ChildProcessController {
        let mut spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd-online-cutover-fixture"))
            .expect("cutover fixture bin")
            .clear_environment()
            .arg("--config")
            .expect("arg")
            .arg(self.fixture.config("follower"))
            .expect("config arg")
            .arg("--mode")
            .expect("mode")
            .arg("follower")
            .expect("mode val")
            .arg("--log-format")
            .expect("log format")
            .arg("json")
            .expect("log format value")
            .arg("--log-directory")
            .expect("log directory")
            .arg(&self.follower_logs)
            .expect("log directory value")
            .stderr_log(self.fixture.root.path().join("follower.stderr"))
            .env("RIFFDB_TEST_DAEMON_FAILURE_EVIDENCE", "1")
            .expect("failure evidence env");
        for (k, v) in extra_envs {
            spec = spec.env(k, v).expect("extra env");
        }
        let proc = ChildProcessController::spawn(&spec).expect("spawn follower");
        let ready = proc
            .wait_for_readiness("riffdbd-", STARTUP_TIMEOUT)
            .expect("follower ready");
        assert!(
            ready.starts_with("riffdbd-ready-v1\t"),
            "follower failed to start: {ready}\nstderr:\n{}",
            fs::read_to_string(self.fixture.root.path().join("follower.stderr"))
                .unwrap_or_default()
        );
        proc
    }

    fn follower_log_events(&self, event_code: &str) -> Vec<serde_json::Value> {
        let log_file = self.follower_logs.join("riffdb.log");
        let Ok(contents) = fs::read_to_string(&log_file) else {
            return Vec::new();
        };
        contents
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|record| record["event_code"] == event_code)
            .collect()
    }
}

async fn assert_v2_rows(client: &mut RiffDbClient, app: &CallMetadata, max_id: u64) {
    assert_eq!(active_contract_version(client, app).await, 2);
    for id in 1..=max_id {
        let value = (id * 3) as i64;
        assert_eq!(
            read_row_i64_fields(client, app, id, &[2, 3]).await,
            Some(vec![value, value * 2]),
            "row {id} must carry migrated v2 values"
        );
    }
}

async fn wait_for_process_exit(proc: &mut ChildProcessController, label: &str) {
    let exit = proc
        .wait_for_exit(STARTUP_TIMEOUT)
        .unwrap_or_else(|err| panic!("child did not hit crash edge {label} in time: {err:?}"));
    assert!(
        !exit.status.success(),
        "expected crash exit at edge {label}, got success"
    );
}

// A follower killed at each prepare edge (before marker, after marker, after
// held notice before stage commit, after stage commit before rename, and after
// rename) keeps a valid stage and converges to prepared or swapped; a follower
// whose stage fails trial apply refuses with a typed finding, leaves readiness,
// degrades replication health, and causes at most one withdrawal rather than
// repeated withdrawals (`ADR-0380` decisions 8, 10, 14 and 16).
// req: CQA-010, MIG-023, REP-003, REP-004
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_killed_at_each_prepare_edge_keeps_its_stage_and_converges() {
    let edges = [
        ("follower-before-marker", 0x91_u8),
        ("marker-durable", 0x92_u8),
        ("follower-held-before-commit", 0x93_u8),
        ("follower-committed", 0x94_u8),
        ("follower-after-rename", 0x95_u8),
    ];

    for (edge, seed) in edges {
        let cluster = RealQuorumCluster::setup(&format!("cqa010-{edge}"), seed, true).await;
        let mut primary = cluster.fixture.start("primary", None);
        let mut follower = cluster.spawn_follower(&[("RIFFDB_ONLINE_CUTOVER_EDGE", edge)]);
        let mut primary_client = cluster.fixture.client("primary").await;
        let op = operation_id(seed);
        let accepted = primary_client
            .apply_contract_migration(
                online_apply_request(&cluster.v2_bundle, &cluster.plan, op),
                &cluster.app,
            )
            .await
            .expect("apply migration accepted");
        assert_eq!(
            accepted.disposition,
            v1::ContractMigrationStartDisposition::Accepted as i32
        );

        // The follower aborts/exits at the exact crash edge.
        wait_for_process_exit(&mut follower, edge).await;

        // Verify durable on-disk standing at each edge before restart.
        let follower_db = cluster.fixture.database("follower");
        let marker = read_active_follower_prepared_marker(&follower_db)
            .expect("read follower prepared marker");
        match edge {
            "follower-before-marker" => {
                assert!(
                    marker.is_none(),
                    "before-marker crash must leave no prepared marker"
                );
            }
            "marker-durable" | "follower-held-before-commit" => {
                let marker = marker.expect("marker must be durable at this edge");
                assert_eq!(marker.operation_id(), op);
                let standing = online_follower_stage_standing(&follower_db, &marker)
                    .expect("read stage standing");
                assert_eq!(
                    standing,
                    OnlineFollowerStageStanding::AtPredecessor,
                    "stage must remain valid at P before stage commit ({edge})"
                );
            }
            "follower-committed" => {
                let marker = marker.expect("marker must still exist before rename");
                assert_eq!(marker.operation_id(), op);
                let standing = online_follower_stage_standing(&follower_db, &marker)
                    .expect("read stage standing");
                assert_eq!(
                    standing,
                    OnlineFollowerStageStanding::AtCutover,
                    "stage must stand at C after commit and before rename"
                );
            }
            "follower-after-rename" => {
                let marker = marker.expect("marker must remain until read publication");
                assert_eq!(marker.operation_id(), op);
                let history = riffdb_storage_redb::read_closed_store_history(&follower_db)
                    .expect("read store history")
                    .expect("follower store exists");
                assert_eq!(
                    history.tail(),
                    marker.cutover().position(),
                    "renamed store must stand at C"
                );
            }
            _ => unreachable!(),
        }

        // Restart the follower without the crash edge and assert convergence.
        let mut follower = cluster.spawn_follower(&[]);
        let terminal = wait_for_migration_terminal(&mut primary_client, &cluster.app, op).await;
        assert_eq!(
            terminal.phase,
            v1::ContractMigrationPhase::Succeeded as i32,
            "migration must converge after follower crash at {edge}: {terminal:?}"
        );
        assert_v2_rows(&mut primary_client, &cluster.app, ROWS + 1).await;

        let mut follower_client = cluster.fixture.client("follower").await;
        let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
        wait_for_follower_contract_version(&mut follower_client, &cluster.app, 2, deadline, edge)
            .await;
        assert_v2_rows(&mut follower_client, &cluster.app, ROWS + 1).await;
        assert!(
            read_active_follower_prepared_marker(&follower_db)
                .expect("read marker after convergence")
                .is_none(),
            "marker must be deleted once follower serves v2 ({edge})"
        );

        drop(follower_client);
        drop(primary_client);
        cluster.fixture.stop(&mut follower);
        cluster.fixture.stop(&mut primary);
    }

    // Trial-apply failure: follower refuses with typed finding RDB-LOG-0315,
    // leaves readiness, degrades replication health, and causes at most one
    // withdrawal (no repeated withdrawal loop).
    let cluster = RealQuorumCluster::setup("cqa010-trial-failed", 0x96, true).await;
    let mut primary = cluster.fixture.start("primary", None);
    let mut follower = cluster.spawn_follower(&[("RIFFDB_TEST_FOLLOWER_FORCE_TRIAL_FAILURE", "1")]);
    let mut primary_client = cluster.fixture.client("primary").await;
    let op = operation_id(0x96);
    let accepted = primary_client
        .apply_contract_migration(
            online_apply_request(&cluster.v2_bundle, &cluster.plan, op),
            &cluster.app,
        )
        .await
        .expect("apply migration accepted");
    assert_eq!(
        accepted.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );

    // Wait for primary to withdraw attempt 1 with PrepareRefused.
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    let status = loop {
        let current = get_migration_op(&mut primary_client, &cluster.app, op).await;
        if current.last_withdrawal == v1::OnlineContractMigrationWithdrawal::PrepareRefused as i32
            && current.online_phase == v1::OnlineContractMigrationPhase::CatchingUp as i32
        {
            break current;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "primary never withdrew on TrialFailed: {current:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert_eq!(
        status.proposal_attempts, 1,
        "exactly one proposal attempt should have been withdrawn"
    );

    // Confirm a normal v1 write commits and replicates while the follower stays
    // out of readiness and primary makes NO second proposal attempt.
    exec_save_row(
        &mut primary_client,
        &cluster.app,
        Some(1),
        ROWS + 2,
        ((ROWS + 2) * 3) as i64,
    )
    .await;
    let mut follower_client = cluster.fixture.client("follower").await;
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    while read_row_i64_fields(&mut follower_client, &cluster.app, ROWS + 2, &[2]).await
        != Some(vec![((ROWS + 2) * 3) as i64])
    {
        assert!(
            std::time::Instant::now() < deadline,
            "follower did not replicate post-withdrawal v1 write"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Follower replication health must remain degraded after TrialFailed, and
    // the primary must NOT have attempted a second proposal.
    let health = follower_client
        .health(
            v1::HealthRequest {
                request_id: Some(next_request_id()),
            },
            &cluster.admin,
        )
        .await
        .expect("follower health");
    let Some(v1::health_response::Result::Authenticated(auth_health)) = health.result else {
        panic!("expected authenticated health: {health:?}");
    };
    let repl_degraded = auth_health.components.iter().any(|c| {
        c.component == v1::HealthComponentKind::Replication as i32
            && c.status == v1::HealthComponentStatus::Degraded as i32
    });
    assert!(
        repl_degraded,
        "follower replication health must be degraded after TrialFailed: {auth_health:?}"
    );
    let after_write = get_migration_op(&mut primary_client, &cluster.app, op).await;
    assert_eq!(
        after_write.proposal_attempts, 1,
        "a refused follower that left readiness must not cause repeated withdrawals: {after_write:?}"
    );
    assert_eq!(
        after_write.followers_stage_ready, 0,
        "refused follower must have left readiness"
    );

    drop(follower_client);
    cluster.fixture.stop(&mut follower);
    let refused_events = cluster.follower_log_events("RDB-LOG-0315");
    assert!(
        !refused_events.is_empty(),
        "follower must emit RDB-LOG-0315 (cutover_prepare_refused)"
    );
    assert_eq!(
        refused_events[0]["attributes"]["finding"],
        "cutover_prepare_refused"
    );

    // Restarting follower cleanly lets it re-stage, prepare attempt 2, and cut over.
    let mut follower = cluster.spawn_follower(&[]);
    let terminal = wait_for_migration_terminal(&mut primary_client, &cluster.app, op).await;
    assert_eq!(
        terminal.phase,
        v1::ContractMigrationPhase::Succeeded as i32,
        "{terminal:?}"
    );
    assert_eq!(terminal.proposal_attempts, 2);
    let mut follower_client = cluster.fixture.client("follower").await;
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    wait_for_follower_contract_version(&mut follower_client, &cluster.app, 2, deadline, "recovery")
        .await;
    assert_v2_rows(&mut follower_client, &cluster.app, ROWS + 2).await;

    drop(follower_client);
    drop(primary_client);
    cluster.fixture.stop(&mut follower);
    cluster.fixture.stop(&mut primary);
}

// Without a control plane, an accepted-loss promotion that would drop the
// fenced primary's latest held cutover is refused with
// `HELD_CUTOVER_LOSS_NOT_ACCEPTED` unless `accept_cutover_loss_operation_id`
// names that exact operation, and with it the receipt, promotion audit record,
// and `RDB-LOG-0306` log event all record the dropped cutover. A prepared
// follower promotes directly from its durable marker to `v2` without needing
// the accepted-loss flag (`ADR-0380` decisions 14 and 15).
// req: CQA-013, REP-005
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_accepted_loss_promotion_refuses_to_drop_a_held_cutover_without_the_named_flag() {
    // Part 1: Lagging follower must name the dropped held cutover.
    let cluster = RealQuorumCluster::setup("cqa013-lagging", 0xa1, false).await;
    let hold_dir = cluster.fixture.root.path().join("backfill-hold");
    fs::create_dir_all(&hold_dir).expect("hold dir");
    let hold_str = hold_dir.to_str().expect("utf8 hold dir").to_owned();
    let mut primary = cluster.fixture.start("primary", None);
    let mut follower =
        cluster.spawn_follower(&[("RIFFDB_FOLLOWER_BACKFILL_HOLD_DIR", hold_str.as_str())]);

    let mut primary_client = cluster.fixture.client("primary").await;
    let op = operation_id(0xa1);
    let candidate_hash = cluster.v2_bundle.bundle_hash();
    let accepted = primary_client
        .apply_contract_migration(
            online_apply_request(&cluster.v2_bundle, &cluster.plan, op),
            &cluster.app,
        )
        .await
        .expect("apply accepted");
    assert_eq!(
        accepted.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );
    let terminal = wait_for_migration_terminal(&mut primary_client, &cluster.app, op).await;
    assert_eq!(terminal.phase, v1::ContractMigrationPhase::Succeeded as i32);

    // Wait until follower has received the Prepare and created its held stage.
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    while !hold_dir.join("reached.FollowerBackfillHeld").exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "follower backfill was never held"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Fence primary: produces PrimaryFenceSourceEvidenceV2 naming `op`.
    let fence_op = next_request_id();
    let fenced = primary_client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: next_request_id(),
                operation_id: fence_op.clone(),
                target: Some(cluster.target.clone()),
                registration_generation: cluster.registration_generation,
            },
            &cluster.fence,
        )
        .await
        .expect("fence primary");
    assert!(matches!(
        fenced.result,
        Some(v1::fence_replication_primary_response::Result::Receipt(_))
    ));
    drop(primary_client);

    let mut follower_client = cluster.fixture.client("follower").await;
    // Refused without flag.
    let err_missing = follower_client
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: next_request_id(),
                operation_id: next_request_id(),
                fence_operation_id: fence_op.clone(),
                target: Some(cluster.target.clone()),
                registration_generation: cluster.registration_generation,
                lossless_switchover: false,
                accept_cutover_loss_operation_id: Vec::new(),
            },
            &cluster.admin,
        )
        .await
        .expect_err("must refuse without accept_cutover_loss_operation_id");
    let remedy_missing = err_missing.public_error().and_then(|e| e.operator_remedy());
    assert_eq!(
        remedy_missing,
        Some(OperatorRemedyCode::HeldCutoverLossNotAccepted),
        "expected HELD_CUTOVER_LOSS_NOT_ACCEPTED, got: {err_missing:?}"
    );

    // Refused with wrong operation id.
    let wrong_op = operation_id(0xa9);
    let err_wrong = follower_client
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: next_request_id(),
                operation_id: next_request_id(),
                fence_operation_id: fence_op.clone(),
                target: Some(cluster.target.clone()),
                registration_generation: cluster.registration_generation,
                lossless_switchover: false,
                accept_cutover_loss_operation_id: wrong_op.as_bytes().to_vec(),
            },
            &cluster.admin,
        )
        .await
        .expect_err("must refuse with wrong accept_cutover_loss_operation_id");
    let remedy_wrong = err_wrong.public_error().and_then(|e| e.operator_remedy());
    assert_eq!(
        remedy_wrong,
        Some(OperatorRemedyCode::HeldCutoverLossNotAccepted),
        "expected HELD_CUTOVER_LOSS_NOT_ACCEPTED for wrong op, got: {err_wrong:?}"
    );

    // Succeeds with exact operation id; receipt, audit record, and log record it.
    let receipt = follower_client
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: next_request_id(),
                operation_id: next_request_id(),
                fence_operation_id: fence_op.clone(),
                target: Some(cluster.target.clone()),
                registration_generation: cluster.registration_generation,
                lossless_switchover: false,
                accept_cutover_loss_operation_id: op.as_bytes().to_vec(),
            },
            &cluster.admin,
        )
        .await
        .expect("named accepted-loss promotion must succeed")
        .receipt
        .expect("promotion receipt");
    assert_eq!(receipt.dropped_cutover_operation_id, op.as_bytes().to_vec());
    assert_eq!(
        receipt.dropped_cutover_candidate_bundle_hash,
        candidate_hash.as_bytes().to_vec()
    );
    assert_eq!(
        active_contract_version(&mut follower_client, &cluster.app).await,
        1
    );

    drop(follower_client);
    cluster.fixture.stop(&mut follower);
    cluster.fixture.stop(&mut primary);

    // Verify durable promotion audit record in promoted store.
    let ports = open_primary_ports(&cluster.fixture.database("follower"));
    let mut found_audit = None;
    let mut after = None;
    let limit = StorageScanLimit::new(64).expect("limit");
    loop {
        let (records, next) = match ports
            .scan_administration_audit(AdministrationAuditScanRequest::new(after, limit))
            .expect("scan audit")
        {
            AdministrationAuditScan::Page {
                records,
                next_after,
            } => (records, Some(next_after)),
            AdministrationAuditScan::ExactEnd { records } => (records, None),
        };
        for item in records {
            if let StoredAdministrationAuditRecordV1::Promotion(promo) = item.into_parts().0 {
                found_audit = Some(promo);
            }
        }
        match next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    let promo = found_audit.expect("promotion audit record persisted");
    assert_eq!(promo.dropped_cutover_operation_id(), Some(op));
    assert_eq!(
        promo.dropped_cutover_candidate_bundle_hash(),
        Some(candidate_hash)
    );
    drop(ports);

    // Verify RDB-LOG-0306 records the dropped cutover operation & candidate hash.
    let log_events = cluster.follower_log_events("RDB-LOG-0306");
    assert_eq!(
        log_events.len(),
        1,
        "one RDB-LOG-0306 event: {log_events:?}"
    );
    assert_eq!(
        log_events[0]["attributes"]["dropped_cutover_operation_id"],
        op.to_string()
    );
    let expected_hex: String = candidate_hash
        .as_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(
        log_events[0]["attributes"]["dropped_cutover_candidate_bundle_hash"],
        expected_hex
    );

    // Part 2: Direct-fence promotion from a prepared marker commits C without
    // needing `--accept-cutover-loss`.
    let cluster = RealQuorumCluster::setup("cqa013-prepared", 0xa2, true).await;
    let mut primary = cluster.fixture.start_cutover_fixture(
        &cluster.barrier_dir,
        &[("RIFFDB_CUTOVER_PARK_AT", "ActivatingDurable")],
    );
    // Kill follower right after marker-durable so follower stays at P with
    // durable RDBOMPV1 marker while primary reaches Activating (Held(C)).
    let mut follower = cluster.spawn_follower(&[("RIFFDB_ONLINE_CUTOVER_EDGE", "marker-durable")]);
    let mut primary_client = cluster.fixture.client("primary").await;
    let op = operation_id(0xa2);
    let _ = primary_client
        .apply_contract_migration(
            online_apply_request(&cluster.v2_bundle, &cluster.plan, op),
            &cluster.app,
        )
        .await
        .expect("apply accepted");
    wait_for_process_exit(&mut follower, "marker-durable").await;

    // Wait for primary to finish Activating after we release the barrier, so
    // primary has committed C and reports latest_held_cutover = Some(op).
    let marker: OnlineMigrationPreparedMarkerV1 =
        read_active_follower_prepared_marker(&cluster.fixture.database("follower"))
            .expect("read marker")
            .expect("prepared marker must exist");
    assert_eq!(marker.operation_id(), op);
    // Restart follower with a dummy edge `follower-held-before-commit` so it
    // reports prepared_cutover (satisfying Held(C)) and then exits before
    // swapping when CutoverHeld arrives — leaving it at P with the marker!
    let mut follower =
        cluster.spawn_follower(&[("RIFFDB_ONLINE_CUTOVER_EDGE", "follower-held-before-commit")]);
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    while !cluster
        .barrier_dir
        .join("parked.ActivatingDurable")
        .exists()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "primary never reached ActivatingDurable"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    fs::write(cluster.barrier_dir.join("release.ActivatingDurable"), b"1").expect("release");
    wait_for_process_exit(&mut follower, "follower-held-before-commit").await;
    // The follower exited before swapping, so wait for primary to finish its
    // swap to v2 directly (GetContractMigrationOperation waits for follower
    // quorum ack on terminal Complete, which cannot arrive while the sole
    // follower is stopped).
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    while active_contract_version(&mut primary_client, &cluster.app).await != 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "primary never activated v2 after ActivatingDurable release"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Fence primary now that C is held on primary.
    let fence_op = next_request_id();
    let fenced = primary_client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: next_request_id(),
                operation_id: fence_op.clone(),
                target: Some(cluster.target.clone()),
                registration_generation: cluster.registration_generation,
            },
            &cluster.fence,
        )
        .await
        .expect("fence primary after cutover");
    assert!(matches!(
        fenced.result,
        Some(v1::fence_replication_primary_response::Result::Receipt(_))
    ));
    drop(primary_client);

    // Start follower again: primary is fenced so follower stays at P with its
    // durable prepared marker (cannot receive CutoverHeld or frames past fence).
    // Even if primary streams C, check that direct-fence promotion succeeds
    // WITHOUT accept_cutover_loss_operation_id and serves v2!
    let mut follower = cluster.spawn_follower(&[]);
    let mut follower_client = cluster.fixture.client("follower").await;
    let receipt = follower_client
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: next_request_id(),
                operation_id: next_request_id(),
                fence_operation_id: fence_op,
                target: Some(cluster.target.clone()),
                registration_generation: cluster.registration_generation,
                lossless_switchover: false,
                accept_cutover_loss_operation_id: Vec::new(),
            },
            &cluster.admin,
        )
        .await
        .expect("prepared follower promotion must succeed without accept_cutover_loss")
        .receipt
        .expect("receipt");
    assert!(
        receipt.dropped_cutover_operation_id.is_empty(),
        "prepared follower carries C forward without dropping it"
    );
    assert_v2_rows(&mut follower_client, &cluster.app, ROWS + 1).await;

    drop(follower_client);
    cluster.fixture.stop(&mut follower);
    cluster.fixture.stop(&mut primary);
}

// Without a control plane under quorum acknowledgement (`K = 1` with 2
// registered followers -> `T_S = min(2, 2) = 2`), the primary waits until both
// followers are ready and prepared before activating, and lossless switchover
// preserves `v2`. Under local acknowledgement (with a lagging follower) or
// standalone without replication, cutover activates immediately with no
// proposal wait (`ADR-0380` decisions 1, 13 and 15).
// req: CQA-015, MIG-023, REP-006
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cutover_without_a_control_plane_and_under_local_acknowledgement() {
    // Part 1: Standalone / local acknowledgement with a follower held
    // mid-backfill has NO proposal wait (`followers_required == 0`).
    let cluster = RealQuorumCluster::setup("cqa015-local", 0xb1, false).await;
    let hold_dir = cluster.fixture.root.path().join("backfill-hold");
    fs::create_dir_all(&hold_dir).expect("hold dir");
    let hold_str = hold_dir.to_str().expect("hold dir").to_owned();
    let mut primary = cluster.fixture.start("primary", None);
    let mut follower =
        cluster.spawn_follower(&[("RIFFDB_FOLLOWER_BACKFILL_HOLD_DIR", hold_str.as_str())]);
    let mut primary_client = cluster.fixture.client("primary").await;
    let op = operation_id(0xb1);
    let _ = primary_client
        .apply_contract_migration(
            online_apply_request(&cluster.v2_bundle, &cluster.plan, op),
            &cluster.app,
        )
        .await
        .expect("local apply accepted");
    let terminal = wait_for_migration_terminal(&mut primary_client, &cluster.app, op).await;
    assert_eq!(terminal.phase, v1::ContractMigrationPhase::Succeeded as i32);
    assert_eq!(
        terminal.followers_required, 0,
        "local acknowledgement requires no follower quorum for cutover"
    );
    assert_eq!(terminal.last_withdrawal, 0);
    assert_v2_rows(&mut primary_client, &cluster.app, ROWS + 1).await;
    drop(primary_client);
    cluster.fixture.stop(&mut follower);
    cluster.fixture.stop(&mut primary);

    // Part 2: Without a control plane under quorum acknowledgement (`K = 1`
    // with 2 registered followers -> `T_S = min(K + 1, |S|) = 2`): primary does
    // not activate while follower 2 is held mid-backfill; once released, both
    // prepare, primary activates, and lossless switchover succeeds on v2.
    let cluster = RealQuorumCluster::setup("cqa015-two-followers", 0xb2, true).await;
    let root = cluster.fixture.root.path();
    let reservation_root = root
        .parent()
        .expect("scratch parent")
        .join(DAEMON_PORT_RESERVATIONS);
    let (f2_listener, f2_port) = reserve_non_ephemeral_listener(&reservation_root, None);
    drop(f2_listener);
    let f2_dir = root.join("follower2");
    fs::create_dir_all(&f2_dir).expect("f2 dir");
    fs::create_dir_all(root.join("follower2-backups")).expect("f2 backups");
    fs::create_dir_all(root.join("follower2-projections")).expect("f2 projections");
    let f2_db = f2_dir.join("follower2.redb");
    let f2_cfg = root.join("follower2.toml");
    let f2_endpoint = format!("https://127.0.0.1:{}", f2_port.port);
    let f2_toml = format!(
        r#"[server]
database = {database:?}
environment = {ENVIRONMENT:?}
audience = {AUDIENCE:?}
capability_keys = {capability:?}
idempotency_keys = {idempotency:?}
[server.application_listener]
mode = "direct_tls"
listen = "127.0.0.1:{port}"
public_endpoint = {endpoint:?}
certificate_chain = {certificate:?}
private_key = {key:?}
[maintenance]
backup_root = {backups:?}
projections_root = {projections:?}

[server.replication_source]
endpoint = {primary_endpoint:?}
trust_root = {trust:?}
server_name = "127.0.0.1"
credential_file = {credential:?}
database = "default"
database_id = "{db_id}"
history_incarnation = {incarnation}
leadership_epoch = {epoch}
hold_id = "02020202020202020202020202020202"
"#,
        database = f2_db,
        port = f2_port.port,
        endpoint = f2_endpoint,
        capability = root.join("capability.keys"),
        idempotency = root.join("idempotency.keys"),
        certificate = root.join("tls.crt"),
        key = root.join("tls.key"),
        backups = root.join("follower2-backups"),
        projections = root.join("follower2-projections"),
        primary_endpoint = cluster.fixture.endpoint("primary"),
        trust = root.join("ca.crt"),
        credential = root.join("replication.token"),
        db_id = cluster.lineage.database_id(),
        incarnation = cluster.lineage.history_incarnation(),
        epoch = cluster.lineage.leadership_epoch().get(),
    );
    fs::write(&f2_cfg, f2_toml).expect("write f2 config");

    let mut primary = cluster.fixture.start("primary", None);
    let mut follower1 = cluster.spawn_follower(&[]);
    let mut primary_client = cluster.fixture.client("primary").await;
    let target2 = v1::ReplicationFollowerTarget {
        database_id: cluster.lineage.database_id().as_bytes().to_vec(),
        history_incarnation: cluster.lineage.history_incarnation(),
        leadership_epoch: cluster.lineage.leadership_epoch().get(),
        hold_id: FOLLOWER_HOLD_2.to_vec(),
    };
    let reg2 = primary_client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: next_request_id(),
                target: Some(target2),
                hold_budget_sequences: 4096,
                expires_at_application_sequence: None,
            },
            &cluster.admin,
        )
        .await
        .expect("register follower2");
    assert!(matches!(
        reg2.result,
        Some(v1::register_follower_response::Result::Receipt(_))
    ));

    let hold_dir = root.join("f2-backfill-hold");
    fs::create_dir_all(&hold_dir).expect("hold dir");
    let f2_spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd-online-cutover-fixture"))
        .expect("fixture bin")
        .clear_environment()
        .arg("--config")
        .expect("arg")
        .arg(&f2_cfg)
        .expect("cfg")
        .arg("--mode")
        .expect("mode")
        .arg("follower")
        .expect("val")
        .env("RIFFDB_TEST_DAEMON_FAILURE_EVIDENCE", "1")
        .expect("ev")
        .env("RIFFDB_FOLLOWER_BACKFILL_HOLD_DIR", &hold_dir)
        .expect("hold");
    let mut follower2 = ChildProcessController::spawn(&f2_spec).expect("spawn f2");
    let ready = follower2
        .wait_for_readiness("riffdbd-ready-v1\t", STARTUP_TIMEOUT)
        .expect("f2 ready");
    assert!(ready.starts_with("riffdbd-ready-v1\t"));

    // Start online migration: follower1 is ready, follower2 is held mid-backfill.
    let op = operation_id(0xb2);
    let _ = primary_client
        .apply_contract_migration(
            online_apply_request(&cluster.v2_bundle, &cluster.plan, op),
            &cluster.app,
        )
        .await
        .expect("quorum apply accepted");
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    while !hold_dir.join("reached.FollowerBackfillHeld").exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "follower2 never reached backfill hold"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // With T_S = min(1 + 1, 2) = 2 and follower2 held, primary MUST NOT
    // activate or propose prematurely while follower1 is ready.
    let mid_status = get_migration_op(&mut primary_client, &cluster.app, op).await;
    assert_eq!(
        active_contract_version(&mut primary_client, &cluster.app).await,
        1,
        "primary must remain on v1 until T_S = 2 followers prepare: {mid_status:?}"
    );
    assert_eq!(mid_status.proposal_attempts, 0);

    // Release follower2 backfill -> both prepare -> primary activates!
    fs::write(hold_dir.join("release.FollowerBackfill"), b"1").expect("release f2");
    let terminal = wait_for_migration_terminal(&mut primary_client, &cluster.app, op).await;
    assert_eq!(terminal.phase, v1::ContractMigrationPhase::Succeeded as i32);
    assert_eq!(
        terminal.followers_required, 2,
        "T_S = min(K + 1, |S|) = 2 for K = 1 with 2 registered followers"
    );
    assert_v2_rows(&mut primary_client, &cluster.app, ROWS + 1).await;

    let mut f1_client = cluster.fixture.client("follower").await;
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    wait_for_follower_contract_version(&mut f1_client, &cluster.app, 2, deadline, "f1").await;

    // Lossless switchover to follower1 preserves v2.
    let fence_op = next_request_id();
    let fenced = primary_client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: next_request_id(),
                operation_id: fence_op.clone(),
                target: Some(cluster.target.clone()),
                registration_generation: cluster.registration_generation,
            },
            &cluster.fence,
        )
        .await
        .expect("fence primary for lossless switchover");
    assert!(matches!(
        fenced.result,
        Some(v1::fence_replication_primary_response::Result::Receipt(_))
    ));
    drop(primary_client);

    // Retry lossless promotion until follower1 has applied the fence frame.
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    let receipt = loop {
        match f1_client
            .promote_follower(
                v1::PromoteFollowerRequest {
                    request_id: next_request_id(),
                    operation_id: next_request_id(),
                    fence_operation_id: fence_op.clone(),
                    target: Some(cluster.target.clone()),
                    registration_generation: cluster.registration_generation,
                    lossless_switchover: true,
                    accept_cutover_loss_operation_id: Vec::new(),
                },
                &cluster.admin,
            )
            .await
        {
            Ok(resp) => break resp.receipt.expect("receipt"),
            Err(_) if std::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(err) => panic!("lossless switchover to follower1 failed: {err:?}"),
        }
    };
    assert_eq!(receipt.application_rpo, 0);
    assert!(receipt.dropped_cutover_operation_id.is_empty());
    assert_v2_rows(&mut f1_client, &cluster.app, ROWS + 1).await;

    drop(f1_client);
    cluster.fixture.stop(&mut follower2);
    cluster.fixture.stop(&mut follower1);
    cluster.fixture.stop(&mut primary);
}
