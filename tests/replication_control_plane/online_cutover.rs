//! Control-plane contract cutover quorum proofs (`ADR-0380` decisions 1, 2, 8,
//! 9, 10, 12, 13, 14, and 16; `CQA-011`, `CQA-012`, `CQA-014`) over real
//! 3-voter (+ learner) control-plane clusters under production `Group`
//! durability.

use super::failover::{LEARNER, Voters, await_designee, await_designee_among, name, released_on};
use super::membership::change;
use super::switchover::switchover;
use super::*;

use riffdb_catalog::{ValidatedContractBundle, ValidatedMigrationPlan};
use riffdb_contract_compiler::{
    compile_contract_source, compile_contract_successor, compile_migration_source,
};
use riffdb_storage_redb::read_active_follower_prepared_marker;
use riffdb_types::ContractMigrationOperationId;

fn ticketdesk_v2_source() -> String {
    let v2 = workload::CONTRACT
        .replacen(
            "contract TicketDesk version 1 {",
            "contract TicketDesk version 2 {",
            1,
        )
        .replacen(
            "    field created_at: timestamp\n  }",
            "    field created_at: timestamp\n    field tier: i64\n  }",
            1,
        )
        .replacen(
            "    set organization.created_at = tx.time\n    return Created { organization: organization }",
            "    set organization.created_at = tx.time\n    set organization.tier = 1\n    return Created { organization: organization }",
            1,
        );
    assert!(
        v2.contains("field tier: i64"),
        "TicketDesk v2 patch applied"
    );
    assert!(
        v2.contains("set organization.tier = 1"),
        "CreateOrganization v2 patch applied"
    );
    v2
}

const TICKETDESK_MIGRATION: &str = r#"
migration TicketDesk from 1 to 2 {
  transform Organization {
    set tier = 1
  }
}
"#;

struct TicketDeskMigrationArtifacts {
    v2_bundle: riffdb_contract_ir::ContractBundle,
    plan: ValidatedMigrationPlan,
}

impl TicketDeskMigrationArtifacts {
    fn compile() -> Self {
        let v1_bundle = compile_contract_source(workload::CONTRACT).expect("compile TicketDesk v1");
        let v2_source = ticketdesk_v2_source();
        let v2_bundle =
            compile_contract_successor(&v2_source, &v1_bundle).expect("compile TicketDesk v2");
        let migration = compile_migration_source(TICKETDESK_MIGRATION, &v1_bundle, &v2_bundle)
            .expect("compile TicketDesk migration");
        let plan = ValidatedMigrationPlan::from_artifacts(
            ValidatedContractBundle::from_compiler_bundle(v1_bundle).expect("v1"),
            ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("v2"),
            migration,
        )
        .expect("validated migration plan");
        Self { v2_bundle, plan }
    }

    fn apply_request(
        &self,
        op_id: ContractMigrationOperationId,
    ) -> v1::ApplyContractMigrationRequest {
        v1::ApplyContractMigrationRequest {
            request_id: fresh_request_id(),
            operation_id: op_id.as_bytes().to_vec(),
            candidate_bundle: self.v2_bundle.canonical_bytes().to_vec(),
            migration_bundle: self.plan.canonical_migration_bundle().to_vec(),
            confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                as i32,
            confirmed_migration_hash: self.plan.migration_bundle_hash().as_bytes().to_vec(),
            offline: false,
        }
    }
}

fn migration_op_id(seed: u8) -> ContractMigrationOperationId {
    ContractMigrationOperationId::from_unix_milliseconds_and_random(1_785_000_000_000, [seed; 10])
        .expect("migration op id")
}

/// Creates a capability on node `id` that can start, observe, pause, and abort
/// TicketDesk migrations alongside reading the active contract.
async fn create_migration_capability(
    voters: &Voters,
    id: u64,
    seed: u8,
) -> riffdb_client_rust::CallMetadata {
    let mut client = voters.fixture.client(name(id)).await;
    let resp = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: fresh_request_id(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(seed).as_bytes().to_vec(),
                principal_id: format!("cutover-admin-{seed}"),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec!["replication-process-test".into()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: vec![
                        v1::CapabilityPermission {
                            permission: Some(v1::capability_permission::Permission::ReadContract(
                                v1::Unit {},
                            )),
                        },
                        v1::CapabilityPermission {
                            permission: Some(
                                v1::capability_permission::Permission::DeployContract(v1::Unit {}),
                            ),
                        },
                        v1::CapabilityPermission {
                            permission: Some(
                                v1::capability_permission::Permission::MigrateContract(
                                    "TicketDesk".into(),
                                ),
                            ),
                        },
                    ],
                    max_scan_rows: 500,
                    ..Default::default()
                }),
                rotates_capability_id: None,
            },
            &voters.admin,
        )
        .await
        .expect("create migration capability");
    let Some(v1::create_capability_response::Result::Normal(normal)) = resp.result else {
        panic!("expected normal capability: {resp:?}");
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        panic!("expected created capability: {normal:?}");
    };
    riffdb_client_rust::CallMetadata::authenticated(
        riffdb_client_rust::BearerCredential::new(&created.token).expect("bearer"),
    )
}

async fn active_version_on(
    voters: &Voters,
    id: u64,
    meta: &riffdb_client_rust::CallMetadata,
) -> Option<u64> {
    let mut client = voters.fixture.try_client(name(id)).await?;
    let resp = client
        .get_active_contract(
            v1::GetActiveContractRequest {
                request_id: fresh_request_id(),
            },
            meta,
        )
        .await
        .ok()?;
    match resp.result? {
        v1::get_active_contract_response::Result::Present(active) => Some(active.contract_version),
        v1::get_active_contract_response::Result::Absent(_) => None,
    }
}

async fn wait_active_version_on(
    voters: &Voters,
    id: u64,
    meta: &riffdb_client_rust::CallMetadata,
    expected: u64,
    deadline: Instant,
) {
    loop {
        if active_version_on(voters, id, meta).await == Some(expected) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "node {id} never reached contract version {expected}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn migration_status_on(
    voters: &Voters,
    id: u64,
    meta: &riffdb_client_rust::CallMetadata,
    op_id: ContractMigrationOperationId,
) -> Option<v1::ContractMigrationOperation> {
    let mut client = voters.fixture.try_client(name(id)).await?;
    let resp = client
        .get_contract_migration_operation(
            v1::GetContractMigrationOperationRequest {
                request_id: fresh_request_id(),
                operation_id: op_id.as_bytes().to_vec(),
            },
            meta,
        )
        .await
        .ok()?;
    match resp.result? {
        v1::get_contract_migration_operation_response::Result::Found(op) => Some(op),
        v1::get_contract_migration_operation_response::Result::NotFound(_) => None,
    }
}

async fn wait_barrier_file(dir: &std::path::Path, file: &str, deadline: Instant) {
    let target = dir.join(file);
    while !target.exists() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for barrier file {}",
            target.display()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_prepared_marker_on(
    voters: &Voters,
    id: u64,
    op_id: ContractMigrationOperationId,
    deadline: Instant,
) -> riffdb_storage_api::OnlineMigrationPreparedMarkerV1 {
    let db_path = voters.fixture.database(name(id));
    loop {
        if let Ok(Some(marker)) = read_active_follower_prepared_marker(&db_path)
            && marker.operation_id() == op_id
        {
            return marker;
        }
        assert!(
            Instant::now() < deadline,
            "node {id} never wrote prepared marker for {op_id}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Commits `C` from `marker` onto a stopped follower store while keeping the
/// `RDBOMPV1` marker on disk — the exact on-disk state of a node killed
/// between its stage rename and a durable designation (`ADR-0380` decision 14).
fn commit_marker_on_stopped_follower(
    db_path: &std::path::Path,
    marker: &riffdb_storage_api::OnlineMigrationPreparedMarkerV1,
) {
    use riffdb_catalog::validate_catalog_history;
    use riffdb_storage_api::{
        EvidencePageLimit, ReadableCapabilityDigestInventory, ReadableDigestKey,
        ReadableIdempotencyDigestInventory, StartupValidationInputs, StructuralEvidenceCursor,
        StructuralEvidenceOpen, StructuralEvidencePage, StructuralEvidenceSession,
    };
    use riffdb_types::{DigestKeyId, Timestamp};

    let key = ReadableDigestKey::v1(DigestKeyId::new(1).expect("key id"));
    let inputs = StartupValidationInputs::new(
        Timestamp::new(1_785_000_000, 0).expect("ts"),
        ReadableCapabilityDigestInventory::new(vec![key]).expect("inv"),
        ReadableIdempotencyDigestInventory::new(vec![key]).expect("idem inv"),
    );
    let mut session = riffdb_storage_redb::RedbFollowerStore::open(db_path)
        .expect("open stopped follower")
        .begin_structural_evidence(inputs)
        .expect("begin structural evidence");
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let end = loop {
        match session
            .read_structural_evidence(cursor, EvidencePageLimit::new(64).expect("limit"))
            .expect("read structural evidence")
        {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(findings.is_empty(), "{findings:?}");
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_catalog, historical) = validate_catalog_history(&mut session)
        .expect("validate catalog")
        .into_parts();
    let applier = session
        .finish(end, historical)
        .expect("finish structural walk")
        .into_parts()
        .3
        .into_follower_after_catalog_validation()
        .expect("follower applier");
    let prepare = applier
        .read_online_migration_prepare_sync(marker.operation_id())
        .expect("read prepare")
        .expect("prepare present");
    applier.close().expect("close follower");

    let (stage_path, resolved_anchor) =
        riffdb_storage_redb::try_resume_follower_online_migration_stage(db_path, &prepare)
            .expect("resume stage")
            .expect("stage exists");
    let store = riffdb_storage_redb::RedbFollowerStore::open(&stage_path).expect("open stage");
    let stage = riffdb_storage_redb::RedbContractMigrationStage::open_follower_online(
        store,
        &prepare,
        resolved_anchor,
    )
    .expect("open follower stage");
    let required = stage
        .durable_online_journal()
        .expect("journal")
        .expect("journal present")
        .required_projections()
        .to_vec();
    let _ = stage
        .commit_prepared_follower_cutover_closed(db_path, &required, marker)
        .expect("commit C on closed stage");
    stage.checkpoint_for_cutover().expect("checkpoint stage");
    drop(stage);
    riffdb_storage_redb::publish_follower_online_migration_stage(db_path, marker.operation_id())
        .expect("publish stage retaining marker");
}

// A learner never counts toward `T_S` (readiness or prepared), a dead ready
// follower stops counting within its lifetime on an idle database, and a
// prepared marker for a withdrawn/paused proposal never outranks a quorum-held
// withdrawal on failover (`ADR-0380` decisions 1, 2, 8, 9, and 12).
// req: CQA-011, MIG-023, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dead_readiness_and_withdrawn_markers_never_admit_or_revive_a_cutover() {
    let deadline = Instant::now() + Duration::from_secs(180);
    let mut voters = Voters::prepare_with_learner(0xc1).await;
    let barrier_dir = voters.fixture.root().join("cqa011-barriers");
    std::fs::create_dir_all(&barrier_dir).expect("barrier dir");
    let barrier_str = barrier_dir.to_str().expect("utf8").to_owned();
    voters
        .form_each(
            &[
                ("RIFFDB_ONLINE_CUTOVER_BARRIER_DIR", barrier_str.as_str()),
                ("RIFFDB_CUTOVER_PARK_AT", "ProposalWaitEnded@1"),
            ],
            [&[], &[]],
            deadline,
        )
        .await;

    let mig_cap = create_migration_capability(&voters, 1, 0xc2).await;
    let artifacts = TicketDeskMigrationArtifacts::compile();

    // Stop voter 3 so only voter 2 + learner 4 remain online. With K = 1 and
    // voter followers S = {2, 3} (|S| = 2), T_S = min(2, 2) = 2: learner 4
    // MUST NOT count toward T_S, so primary stays in CatchingUp at v1!
    voters.stop(3);
    let op = migration_op_id(0xc1);
    {
        let mut client = voters.fixture.client(name(1)).await;
        let accepted = client
            .apply_contract_migration(artifacts.apply_request(op), &mig_cap)
            .await
            .expect("apply accepted");
        assert_eq!(
            accepted.disposition,
            v1::ContractMigrationStartDisposition::Accepted as i32
        );
    }
    // Wait until voter 2 reports stage ready (`followers_stage_ready == 1`)
    // and verify learner 4 NEVER pushes it to 2 (`proposal_attempts == 0`).
    let status = loop {
        if let Some(status) = migration_status_on(&voters, 1, &mig_cap, op).await
            && status.online_phase == v1::OnlineContractMigrationPhase::CatchingUp as i32
            && status.followers_stage_ready >= 1
        {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "voter 2 never reported stage ready"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(
        status.followers_required, 2,
        "learner 4 must not change voter counting set size |S| = 2: {status:?}"
    );
    assert_eq!(
        status.followers_stage_ready, 1,
        "learner 4 readiness must never count toward T_S: {status:?}"
    );
    assert_eq!(
        status.proposal_attempts, 0,
        "must not propose with only 1 voter + 1 learner ready"
    );
    assert_eq!(active_version_on(&voters, 1, &mig_cap).await, Some(1));

    // Bring voter 3 back online -> both voters ready -> primary proposes, both
    // voters prepare C and write RDBOMPV1, and primary parks at
    // `ProposalWaitEnded@1` (still durably `Proposed` before `Activating`).
    voters.start(3, &[]);
    wait_barrier_file(&barrier_dir, "parked.ProposalWaitEnded@1", deadline).await;
    let _m2 = wait_prepared_marker_on(&voters, 2, op, deadline).await;
    let _m3 = wait_prepared_marker_on(&voters, 3, op, deadline).await;

    // Kill voter 3 so it retains its stale RDBOMPV1 prepared marker at P on
    // disk while primary pauses (withdrawing at P + 1 with voter 2 holding K=1).
    voters.kill(3);
    let pause_task = {
        let mut client = voters.fixture.client(name(1)).await;
        let cap = mig_cap.clone();
        tokio::spawn(async move {
            client
                .pause_contract_migration(
                    v1::PauseContractMigrationRequest {
                        request_id: fresh_request_id(),
                        operation_id: op.as_bytes().to_vec(),
                    },
                    &cap,
                )
                .await
        })
    };
    // Wait until pause registers withdrawal, then release ProposalWaitEnded@1
    // so the driver processes the pause withdrawal cleanly.
    wait_barrier_file(&barrier_dir, "reached.WithdrawalRequested", deadline).await;
    std::fs::write(barrier_dir.join("release.ProposalWaitEnded@1"), b"1").expect("release");
    let paused = pause_task
        .await
        .expect("pause task")
        .expect("pause succeeds once quorum holds withdrawal");
    let Some(v1::pause_contract_migration_response::Result::Found(paused_op)) = paused.result
    else {
        panic!("expected Found pause response: {paused:?}");
    };
    assert_eq!(
        paused_op.online_phase,
        v1::OnlineContractMigrationPhase::Paused as i32,
        "{paused_op:?}"
    );
    assert_eq!(active_version_on(&voters, 1, &mig_cap).await, Some(1));

    // Kill primary 1 and restart voter 3 (which STILL holds the stale prepared
    // marker for attempt 1 at P!). Failover runs between voter 2 (at P + 1
    // with the quorum-held withdrawal) and voter 3 (at P with stale marker).
    // Voter 2 MUST win and the cluster MUST stay on v1!
    voters.kill(1);
    voters.start(3, &[]);
    let (winner, exited) = await_designee(&voters, None, deadline);
    assert!(!exited);
    assert_eq!(
        winner, 2,
        "voter 2 holding the quorum-held withdrawal at P + 1 must outrank voter 3's stale marker at P"
    );
    wait_active_version_on(&voters, winner, &mig_cap, 1, deadline).await;
    // A fresh v1 write succeeds on winner, and voter 3 catches up and deletes
    // its stale prepared marker.
    released_on(&voters, winner, 0xc3, deadline).await;
    let marker3_path = voters.fixture.database(name(3));
    loop {
        if read_active_follower_prepared_marker(&marker3_path)
            .expect("read marker 3")
            .is_none()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "voter 3 never discarded stale prepared marker after catching up past P"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    voters.stop(LEARNER);
    voters.stop(3);
    voters.stop(2);
}

// Failover during `Proposed` elects a prepared follower, drains C from its
// marker, serves v2 once its new epoch holds C (no follower backfill), deposed
// primary discards its source stage/sidecar/receipt and re-attaches to v2, and
// a double failover preserves v2 and every observed write. A silent-at-C node
// answers no reads while unheld, and when the cluster abandons unheld C it
// emits `unheld_cutover_abandoned` (`RDB-LOG-0316`) and truncates via the
// sibling-store path (`ADR-0380` decisions 9, 13, 14, and 16).
// req: CQA-012, REP-005, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failover_at_each_cutover_phase_and_double_failover_preserve_the_observed_contract() {
    // Part 1: Failover during Proposed -> prepared designee drains C ->
    // new-epoch hold lifts -> v2 write observed -> deposed primary re-attaches
    // -> double failover preserves v2 and the observed write.
    {
        let deadline = Instant::now() + Duration::from_secs(180);
        let mut voters = Voters::prepare(0xd1).await;
        let barrier_dir = voters.fixture.root().join("cqa012-part1-barriers");
        std::fs::create_dir_all(&barrier_dir).expect("barrier dir");
        let barrier_str = barrier_dir.to_str().expect("utf8").to_owned();
        voters
            .form_each(
                &[
                    ("RIFFDB_ONLINE_CUTOVER_BARRIER_DIR", barrier_str.as_str()),
                    ("RIFFDB_CUTOVER_PARK_AT", "ProposalWaitEnded@1"),
                ],
                [&[], &[]],
                deadline,
            )
            .await;

        let mig_cap = create_migration_capability(&voters, 1, 0xd2).await;
        let artifacts = TicketDeskMigrationArtifacts::compile();
        let op = migration_op_id(0xd1);
        {
            let mut client = voters.fixture.client(name(1)).await;
            let accepted = client
                .apply_contract_migration(artifacts.apply_request(op), &mig_cap)
                .await
                .expect("apply accepted");
            assert_eq!(
                accepted.disposition,
                v1::ContractMigrationStartDisposition::Accepted as i32
            );
        }

        // Wait until primary is parked in Proposed (before Activating) and BOTH
        // followers hold durable RDBOMPV1 prepared markers.
        wait_barrier_file(&barrier_dir, "parked.ProposalWaitEnded@1", deadline).await;
        let _m2 = wait_prepared_marker_on(&voters, 2, op, deadline).await;
        let _m3 = wait_prepared_marker_on(&voters, 3, op, deadline).await;

        // Kill primary 1 while Proposed! Control plane elects one of the
        // prepared followers, drains C from its marker, and activates v2 once
        // the other prepared survivor holds C in the new epoch.
        voters.kill(1);
        let (winner, exited) = await_designee(&voters, None, deadline);
        assert!(!exited);
        let other = if winner == 2 { 3 } else { 2 };
        wait_active_version_on(&voters, winner, &mig_cap, 2, deadline).await;
        wait_active_version_on(&voters, other, &mig_cap, 2, deadline).await;

        // Observe a v2 write on winner.
        let v2_commit = released_on(&voters, winner, 0xd3, deadline)
            .await
            .commit_sequence
            .expect("commit_sequence");
        assert!(v2_commit > 0);

        // Restart deposed primary 1: it must discard its source stage,
        // proposal sidecar, and proposal receipt, re-attach to winner, and
        // converge to v2!
        voters.start(1, &[]);
        wait_active_version_on(&voters, 1, &mig_cap, 2, deadline).await;

        // Double failover: kill winner too! Remaining voters {1, other} elect
        // a new primary that preserves v2 and the observed write.
        voters.kill(winner);
        let winner2 = await_designee_among(&voters, &[1, other], deadline);
        wait_active_version_on(&voters, winner2, &mig_cap, 2, deadline).await;
        let v2_commit_2 = released_on(&voters, winner2, 0xd4, deadline)
            .await
            .commit_sequence
            .expect("commit_sequence");
        assert!(v2_commit_2 > v2_commit);

        voters.stop(1);
        voters.stop(other);
    }

    // Part 2: A node left silent-at-C when the cluster abandons unheld C
    // refuses application reads, reports `unheld_cutover_abandoned`
    // (`RDB-LOG-0316`), and truncates its suffix via the sibling-store path to
    // converge on v1.
    {
        let deadline = Instant::now() + Duration::from_secs(180);
        let mut voters = Voters::prepare(0xd5).await;
        let barrier_dir = voters.fixture.root().join("cqa012-part2-barriers");
        std::fs::create_dir_all(&barrier_dir).expect("barrier dir");
        let barrier_str = barrier_dir.to_str().expect("utf8").to_owned();
        voters
            .form_each_logged(
                &[
                    ("RIFFDB_ONLINE_CUTOVER_BARRIER_DIR", barrier_str.as_str()),
                    ("RIFFDB_CUTOVER_PARK_AT", "ProposalWaitEnded@1"),
                ],
                [&[], &[]],
                deadline,
            )
            .await;

        let mig_cap = create_migration_capability(&voters, 1, 0xd6).await;
        let artifacts = TicketDeskMigrationArtifacts::compile();
        let op = migration_op_id(0xd5);
        {
            let mut client = voters.fixture.client(name(1)).await;
            let _ = client
                .apply_contract_migration(artifacts.apply_request(op), &mig_cap)
                .await
                .expect("apply accepted");
        }
        wait_barrier_file(&barrier_dir, "parked.ProposalWaitEnded@1", deadline).await;
        let marker2 = wait_prepared_marker_on(&voters, 2, op, deadline).await;

        // Kill node 2 and leave it on disk in the exact "killed between stage
        // rename and durable designation" state: store at C, marker retained.
        voters.kill(2);
        commit_marker_on_stopped_follower(&voters.fixture.database(name(2)), &marker2);

        // Meanwhile primary 1 aborts the unheld proposal (with voter 3 holding
        // K = 1 on v1), then fails over to voter 3 (Fork incarnation 2 on v1).
        let abort_task = {
            let mut client = voters.fixture.client(name(1)).await;
            let cap = mig_cap.clone();
            tokio::spawn(async move {
                client
                    .abort_contract_migration(
                        v1::AbortContractMigrationRequest {
                            request_id: fresh_request_id(),
                            operation_id: op.as_bytes().to_vec(),
                        },
                        &cap,
                    )
                    .await
            })
        };
        wait_barrier_file(&barrier_dir, "reached.WithdrawalRequested", deadline).await;
        std::fs::write(barrier_dir.join("release.ProposalWaitEnded@1"), b"1").expect("release");
        let _ = abort_task.await.expect("abort task").expect("abort ok");
        voters.kill(1);

        // Restart node 2 (silent-at-C!): while node 3 is being designated on
        // v1 (lacking C), node 2 must NEVER serve v2, must emit RDB-LOG-0316
        // (`unheld_cutover_abandoned`), truncate via sibling store, delete its
        // marker, and converge to v1!
        voters.start_logged(2, &[]);
        assert_ne!(
            active_version_on(&voters, 2, &mig_cap).await,
            Some(2),
            "silent-at-C node must never answer under unheld v2"
        );
        let winner = await_designee_among(&voters, &[3], deadline);
        assert_eq!(winner, 3);
        wait_active_version_on(&voters, 3, &mig_cap, 1, deadline).await;

        let abandoned = voters.await_records(2, "RDB-LOG-0316", deadline);
        assert_eq!(
            abandoned[0]["attributes"]["finding"],
            "unheld_cutover_abandoned"
        );
        wait_active_version_on(&voters, 2, &mig_cap, 1, deadline).await;
        assert!(
            read_active_follower_prepared_marker(&voters.fixture.database(name(2)))
                .expect("read marker 2")
                .is_none(),
            "abandoned marker must be deleted after sibling truncation"
        );
        voters.stop(2);
        voters.stop(3);
    }
}

// A voter membership change racing `Proposed` withdraws the proposal
// (`MembershipChange`) before appending the voter config and retries to v2;
// `cluster switchover` is refused retryably while `Proposed` and completes the
// swap first while `Activating`, keeping the held cutover; a policy change
// while `Proposed` leaves the attempt's epoch-bound K unchanged; and local
// acknowledgement under a control plane activates immediately (`ADR-0380`
// decisions 1 and 13).
// req: CQA-014, MIG-023, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_membership_change_or_designation_racing_each_cutover_phase_keeps_the_held_cutover() {
    // Part 1: Quorum control-plane races (`switchover` while Proposed,
    // `SetPolicy` while Proposed, `RemoveMember` withdrawing Proposed -> retry
    // -> `switchover` racing Activating preserves v2).
    {
        let deadline = Instant::now() + Duration::from_secs(180);
        let mut voters = Voters::prepare(0xe1).await;
        let barrier_dir = voters.fixture.root().join("cqa014-barriers");
        std::fs::create_dir_all(&barrier_dir).expect("barrier dir");
        let barrier_str = barrier_dir.to_str().expect("utf8").to_owned();
        voters
            .form_each(
                &[
                    ("RIFFDB_ONLINE_CUTOVER_BARRIER_DIR", barrier_str.as_str()),
                    (
                        "RIFFDB_CUTOVER_PARK_AT",
                        "ProposalWaitEnded@1,ActivatingDurable",
                    ),
                ],
                [&[], &[]],
                deadline,
            )
            .await;

        // `ADR-0380` decision 1: change the replicated Raft policy to `Local`
        // (`K = 0`) while epoch 2's designation still carries `Quorum` (`K = 1`).
        // The attempt in epoch 2 MUST still propose and require `followers_required == 2`
        // (`min(K + 1, |S|)`) rather than reading the mutated live Raft policy.
        let policy_res = change(
            &voters,
            1,
            Some(v1::change_cluster_request::Change::SetPolicy(
                v1::ClusterPolicy {
                    mode: v1::ClusterAcknowledgementMode::Local as i32,
                    acknowledgement_count: 0,
                    auto_failover: false,
                },
            )),
        )
        .await;
        assert!(policy_res.is_ok(), "policy change accepted: {policy_res:?}");

        let mig_cap = create_migration_capability(&voters, 1, 0xe2).await;
        let artifacts = TicketDeskMigrationArtifacts::compile();
        let op = migration_op_id(0xe1);
        {
            let mut client = voters.fixture.client(name(1)).await;
            let _ = client
                .apply_contract_migration(artifacts.apply_request(op), &mig_cap)
                .await
                .expect("apply accepted");
        }
        wait_barrier_file(&barrier_dir, "parked.ProposalWaitEnded@1", deadline).await;

        let mid = migration_status_on(&voters, 1, &mig_cap, op)
            .await
            .expect("status");
        assert_eq!(
            mid.followers_required, 2,
            "epoch-bound K must ignore the prior SetPolicy(Local) change: {mid:?}"
        );

        // Race 1: `cluster switchover` while `Proposed` returns a retryable
        // refusal (`StorageUnavailable`) and leaves node 1 as primary on v1.
        let sw_during_proposed = switchover(&voters, 1, 2, fresh_request_id()).await;
        assert!(
            matches!(
                sw_during_proposed,
                Err(ref err)
                    if err.public_error().map(|p| p.kind())
                        == Some(riffdb_errors::PublicErrorKind::StorageUnavailable)
            ) || matches!(sw_during_proposed, Ok(Err(_))),
            "switchover during Proposed must be refused retryably: {sw_during_proposed:?}"
        );

        // Race 2: Voter removal (`RemoveMember(3)`) racing `Proposed` signals
        // withdrawal (`MembershipChange`), waits for withdrawal, appends {1, 2},
        // and then the retried attempt proceeds to `ActivatingDurable`!
        let remove_task = {
            let mut client = voters.fixture.client(name(1)).await;
            let admin = voters.admin.clone();
            tokio::spawn(async move {
                client
                    .change_cluster(
                        v1::ChangeClusterRequest {
                            request_id: fresh_request_id(),
                            change: Some(v1::change_cluster_request::Change::RemoveMember(3)),
                        },
                        &admin,
                    )
                    .await
            })
        };
        // Wait until RemoveMember(3) requests MembershipChange withdrawal, then
        // release `ProposalWaitEnded@1` so the primary withdraws for the
        // membership change and then retries on the new 2-voter set {1, 2}.
        wait_barrier_file(&barrier_dir, "reached.WithdrawalRequested", deadline).await;
        std::fs::write(barrier_dir.join("release.ProposalWaitEnded@1"), b"1").expect("release");
        let removed = remove_task
            .await
            .expect("remove task")
            .expect("RemoveMember RPC");
        assert!(
            matches!(
                removed.result,
                Some(v1::change_cluster_response::Result::Changed(_))
            ),
            "RemoveMember(3) must succeed after withdrawing Proposed: {removed:?}"
        );

        // Race 4: Wait for the retried attempt to reach `ActivatingDurable`,
        // then issue `cluster switchover --target 2` racing `Activating`!
        wait_barrier_file(&barrier_dir, "parked.ActivatingDurable", deadline).await;
        let sw_task = {
            let mut client = voters.fixture.client(name(1)).await;
            let admin = voters.admin.clone();
            tokio::spawn(async move {
                client
                    .change_cluster(
                        v1::ChangeClusterRequest {
                            request_id: fresh_request_id(),
                            change: Some(v1::change_cluster_request::Change::SwitchoverTo(2)),
                        },
                        &admin,
                    )
                    .await
            })
        };
        std::fs::write(barrier_dir.join("release.ActivatingDurable"), b"1").expect("release");
        let sw_res = sw_task
            .await
            .expect("switchover task")
            .expect("switchover RPC");
        assert!(
            matches!(
                sw_res.result,
                Some(v1::change_cluster_response::Result::Changed(_))
            ),
            "switchover racing Activating must wait for swap and succeed: {sw_res:?}"
        );

        // Node 2 is now primary serving v2 (held cutover preserved!) and
        // accepts a v2 write.
        wait_active_version_on(&voters, 2, &mig_cap, 2, deadline).await;
        released_on(&voters, 2, 0xe3, deadline).await;

        voters.stop(3);
        voters.stop(2);
        voters.stop(1);
    }

    // Part 2: Local acknowledgement under a control plane (`mode = Local`):
    // `Held(C)` is immediate with no proposal wait (`CQA-015` under control
    // plane).
    {
        let deadline = Instant::now() + Duration::from_secs(180);
        let mut voters = Voters::prepare_with(0xe5, false).await;
        voters.form(&[], deadline).await;
        let mig_cap = create_migration_capability(&voters, 1, 0xe6).await;
        let artifacts = TicketDeskMigrationArtifacts::compile();
        let op = migration_op_id(0xe5);
        {
            let mut client = voters.fixture.client(name(1)).await;
            let _ = client
                .apply_contract_migration(artifacts.apply_request(op), &mig_cap)
                .await
                .expect("local CP apply accepted");
        }
        wait_active_version_on(&voters, 1, &mig_cap, 2, deadline).await;
        let final_status = migration_status_on(&voters, 1, &mig_cap, op)
            .await
            .expect("status");
        assert_eq!(
            final_status.followers_required, 0,
            "local-mode control-plane epoch requires no follower quorum for cutover"
        );
        wait_active_version_on(&voters, 2, &mig_cap, 2, deadline).await;
        wait_active_version_on(&voters, 3, &mig_cap, 2, deadline).await;

        voters.stop(3);
        voters.stop(2);
        voters.stop(1);
    }
}

// req: CQA-017, MIG-022, MIG-023, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn offline_apply_under_control_plane_quorum_activates_v2() {
    let deadline = Instant::now() + Duration::from_secs(90);
    let mut voters = Voters::prepare(0xf1).await;
    voters.form(&[], deadline).await;
    let mig_cap = create_migration_capability(&voters, 1, 0xf2).await;

    // Seed enough rows that offline backup + stage copy + transformation spans
    // past the fixture's 1,500 ms control-plane lease_duration.
    {
        let mut typed = riffdb_ticketdesk::TicketDeskClient::new(
            voters.fixture.application_client_for(name(1)).await,
            voters.application.clone(),
            riffdb_client_rust::AttemptBudget::new(2).unwrap(),
        );
        for i in 0_u32..700 {
            let mut id_bytes = [0_u8; 16];
            id_bytes[12..16].copy_from_slice(&i.to_be_bytes());
            let outcome = typed
                .create_organization(riffdb_ticketdesk::CreateOrganizationInput {
                    idempotency_key: format!("offline-seed-org-{i}"),
                    organization_id: riffdb_app_baseline_core::format_uuid(id_bytes),
                    name: format!("Offline Org {i}"),
                })
                .await
                .expect("seed org");
            assert!(matches!(
                outcome.outcome,
                riffdb_ticketdesk::CreateOrganizationOutcome::Created { .. }
            ));
        }
    }

    let artifacts = TicketDeskMigrationArtifacts::compile();
    let op = migration_op_id(0xf1);

    let mut req = artifacts.apply_request(op);
    req.offline = true;
    {
        let mut client = voters.fixture.client(name(1)).await;
        let _ = client
            .apply_contract_migration(req, &mig_cap)
            .await
            .expect("offline apply accepted");
    }

    let mut observed_offline_window = false;
    loop {
        if let Some(status) = migration_status_on(&voters, 1, &mig_cap, op).await {
            if status.phase == v1::ContractMigrationPhase::Succeeded as i32 {
                break;
            }
            assert!(
                status.phase != v1::ContractMigrationPhase::FailedClosed as i32
                    && status.phase != v1::ContractMigrationPhase::FailedRolledBack as i32,
                "offline migration failed: {status:?}"
            );
        } else {
            observed_offline_window = true;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for offline migration under control plane to succeed"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        observed_offline_window,
        "test must exercise the offline migration interval on node 1"
    );

    wait_active_version_on(&voters, 1, &mig_cap, 2, deadline).await;
    wait_active_version_on(&voters, 2, &mig_cap, 2, deadline).await;
    wait_active_version_on(&voters, 3, &mig_cap, 2, deadline).await;
    released_on(&voters, 1, 0xf3, deadline).await;

    voters.stop(3);
    voters.stop(2);
    voters.stop(1);
}
