//! One hold deadline per cutover attempt (`ADR-0380` Amendment 3) on real
//! daemons under production-default durability (`Group`). Every attempt has
//! one deadline D, three seconds of park ceiling less the 1,550 ms swap
//! budget after the gate began parking writes. An attempt that cannot write
//! `Activating` by D ends cleanly and retries after a backoff (1 s doubling
//! to 60 s); after ten consecutive ended attempts the migration pauses with
//! the cause in its status. Once `Activating` is durable the swap is
//! committed: parked writes wait for the release or their own deadline,
//! never the park ceiling. Slowness is induced only by the cutover fixture's
//! delay hook (`RIFFDB_CUTOVER_DELAY_*`), which holds one schedule point's
//! thread; the deadline counts that time, while a test's barrier parks are
//! not counted.
// req: MIG-022, MIG-024

use super::quorum_proposal::{QuorumProposal, Reports};
use super::*;

const ROWS: u64 = 12;
/// Longer than the 1,450 ms from the gate's proposal mode to D, and short
/// enough that a write parked behind the slowed attempt is answered within
/// the park ceiling once it is withdrawn.
const SLOW_STEP_MS: &str = "1500";
/// Longer than the 3 s park ceiling.
const OVERRUN_MS: &str = "3500";
/// The interval between one writer's writes: a steady load the catch-up
/// worker outpaces, not a synchronization.
const WRITE_PACE: Duration = Duration::from_millis(25);
/// The pace of the single writer across ten attempts and their backoffs.
const LIGHT_WRITE_PACE: Duration = Duration::from_millis(100);

/// What one write came to, and how long it took.
struct WriteOutcome {
    id: u64,
    took: Duration,
    error: Option<String>,
}

/// Writers, each on its own connection, saving rows until stopped, each at
/// most one write per `pace`, so the catch-up worker converges
/// between attempts. A failed write is recorded, never retried.
struct Writers {
    stop: Arc<AtomicBool>,
    tasks: Vec<tokio::task::JoinHandle<Vec<WriteOutcome>>>,
}

impl Writers {
    async fn start(
        fixture: &ClusterFixture,
        meta: &CallMetadata,
        count: u64,
        pace: Duration,
    ) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let mut tasks = Vec::new();
        for writer in 0..count {
            let stop = Arc::clone(&stop);
            let meta = meta.clone();
            let mut client = fixture.client("primary").await;
            tasks.push(tokio::spawn(async move {
                let mut outcomes = Vec::new();
                let mut id = 100_000 * (writer + 1);
                let mut pace = tokio::time::interval(pace);
                pace.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                while !stop.load(Ordering::Acquire) {
                    pace.tick().await;
                    let started = std::time::Instant::now();
                    let result = client
                        .execute(
                            v1::ExecuteCommandRequest {
                                request_id: next_request_id(),
                                command_name: "SaveRow".into(),
                                expected_contract_version: Some(1),
                                input: Some(record_val(vec![
                                    ("idempotency_key", str_val(&format!("deadline-{id}"))),
                                    ("id", u64_val(id)),
                                    ("value", i64_val((id % 300) as i64)),
                                ])),
                            },
                            &meta,
                        )
                        .await;
                    outcomes.push(WriteOutcome {
                        id,
                        took: started.elapsed(),
                        error: match result {
                            Ok(response) if response.commit_sequence > 0 => None,
                            Ok(response) => Some(format!("no commit: {response:?}")),
                            Err(error) => Some(format!("{error:?}")),
                        },
                    });
                    id += 1;
                }
                outcomes
            }));
        }
        Self { stop, tasks }
    }

    /// Stops the writers and asserts that none of their writes failed;
    /// returns the longest write.
    async fn stop_without_failures(self) -> Duration {
        self.stop.store(true, Ordering::Release);
        let mut written = 0;
        let mut longest = Duration::ZERO;
        for task in self.tasks {
            for outcome in task.await.expect("writer task") {
                if let Some(error) = &outcome.error {
                    panic!(
                        "SaveRow({}) failed after {:?} during the cutover: {error}",
                        outcome.id, outcome.took
                    );
                }
                written += 1;
                longest = longest.max(outcome.took);
            }
        }
        assert!(written > 0, "the writers committed during the migration");
        longest
    }
}

/// A plain primary under local acknowledgement, run by the cutover fixture
/// with `envs`, with a migration accepted.
struct LocalPrimary {
    fixture: ClusterFixture,
    barrier_dir: PathBuf,
    primary: ChildProcessController,
    client: RiffDbClient,
    app_meta: CallMetadata,
    operation_id: ContractMigrationOperationId,
}

impl LocalPrimary {
    async fn start(label: &str, seed: u8, envs: &[(&str, &str)]) -> Self {
        let fixture = ClusterFixture::new(label);
        let barrier_dir = fixture.root.path().join("cutover-barriers");
        fs::create_dir_all(&barrier_dir).expect("create barrier dir");
        let mut boot = fixture.start("primary", None);
        fixture.stop(&mut boot);
        let (_lineage, admin_meta) = fixture.seed_primary_bootstrap();
        let primary = fixture.start_cutover_fixture(&barrier_dir, envs);
        let mut client = fixture.client("primary").await;
        deploy_contract_source(&mut client, &admin_meta, GATE_A_V1).await;
        let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
        let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
        let app_meta = create_union_capability(
            &mut client,
            &admin_meta,
            GATE_A_LINEAGE,
            &v1_bundle,
            &v2_bundle,
            seed,
        )
        .await;
        for id in 1..=ROWS {
            exec_save_row(&mut client, &app_meta, Some(1), id, (id * 3) as i64).await;
        }
        Self {
            fixture,
            barrier_dir,
            primary,
            client,
            app_meta,
            operation_id: operation_id(seed.wrapping_add(1)),
        }
    }

    async fn apply(&mut self) {
        let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
        let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
        let migration = compile_migration_source(GATE_A_MIGRATION, &v1_bundle, &v2_bundle)
            .expect("compile migration");
        let plan = ValidatedMigrationPlan::from_artifacts(
            ValidatedContractBundle::from_compiler_bundle(v1_bundle).expect("v1"),
            ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("v2"),
            migration,
        )
        .expect("plan");
        let accepted = self
            .client
            .apply_contract_migration(
                v1::ApplyContractMigrationRequest {
                    request_id: next_request_id(),
                    operation_id: self.operation_id.as_bytes().to_vec(),
                    candidate_bundle: v2_bundle.canonical_bytes().to_vec(),
                    migration_bundle: plan.canonical_migration_bundle().to_vec(),
                    confirmation:
                        v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration as i32,
                    confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                    offline: false,
                },
                &self.app_meta,
            )
            .await
            .expect("ApplyContractMigration accepted online");
        assert_eq!(
            accepted.disposition,
            v1::ContractMigrationStartDisposition::Accepted as i32
        );
    }

    async fn status(&mut self) -> v1::ContractMigrationOperation {
        operation_status(&mut self.client, &self.app_meta, self.operation_id).await
    }

    /// The operation's receipt, read from its file: the running daemon holds
    /// the maintenance storage.
    fn receipt(&self) -> OnlineContractMigrationReceiptV1 {
        read_receipt_file(&self.fixture, self.operation_id)
    }

    async fn assert_successor_serves(&mut self) {
        assert_eq!(
            active_contract_version(&mut self.client, &self.app_meta).await,
            2
        );
        for id in 1..=ROWS {
            let value = (id * 3) as i64;
            assert_eq!(
                read_row_i64_fields(&mut self.client, &self.app_meta, id, &[2, 3]).await,
                Some(vec![value, value * 2]),
                "row {id} migrated exactly once"
            );
        }
    }
}

async fn operation_status(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    operation: ContractMigrationOperationId,
) -> v1::ContractMigrationOperation {
    let response = client
        .get_contract_migration_operation(
            v1::GetContractMigrationOperationRequest {
                request_id: next_request_id(),
                operation_id: operation.as_bytes().to_vec(),
            },
            meta,
        )
        .await
        .expect("status answers during the migration");
    match response.result {
        Some(v1::get_contract_migration_operation_response::Result::Found(found)) => found,
        other => panic!("the migration is observable: {other:?}"),
    }
}

fn read_receipt_file(
    fixture: &ClusterFixture,
    operation: ContractMigrationOperationId,
) -> OnlineContractMigrationReceiptV1 {
    let name = operation.to_string();
    let mut pending = vec![fixture.root.path().to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).expect("read directory").flatten() {
            let path = entry.path();
            if !entry.file_type().expect("file type").is_dir() {
                continue;
            }
            if entry.file_name().to_str() == Some(name.as_str()) {
                return OnlineContractMigrationReceiptV1::decode_canonical(
                    &fs::read(path.join("online-receipt-v1")).expect("read the receipt"),
                )
                .expect("decode the receipt");
            }
            pending.push(path);
        }
    }
    panic!("no directory for the operation");
}

async fn wait_marker(dir: &Path, name: &str, timeout: Duration) {
    let deadline = std::time::Instant::now() + timeout;
    while !dir.join(name).exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {name}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// Under local and under quorum acknowledgement, the first two attempts are
// slowed before the commit point past their hold deadline. Each is withdrawn
// with reason Deadline and never activated, so no held notice is sent for
// it; the writes parked behind it proceed on the predecessor, and the
// migration proposes again after the backoff and activates the third
// attempt. No write fails. Under quorum the scripted follower applies each
// withdrawal, the transaction after that attempt's P that makes a follower
// delete its prepared marker (decision 12), and is at the third attempt's P
// when it prepares it.
// req: MIG-022, MIG-023, MIG-024
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_attempt_withdraws_and_retries_without_failing_a_parked_write() {
    let slowed = [
        ("RIFFDB_CUTOVER_DELAY_AT", "ProposalDurable"),
        ("RIFFDB_CUTOVER_DELAY_MS", SLOW_STEP_MS),
        ("RIFFDB_CUTOVER_DELAY_TIMES", "2"),
    ];

    // Local acknowledgement: `Held(C)` is immediate, and the deadline alone
    // ends the slow attempts.
    let mut local = LocalPrimary::start("hold-deadline-local", 0xb1, &slowed).await;
    let writers = Writers::start(&local.fixture, &local.app_meta, 2, WRITE_PACE).await;
    local.apply().await;
    let terminal =
        wait_for_migration_terminal(&mut local.client, &local.app_meta, local.operation_id).await;
    let longest = writers.stop_without_failures().await;
    assert_eq!(
        terminal.phase,
        v1::ContractMigrationPhase::Succeeded as i32,
        "{terminal:?}"
    );
    assert_eq!(
        (terminal.proposal_attempts, terminal.last_withdrawal),
        (3, v1::OnlineContractMigrationWithdrawal::Deadline as i32),
        "two slow attempts withdrawn at their deadline, the third activated: {terminal:?}"
    );
    for occurrence in [1, 2] {
        assert!(
            local
                .barrier_dir
                .join(format!("delayed.ProposalDurable@{occurrence}"))
                .exists(),
            "attempt {occurrence} was slowed"
        );
    }
    assert!(
        longest >= Duration::from_millis(1_000),
        "a write parked behind a slow attempt and was answered after it: {longest:?}"
    );
    local.assert_successor_serves().await;
    local.fixture.stop(&mut local.primary);

    // Quorum acknowledgement, with a scripted follower that is ready, follows
    // every frame and acknowledges it. A write is parked behind each slowed
    // attempt. The third attempt parks once durable (a barrier park, which
    // the deadline does not count) so the follower can prepare it; no write
    // is issued while it is parked.
    let mut quorum = QuorumProposal::start_profile_with_env(
        "hold-deadline-quorum",
        0xb3,
        &["ProposalDurable@3"],
        false,
        &slowed,
    )
    .await;
    let operation = quorum.operation_id;
    let ready = Reports {
        stage_ready: Some(operation),
        ..Reports::default()
    };
    let readiness = quorum.follower.open(ready.clone());
    for occurrence in [1, 2] {
        quorum
            .wait_marker(&format!("delaying.ProposalDurable@{occurrence}"))
            .await;
        let id = 9_000 + occurrence;
        let started = std::time::Instant::now();
        exec_save_row(&mut quorum.client, &quorum.app_meta, Some(1), id, 7).await;
        assert!(
            quorum
                .barrier_dir
                .join(format!("delayed.ProposalDurable@{occurrence}"))
                .exists(),
            "SaveRow({id}) parked behind attempt {occurrence} and was answered \
             after its withdrawal, in {:?}",
            started.elapsed()
        );
    }
    quorum.wait_marker("parked.ProposalDurable@3").await;
    let receipt = quorum.receipt();
    assert_eq!(receipt.current_phase(), OnlineMigrationPhaseV1::Proposed);
    assert_eq!(
        receipt.last_withdrawal(),
        Some(riffdb_storage_api::OnlineMigrationWithdrawalReasonV1::Deadline),
        "the slow attempts were withdrawn at their deadline"
    );
    let (third, predecessor) = quorum.proposal();
    assert_eq!(third.attempt, 3);
    assert!(
        quorum.follower.held().is_empty(),
        "no held notice for a withdrawn attempt"
    );
    // The follower applied both withdrawals: it stands at the third
    // attempt's P, past the earlier attempts' P.
    quorum.wait_follower_at(predecessor).await;
    drop(readiness);
    let prepared = quorum.follower.open(Reports {
        prepared: Some(third.clone()),
        ..ready
    });
    quorum.release("ProposalDurable@3");
    let terminal =
        wait_for_migration_terminal(&mut quorum.client, &quorum.app_meta, operation).await;
    assert_eq!(
        terminal.phase,
        v1::ContractMigrationPhase::Succeeded as i32,
        "{terminal:?}"
    );
    assert_eq!(
        (terminal.proposal_attempts, terminal.last_withdrawal),
        (3, v1::OnlineContractMigrationWithdrawal::Deadline as i32),
        "{terminal:?}"
    );
    assert_eq!(
        quorum.follower.held(),
        vec![third],
        "only the activated attempt sent a held notice"
    );
    assert_eq!(
        active_contract_version(&mut quorum.client, &quorum.app_meta).await,
        2
    );
    drop(prepared);
    quorum.fixture.stop(&mut quorum.primary);
}

// A committed swap slowed after `Activating` past the 3 s park ceiling
// delays the parked writes without failing them: each is answered on the
// successor once it releases. A write whose own deadline passes while it is
// parked gets the deadline outcome, never `StorageUnavailable`.
// req: MIG-022
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_overrunning_committed_swap_delays_parked_writes_without_failing_them() {
    let mut local = LocalPrimary::start(
        "hold-deadline-overrun",
        0xb5,
        &[
            ("RIFFDB_CUTOVER_DELAY_AT", "ActivatingDurable"),
            ("RIFFDB_CUTOVER_DELAY_MS", OVERRUN_MS),
            ("RIFFDB_CUTOVER_DELAY_TIMES", "1"),
        ],
    )
    .await;
    let writers = Writers::start(&local.fixture, &local.app_meta, 2, WRITE_PACE).await;
    local.apply().await;
    wait_marker(
        &local.barrier_dir,
        "delaying.ActivatingDurable@1",
        STARTUP_TIMEOUT,
    )
    .await;
    // Parked behind the committed swap with a deadline shorter than it.
    let mut short = local.fixture.client("primary").await;
    let short_meta = local
        .app_meta
        .clone()
        .with_request_deadline(std::time::Instant::now() + Duration::from_secs(2));
    let started = std::time::Instant::now();
    let short_write = short
        .execute(
            v1::ExecuteCommandRequest {
                request_id: next_request_id(),
                command_name: "SaveRow".into(),
                expected_contract_version: Some(1),
                input: Some(record_val(vec![
                    ("idempotency_key", str_val("deadline-short")),
                    ("id", u64_val(9_001)),
                    ("value", i64_val(1)),
                ])),
            },
            &short_meta,
        )
        .await;
    let short_took = started.elapsed();
    let terminal =
        wait_for_migration_terminal(&mut local.client, &local.app_meta, local.operation_id).await;
    let longest = writers.stop_without_failures().await;
    assert_eq!(
        terminal.phase,
        v1::ContractMigrationPhase::Succeeded as i32,
        "{terminal:?}"
    );
    assert_eq!(terminal.proposal_attempts, 1, "{terminal:?}");
    assert!(
        longest > Duration::from_millis(CUTOVER_HOLD_MAX_DURATION_MS),
        "a write stayed parked past the park ceiling and succeeded: {longest:?}"
    );
    match short_write {
        Ok(response) => panic!(
            "the short-deadline write was answered after {short_took:?} \
             inside the committed swap: {response:?}"
        ),
        Err(error) => {
            assert!(
                matches!(
                    error,
                    riffdb_client_rust::ClientError::DetailsFree(
                        riffdb_client_rust::DetailsFreeStatus::DeadlineExceeded
                            | riffdb_client_rust::DetailsFreeStatus::TransportUnavailable
                    )
                ),
                "the parked write whose own deadline passed gets the deadline outcome: {error:?}"
            );
            assert!(
                short_took >= Duration::from_millis(1_900),
                "answered at its own deadline, not before: {short_took:?}"
            );
        }
    }
    local.assert_successor_serves().await;
    local.fixture.stop(&mut local.primary);
}

// The deadline check and the `Activating` write are one critical section.
// The first attempt, slowed inside it past D, is withdrawn there with reason
// Deadline and a write parked behind it succeeds on the predecessor. A
// process killed just before the `Activating` write of the second attempt
// restarts `Proposed`: start-up withdraws it with the stage kept and the
// cutover retries. Killed just after the `Activating` write of the third
// attempt, it restarts and completes the swap.
// req: MIG-022, CQA-008
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_at_the_commit_point_resolves_to_withdrawal_or_completion() {
    let mut local = LocalPrimary::start(
        "hold-deadline-crash",
        0xb7,
        &[
            ("RIFFDB_CUTOVER_DELAY_AT", "SealedBeforeActivating"),
            ("RIFFDB_CUTOVER_DELAY_MS", SLOW_STEP_MS),
            ("RIFFDB_CUTOVER_DELAY_TIMES", "1"),
            ("RIFFDB_CUTOVER_PARK_AT", "SealedBeforeActivating@2"),
        ],
    )
    .await;
    local.apply().await;
    wait_marker(
        &local.barrier_dir,
        "delaying.SealedBeforeActivating@1",
        STARTUP_TIMEOUT,
    )
    .await;
    exec_save_row(&mut local.client, &local.app_meta, Some(1), 9_101, 11).await;
    assert!(
        local
            .barrier_dir
            .join("reached.WithdrawalCommitted")
            .exists(),
        "the write parked behind the slowed attempt proceeded after its withdrawal"
    );
    wait_marker(
        &local.barrier_dir,
        "parked.SealedBeforeActivating@2",
        STARTUP_TIMEOUT,
    )
    .await;
    let receipt = local.receipt();
    assert_eq!(
        (
            receipt.current_phase(),
            receipt.proposal_attempts(),
            receipt.last_withdrawal()
        ),
        (
            OnlineMigrationPhaseV1::Proposed,
            2,
            Some(riffdb_storage_api::OnlineMigrationWithdrawalReasonV1::Deadline)
        ),
        "the slowed attempt was withdrawn at its deadline, never activated"
    );

    // Killed just before the second attempt's `Activating` write.
    let _ = local.primary.kill(RPC_TIMEOUT).expect("kill the primary");
    assert_eq!(
        local.receipt().current_phase(),
        OnlineMigrationPhaseV1::Proposed
    );
    let second_barriers = local.fixture.root.path().join("cutover-barriers-2");
    fs::create_dir_all(&second_barriers).expect("create barrier dir");
    local.primary = local.fixture.start_cutover_fixture(
        &second_barriers,
        &[("RIFFDB_CUTOVER_PARK_AT", "ActivatingDurable")],
    );
    local.client = local.fixture.client("primary").await;
    wait_marker(
        &second_barriers,
        "parked.ActivatingDurable",
        STARTUP_TIMEOUT,
    )
    .await;
    let receipt = local.receipt();
    assert_eq!(
        (
            receipt.current_phase(),
            receipt.proposal_attempts(),
            receipt.last_withdrawal()
        ),
        (
            OnlineMigrationPhaseV1::Activating,
            3,
            Some(riffdb_storage_api::OnlineMigrationWithdrawalReasonV1::Restart)
        ),
        "start-up withdrew the proposed attempt and the cutover retried"
    );

    // Killed just after the third attempt's `Activating` write.
    let _ = local.primary.kill(RPC_TIMEOUT).expect("kill the primary");
    assert_eq!(
        local.receipt().current_phase(),
        OnlineMigrationPhaseV1::Activating
    );
    local.primary = local.fixture.start("primary", None);
    local.client = local.fixture.client("primary").await;
    let terminal =
        wait_for_migration_terminal(&mut local.client, &local.app_meta, local.operation_id).await;
    assert_eq!(
        terminal.phase,
        v1::ContractMigrationPhase::Succeeded as i32,
        "{terminal:?}"
    );
    assert_eq!(terminal.proposal_attempts, 3, "{terminal:?}");
    local.assert_successor_serves().await;
    assert_eq!(
        read_row_i64_fields(&mut local.client, &local.app_meta, 9_101, &[2]).await,
        Some(vec![11]),
        "the write answered on the predecessor survives the swap"
    );
    local.fixture.stop(&mut local.primary);
}

// Every attempt is slowed past its deadline: each is withdrawn and retried
// after the backoff, and after ten consecutive ones the migration pauses
// with `last_withdrawal = DEADLINE` and its attempts in status, the stage
// kept. No write fails meanwhile. Once the slowness is lifted, a resume
// starts a new count and the next attempt cuts over.
// req: MIG-022, MIG-024
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exhausted_attempts_pause_with_the_cause_in_status() {
    let mut local = LocalPrimary::start(
        "hold-deadline-exhausted",
        0xb9,
        &[
            ("RIFFDB_CUTOVER_DELAY_AT", "ProposalDurable"),
            ("RIFFDB_CUTOVER_DELAY_MS", SLOW_STEP_MS),
        ],
    )
    .await;
    // A lighter load: the stage converges again before each of ten attempts.
    let writers = Writers::start(&local.fixture, &local.app_meta, 1, LIGHT_WRITE_PACE).await;
    local.apply().await;
    // Ten attempts with nine backoffs (1 + 2 + 4 + 8 + 16 + 32 + 60 + 60 +
    // 60 s), about four and a half minutes.
    let deadline = std::time::Instant::now() + Duration::from_secs(600);
    let paused = loop {
        let status = local.status().await;
        assert_ne!(
            status.phase,
            v1::ContractMigrationPhase::Succeeded as i32,
            "a slowed attempt activated: {status:?}"
        );
        if status.online_phase == v1::OnlineContractMigrationPhase::Paused as i32 {
            break status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the migration never paused: {status:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(
        (paused.proposal_attempts, paused.last_withdrawal),
        (10, v1::OnlineContractMigrationWithdrawal::Deadline as i32),
        "paused after ten attempts with the cause: {paused:?}"
    );
    assert!(
        local
            .barrier_dir
            .join("delayed.ProposalDurable@10")
            .exists()
            && !local
                .barrier_dir
                .join("delaying.ProposalDurable@11")
                .exists(),
        "exactly ten attempts were made before the pause"
    );
    assert_eq!(
        active_contract_version(&mut local.client, &local.app_meta).await,
        1,
        "the predecessor serves while paused"
    );
    assert_eq!(
        local.receipt().current_phase(),
        OnlineMigrationPhaseV1::Paused
    );

    // Lift the slowness and resume: a new count, and the cutover completes.
    release_barrier_file(&local.barrier_dir, "lift.Delay");
    local
        .client
        .resume_contract_migration(
            v1::ResumeContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: local.operation_id.as_bytes().to_vec(),
            },
            &local.app_meta,
        )
        .await
        .expect("resume the paused migration");
    let terminal =
        wait_for_migration_terminal(&mut local.client, &local.app_meta, local.operation_id).await;
    writers.stop_without_failures().await;
    assert_eq!(
        terminal.phase,
        v1::ContractMigrationPhase::Succeeded as i32,
        "{terminal:?}"
    );
    assert_eq!(terminal.proposal_attempts, 11, "{terminal:?}");
    local.assert_successor_serves().await;
    local.fixture.stop(&mut local.primary);
}
