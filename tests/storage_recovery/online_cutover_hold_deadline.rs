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
    /// The application capability's bearer token, for HTTP ingress.
    token: String,
    /// The loopback HTTP ingress port, when the daemon serves one.
    http_port: Option<u16>,
    operation_id: ContractMigrationOperationId,
}

impl LocalPrimary {
    async fn start(label: &str, seed: u8, envs: &[(&str, &str)]) -> Self {
        Self::start_with(label, seed, envs, false).await
    }

    /// As [`Self::start`], with loopback HTTP ingress on the fixture's
    /// otherwise unused follower port.
    async fn start_with_http(label: &str, seed: u8, envs: &[(&str, &str)]) -> Self {
        Self::start_with(label, seed, envs, true).await
    }

    async fn start_with(label: &str, seed: u8, envs: &[(&str, &str)], http: bool) -> Self {
        let fixture = ClusterFixture::new(label);
        let barrier_dir = fixture.root.path().join("cutover-barriers");
        fs::create_dir_all(&barrier_dir).expect("create barrier dir");
        let mut boot = fixture.start("primary", None);
        fixture.stop(&mut boot);
        let (_lineage, admin_meta) = fixture.seed_primary_bootstrap();
        let http_port = http.then_some(fixture.follower.port);
        let listen = http_port.map(|port| format!("127.0.0.1:{port}"));
        let mut all_envs = envs.to_vec();
        if let Some(listen) = listen.as_deref() {
            all_envs.push(("RIFFDB_HTTP_LISTEN", listen));
        }
        let primary = fixture.start_cutover_fixture(&barrier_dir, &all_envs);
        let mut client = fixture.client("primary").await;
        deploy_contract_source(&mut client, &admin_meta, GATE_A_V1).await;
        let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
        let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
        let token = create_union_capability_token(
            &mut client,
            &admin_meta,
            GATE_A_LINEAGE,
            &v1_bundle,
            &v2_bundle,
            seed,
        )
        .await;
        let app_meta = CallMetadata::authenticated(BearerCredential::new(&token).expect("bearer"));
        for id in 1..=ROWS {
            exec_save_row(&mut client, &app_meta, Some(1), id, (id * 3) as i64).await;
        }
        Self {
            fixture,
            barrier_dir,
            primary,
            client,
            app_meta,
            token,
            http_port,
            operation_id: operation_id(seed.wrapping_add(1)),
        }
    }

    /// Saves one row over HTTP ingress; returns the HTTP status and response.
    async fn http_save_row(&self, id: u64, value: i64) -> (u16, String) {
        http_save_row(
            self.http_port.expect("HTTP ingress"),
            &self.token,
            id,
            value,
        )
        .await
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

/// Saves one row through HTTP ingress over a plain loopback connection;
/// returns the HTTP status and the whole response.
async fn http_save_row(port: u16, token: &str, id: u64, value: i64) -> (u16, String) {
    let body = format!(
        r#"{{"expected_contract_version":1,"arguments":{{"idempotency_key":"http-{id}","id":{id},"value":{value}}}}}"#
    );
    http_exchange(
        port,
        format!(
            "POST /v1/databases/default/commands/SaveRow HTTP/1.1\r\nHost: localhost\r\n\
             Connection: close\r\nAuthorization: Bearer {token}\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ),
    )
    .await
}

/// One HTTP/1.1 exchange over a plain loopback connection.
async fn http_exchange(port: u16, request: String) -> (u16, String) {
    tokio::task::spawn_blocking(move || {
        use std::io::{Read as _, Write as _};
        let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(90)))
            .expect("read timeout");
        stream.write_all(request.as_bytes()).expect("send");
        let mut response = Vec::new();
        let _ = stream.read_to_end(&mut response);
        let text = String::from_utf8_lossy(&response).into_owned();
        let status = text
            .split_whitespace()
            .nth(1)
            .and_then(|code| code.parse().ok())
            .unwrap_or(0);
        (status, text)
    })
    .await
    .expect("HTTP request task")
}

/// The attempt endings a daemon recorded (`RIFFDB_TEST_CUTOVER_ENDINGS`).
fn recorded_endings(path: &Path) -> Vec<String> {
    fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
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
// successor once it releases, over gRPC and over HTTP ingress alike. A
// write whose own deadline passes while it is parked is never committed and
// never answered `StorageUnavailable`. On a multiplexed application session,
// which no transport timer bounds, it gets the deadline outcome. A unary call
// gets the deadline outcome or, when the client's own timer for the same
// deadline fires first, the client's uncertain transport expiry.
// req: MIG-022
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_overrunning_committed_swap_delays_parked_writes_without_failing_them() {
    let mut local = LocalPrimary::start_with_http(
        "hold-deadline-overrun",
        0xb5,
        &[
            ("RIFFDB_CUTOVER_DELAY_AT", "ActivatingDurable"),
            ("RIFFDB_CUTOVER_DELAY_MS", OVERRUN_MS),
            ("RIFFDB_CUTOVER_DELAY_TIMES", "1"),
        ],
    )
    .await;
    let (status, response) = local.http_save_row(8_001, 2).await;
    assert_eq!(status, 200, "HTTP ingress serves writes: {response}");
    // A multiplexed session opened before the migration, whose operations
    // each carry a two-second deadline.
    let v1_hash = *ValidatedContractBundle::from_compiler_bundle(
        compile_contract_source(GATE_A_V1).expect("compile v1"),
    )
    .expect("validate v1")
    .bundle_hash()
    .as_bytes();
    let mut session = local.fixture.stable_client("primary").await;
    session
        .open_bounded_session(
            riffdb_client_rust::ApplicationSessionIdentity::new(
                GATE_A_LINEAGE.to_owned(),
                1,
                v1_hash,
                Vec::new(),
                [0x44; 32],
                8,
            )
            .expect("session identity"),
            &local
                .app_meta
                .clone()
                .with_request_deadline(std::time::Instant::now() + Duration::from_secs(2)),
        )
        .await
        .expect("open bounded session");
    let writers = Writers::start(&local.fixture, &local.app_meta, 2, WRITE_PACE).await;
    local.apply().await;
    wait_marker(
        &local.barrier_dir,
        "delaying.ActivatingDurable@1",
        STARTUP_TIMEOUT,
    )
    .await;
    // Parked behind the committed swap: an HTTP write, whose 30 s deadline
    // outlasts it, and a session operation with a deadline shorter than it.
    let http_write = {
        let (port, token) = (local.http_port.expect("HTTP"), local.token.clone());
        tokio::spawn(async move { http_save_row(port, &token, 8_002, 3).await })
    };
    let session_meta = local.app_meta.clone();
    let session_write = tokio::spawn(async move {
        let mut fields = std::collections::BTreeMap::new();
        fields.insert(
            "idempotency_key".to_owned(),
            riffdb_client_rust::ApplicationValue::String("deadline-session".to_owned()),
        );
        fields.insert(
            "id".to_owned(),
            riffdb_client_rust::ApplicationValue::U64(9_002),
        );
        fields.insert(
            "value".to_owned(),
            riffdb_client_rust::ApplicationValue::I64(1),
        );
        let command =
            riffdb_client_rust::ApplicationCommand::new("SaveRow", Some(1), fields).expect("cmd");
        let started = std::time::Instant::now();
        let outcome = session
            .execute_command(
                command,
                riffdb_client_rust::AttemptBudget::new(1).expect("attempts"),
                &session_meta,
            )
            .await;
        (outcome.map(|_| ()), started.elapsed())
    });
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
    let (http_status, http_response) = http_write.await.expect("HTTP write task");
    assert_eq!(
        http_status, 200,
        "the HTTP write parked behind the committed swap succeeds: {http_response}"
    );
    let (session_outcome, session_took) = session_write.await.expect("session write task");
    match session_outcome {
        Err(riffdb_client_rust::ApplicationClientError::Client(
            riffdb_client_rust::ClientError::DetailsFree(
                riffdb_client_rust::DetailsFreeStatus::DeadlineExceeded,
            ),
        )) => assert!(
            session_took >= Duration::from_millis(1_900),
            "the session operation was answered at its own deadline: {session_took:?}"
        ),
        other => panic!(
            "the parked session operation whose own deadline passed gets the deadline \
             outcome, after {session_took:?}: {other:?}"
        ),
    }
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
            // The server ends the park 5 ms before the deadline it takes on
            // arrival and answers the deadline outcome. The client's own
            // transport timer for the same deadline started when it sent the
            // request, earlier, so on a loaded host it can fire first: the
            // client then reports its own expiry as the transport's, an
            // uncertain outcome it never presents as the server's answer.
            assert!(
                matches!(
                    error,
                    riffdb_client_rust::ClientError::DetailsFree(
                        riffdb_client_rust::DetailsFreeStatus::DeadlineExceeded
                            | riffdb_client_rust::DetailsFreeStatus::TransportUnavailable
                    )
                ),
                "the parked write whose own deadline passed gets the deadline outcome, or \
                 the client's own expiry of that deadline: {error:?}"
            );
            assert!(
                short_took >= Duration::from_millis(1_900),
                "answered at its own deadline, not before: {short_took:?}"
            );
        }
    }
    // Either way the server never ran it: the swap outlasted its deadline.
    assert_eq!(
        read_row_i64_fields(&mut local.client, &local.app_meta, 9_001, &[2]).await,
        None,
        "the parked write whose own deadline passed was not committed"
    );
    local.assert_successor_serves().await;
    local.fixture.stop(&mut local.primary);
}

// The deadline check and the `Activating` write are one critical section,
// and D is checked before the predecessor is raised to the activation's
// seal. The first attempt, slowed there past D, is withdrawn with reason
// Deadline, never sealed for `Activating`, and a write parked behind it
// succeeds on the predecessor. A process killed just before the `Activating` write of the second attempt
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
            ("RIFFDB_CUTOVER_DELAY_AT", "ActivationDeadlineCheck"),
            ("RIFFDB_CUTOVER_DELAY_MS", SLOW_STEP_MS),
            ("RIFFDB_CUTOVER_DELAY_TIMES", "1"),
            ("RIFFDB_CUTOVER_PARK_AT", "SealedBeforeActivating@1"),
        ],
    )
    .await;
    local.apply().await;
    wait_marker(
        &local.barrier_dir,
        "delaying.ActivationDeadlineCheck@1",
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
        "parked.SealedBeforeActivating@1",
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
    let deadline = std::time::Instant::now() + Duration::from_secs(400);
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

// Requests that arrive while a committed swap has taken the predecessor's
// routes down wait for the successor without holding a thread (`ADR-0380`
// Amendment 3 item 3). The swap is slowed after `C` committed on the stage,
// when neither generation can authenticate, and the daemon's blocking pool
// is capped at 3 threads, while seven HTTP writes wait to authenticate, more
// than twice the cap. The swap still needs the blocking pool to rename and
// open the successor: it completes, and every write is served on the
// successor within its own deadline. Released together, the writes are
// admitted by the ingress's rate limiter within their burst.
// req: MIG-022
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requests_waiting_out_a_committed_swap_hold_no_thread() {
    const REQUESTS: u64 = 7;
    let mut local = LocalPrimary::start_with_http(
        "hold-deadline-threads",
        0xbb,
        &[
            ("RIFFDB_CUTOVER_DELAY_AT", "CutoverCommittedBeforeRename"),
            ("RIFFDB_CUTOVER_DELAY_MS", OVERRUN_MS),
            ("RIFFDB_CUTOVER_DELAY_TIMES", "1"),
            ("RIFFDB_TEST_MAX_BLOCKING_THREADS", "3"),
        ],
    )
    .await;
    let (status, response) = local.http_save_row(8_001, 2).await;
    assert_eq!(status, 200, "HTTP ingress serves writes: {response}");
    local.apply().await;
    wait_marker(
        &local.barrier_dir,
        "delaying.CutoverCommittedBeforeRename@1",
        STARTUP_TIMEOUT,
    )
    .await;
    let port = local.http_port.expect("HTTP");
    let waiting: Vec<_> = (0..REQUESTS)
        .map(|n| {
            let token = local.token.clone();
            tokio::spawn(async move { http_save_row(port, &token, 8_100 + n, 4).await })
        })
        .collect();
    let terminal = tokio::time::timeout(
        Duration::from_secs(60),
        wait_for_migration_terminal(&mut local.client, &local.app_meta, local.operation_id),
    )
    .await
    .expect("the swap completed while requests waited for it");
    assert_eq!(
        terminal.phase,
        v1::ContractMigrationPhase::Succeeded as i32,
        "{terminal:?}"
    );
    for (n, request) in waiting.into_iter().enumerate() {
        let (status, response) = request.await.expect("HTTP request task");
        assert_eq!(
            status, 200,
            "HTTP write {n} waited out the swap and was served: {response}"
        );
    }
    local.assert_successor_serves().await;
    local.fixture.stop(&mut local.primary);
}

// Work after the hold deadline is bounded before `Proposed` too (`ADR-0380`
// Amendment 3 items 1 and 3), under local acknowledgement. The first
// attempt is slowed once `C` is composed, before the sidecar and `Proposed`
// are written: it ends there with nothing durable, the parked writes
// proceed on the predecessor, and the next attempt, after the backoff, is
// the only one proposed. `proposal_attempts` counts proposed attempts only;
// the ended one shows only in the daemon's record of endings.
// req: MIG-022
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_compose_ends_the_attempt_before_proposed_at_its_deadline() {
    let endings_dir = ScratchDir::new("hold-deadline-compose-endings").expect("scratch");
    let endings = endings_dir.path().join("endings");
    let endings_env = endings.to_str().expect("utf-8").to_owned();
    let mut local = LocalPrimary::start(
        "hold-deadline-compose",
        0xbd,
        &[
            ("RIFFDB_CUTOVER_DELAY_AT", "ComposedBeforeProposal"),
            ("RIFFDB_CUTOVER_DELAY_MS", SLOW_STEP_MS),
            ("RIFFDB_CUTOVER_DELAY_TIMES", "1"),
            ("RIFFDB_TEST_CUTOVER_ENDINGS", &endings_env),
        ],
    )
    .await;
    let writers = Writers::start(&local.fixture, &local.app_meta, 2, WRITE_PACE).await;
    local.apply().await;
    let terminal =
        wait_for_migration_terminal(&mut local.client, &local.app_meta, local.operation_id).await;
    writers.stop_without_failures().await;
    assert!(
        local
            .barrier_dir
            .join("delayed.ComposedBeforeProposal@1")
            .exists(),
        "the first attempt was slowed after compose"
    );
    assert_eq!(
        terminal.phase,
        v1::ContractMigrationPhase::Succeeded as i32,
        "{terminal:?}"
    );
    assert_eq!(
        (terminal.proposal_attempts, terminal.last_withdrawal),
        (1, v1::OnlineContractMigrationWithdrawal::Unspecified as i32),
        "the slowed attempt ended before Proposed; only the next was proposed: {terminal:?}"
    );
    assert_eq!(
        recorded_endings(&endings),
        vec!["deadline_before_proposal".to_owned()],
        "one attempt ended at its deadline before Proposed"
    );
    local.assert_successor_serves().await;
    local.fixture.stop(&mut local.primary);
}

// Ten consecutive attempts that each end at their deadline before
// `Proposed` pause the migration as ten withdrawals do (`ADR-0380`
// Amendment 3 item 6): status shows `PAUSED` with `last_withdrawal =
// DEADLINE` and no proposed attempt, and no write fails. A resume, with the
// slowness lifted, cuts over.
// req: MIG-022, MIG-024
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn attempts_ending_before_proposed_pause_with_the_cause_in_status() {
    let mut local = LocalPrimary::start(
        "hold-deadline-unproposed",
        0xbf,
        &[
            ("RIFFDB_CUTOVER_DELAY_AT", "ComposedBeforeProposal"),
            ("RIFFDB_CUTOVER_DELAY_MS", SLOW_STEP_MS),
        ],
    )
    .await;
    let writers = Writers::start(&local.fixture, &local.app_meta, 1, LIGHT_WRITE_PACE).await;
    local.apply().await;
    let deadline = std::time::Instant::now() + Duration::from_secs(400);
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
        (0, v1::OnlineContractMigrationWithdrawal::Deadline as i32),
        "paused after ten attempts ended before Proposed, with the cause: {paused:?}"
    );
    assert!(
        local
            .barrier_dir
            .join("delayed.ComposedBeforeProposal@10")
            .exists()
            && !local
                .barrier_dir
                .join("delaying.ComposedBeforeProposal@11")
                .exists(),
        "exactly ten attempts were made before the pause"
    );
    let receipt = local.receipt();
    assert_eq!(
        (
            receipt.current_phase(),
            receipt.proposal_attempts(),
            receipt.last_withdrawal()
        ),
        (
            OnlineMigrationPhaseV1::Paused,
            0,
            Some(riffdb_storage_api::OnlineMigrationWithdrawalReasonV1::Deadline)
        )
    );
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
        (terminal.phase, terminal.proposal_attempts),
        (v1::ContractMigrationPhase::Succeeded as i32, 1),
        "{terminal:?}"
    );
    local.assert_successor_serves().await;
    local.fixture.stop(&mut local.primary);
}

/// One HTTP/1.1 response read from a kept-alive connection: its status and
/// text, read to the end of its `Content-Length` body.
fn read_kept_alive_response(stream: &mut std::net::TcpStream) -> (u16, String) {
    use std::io::Read as _;
    let mut response = Vec::new();
    let mut byte = [0_u8; 1];
    while !response.ends_with(b"\r\n\r\n") {
        match stream.read(&mut byte) {
            Ok(1) => response.push(byte[0]),
            _ => return (0, String::from_utf8_lossy(&response).into_owned()),
        }
    }
    let head = String::from_utf8_lossy(&response).into_owned();
    let length = head
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name.eq_ignore_ascii_case("content-length") {
                value.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    let mut body = vec![0_u8; length];
    if stream.read_exact(&mut body).is_err() {
        return (0, head);
    }
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or(0);
    (status, format!("{head}{}", String::from_utf8_lossy(&body)))
}

/// A `SaveRow` request for a kept-alive connection.
fn http_keep_alive_save_row(token: &str, id: u64, value: i64) -> String {
    let body = format!(
        r#"{{"expected_contract_version":1,"arguments":{{"idempotency_key":"http-{id}","id":{id},"value":{value}}}}}"#
    );
    format!(
        "POST /v1/databases/default/commands/SaveRow HTTP/1.1\r\nHost: localhost\r\n\
         Authorization: Bearer {token}\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

// A committed swap held longer than an HTTP request may wait before
// authenticating (`ADR-0380` Amendment 3 items 3 and 8). Nothing about a
// valid credential was decided, so the request is answered `503`
// `storage_unavailable`, retryable, never `401` nor a dropped connection: on
// a connection that already authenticated, once the request's own deadline,
// taken on arrival, passes; on a fresh connection, shortly before its 15 s
// pre-authentication deadline. The same writes retried once the swap
// completes are served.
// req: MIG-022
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_outwaited_by_a_committed_swap_is_answered_retryably() {
    /// Longer than the 30 s an HTTP request may take.
    const HELD_PAST_THE_WAIT_MS: &str = "32000";
    let mut local = LocalPrimary::start_with_http(
        "hold-deadline-outwaited",
        0xc1,
        &[
            ("RIFFDB_CUTOVER_DELAY_AT", "CutoverCommittedBeforeRename"),
            ("RIFFDB_CUTOVER_DELAY_MS", HELD_PAST_THE_WAIT_MS),
            ("RIFFDB_CUTOVER_DELAY_TIMES", "1"),
        ],
    )
    .await;
    let port = local.http_port.expect("HTTP");
    // A connection that authenticates before the migration and is kept
    // alive for a write during the swap.
    let (go, wait_for_go) = std::sync::mpsc::channel::<()>();
    let kept_alive = {
        let token = local.token.clone();
        tokio::task::spawn_blocking(move || {
            use std::io::Write as _;
            let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).expect("connect");
            stream
                .set_read_timeout(Some(Duration::from_secs(90)))
                .expect("read timeout");
            stream
                .write_all(http_keep_alive_save_row(&token, 8_001, 2).as_bytes())
                .expect("send");
            let first = read_kept_alive_response(&mut stream);
            if wait_for_go.recv().is_err() {
                return (first, (0, String::new()), Duration::ZERO);
            }
            let started = std::time::Instant::now();
            stream
                .write_all(http_keep_alive_save_row(&token, 8_003, 4).as_bytes())
                .expect("send");
            let second = read_kept_alive_response(&mut stream);
            (first, second, started.elapsed())
        })
    };
    local.apply().await;
    wait_marker(
        &local.barrier_dir,
        "delaying.CutoverCommittedBeforeRename@1",
        STARTUP_TIMEOUT,
    )
    .await;
    go.send(()).expect("the kept-alive connection waits");
    let started = std::time::Instant::now();
    let (status, response) = local.http_save_row(8_002, 3).await;
    let took = started.elapsed();
    let ((first, first_response), (second, second_response), second_took) =
        kept_alive.await.expect("kept-alive connection task");
    assert_eq!(first, 200, "HTTP ingress serves writes: {first_response}");
    assert_eq!(
        (status, second),
        (503, 503),
        "writes outwaited by the swap, on a fresh connection after {took:?} and on an \
         authenticated one after {second_took:?}, are answered retryably: \
         {response} / {second_response}"
    );
    assert_eq!(
        status, 503,
        "a write on a fresh connection outwaited by the swap is answered retryably \
         after {took:?}: {response}"
    );
    assert!(
        response.contains("storage_unavailable"),
        "the answer is retryable storage unavailability: {response}"
    );
    assert!(
        took < Duration::from_secs(15),
        "answered before the connection's pre-authentication deadline: {took:?}"
    );
    assert_eq!(
        second, 503,
        "a write on an authenticated connection outwaited by the swap is answered \
         retryably after {second_took:?}: {second_response}"
    );
    assert!(
        second_response.contains("storage_unavailable"),
        "the answer is retryable storage unavailability: {second_response}"
    );
    assert!(
        second_took >= Duration::from_millis(29_900) && second_took < Duration::from_secs(31),
        "answered at the request's own deadline, counted from its arrival: {second_took:?}"
    );
    let terminal = tokio::time::timeout(
        Duration::from_secs(60),
        wait_for_migration_terminal(&mut local.client, &local.app_meta, local.operation_id),
    )
    .await
    .expect("the swap completed");
    assert_eq!(
        terminal.phase,
        v1::ContractMigrationPhase::Succeeded as i32,
        "{terminal:?}"
    );
    for (id, value) in [(8_002, 3), (8_003, 4)] {
        let (status, response) = local.http_save_row(id, value).await;
        assert_eq!(status, 200, "the retried write {id} is served: {response}");
    }
    local.assert_successor_serves().await;
    local.fixture.stop(&mut local.primary);
}
