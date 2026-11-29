//! The write-park and swap measurement behind the readiness lag bounds and
//! the swap budget (`ADR-0380` decisions 2 and 11, `CQA-009`). Opt-in: it
//! is `#[ignore]`d and run by `scripts/check-cutover-write-park-evidence
//! --measure`, which turns its output into the committed evidence.
//!
//! Each run is a real primary and an attached real follower under
//! production-default (`Group`) durability with continuous writers. One
//! online contract cutover runs under local acknowledgement, where `Held` is
//! immediate, so every cutover activates. The cutover fixture daemon appends
//! each schedule point with its wall-clock time to an edge log; the writers
//! record when each write started and ended on the same host clock. No
//! sleep synchronizes anything: the edges and the migration status order
//! the run, and the clocks only measure it.

use super::*;

/// Concurrent writers, each with its own connection, when
/// `RIFFDB_WRITE_PARK_WRITERS` is not set: as many as the stage's catch-up
/// keeps up with in the test profile, so every cutover converges; more
/// saturate catch-up, which by design keeps `v1` serving and never cuts over
/// (`ADR-0352` decision 1.3).
const DEFAULT_WRITERS: usize = 1;
const MAX_WRITERS: usize = 16;
/// Writes each writer completes before the migration starts.
const WARM_UP_WRITES: u64 = 8;
/// Writes each writer completes after the migration is terminal.
const COOL_DOWN_WRITES: u64 = 16;
/// Runs when `RIFFDB_WRITE_PARK_RUNS` is not set, and the most it may ask.
const DEFAULT_RUNS: usize = 5;
const MAX_RUNS: usize = 32;
/// Parked write latencies kept per run.
const MAX_PARKED_SAMPLES: usize = 4_096;

#[derive(Clone, Copy)]
struct WriteSample {
    started_us: u128,
    ended_us: u128,
    ok: bool,
}

fn unix_micros() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_micros()
}

/// One writer: SaveRow on its own id range until stopped and it has written
/// its cool-down writes; every result is recorded, and a failed write is
/// recorded, not retried.
async fn run_writer(
    mut client: RiffDbClient,
    meta: CallMetadata,
    first_id: u64,
    stop: Arc<AtomicBool>,
    warmed: tokio::sync::mpsc::Sender<()>,
) -> Vec<WriteSample> {
    let mut samples = Vec::new();
    let mut id = first_id;
    let mut after_stop = 0_u64;
    let mut warmed = Some(warmed);
    loop {
        if stop.load(Ordering::Acquire) {
            if after_stop >= COOL_DOWN_WRITES {
                break;
            }
            after_stop += 1;
        }
        let started_us = unix_micros();
        let result = client
            .execute(
                v1::ExecuteCommandRequest {
                    request_id: next_request_id(),
                    command_name: "SaveRow".into(),
                    expected_contract_version: Some(1),
                    input: Some(record_val(vec![
                        ("idempotency_key", str_val(&format!("park-{id}"))),
                        ("id", u64_val(id)),
                        ("value", i64_val((id % 500) as i64)),
                    ])),
                },
                &meta,
            )
            .await;
        samples.push(WriteSample {
            started_us,
            ended_us: unix_micros(),
            ok: result.is_ok_and(|response| response.commit_sequence > 0),
        });
        id += 1;
        if samples.len() as u64 == WARM_UP_WRITES
            && let Some(sender) = warmed.take()
        {
            let _ = sender.send(()).await;
        }
    }
    samples
}

/// The edge log: each schedule point with its time, and the readiness lag.
struct EdgeLog {
    edges: Vec<(String, u128)>,
    readiness_lags: Vec<(u64, u64)>,
}

fn read_edge_log(path: &Path) -> EdgeLog {
    let text = fs::read_to_string(path).expect("read the edge log");
    let mut edges = Vec::new();
    let mut readiness_lags = Vec::new();
    for line in text.lines() {
        let fields: Vec<&str> = line.split(' ').collect();
        let at: u128 = fields[1].parse().expect("edge time");
        if fields[0] == "ReadinessLag" {
            readiness_lags.push((
                fields[2].parse().expect("lag sequences"),
                fields[3].parse().expect("lag bytes"),
            ));
        }
        edges.push((fields[0].to_owned(), at));
    }
    EdgeLog {
        edges,
        readiness_lags,
    }
}

impl EdgeLog {
    /// The time of the only occurrence of `edge`.
    fn once(&self, edge: &str) -> u128 {
        let found: Vec<u128> = self
            .edges
            .iter()
            .filter(|(name, _)| name == edge)
            .map(|(_, at)| *at)
            .collect();
        assert_eq!(found.len(), 1, "{edge} occurs once: {found:?}");
        found[0]
    }

    /// The last occurrence of `edge`.
    fn last(&self, edge: &str) -> u128 {
        self.edges
            .iter()
            .rev()
            .find(|(name, _)| name == edge)
            .map(|(_, at)| *at)
            .unwrap_or_else(|| panic!("{edge} occurred"))
    }

    /// Every window in which the gate held writes: from each hold to the
    /// release that ended it (a deferral back to catching up, a withdrawal
    /// or the successor's release).
    fn hold_windows(&self) -> Vec<(u128, u128)> {
        let mut windows = Vec::new();
        let mut open = None;
        for (name, at) in &self.edges {
            match name.as_str() {
                "HoldBegunBeforeDrain" => open = Some(*at),
                "DeferredBackToCatchingUp" | "WithdrawalCommitted" | "SuccessorReleased" => {
                    if let Some(start) = open.take() {
                        windows.push((start, *at));
                    }
                }
                _ => {}
            }
        }
        assert!(open.is_none(), "every hold was released");
        windows
    }
}

/// Waits for the migration to end, and on timeout names the phase it is in
/// and the schedule points the daemon reached.
async fn wait_terminal_or_report(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    operation: ContractMigrationOperationId,
    edge_log: &Path,
) -> v1::ContractMigrationOperation {
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT * 2;
    loop {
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
        let Some(v1::get_contract_migration_operation_response::Result::Found(found)) =
            response.result
        else {
            panic!("the migration is observable");
        };
        if matches!(
            v1::ContractMigrationPhase::try_from(found.phase),
            Ok(v1::ContractMigrationPhase::Succeeded
                | v1::ContractMigrationPhase::FailedClosed
                | v1::ContractMigrationPhase::FailedRolledBack)
        ) {
            return found;
        }
        if std::time::Instant::now() >= deadline {
            let edges: Vec<String> = fs::read_to_string(edge_log)
                .unwrap_or_default()
                .lines()
                .map(|line| line.split(' ').next().unwrap_or_default().to_owned())
                .collect();
            panic!(
                "the migration never ended: phase {}, online phase {}, lag {}, edges {edges:?}",
                found.phase, found.online_phase, found.lag_commits
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// One measured cutover, as one JSON object.
async fn measure_one(run: usize, writer_count: usize) -> String {
    let fixture = ClusterFixture::new(&format!("write-park-{run}"));
    let mut init = fixture.start("primary", None);
    fixture.stop(&mut init);
    let (lineage, admin_meta) = fixture.seed_primary_bootstrap();
    let barrier_dir = fixture.root.path().join("write-park-barriers");
    fs::create_dir_all(&barrier_dir).expect("create barrier dir");
    let edge_log = fixture.root.path().join("write-park-edges.log");
    let edge_log_value = edge_log.to_str().expect("utf-8 edge log path").to_owned();
    let mut primary = fixture.start_cutover_fixture(
        &barrier_dir,
        &[("RIFFDB_CUTOVER_EDGE_LOG", edge_log_value.as_str())],
    );
    let mut admin = fixture.client("primary").await;
    deploy_contract_source(&mut admin, &admin_meta, GATE_A_V1).await;
    let token = fixture
        .create_replication_capability(&mut admin, &admin_meta)
        .await;
    fixture.configure_follower(lineage, &token);

    let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
    let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
    let migration = compile_migration_source(GATE_A_MIGRATION, &v1_bundle, &v2_bundle)
        .expect("compile migration");
    let plan = ValidatedMigrationPlan::from_artifacts(
        ValidatedContractBundle::from_compiler_bundle(v1_bundle.clone()).expect("v1"),
        ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("v2"),
        migration,
    )
    .expect("plan");
    let app_meta = create_app_and_migration_capability(
        &mut admin,
        &admin_meta,
        GATE_A_LINEAGE,
        &v2_bundle,
        0x61_u8.wrapping_add(run as u8),
    )
    .await;
    let mut seeding = fixture.client("primary").await;
    for id in 1_u64..=85 {
        exec_save_row(&mut seeding, &app_meta, Some(1), id, (id as i64) * 2).await;
    }
    let mut follower = fixture.start("follower", Some("follower"));
    let mut follower_client = fixture.client("follower").await;
    wait_until_entity_present(&mut follower_client, &app_meta, 1, 85, &[2]).await;

    // Continuous writers, warmed up before the migration starts.
    let stop = Arc::new(AtomicBool::new(false));
    let (warmed_tx, mut warmed_rx) = tokio::sync::mpsc::channel(writer_count);
    let mut writers = Vec::new();
    for writer in 0..writer_count {
        let client = fixture.client("primary").await;
        writers.push(tokio::spawn(run_writer(
            client,
            app_meta.clone(),
            10_000 + (writer as u64) * 1_000_000,
            Arc::clone(&stop),
            warmed_tx.clone(),
        )));
    }
    drop(warmed_tx);
    for _ in 0..writer_count {
        warmed_rx.recv().await.expect("every writer warmed up");
    }

    let operation = operation_id(0x71_u8.wrapping_add(run as u8));
    let accepted = admin
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: operation.as_bytes().to_vec(),
                candidate_bundle: v2_bundle.canonical_bytes().to_vec(),
                migration_bundle: plan.canonical_migration_bundle().to_vec(),
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                offline: false,
            },
            &app_meta,
        )
        .await
        .expect("online migration accepted");
    assert_eq!(
        accepted.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );
    let terminal = wait_terminal_or_report(&mut admin, &app_meta, operation, &edge_log).await;
    assert_eq!(
        terminal.phase,
        v1::ContractMigrationPhase::Succeeded as i32,
        "{terminal:?}"
    );
    stop.store(true, Ordering::Release);
    let mut samples = Vec::new();
    for writer in writers {
        samples.extend(writer.await.expect("writer task"));
    }
    assert_eq!(
        active_contract_version(&mut admin, &app_meta).await,
        2,
        "the cutover activated"
    );
    drop(follower_client);
    fixture.stop(&mut follower);
    drop(seeding);
    drop(admin);
    fixture.stop(&mut primary);

    let log = read_edge_log(&edge_log);
    let windows = log.hold_windows();
    let (hold, released) = *windows.last().expect("the activated attempt held writes");
    assert_eq!(released, log.once("SuccessorReleased"));
    let proposal = log.last("ProposalDurable");
    let activating = log.once("ActivatingDurable");
    let committed = log.once("CutoverCommittedBeforeRename");
    let renamed = log.once("RenamedBeforeSuccessorOpen");
    assert!(
        hold <= proposal
            && proposal <= activating
            && activating <= committed
            && committed <= renamed
            && renamed <= released,
        "the edges are in schedule order"
    );
    assert!(
        !log.readiness_lags.is_empty(),
        "the readiness lag was reported with a registered follower"
    );
    let lag_sequences = log
        .readiness_lags
        .iter()
        .map(|lag| lag.0)
        .max()
        .unwrap_or(0);
    let lag_bytes = log
        .readiness_lags
        .iter()
        .map(|lag| lag.1)
        .max()
        .unwrap_or(0);
    let failed = samples.iter().filter(|sample| !sample.ok).count();
    // A parked write started while the gate held writes; it waited there
    // until the release and then committed.
    let mut parked: Vec<u128> = samples
        .iter()
        .filter(|sample| {
            windows
                .iter()
                .any(|(start, end)| sample.started_us >= *start && sample.started_us <= *end)
        })
        .map(|sample| sample.ended_us.saturating_sub(sample.started_us))
        .collect();
    parked.sort_unstable();
    parked.truncate(MAX_PARKED_SAMPLES);
    let parked: Vec<String> = parked.iter().map(u128::to_string).collect();
    format!(
        concat!(
            "{{\"run\":{run},\"writers\":{writers},\"writes\":{writes},",
            "\"failed_writes\":{failed},\"hold_windows\":{attempts},\"swap_us\":{swap},",
            "\"hold_to_proposal_us\":{to_proposal},",
            "\"proposal_to_activating_us\":{to_activating},",
            "\"activating_to_commit_us\":{to_commit},",
            "\"commit_to_rename_us\":{to_rename},",
            "\"rename_to_release_us\":{to_release},",
            "\"readiness_lag_sequences\":{lag_sequences},",
            "\"readiness_lag_bytes\":{lag_bytes},",
            "\"parked_write_us\":[{parked}]}}"
        ),
        run = run,
        writers = writer_count,
        writes = samples.len(),
        failed = failed,
        attempts = windows.len(),
        swap = released - hold,
        to_proposal = proposal - hold,
        to_activating = activating - proposal,
        to_commit = committed - activating,
        to_rename = renamed - committed,
        to_release = released - renamed,
        lag_sequences = lag_sequences,
        lag_bytes = lag_bytes,
        parked = parked.join(","),
    )
}

// Measures repeated online cutovers under continuous Group-durability writes
// with an attached follower, and appends one JSON line per run to
// `RIFFDB_WRITE_PARK_OUT`.
#[cfg(feature = "test-fixtures")]
#[ignore = "measurement: run by scripts/check-cutover-write-park-evidence --measure"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn measure_cutover_write_park_and_swap() {
    let out =
        std::env::var_os("RIFFDB_WRITE_PARK_OUT").expect("RIFFDB_WRITE_PARK_OUT names the output");
    let runs = std::env::var("RIFFDB_WRITE_PARK_RUNS")
        .ok()
        .map(|runs| runs.parse::<usize>().expect("a run count"))
        .unwrap_or(DEFAULT_RUNS);
    assert!((1..=MAX_RUNS).contains(&runs), "1 to {MAX_RUNS} runs");
    let writers = std::env::var("RIFFDB_WRITE_PARK_WRITERS")
        .ok()
        .map(|writers| writers.parse::<usize>().expect("a writer count"))
        .unwrap_or(DEFAULT_WRITERS);
    assert!(
        (1..=MAX_WRITERS).contains(&writers),
        "1 to {MAX_WRITERS} writers"
    );
    let mut lines = String::new();
    for run in 0..runs {
        lines.push_str(&measure_one(run, writers).await);
        lines.push('\n');
    }
    fs::write(out, lines).expect("write the measurement");
}
