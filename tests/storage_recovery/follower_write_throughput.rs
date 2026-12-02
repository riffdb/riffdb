//! Concurrent write throughput and latency on a primary with an attached
//! follower, against the same primary without one. Opt-in: it is
//! `#[ignore]`d and run by hand in the release profile.
//!
//! One real primary under production-default (`Group`) durability is seeded
//! with `RIFFDB_FOLLOWER_WRITE_ROWS` rows (10,000 by default). Then, for
//! `RIFFDB_FOLLOWER_WRITE_SECS` seconds each, `RIFFDB_FOLLOWER_WRITE_WRITERS`
//! writers (8 by default), each on its own connection, update existing rows
//! without a follower, and again after a real follower attached; then one
//! writer does the same with and without the follower. One JSON line per arm
//! is appended to `RIFFDB_FOLLOWER_WRITE_OUT`. When
//! `RIFFDB_FOLLOWER_WRITE_MIN_PERCENT` is set, the concurrent arm with the
//! follower must reach at least that percentage of the throughput without it.

use super::*;

const DEFAULT_ROWS: u64 = 10_000;
const DEFAULT_WRITERS: usize = 8;
const DEFAULT_SECS: u64 = 15;
const MAX_WRITERS: usize = 64;
/// A write slower than this counts as a stall.
const STALL_US: u128 = 10_000;

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .map(|value| value.parse().ok().expect("a number"))
        .unwrap_or(default)
}

async fn seed_rows(fixture: &ClusterFixture, meta: &CallMetadata, rows: u64, writers: u64) {
    let mut tasks = Vec::new();
    for writer in 0..writers {
        let mut client = fixture.client("primary").await;
        let meta = meta.clone();
        tasks.push(tokio::spawn(async move {
            let mut id = 1 + writer;
            while id <= rows {
                exec_save_row(&mut client, &meta, Some(1), id, id as i64).await;
                id += writers;
            }
        }));
    }
    for task in tasks {
        task.await.expect("seeding writer");
    }
}

/// One writer: SaveRow over existing ids in its own residue class until the
/// deadline; returns each write's latency in microseconds.
async fn run_writer(
    mut client: RiffDbClient,
    meta: CallMetadata,
    writer: u64,
    writers: u64,
    rows: u64,
    arm: &'static str,
    deadline: std::time::Instant,
) -> Vec<u128> {
    let mut latencies = Vec::new();
    let mut n = 0_u64;
    while std::time::Instant::now() < deadline {
        let id = 1 + (writer + n * writers) % rows;
        let started = std::time::Instant::now();
        let response = client
            .execute(
                v1::ExecuteCommandRequest {
                    request_id: next_request_id(),
                    command_name: "SaveRow".into(),
                    expected_contract_version: Some(1),
                    input: Some(record_val(vec![
                        ("idempotency_key", str_val(&format!("{arm}-{writer}-{n}"))),
                        ("id", u64_val(id)),
                        ("value", i64_val((n % 500) as i64)),
                    ])),
                },
                &meta,
            )
            .await
            .expect("write");
        assert!(response.commit_sequence > 0);
        latencies.push(started.elapsed().as_micros());
        n += 1;
    }
    latencies
}

fn percentile(sorted: &[u128], p: f64) -> u128 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = ((sorted.len() as f64) * p).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

async fn measure_arm(
    fixture: &ClusterFixture,
    meta: &CallMetadata,
    arm: &'static str,
    writers: usize,
    rows: u64,
    secs: u64,
) -> (String, f64) {
    eprintln!("follower-write-arm-start {arm}");
    let deadline = std::time::Instant::now() + Duration::from_secs(secs);
    let started = std::time::Instant::now();
    let mut tasks = Vec::new();
    for writer in 0..writers {
        let client = fixture.client("primary").await;
        tasks.push(tokio::spawn(run_writer(
            client,
            meta.clone(),
            writer as u64,
            writers as u64,
            rows,
            arm,
            deadline,
        )));
    }
    let mut latencies = Vec::new();
    for task in tasks {
        latencies.extend(task.await.expect("writer task"));
    }
    let elapsed = started.elapsed().as_secs_f64();
    latencies.sort_unstable();
    let stalls = latencies.iter().filter(|l| **l >= STALL_US).count();
    let load = fs::read_to_string("/proc/loadavg").unwrap_or_default();
    let ops = latencies.len() as f64 / elapsed;
    let line = format!(
        concat!(
            "{{\"arm\":\"{arm}\",\"writers\":{writers},\"writes\":{writes},",
            "\"ops_per_sec\":{ops:.0},\"p50_us\":{p50},\"p95_us\":{p95},",
            "\"p99_us\":{p99},\"max_us\":{max},\"stalls_over_10ms\":{stalls},",
            "\"loadavg\":\"{load}\"}}"
        ),
        arm = arm,
        writers = writers,
        writes = latencies.len(),
        ops = ops,
        p50 = percentile(&latencies, 0.50),
        p95 = percentile(&latencies, 0.95),
        p99 = percentile(&latencies, 0.99),
        max = latencies.last().copied().unwrap_or(0),
        stalls = stalls,
        load = load.trim(),
    );
    (line, ops)
}

#[ignore = "measurement: run by hand in the release profile"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
// req: REP-006, REP-008
async fn measure_follower_write_throughput() {
    let out = std::env::var_os("RIFFDB_FOLLOWER_WRITE_OUT")
        .expect("RIFFDB_FOLLOWER_WRITE_OUT names the output");
    let rows = env_or("RIFFDB_FOLLOWER_WRITE_ROWS", DEFAULT_ROWS);
    let writers = env_or("RIFFDB_FOLLOWER_WRITE_WRITERS", DEFAULT_WRITERS);
    let secs = env_or("RIFFDB_FOLLOWER_WRITE_SECS", DEFAULT_SECS);
    assert!((1..=MAX_WRITERS).contains(&writers));
    assert!(rows >= writers as u64);

    let fixture = ClusterFixture::new("follower-write-throughput");
    let mut init = fixture.start("primary", None);
    fixture.stop(&mut init);
    let (lineage, admin_meta) = fixture.seed_primary_bootstrap();
    let mut primary = fixture.start("primary", None);
    let mut admin = fixture.client("primary").await;
    deploy_contract_source(&mut admin, &admin_meta, GATE_A_V1).await;
    let token = fixture
        .create_replication_capability(&mut admin, &admin_meta)
        .await;
    fixture.configure_follower(lineage, &token);
    let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
    let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
    let meta = create_app_and_migration_capability(
        &mut admin,
        &admin_meta,
        GATE_A_LINEAGE,
        &v2_bundle,
        0x5a,
    )
    .await;
    seed_rows(&fixture, &meta, rows, 8).await;

    let mut lines = String::new();
    let (line, without) = measure_arm(&fixture, &meta, "no_follower", writers, rows, secs).await;
    lines.push_str(&line);
    lines.push('\n');
    let (line, _) = measure_arm(&fixture, &meta, "no_follower_c1", 1, rows, secs).await;
    lines.push_str(&line);
    lines.push('\n');

    let mut follower = fixture.start("follower", Some("follower"));
    let mut follower_client = fixture.client("follower").await;
    wait_until_entity_present(&mut follower_client, &meta, 1, rows, &[2]).await;
    let (line, with) = measure_arm(&fixture, &meta, "follower", writers, rows, secs).await;
    lines.push_str(&line);
    lines.push('\n');
    let (line, _) = measure_arm(&fixture, &meta, "follower_c1", 1, rows, secs).await;
    lines.push_str(&line);
    lines.push('\n');

    drop(follower_client);
    fixture.stop(&mut follower);
    drop(admin);
    fixture.stop(&mut primary);
    print!("{lines}");
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(out)
        .expect("open the output");
    file.write_all(lines.as_bytes()).expect("write the output");
    if let Ok(percent) = std::env::var("RIFFDB_FOLLOWER_WRITE_MIN_PERCENT") {
        let percent: f64 = percent.parse().expect("a percentage");
        assert!(
            with * 100.0 >= without * percent,
            "an attached follower cut concurrent write throughput to {:.0}% ({with:.0} of {without:.0} ops/s), below {percent}%",
            with * 100.0 / without
        );
    }
}
