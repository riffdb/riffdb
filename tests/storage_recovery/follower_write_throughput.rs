//! Concurrent write throughput and latency on a primary with an attached
//! follower, against the same primary without one, plus the `ADR-0422` quorum,
//! Hardened, lag, and promotion-replay arms. Opt-in: it is `#[ignore]`d and
//! run by hand in the release profile.
//!
//! Arms are selected via `RIFFDB_FOLLOWER_WRITE_ARMS` (comma-separated):
//! - `local` (default when `RIFFDB_FOLLOWER_WRITE_PRIMARY_ENDPOINT` is unset):
//!   `no_follower`, `no_follower_c1`, `follower`, `follower_c1` under local ack.
//! - `quorum` (default when `RIFFDB_FOLLOWER_WRITE_PRIMARY_ENDPOINT` is set):
//!   primary + 1 voter follower with `commit_acknowledgement = "quorum"`, K = 1,
//!   `Standard` profile (default 32 writers unless `RIFFDB_FOLLOWER_WRITE_WRITERS`
//!   is set), reporting `ops_per_sec`, `p50_us`, `p95_us`, `p99_us`, and
//!   follower `journal_application_lag_sequences` / `application_lag_sequences`.
//! - `quorum_hardened`: same quorum K = 1 arm with `redb_commit_profile = "hardened"`
//!   on the follower.
//! - `promotion_replay`: accumulates `RIFFDB_FOLLOWER_WRITE_REPLAY_WRITES`
//!   (default 2,048) unmaterialized quorum-released writes in a Standard follower
//!   journal (via `RIFFDB_TEST_CHECKPOINT_HOLD`), kills the follower, and
//!   measures wall-clock journal replay time (`promotion_replay_ms`).
//! - `all`: runs `local`, `quorum`, `quorum_hardened`, and `promotion_replay`.
//!
//! Two-host C3D mode (`ADR-0422` performance gate):
//! Set `RIFFDB_FOLLOWER_WRITE_PRIMARY_ENDPOINT` (and optionally
//! `RIFFDB_FOLLOWER_WRITE_FOLLOWER_ENDPOINT`, `RIFFDB_FOLLOWER_WRITE_CA_CERT`,
//! `RIFFDB_FOLLOWER_WRITE_SERVER_NAME`, `RIFFDB_FOLLOWER_WRITE_APP_TOKEN`,
//! `RIFFDB_FOLLOWER_WRITE_ADMIN_TOKEN`, `RIFFDB_FOLLOWER_WRITE_SKIP_SEED=1`)
//! to drive already-running primary and follower daemons on separate hosts.

use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

const DEFAULT_ROWS: u64 = 10_000;
const DEFAULT_LOCAL_WRITERS: usize = 8;
const DEFAULT_QUORUM_WRITERS: usize = 32;
const DEFAULT_SECS: u64 = 15;
const DEFAULT_REPLAY_WRITES: usize = 2_048;
const MAX_WRITERS: usize = 128;
/// A write slower than this counts as a stall.
const STALL_US: u128 = 10_000;

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .map(|value| value.parse().ok().expect("a number"))
        .unwrap_or(default)
}

#[derive(Clone)]
struct RemoteTarget {
    primary_tls: TlsClientConfig,
    follower_tls: Option<TlsClientConfig>,
    app_meta: CallMetadata,
    admin_meta: Option<CallMetadata>,
    skip_seed: bool,
}

impl RemoteTarget {
    fn from_env() -> Option<Self> {
        let primary_ep = std::env::var("RIFFDB_FOLLOWER_WRITE_PRIMARY_ENDPOINT").ok()?;
        let ca_path = std::env::var("RIFFDB_FOLLOWER_WRITE_CA_CERT")
            .expect("RIFFDB_FOLLOWER_WRITE_CA_CERT required with PRIMARY_ENDPOINT");
        let server_name = std::env::var("RIFFDB_FOLLOWER_WRITE_SERVER_NAME")
            .unwrap_or_else(|_| "127.0.0.1".to_owned());
        let app_token = std::env::var("RIFFDB_FOLLOWER_WRITE_APP_TOKEN")
            .expect("RIFFDB_FOLLOWER_WRITE_APP_TOKEN required with PRIMARY_ENDPOINT");
        let admin_token = std::env::var("RIFFDB_FOLLOWER_WRITE_ADMIN_TOKEN").ok();
        let make_tls = |endpoint: &str| {
            TlsClientConfig::new(
                CanonicalHttpsEndpoint::parse(endpoint).expect("valid endpoint"),
                ProtectedFilePath::new(PathBuf::from(&ca_path)).expect("valid ca cert"),
                TlsServerIdentity::parse(&server_name).expect("valid server name"),
                Duration::from_secs(5),
                RPC_TIMEOUT,
                NonZeroU32::MIN,
                NonZeroU32::MIN,
            )
            .expect("valid tls config")
        };
        let primary_tls = make_tls(&primary_ep);
        let follower_tls = std::env::var("RIFFDB_FOLLOWER_WRITE_FOLLOWER_ENDPOINT")
            .ok()
            .map(|ep| make_tls(&ep));
        let app_meta =
            CallMetadata::authenticated(BearerCredential::new(&app_token).expect("app token"));
        let admin_meta = admin_token
            .map(|t| CallMetadata::authenticated(BearerCredential::new(&t).expect("admin token")));
        let skip_seed = std::env::var("RIFFDB_FOLLOWER_WRITE_SKIP_SEED").as_deref() == Ok("1");
        Some(Self {
            primary_tls,
            follower_tls,
            app_meta,
            admin_meta,
            skip_seed,
        })
    }

    async fn primary_client(&self) -> RiffDbClient {
        RiffDbClient::connect_verified_tls(&self.primary_tls)
            .await
            .expect("connect remote primary")
    }

    async fn follower_client(&self) -> Option<RiffDbClient> {
        let tls = self.follower_tls.as_ref()?;
        RiffDbClient::connect_verified_tls(tls).await.ok()
    }
}

async fn seed_rows_remote(remote: &RemoteTarget, rows: u64, writers: u64) {
    let mut tasks = Vec::new();
    for writer in 0..writers {
        let mut client = remote.primary_client().await;
        let meta = remote.app_meta.clone();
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
) -> Result<Vec<u128>, String> {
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
            .map_err(|err| format!("arm={arm} writer={writer} n={n}: {err:?}"))?;
        assert!(response.commit_sequence > 0);
        latencies.push(started.elapsed().as_micros());
        n += 1;
    }
    Ok(latencies)
}

fn percentile(sorted: &[u128], p: f64) -> u128 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = ((sorted.len() as f64) * p).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

#[derive(Default)]
struct LagSamples {
    last_journal_lag: Option<u64>,
    last_read_lag: Option<u64>,
    max_journal_lag: Option<u64>,
    max_read_lag: Option<u64>,
}

async fn sample_follower_lag(
    mut client: RiffDbClient,
    admin: CallMetadata,
    stop: Arc<AtomicBool>,
) -> LagSamples {
    let mut samples = LagSamples::default();
    while !stop.load(Ordering::Acquire) {
        if let Ok(stats) = client
            .stats(
                v1::StatsRequest {
                    request_id: next_request_id(),
                },
                &admin,
            )
            .await
            && let Some(rep) = stats.replication
        {
            if let Some(jlag) = rep.journal_application_lag_sequences {
                samples.last_journal_lag = Some(jlag);
                samples.max_journal_lag =
                    Some(samples.max_journal_lag.map_or(jlag, |m| m.max(jlag)));
            }
            if let Some(rlag) = rep.application_lag_sequences {
                samples.last_read_lag = Some(rlag);
                samples.max_read_lag = Some(samples.max_read_lag.map_or(rlag, |m| m.max(rlag)));
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    samples
}

fn format_opt_u64(v: Option<u64>) -> String {
    match v {
        Some(n) => n.to_string(),
        None => "null".to_owned(),
    }
}

async fn measure_arm_with_clients(
    clients: Vec<RiffDbClient>,
    meta: &CallMetadata,
    arm: &'static str,
    rows: u64,
    secs: u64,
    lag_probe: Option<(RiffDbClient, CallMetadata)>,
) -> (String, f64) {
    let writers = clients.len();
    eprintln!("follower-write-arm-start {arm} writers={writers} secs={secs}");
    let stop_lag = Arc::new(AtomicBool::new(false));
    let lag_task = lag_probe.map(|(client, admin)| {
        tokio::spawn(sample_follower_lag(client, admin, Arc::clone(&stop_lag)))
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(secs);
    let started = std::time::Instant::now();
    let mut tasks = Vec::with_capacity(writers);
    for (writer, client) in clients.into_iter().enumerate() {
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
        latencies.extend(task.await.expect("writer task").expect("write"));
    }
    let elapsed = started.elapsed().as_secs_f64();
    stop_lag.store(true, Ordering::Release);
    let lag = match lag_task {
        Some(task) => task.await.expect("lag sampler"),
        None => LagSamples::default(),
    };
    latencies.sort_unstable();
    let stalls = latencies.iter().filter(|l| **l >= STALL_US).count();
    let load = fs::read_to_string("/proc/loadavg").unwrap_or_default();
    let ops = latencies.len() as f64 / elapsed;
    let line = format!(
        concat!(
            "{{\"arm\":\"{arm}\",\"writers\":{writers},\"writes\":{writes},",
            "\"ops_per_sec\":{ops:.0},\"p50_us\":{p50},\"p95_us\":{p95},",
            "\"p99_us\":{p99},\"max_us\":{max},\"stalls_over_10ms\":{stalls},",
            "\"journal_application_lag_sequences\":{jlag},",
            "\"application_lag_sequences\":{rlag},",
            "\"max_journal_lag_sequences\":{mjlag},",
            "\"max_read_lag_sequences\":{mrlag},",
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
        jlag = format_opt_u64(lag.last_journal_lag),
        rlag = format_opt_u64(lag.last_read_lag),
        mjlag = format_opt_u64(lag.max_journal_lag),
        mrlag = format_opt_u64(lag.max_read_lag),
        load = load.trim(),
    );
    (line, ops)
}

async fn measure_arm(
    fixture: &ClusterFixture,
    meta: &CallMetadata,
    arm: &'static str,
    writers: usize,
    rows: u64,
    secs: u64,
    follower_admin: Option<&CallMetadata>,
) -> (String, f64) {
    let mut clients = Vec::with_capacity(writers);
    for _ in 0..writers {
        clients.push(fixture.client("primary").await);
    }
    let lag_probe = match follower_admin {
        Some(admin) => Some((fixture.client("follower").await, admin.clone())),
        None => None,
    };
    measure_arm_with_clients(clients, meta, arm, rows, secs, lag_probe).await
}

fn enable_quorum_on_primary(fixture: &ClusterFixture) {
    let cfg_path = fixture.config("primary");
    let mut cfg = fs::read_to_string(&cfg_path).expect("read primary config");
    cfg.push_str(
        "\n[server.replication]\ncommit_acknowledgement = \"quorum\"\nquorum_ack_followers = 1\nquorum_ack_timeout_ms = 5000\n",
    );
    fs::write(&cfg_path, cfg).expect("write quorum primary config");
}

fn set_follower_commit_profile(fixture: &ClusterFixture, profile: &str) {
    let cfg_path = fixture.config("follower");
    let cfg = fs::read_to_string(&cfg_path).expect("read follower config");
    let updated = cfg.replacen(
        "[server]\n",
        &format!("[server]\nredb_commit_profile = \"{profile}\"\n"),
        1,
    );
    fs::write(&cfg_path, updated).expect("write follower commit profile");
}

async fn register_follower_hold(
    admin: &mut RiffDbClient,
    admin_meta: &CallMetadata,
    lineage: ChangelogLineageV3,
) {
    let response = admin
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: next_request_id(),
                target: Some(v1::ReplicationFollowerTarget {
                    database_id: lineage.database_id().as_bytes().to_vec(),
                    history_incarnation: lineage.history_incarnation(),
                    leadership_epoch: lineage.leadership_epoch().get(),
                    hold_id: vec![0x01; 16],
                }),
                hold_budget_sequences: 1_000_000,
                expires_at_application_sequence: None,
            },
            admin_meta,
        )
        .await
        .expect("register follower hold");
    assert!(
        matches!(
            response.result,
            Some(v1::register_follower_response::Result::Receipt(_))
        ),
        "expected registration receipt, got {response:?}"
    );
}

async fn run_quorum_single_host_arm(
    arm: &'static str,
    follower_profile: &str,
    rows: u64,
    writers: usize,
    secs: u64,
) -> (String, f64) {
    let fixture = ClusterFixture::new(&format!("follower-write-{arm}"));
    let mut init = fixture.start("primary", None);
    fixture.stop(&mut init);
    let (lineage, admin_meta) = fixture.seed_primary_bootstrap();
    let mut primary = fixture.start("primary", None);
    let mut admin = fixture.client("primary").await;
    deploy_contract_source(&mut admin, &admin_meta, GATE_A_V1).await;
    let token = fixture
        .create_replication_capability(&mut admin, &admin_meta)
        .await;
    register_follower_hold(&mut admin, &admin_meta, lineage).await;
    fixture.configure_follower(lineage, &token);
    if follower_profile != "standard" {
        set_follower_commit_profile(&fixture, follower_profile);
    }
    let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
    let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
    let meta = create_app_and_migration_capability(
        &mut admin,
        &admin_meta,
        GATE_A_LINEAGE,
        &v2_bundle,
        0x5b,
    )
    .await;
    seed_rows(&fixture, &meta, rows, 8).await;

    // Bootstrap follower under local ack first, then enable quorum on primary.
    let mut follower = fixture.start("follower", Some("follower"));
    let mut follower_client = fixture.client("follower").await;
    wait_until_entity_present(&mut follower_client, &meta, 1, rows, &[2]).await;
    drop(follower_client);
    fixture.stop(&mut follower);
    drop(admin);
    fixture.stop(&mut primary);

    enable_quorum_on_primary(&fixture);
    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    // Verify one fresh quorum-released write completes before timing starts
    // (retrying briefly while the follower establishes its stream).
    let mut warmup_client = fixture.client("primary").await;
    let warmup_deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut warmup_attempt = 0_u64;
    loop {
        assert!(
            std::time::Instant::now() < warmup_deadline,
            "quorum warmup write never released on arm {arm}"
        );
        match warmup_client
            .execute(
                v1::ExecuteCommandRequest {
                    request_id: next_request_id(),
                    command_name: "SaveRow".into(),
                    expected_contract_version: Some(1),
                    input: Some(record_val(vec![
                        (
                            "idempotency_key",
                            str_val(&format!("{arm}-warmup-{warmup_attempt}")),
                        ),
                        ("id", u64_val(1)),
                        ("value", i64_val(1)),
                    ])),
                },
                &meta,
            )
            .await
        {
            Ok(resp) if resp.commit_sequence > 0 => break,
            Ok(_) => {}
            Err(err) => {
                eprintln!("{arm} warmup attempt {warmup_attempt}: {err:?}");
                warmup_attempt += 1;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    drop(warmup_client);

    let result = measure_arm(&fixture, &meta, arm, writers, rows, secs, Some(&admin_meta)).await;

    fixture.stop(&mut follower);
    fixture.stop(&mut primary);
    result
}

async fn run_promotion_replay_arm(rows: u64, replay_writes: usize) -> String {
    eprintln!("follower-write-arm-start promotion_replay writes={replay_writes}");
    let fixture = ClusterFixture::new("follower-write-promotion-replay");
    let mut init = fixture.start("primary", None);
    fixture.stop(&mut init);
    let (lineage, admin_meta) = fixture.seed_primary_bootstrap();
    let mut primary = fixture.start("primary", None);
    let mut admin = fixture.client("primary").await;
    deploy_contract_source(&mut admin, &admin_meta, GATE_A_V1).await;
    let token = fixture
        .create_replication_capability(&mut admin, &admin_meta)
        .await;
    register_follower_hold(&mut admin, &admin_meta, lineage).await;
    fixture.configure_follower(lineage, &token);
    let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
    let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
    let meta = create_app_and_migration_capability(
        &mut admin,
        &admin_meta,
        GATE_A_LINEAGE,
        &v2_bundle,
        0x5c,
    )
    .await;
    let seed_count = rows.clamp(64, 1_000);
    seed_rows(&fixture, &meta, seed_count, 8).await;

    let mut follower = fixture.start("follower", Some("follower"));
    let mut follower_client = fixture.client("follower").await;
    wait_until_entity_present(&mut follower_client, &meta, 1, seed_count, &[2]).await;
    drop(follower_client);
    fixture.stop(&mut follower);
    drop(admin);
    fixture.stop(&mut primary);

    enable_quorum_on_primary(&fixture);
    let fifo = fixture.root.path().join("replay-checkpoint-hold.fifo");
    let status = std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .expect("mkfifo");
    assert!(status.success());
    let fifo_str = fifo.to_str().unwrap().to_owned();

    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start_with_envs(
        "follower",
        Some("follower"),
        &[("RIFFDB_TEST_CHECKPOINT_HOLD", &fifo_str)],
    );

    // Drive `replay_writes` quorum-released writes into the follower journal
    // while materialization is held.
    let writer_count = 16_usize;
    let per_writer = (replay_writes / writer_count).max(1);
    let mut tasks = Vec::with_capacity(writer_count);
    for w in 0..writer_count {
        let mut client = fixture.client("primary").await;
        let meta = meta.clone();
        tasks.push(tokio::spawn(async move {
            for i in 0..per_writer {
                let id = 1 + ((w * per_writer + i) as u64 % seed_count);
                let response = client
                    .execute(
                        v1::ExecuteCommandRequest {
                            request_id: next_request_id(),
                            command_name: "SaveRow".into(),
                            expected_contract_version: Some(1),
                            input: Some(record_val(vec![
                                ("idempotency_key", str_val(&format!("replay-{w}-{i}"))),
                                ("id", u64_val(id)),
                                ("value", i64_val(i as i64)),
                            ])),
                        },
                        &meta,
                    )
                    .await
                    .expect("replay suffix write");
                assert!(response.commit_sequence > 0);
            }
        }));
    }
    for task in tasks {
        task.await.expect("replay writer");
    }
    let total_writes = writer_count * per_writer;

    // Kill the follower while its checkpoint is still held so the full suffix
    // stays unmaterialized in `.riffjournal`, then stop primary and clean FIFO.
    follower
        .kill(Duration::from_secs(10))
        .expect("kill follower");
    fixture.stop(&mut primary);
    let _ = fs::remove_file(&fifo);
    let mut held = fifo.as_os_str().to_owned();
    held.push(".held");
    let _ = fs::remove_file(&held);

    // Measure wall-clock journal replay time on follower reopen (Decision 7).
    let follower_db = fixture.database("follower");
    let started = std::time::Instant::now();
    let recovered = riffdb_storage_redb::RedbFollowerStore::open(&follower_db)
        .expect("recover follower journal suffix");
    let replay_ms = started.elapsed().as_secs_f64() * 1_000.0;
    drop(recovered);

    format!(
        "{{\"arm\":\"promotion_replay\",\"replayed_writes\":{total_writes},\"promotion_replay_ms\":{replay_ms:.2}}}"
    )
}

#[ignore = "measurement: run by hand in the release profile"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
// req: REP-002, REP-005, REP-006, REP-008
async fn measure_follower_write_throughput() {
    let out = std::env::var_os("RIFFDB_FOLLOWER_WRITE_OUT")
        .expect("RIFFDB_FOLLOWER_WRITE_OUT names the output");
    let rows = env_or("RIFFDB_FOLLOWER_WRITE_ROWS", DEFAULT_ROWS);
    let secs = env_or("RIFFDB_FOLLOWER_WRITE_SECS", DEFAULT_SECS);
    let replay_writes = env_or("RIFFDB_FOLLOWER_WRITE_REPLAY_WRITES", DEFAULT_REPLAY_WRITES);
    let remote = RemoteTarget::from_env();
    let arms_raw = std::env::var("RIFFDB_FOLLOWER_WRITE_ARMS").unwrap_or_else(|_| {
        if remote.is_some() {
            "quorum".to_owned()
        } else {
            "local".to_owned()
        }
    });
    let mut run_local = false;
    let mut run_quorum = false;
    let mut run_quorum_hardened = false;
    let mut run_promotion_replay = false;
    for arm in arms_raw.split(',').map(str::trim) {
        match arm {
            "local" => run_local = true,
            "quorum" => run_quorum = true,
            "quorum_hardened" => run_quorum_hardened = true,
            "promotion_replay" => run_promotion_replay = true,
            "all" => {
                run_local = true;
                run_quorum = true;
                run_quorum_hardened = true;
                run_promotion_replay = true;
            }
            "" => {}
            other => panic!("unknown RIFFDB_FOLLOWER_WRITE_ARMS entry: {other}"),
        }
    }

    let local_writers = env_or("RIFFDB_FOLLOWER_WRITE_WRITERS", DEFAULT_LOCAL_WRITERS);
    let quorum_writers = env_or("RIFFDB_FOLLOWER_WRITE_WRITERS", DEFAULT_QUORUM_WRITERS);
    assert!((1..=MAX_WRITERS).contains(&local_writers));
    assert!((1..=MAX_WRITERS).contains(&quorum_writers));
    assert!(rows >= local_writers.max(quorum_writers) as u64);

    let mut lines = String::new();
    let mut local_without: Option<f64> = None;
    let mut local_with: Option<f64> = None;

    if let Some(remote) = remote {
        if !remote.skip_seed {
            seed_rows_remote(&remote, rows, 8).await;
        }
        let mut clients = Vec::with_capacity(quorum_writers);
        for _ in 0..quorum_writers {
            clients.push(remote.primary_client().await);
        }
        let lag_probe = match (&remote.admin_meta, remote.follower_client().await) {
            (Some(admin), Some(fc)) => Some((fc, admin.clone())),
            _ => None,
        };
        let (line, _) =
            measure_arm_with_clients(clients, &remote.app_meta, "quorum", rows, secs, lag_probe)
                .await;
        lines.push_str(&line);
        lines.push('\n');
    } else {
        if run_local {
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

            let (line, without) = measure_arm(
                &fixture,
                &meta,
                "no_follower",
                local_writers,
                rows,
                secs,
                None,
            )
            .await;
            lines.push_str(&line);
            lines.push('\n');
            let (line, _) =
                measure_arm(&fixture, &meta, "no_follower_c1", 1, rows, secs, None).await;
            lines.push_str(&line);
            lines.push('\n');

            let mut follower = fixture.start("follower", Some("follower"));
            let mut follower_client = fixture.client("follower").await;
            wait_until_entity_present(&mut follower_client, &meta, 1, rows, &[2]).await;
            let (line, with) = measure_arm(
                &fixture,
                &meta,
                "follower",
                local_writers,
                rows,
                secs,
                Some(&admin_meta),
            )
            .await;
            lines.push_str(&line);
            lines.push('\n');
            let (line, _) = measure_arm(
                &fixture,
                &meta,
                "follower_c1",
                1,
                rows,
                secs,
                Some(&admin_meta),
            )
            .await;
            lines.push_str(&line);
            lines.push('\n');

            drop(follower_client);
            fixture.stop(&mut follower);
            drop(admin);
            fixture.stop(&mut primary);
            local_without = Some(without);
            local_with = Some(with);
        }

        if run_quorum {
            let (line, _) =
                run_quorum_single_host_arm("quorum", "standard", rows, quorum_writers, secs).await;
            lines.push_str(&line);
            lines.push('\n');
        }

        if run_quorum_hardened {
            let (line, _) = run_quorum_single_host_arm(
                "quorum_hardened",
                "hardened",
                rows,
                quorum_writers,
                secs,
            )
            .await;
            lines.push_str(&line);
            lines.push('\n');
        }

        if run_promotion_replay {
            let line = run_promotion_replay_arm(rows, replay_writes).await;
            lines.push_str(&line);
            lines.push('\n');
        }
    }

    print!("{lines}");
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(out)
        .expect("open the output");
    file.write_all(lines.as_bytes()).expect("write the output");
    if let (Ok(percent), Some(without), Some(with)) = (
        std::env::var("RIFFDB_FOLLOWER_WRITE_MIN_PERCENT"),
        local_without,
        local_with,
    ) {
        let percent: f64 = percent.parse().expect("a percentage");
        assert!(
            with * 100.0 >= without * percent,
            "an attached follower cut concurrent write throughput to {:.0}% ({with:.0} of {without:.0} ops/s), below {percent}%",
            with * 100.0 / without
        );
    }
}
