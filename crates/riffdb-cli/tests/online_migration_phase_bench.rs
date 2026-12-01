#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Online contract migration phase-time bench (ADR-0352, ADR-0380).
//!
//! One daemon, 10,000 seeded v1 rows, a Gate A `transform` plus a Gate B
//! `rename` migration started with `riffdb migrate up --detach` while one
//! task keeps writing v1 commands and another keeps reading a v1 named query.
//! It reports the detach latency, the time spent in each online phase, and the
//! foreground write and read latency, then checks the phase times against
//! bounds that catch a synchronous step added at migration start.
//!
//! Run it in release, after building `riffdbd` in the same profile:
//!
//! ```text
//! cargo build --release -p riffdb-server --bin riffdbd
//! cargo test --release -p riffdb-cli --test online_migration_phase_bench -- --ignored --nocapture
//! ```
//!
//! `RIFFDB_MIGRATION_BENCH_ROWS` overrides the seeded row count,
//! `RIFFDB_MIGRATION_BENCH_FOLLOWER=1` attaches one registered follower, and
//! `RIFFDB_MIGRATION_BENCH_NO_BOUNDS=1` reports without checking the bounds.
//! The bounds also refuse a cutover proposal superseded by a commit on the
//! predecessor after `P` (`ADR-0380` decision 5).

use std::collections::BTreeMap;
use std::error::Error;
use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use riffdb_client_rust::{
    ApplicationCommand, ApplicationContract, ApplicationValue, AttemptBudget, CallMetadata,
    NamedQuery, StableApplicationClient, load_protected_bearer_credential,
};
use riffdb_config::{
    CanonicalHttpsEndpoint, ProtectedFilePath, TlsClientConfig, TlsServerIdentity,
};
use serde_json::{Value, json};

const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const START_TIMEOUT: Duration = Duration::from_secs(30);
const STOP_TIMEOUT: Duration = Duration::from_secs(30);
const MIGRATION_TIMEOUT: Duration = Duration::from_secs(180);
const SERVER_AUDIENCE: &str = "riffdb-online-migration-bench";
const LINEAGE: &str = "MigrationBench";
const APP_ROLE: &str = "BenchWorker";
const DEFAULT_ROWS: u32 = 10_000;
const FOLLOWER_HOLD: &str = "71717171717171717171717171717171";

/// The single tenant every seeded and live row belongs to.
const ORG_SEED: u32 = 1;

/// Snapshotting materializes a self-contained backup of the store, publishes
/// it with a fresh journal extent, validates it, and copies it into the stage.
/// On a release build of 10,000 rows that measured 2.9 to 5.0 s on a loaded
/// 32-core workstation (2026-12); the bound catches a multiple of that, not
/// noise.
const SNAPSHOTTING_BOUND: Duration = Duration::from_millis(8_000);
/// `migrate up --detach` records the receipt and returns, net of the CLI's
/// own start-up; it must not wait on the snapshot (measured under 0.2 s).
const DETACH_BOUND: Duration = Duration::from_millis(1_000);

const CAPABILITY_KEYS: &[u8] = b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEYS: &[u8] = b"riffdb-idempotency-digest-keys-v1\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

const V1_CONTRACT: &str = r#"
contract MigrationBench version 1 {
  entity Ticket {
    key (org_id: uuid, ticket_id: uuid)
    field title: string<128>
    field points: i64
    index by_org_points (org_id, points, ticket_id)
  }

  aggregate Tickets {
    root Ticket
    partition_by org_id
    conflict_key (org_id, ticket_id)
  }

  command CreateTicket {
    input req_key: string<128>
    input org_id: uuid
    input ticket_id: uuid
    input title: string<128>
    input points: i64
    idempotency_key req_key
    create Ticket(org_id, ticket_id) as ticket
      else AlreadyExists {}
    set ticket.title = title
    set ticket.points = points
    return Created { points: ticket.points }
  }
}
"#;

const V2_CONTRACT: &str = r#"
contract MigrationBench version 2 {
  entity Ticket {
    key (org_id: uuid, ticket_id: uuid)
    field headline: string<128>
    field points: i64
    field priority_score: i64
    index by_org_points (org_id, points, ticket_id)
  }

  aggregate Tickets {
    root Ticket
    partition_by org_id
    conflict_key (org_id, ticket_id)
  }

  command CreateTicket {
    input req_key: string<128>
    input org_id: uuid
    input ticket_id: uuid
    input title: string<128>
    input points: i64
    idempotency_key req_key
    create Ticket(org_id, ticket_id) as ticket
      else AlreadyExists {}
    set ticket.headline = title
    set ticket.points = points
    set ticket.priority_score = points + 10
    return Created { points: ticket.points }
  }
}
"#;

/// Gate A `transform` plus Gate B `rename`.
const V1_TO_V2_MIGRATION: &str = r#"
migration MigrationBench from 1 to 2 {
  rename field Ticket.title to headline
  transform Ticket {
    set priority_score = old.points + 10
  }
}
"#;

const QUERY_GET_V1: &str = r#"
query GetTicket(
    $org_id: Ticket.org_id,
    $ticket_id: Ticket.ticket_id,
) {
    one ticket from Ticket
        where org_id == $org_id && ticket_id == $ticket_id
        else NotFound

    return Found {
        ticket: ticket {
            ticket_id
            points
        }
    }

    outcomes Found | NotFound
}
"#;

#[derive(Default)]
struct Latencies {
    samples: Vec<Duration>,
    errors: u64,
}

impl Latencies {
    fn summary(&mut self) -> Value {
        self.samples.sort_unstable();
        let pick = |q: f64| -> f64 {
            if self.samples.is_empty() {
                return 0.0;
            }
            let idx = ((self.samples.len() as f64 - 1.0) * q).round() as usize;
            self.samples[idx].as_secs_f64() * 1_000.0
        };
        json!({
            "count": self.samples.len(),
            "errors": self.errors,
            "p50_ms": pick(0.50),
            "p99_ms": pick(0.99),
            "max_ms": pick(1.0),
        })
    }
}

// req: MIG-007
#[ignore = "release-mode bench; run explicitly with --ignored"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn online_migration_phase_times_under_live_v1_load() -> TestResult<()> {
    let rows: u32 = std::env::var("RIFFDB_MIGRATION_BENCH_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_ROWS);
    let check_bounds = std::env::var_os("RIFFDB_MIGRATION_BENCH_NO_BOUNDS").is_none();
    let with_follower = std::env::var_os("RIFFDB_MIGRATION_BENCH_FOLLOWER").is_some();

    let work = tempfile::Builder::new()
        .prefix("riffdb-online-mig-bench-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let bins = WorkspaceBinaries::resolve()?;
    let port = reserve_loopback_port()?;
    let certs = TlsMaterial::copy_from_fixtures(work.path())?;
    let config = write_server_config(work.path(), port, &certs)?;
    let mut server = DaemonProcess::spawn(&bins.riffdbd, &config)?;
    server.wait_ready()?;

    let endpoint = format!("https://127.0.0.1:{port}");
    let op_cred = work.path().join("operator.credential");
    bootstrap_operator(
        &bins.riffdb,
        work.path(),
        &endpoint,
        &certs.ca_pem,
        &op_cred,
    )?;
    let app_dir = work.path().join("app");
    fs::create_dir_all(&app_dir)?;
    let admin = |args: &[&str]| -> TestResult<Value> {
        let mut full = vec![
            "--output",
            "json",
            "--endpoint",
            endpoint.as_str(),
            "--tls-trust-root",
            path_str(&certs.ca_pem)?,
            "--tls-server-name",
            "127.0.0.1",
            "--database",
            "default",
            "--credential-file",
            path_str(&op_cred)?,
        ];
        full.extend_from_slice(args);
        run_cli_json(&bins.riffdb, &app_dir, &full)
    };

    let mut follower = None;
    let mut follower_endpoint = None;
    let follower_status = |endpoint: &str| -> TestResult<Value> {
        run_cli_json(
            &bins.riffdb,
            &app_dir,
            &[
                "--output",
                "json",
                "--endpoint",
                endpoint,
                "--tls-trust-root",
                path_str(&certs.ca_pem)?,
                "--tls-server-name",
                "127.0.0.1",
                "--database",
                "default",
                "--credential-file",
                path_str(&op_cred)?,
                "follower",
                "status",
            ],
        )
    };

    for sub in [
        "riffdb/queries",
        "riffdb/migrations",
        "riffdb/parents",
        "generated",
    ] {
        fs::create_dir_all(app_dir.join(sub))?;
    }
    write_project_toml(&app_dir, port, &op_cred, &certs.ca_pem)?;
    stage_app_version(&app_dir, 1, V1_CONTRACT, None)?;
    let app_cred = work.path().join("app.credential");
    let push = run_cli_json(
        &bins.riffdb,
        &app_dir,
        &[
            "push",
            "--provision-role",
            APP_ROLE,
            "--credential-output",
            path_str(&app_cred)?,
        ],
    )?;
    assert_eq!(push["ok"], true, "{push}");
    let lock_v1: Value =
        serde_json::from_slice(&fs::read(app_dir.join("riffdb.application.lock.json"))?)?;
    let v1_bundle = decode_hex32(
        lock_v1["contract"]["bundle_hash"]
            .as_str()
            .ok_or_else(|| err("lock bundle_hash"))?,
    )?;
    let v1_module = decode_hex32(
        lock_v1["modules"][0]["module_hash"]
            .as_str()
            .ok_or_else(|| err("lock module_hash"))?,
    )?;

    // The CLI bounds one batch file, so the seed goes in chunks.
    let org = deterministic_uuid(ORG_SEED);
    let mut first = 1_u32;
    while first <= rows {
        let last = rows.min(first + 2_499);
        let seed = work.path().join(format!("seed-{first}.jsonl"));
        let mut buf = String::new();
        for idx in first..=last {
            buf.push_str(
                &json!({
                    "req_key": format!("seed-{idx}"),
                    "org_id": org,
                    "ticket_id": deterministic_uuid(100_000 + idx),
                    "title": format!("Ticket #{idx}"),
                    "points": i64::from(idx),
                })
                .to_string(),
            );
            buf.push('\n');
        }
        fs::write(&seed, buf)?;
        let seeded = run_cli_json(
            &bins.riffdb,
            &app_dir,
            &[
                "--output",
                "json",
                "--endpoint",
                &endpoint,
                "--tls-trust-root",
                path_str(&certs.ca_pem)?,
                "--tls-server-name",
                "127.0.0.1",
                "--database",
                "default",
                "--credential-file",
                path_str(&app_cred)?,
                "command",
                "batch",
                "CreateTicket",
                path_str(&seed)?,
                "--application",
                "riffdb.application.json",
                "--concurrency",
                "16",
            ],
        )?;
        assert_eq!(
            seeded["result"]["succeeded"],
            u64::from(last - first + 1),
            "{seeded}"
        );
        first = last + 1;
    }

    // Optional follower arm, attached once v1 holds its rows: one registered follower streaming from a
    // primary at the default local commit acknowledgement, acknowledging every durable frame (ADR-0413).
    if with_follower {
        let repl_cred = work.path().join("replication.credential");
        let req_path = work.path().join("replication-cap.json");
        write_mode_0600(
            &req_path,
            &serde_json::to_vec(&json!({
                "principal_id": "bench-replicator",
                "actor_kind": "service",
                "requested_lifetime_seconds": 86400,
                "audiences": [SERVER_AUDIENCE],
                "grant": {
                    "tenant_scope": {"type": "global"},
                    "partition_scope": {"type": "all"},
                    "permissions": [
                        {"type": "read_health"},
                        {"type": "replicate_changelog"}
                    ],
                    "field_visibility": [],
                    "max_scan_rows": 100,
                    "approval_required": []
                }
            }))?,
        )?;
        let created = admin(&[
            "capability",
            "create",
            "--request",
            path_str(&req_path)?,
            "--credential-output",
            path_str(&repl_cred)?,
        ])?;
        assert_eq!(created["ok"], true, "{created}");
        let database_id = riffdb_storage_redb::read_live_journal_database_id(
            work.path().join("data").join("default.redb"),
        )?
        .to_string();
        let registered = admin(&[
            "follower",
            "register",
            "--database-id",
            &database_id,
            "--history-incarnation",
            "1",
            "--leadership-epoch",
            "1",
            "--hold-id",
            FOLLOWER_HOLD,
            "--hold-budget-sequences",
            "100000",
        ])?;
        assert_eq!(registered["ok"], true, "{registered}");
        let follower_port = reserve_loopback_port()?;
        let follower_config = write_follower_config(
            work.path(),
            follower_port,
            port,
            &certs,
            &repl_cred,
            &database_id,
        )?;
        let mut process = DaemonProcess::spawn(&bins.riffdbd, &follower_config)?;
        process.wait_ready()?;
        follower = Some(process);
        follower_endpoint = Some(format!("https://127.0.0.1:{follower_port}"));
    }
    stage_app_version(
        &app_dir,
        2,
        V2_CONTRACT,
        Some(("0001_v2", V1_TO_V2_MIGRATION)),
    )?;
    let lock = admin(&["application", "lock", "--write"])?;
    assert_eq!(lock["ok"], true, "{lock}");

    // Live v1 load: one writer and one reader, each its own connection.
    let tls = TlsClientConfig::new(
        CanonicalHttpsEndpoint::parse(&endpoint)?,
        ProtectedFilePath::new(certs.ca_pem.clone())?,
        TlsServerIdentity::parse("127.0.0.1")?,
        Duration::from_secs(5),
        Duration::from_secs(30),
        std::num::NonZeroU32::new(4).ok_or_else(|| err("pool"))?,
        std::num::NonZeroU32::new(64).ok_or_else(|| err("streams"))?,
    )?;
    let meta = CallMetadata::authenticated(load_protected_bearer_credential(&app_cred)?)
        .with_database(riffdb_types::DatabaseAlias::new("default")?);
    let stop = Arc::new(AtomicBool::new(false));
    let measuring = Arc::new(AtomicBool::new(false));
    let writes = Arc::new(Mutex::new(Latencies::default()));
    let reads = Arc::new(Mutex::new(Latencies::default()));
    let write_ok = Arc::new(AtomicU64::new(0));

    let writer = {
        let mut client = StableApplicationClient::connect_verified_tls(&tls).await?;
        let (meta, stop, measuring, writes, write_ok) = (
            meta.clone(),
            Arc::clone(&stop),
            Arc::clone(&measuring),
            Arc::clone(&writes),
            Arc::clone(&write_ok),
        );
        tokio::spawn(async move {
            let budget = AttemptBudget::new(5).expect("attempt budget");
            let mut seq = 1_u32;
            while !stop.load(Ordering::Acquire) {
                let cmd = ApplicationCommand::new(
                    "CreateTicket",
                    Some(1),
                    BTreeMap::from([
                        (
                            "req_key".to_owned(),
                            ApplicationValue::String(format!("live-{seq}")),
                        ),
                        ("org_id".to_owned(), app_uuid(ORG_SEED)),
                        ("ticket_id".to_owned(), app_uuid(500_000 + seq)),
                        (
                            "title".to_owned(),
                            ApplicationValue::String(format!("Live #{seq}")),
                        ),
                        ("points".to_owned(), ApplicationValue::I64(i64::from(seq))),
                    ]),
                )
                .expect("command");
                let started = Instant::now();
                let res = client.execute_command(cmd, budget, &meta).await;
                let elapsed = started.elapsed();
                let mut w = writes.lock().expect("writes");
                match res {
                    Ok(_) => {
                        write_ok.fetch_add(1, Ordering::Relaxed);
                        if measuring.load(Ordering::Acquire) {
                            w.samples.push(elapsed);
                        }
                    }
                    Err(e) => {
                        if w.errors < 3 {
                            eprintln!("live write {seq} failed: {e:?}");
                        }
                        w.errors += 1;
                    }
                }
                drop(w);
                seq += 1;
            }
        })
    };
    let reader = {
        let mut client = StableApplicationClient::connect_verified_tls(&tls).await?;
        let (meta, stop, measuring, reads) = (
            meta.clone(),
            Arc::clone(&stop),
            Arc::clone(&measuring),
            Arc::clone(&reads),
        );
        tokio::spawn(async move {
            let mut seq = 0_u32;
            while !stop.load(Ordering::Acquire) {
                let query = NamedQuery::new(
                    ApplicationContract::Exact {
                        lineage: LINEAGE.to_owned(),
                        version: 1,
                        bundle_hash: Some(v1_bundle),
                    },
                    "GetTicket",
                    Some(v1_module),
                    BTreeMap::from([
                        ("org_id".to_owned(), app_uuid(ORG_SEED)),
                        ("ticket_id".to_owned(), app_uuid(100_000 + 1 + (seq % rows))),
                    ]),
                    None,
                )
                .expect("query");
                let started = Instant::now();
                let res = client.execute_named_query(query, &meta).await;
                let elapsed = started.elapsed();
                let mut r = reads.lock().expect("reads");
                match res {
                    Ok(result) if result.outcome == "Found" => {
                        if measuring.load(Ordering::Acquire) {
                            r.samples.push(elapsed);
                        }
                    }
                    other => {
                        if r.errors < 3 {
                            eprintln!("live read {seq} failed: {other:?}");
                        }
                        r.errors += 1;
                    }
                }
                drop(r);
                seq = seq.wrapping_add(1);
            }
        })
    };

    let ready_deadline = Instant::now() + START_TIMEOUT;
    while write_ok.load(Ordering::Acquire) < 20 {
        if Instant::now() >= ready_deadline {
            return Err(err("live writer never committed"));
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    if let Some(follower_endpoint) = &follower_endpoint {
        let primary = follower_status(&endpoint)?;
        let target = frontier(&primary["result"]["applied_frontier"]["application"])
            .ok_or_else(|| err(format!("primary frontier: {primary}")))?;
        let deadline = Instant::now() + MIGRATION_TIMEOUT;
        loop {
            let status = follower_status(follower_endpoint)?;
            if frontier(&status["result"]["applied_frontier"]["application"])
                .is_some_and(|seq| seq >= target)
            {
                break;
            }
            if Instant::now() >= deadline {
                return Err(err(format!("follower never caught up: {status}")));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    // Baseline: the CLI's own process and TLS cost, so detach latency can be
    // read net of it.
    let status_started = Instant::now();
    let _ = admin(&["server", "health"]);
    let cli_floor = status_started.elapsed();

    measuring.store(true, Ordering::Release);
    let load_before = load_average();
    let started_epoch_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let migration_started = Instant::now();
    let detach = admin(&["migrate", "up", "--detach"])?;
    let detach_elapsed = migration_started.elapsed();
    let op_id = detach["result"]["migration_operation_id"]
        .as_str()
        .ok_or_else(|| err(format!("no operation id: {detach}")))?
        .to_owned();

    let mut transitions: Vec<(String, Duration)> = Vec::new();
    if let Some(phase) = detach["result"]["online_phase"].as_str() {
        transitions.push((phase.to_owned(), detach_elapsed));
    }
    let mut withdrawals: Vec<Value> = Vec::new();
    let deadline = Instant::now() + MIGRATION_TIMEOUT;
    let terminal = loop {
        let status = tokio::task::block_in_place(|| {
            admin(&["migrate", "status", "--operation-id", &op_id])
        })?;
        let seen = migration_started.elapsed();
        let phase = status["result"]["online_phase"]
            .as_str()
            .unwrap_or("none")
            .to_owned();
        if transitions.last().map(|(p, _)| p.as_str()) != Some(phase.as_str()) {
            if let Some(cause) = status["result"]["last_withdrawal"].as_str() {
                withdrawals.push(json!([cause, seen.as_millis() as u64]));
            }
            transitions.push((phase.clone(), seen));
        }
        if matches!(phase.as_str(), "complete" | "failed_closed" | "aborted") {
            break status;
        }
        if Instant::now() >= deadline {
            return Err(err(format!("migration did not finish: {status}")));
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    let total = migration_started.elapsed();
    measuring.store(false, Ordering::Release);
    stop.store(true, Ordering::Release);
    writer.await?;
    reader.await?;
    let load_after = load_average();

    assert_eq!(
        terminal["result"]["online_phase"], "complete",
        "migration did not complete: {terminal}"
    );

    let mut phases = serde_json::Map::new();
    for pair in transitions.windows(2) {
        let ms = (pair[1].1.saturating_sub(pair[0].1)).as_millis() as u64;
        let entry = phases.entry(pair[0].0.clone()).or_insert(json!(0_u64));
        *entry = json!(entry.as_u64().unwrap_or(0) + ms);
    }
    let write_summary = writes.lock().map_err(|_| err("writes"))?.summary();
    let read_summary = reads.lock().map_err(|_| err("reads"))?.summary();
    let report = json!({
        "rows": rows,
        "started_epoch_ms": started_epoch_ms,
        "follower": with_follower,
        "total_ms": total.as_millis() as u64,
        "detach_ms": detach_elapsed.as_millis() as u64,
        "cli_floor_ms": cli_floor.as_millis() as u64,
        "phases_ms": phases,
        "transitions": transitions
            .iter()
            .map(|(p, t)| json!([p, t.as_millis() as u64]))
            .collect::<Vec<_>>(),
        "withdrawals": withdrawals,
        "proposal_attempts": terminal["result"]["proposal_attempts"],
        "writes": write_summary,
        "reads": read_summary,
        "load_average": [load_before, load_after],
    });
    println!("ONLINE_MIGRATION_BENCH {report}");
    if let Some(mut process) = follower {
        process.stop()?;
    }
    server.stop()?;

    assert_eq!(report["writes"]["errors"], 0, "{report}");
    assert_eq!(report["reads"]["errors"], 0, "{report}");
    if check_bounds {
        let snapshotting =
            Duration::from_millis(report["phases_ms"]["snapshotting"].as_u64().unwrap_or(0));
        assert!(
            snapshotting <= SNAPSHOTTING_BOUND,
            "snapshotting took {snapshotting:?}, bound {SNAPSHOTTING_BOUND:?}: {report}"
        );
        let detach_net = detach_elapsed.saturating_sub(cli_floor);
        assert!(
            detach_net <= DETACH_BOUND,
            "migrate up --detach took {detach_net:?} past the CLI floor, bound {DETACH_BOUND:?}: {report}"
        );
        // ADR-0380 decision 5: nothing commits on the predecessor while a
        // proposal is open, so no attempt is superseded by a transaction
        // after P. Only an operator request or a primary fence ends one.
        assert!(
            !withdrawals.iter().any(|w| w[0] == "superseded"),
            "a proposal was superseded by a commit after P: {report}"
        );
    }
    Ok(())
}

fn load_average() -> String {
    fs::read_to_string("/proc/loadavg")
        .map(|s| s.split_whitespace().take(3).collect::<Vec<_>>().join(" "))
        .unwrap_or_default()
}

fn stage_app_version(
    app_dir: &Path,
    version: u64,
    contract_src: &str,
    migration: Option<(&str, &str)>,
) -> TestResult<()> {
    let migrations_json = if let Some((name, src)) = migration {
        let parent_rel = format!("riffdb/parents/v{}.contract.bundle", version - 1);
        let lock: Value =
            serde_json::from_slice(&fs::read(app_dir.join("riffdb.application.lock.json"))?)?;
        let pinned = lock["contract"]["pinned_bundle"]
            .as_str()
            .unwrap_or("generated/riffdb.contract.bundle");
        let source = if app_dir.join("generated/riffdb.contract.bundle").is_file() {
            app_dir.join("generated/riffdb.contract.bundle")
        } else {
            app_dir.join(pinned)
        };
        fs::copy(source, app_dir.join(&parent_rel))?;
        let rel = format!("riffdb/migrations/{name}.riffm");
        fs::write(app_dir.join(&rel), src)?;
        vec![json!({ "source": rel, "parent_bundle": parent_rel })]
    } else {
        Vec::new()
    };
    fs::write(app_dir.join("riffdb/contract.riff"), contract_src)?;
    fs::write(
        app_dir.join("riffdb/queries/get_ticket.riffq"),
        QUERY_GET_V1,
    )?;
    let manifest = json!({
        "schema": "riffdb.application-source/v7",
        "application": "migration-bench",
        "contract": {
            "source": "riffdb/contract.riff",
            "lineage": LINEAGE,
            "version": version
        },
        "generation": { "rust": "generated/rust/client.rs" },
        "migrations": migrations_json,
        "query_modules": [{
            "name": "ticket_queries",
            "version": version,
            "queries": [{ "name": "GetTicket", "source": "riffdb/queries/get_ticket.riffq" }]
        }],
        "reactive_modules": [],
        "roles": [{
            "name": APP_ROLE,
            "environment": "development",
            "tenant_scope": "global",
            "queries": ["GetTicket"],
            "commands": ["CreateTicket"],
            "event_streams": [],
            "watch_queries": [],
            "agent_subscriptions": [],
            "row_policies": []
        }],
        "seed_inputs": []
    });
    fs::write(
        app_dir.join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    Ok(())
}

fn write_project_toml(app_dir: &Path, port: u16, op_cred: &Path, ca_pem: &Path) -> TestResult<()> {
    let body = format!(
        concat!(
            "[client]\n",
            "endpoint = \"https://127.0.0.1:{}\"\n",
            "database = \"default\"\n",
            "output = \"json\"\n",
            "max_attempts = 4\n",
            "credential_file = {:?}\n",
            "tls_trust_root = {:?}\n",
            "tls_server_name = \"127.0.0.1\"\n\n",
            "[project]\n",
            "schema = \"riffdb.application.json\"\n",
            "generators = [\"rust\"]\n",
        ),
        port, op_cred, ca_pem,
    );
    write_mode_0600(&app_dir.join("riffdb.toml"), body.as_bytes())?;
    Ok(())
}

fn bootstrap_operator(
    riffdb: &Path,
    work: &Path,
    endpoint: &str,
    ca_pem: &Path,
    out_cred: &Path,
) -> TestResult<()> {
    let req_path = work.join("bootstrap.json");
    let mat_path = work.join("bootstrap.material");
    let req = json!({
        "principal_id": "operator-default",
        "actor_kind": "human",
        "requested_lifetime_seconds": 86400,
        "audiences": [SERVER_AUDIENCE],
        "grant": {
            "tenant_scope": {"type": "global"},
            "partition_scope": {"type": "all"},
            "permissions": [
                {"type": "validate_contract"},
                {"type": "read_contract"},
                {"type": "deploy_contract"},
                {"type": "invoke_command", "contract_lineage": LINEAGE, "stable_id": 1},
                {"type": "read_health"},
                {"type": "create_capability"},
                {"type": "revoke_capability"},
                {"type": "administer_capabilities"},
                {"type": "migrate_contract", "contract_lineage": LINEAGE},
                {"type": "install_application", "contract_lineage": LINEAGE}
            ],
            "field_visibility": [],
            "max_scan_rows": 5000,
            "approval_required": []
        }
    });
    write_mode_0600(&req_path, &serde_json::to_vec(&req)?)?;
    let res = run_cli_json(
        riffdb,
        work,
        &[
            "--output",
            "json",
            "--endpoint",
            endpoint,
            "--tls-trust-root",
            path_str(ca_pem)?,
            "--tls-server-name",
            "127.0.0.1",
            "--database",
            "default",
            "capability",
            "bootstrap",
            "--request",
            path_str(&req_path)?,
            "--generate",
            path_str(&mat_path)?,
            "--bearer-output",
            path_str(out_cred)?,
        ],
    )?;
    assert_eq!(res["ok"], true);
    Ok(())
}

struct WorkspaceBinaries {
    riffdb: PathBuf,
    riffdbd: PathBuf,
}

impl WorkspaceBinaries {
    fn resolve() -> TestResult<Self> {
        let riffdb = PathBuf::from(env!("CARGO_BIN_EXE_riffdb"));
        let riffdbd = riffdb
            .parent()
            .ok_or_else(|| err("CARGO_BIN_EXE_riffdb has no parent"))?
            .join("riffdbd");
        if !riffdbd.is_file() {
            return Err(err(format!(
                "build riffdbd in this profile first: {}",
                riffdbd.display()
            )));
        }
        Ok(Self { riffdb, riffdbd })
    }
}

struct TlsMaterial {
    server_pem: PathBuf,
    server_key: PathBuf,
    ca_pem: PathBuf,
}

impl TlsMaterial {
    fn copy_from_fixtures(work: &Path) -> TestResult<Self> {
        let fixtures = workspace_root().join("crates/riffdb-server/tests/fixtures");
        let server_pem = work.join("server.pem");
        let server_key = work.join("server.key");
        let ca_pem = work.join("ca.pem");
        fs::copy(fixtures.join("localhost-cert.pem"), &server_pem)?;
        fs::copy(fixtures.join("localhost-key.pem"), &server_key)?;
        fs::copy(fixtures.join("test-ca.pem"), &ca_pem)?;
        fs::set_permissions(&server_pem, fs::Permissions::from_mode(0o444))?;
        fs::set_permissions(&ca_pem, fs::Permissions::from_mode(0o444))?;
        fs::set_permissions(&server_key, fs::Permissions::from_mode(0o600))?;
        Ok(Self {
            server_pem,
            server_key,
            ca_pem,
        })
    }
}

fn write_server_config(work: &Path, port: u16, certs: &TlsMaterial) -> TestResult<PathBuf> {
    let cap_keys = work.join("capability.keys");
    let idem_keys = work.join("idempotency.keys");
    write_mode_0600(&cap_keys, CAPABILITY_KEYS)?;
    write_mode_0600(&idem_keys, IDEMPOTENCY_KEYS)?;
    let data_dir = work.join("data");
    let backups = work.join("backups");
    let projections = work.join("projections");
    for dir in [&data_dir, &backups, &projections] {
        fs::create_dir_all(dir)?;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    let config_path = work.join("riffdbd.toml");
    let body = format!(
        r#"[server]
database = "{db}"
environment = "development"
audience = "{SERVER_AUDIENCE}"
capability_keys = "{cap_keys}"
idempotency_keys = "{idem_keys}"

[server.application_listener]
mode = "direct_tls"
listen = "127.0.0.1:{port}"
public_endpoint = "https://127.0.0.1:{port}"
certificate_chain = "{server_pem}"
private_key = "{server_key}"

[server.application_listener.bounds]
max_connections = 64
max_streams_per_connection = 128
handshake_timeout_seconds = 5
drain_timeout_seconds = 5

[maintenance]
backup_root = "{backups}"
projections_root = "{projections}"
"#,
        cap_keys = path_str(&cap_keys)?,
        idem_keys = path_str(&idem_keys)?,
        server_pem = path_str(&certs.server_pem)?,
        server_key = path_str(&certs.server_key)?,
        db = path_str(&data_dir.join("default.redb"))?,
        backups = path_str(&backups)?,
        projections = path_str(&projections)?,
    );
    write_mode_0600(&config_path, body.as_bytes())?;
    Ok(config_path)
}

fn frontier(value: &Value) -> Option<u64> {
    match value["type"].as_str()? {
        "before_first" => Some(0),
        "applied_through" => value["sequence"].as_str()?.parse().ok(),
        _ => None,
    }
}

fn write_follower_config(
    work: &Path,
    port: u16,
    source_port: u16,
    certs: &TlsMaterial,
    repl_cred: &Path,
    database_id: &str,
) -> TestResult<PathBuf> {
    let data_dir = work.join("follower-data");
    let backups = work.join("follower-backups");
    let projections = data_dir.join("projections");
    for dir in [&data_dir, &backups] {
        fs::create_dir_all(dir)?;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    let config_path = work.join("follower.toml");
    let body = format!(
        r#"[server]
database = "{db}"
mode = "follower"
environment = "development"
audience = "{SERVER_AUDIENCE}"
capability_keys = "{cap_keys}"
idempotency_keys = "{idem_keys}"

[server.replication_source]
endpoint = "https://127.0.0.1:{source_port}"
trust_root = "{ca}"
server_name = "127.0.0.1"
credential_file = "{repl_cred}"
database = "default"
database_id = "{database_id}"
history_incarnation = 1
leadership_epoch = 1
hold_id = "{FOLLOWER_HOLD}"

[server.application_listener]
mode = "direct_tls"
listen = "127.0.0.1:{port}"
public_endpoint = "https://127.0.0.1:{port}"
certificate_chain = "{server_pem}"
private_key = "{server_key}"

[server.application_listener.bounds]
max_connections = 64
max_streams_per_connection = 128
handshake_timeout_seconds = 5
drain_timeout_seconds = 5

[maintenance]
backup_root = "{backups}"
projections_root = "{projections}"
"#,
        db = path_str(&data_dir.join("riffdb.redb"))?,
        cap_keys = path_str(&work.join("capability.keys"))?,
        idem_keys = path_str(&work.join("idempotency.keys"))?,
        ca = path_str(&certs.ca_pem)?,
        repl_cred = path_str(repl_cred)?,
        server_pem = path_str(&certs.server_pem)?,
        server_key = path_str(&certs.server_key)?,
        backups = path_str(&backups)?,
        projections = path_str(&projections)?,
    );
    write_mode_0600(&config_path, body.as_bytes())?;
    Ok(config_path)
}

struct DaemonProcess {
    stdin: Option<ChildStdin>,
    child: Option<Child>,
    ready: Receiver<io::Result<String>>,
    stdout: Option<JoinHandle<io::Result<()>>>,
    stderr: Option<JoinHandle<io::Result<String>>>,
}

impl DaemonProcess {
    fn spawn(binary: &Path, config: &Path) -> io::Result<Self> {
        let mut child = Command::new(binary)
            .arg("--config")
            .arg(config)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| io::Error::other("stdout"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| io::Error::other("stderr"))?;
        let (tx, ready) = mpsc::sync_channel(1);
        let stdout_handle = thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut first = String::new();
            let res = reader.read_line(&mut first);
            let _ = tx.send(res.map(|_| first.trim_end().to_owned()));
            let mut sink = [0_u8; 1024];
            while reader.read(&mut sink)? > 0 {}
            Ok(())
        });
        let stderr_handle = thread::spawn(move || {
            let mut text = String::new();
            BufReader::new(stderr).read_to_string(&mut text)?;
            Ok(text)
        });
        Ok(Self {
            stdin: Some(stdin),
            child: Some(child),
            ready,
            stdout: Some(stdout_handle),
            stderr: Some(stderr_handle),
        })
    }

    fn wait_ready(&mut self) -> TestResult<SocketAddr> {
        let line = match self.ready.recv_timeout(START_TIMEOUT) {
            Ok(Ok(line)) if !line.is_empty() => line,
            other => {
                let stderr = self
                    .stderr
                    .take()
                    .and_then(|h| h.join().ok())
                    .and_then(Result::ok)
                    .unwrap_or_default();
                return Err(err(format!(
                    "riffdbd failed to report readiness ({other:?}): {stderr}"
                )));
            }
        };
        let addr = line
            .strip_prefix(READY_PREFIX)
            .ok_or_else(|| err(format!("unexpected readiness line: {line}")))?;
        Ok(addr.parse()?)
    }

    fn stop(&mut self) -> TestResult<()> {
        if let Some(mut stdin) = self.stdin.take() {
            let _ = stdin.write_all(b"shutdown\n");
            let _ = stdin.flush();
        }
        if let Some(mut child) = self.child.take() {
            let (tx, rx) = mpsc::sync_channel(1);
            thread::spawn(move || {
                let _ = tx.send(child.wait());
            });
            let status = rx
                .recv_timeout(STOP_TIMEOUT)
                .map_err(|_| err("riffdbd shutdown timed out"))??;
            if !status.success() {
                return Err(err(format!("riffdbd exited with {status}")));
            }
        }
        if let Some(h) = self.stdout.take() {
            let _ = h.join();
        }
        if let Some(h) = self.stderr.take() {
            let _ = h.join();
        }
        Ok(())
    }
}

impl Drop for DaemonProcess {
    fn drop(&mut self) {
        self.stdin.take();
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn run_cli(binary: &Path, cwd: &Path, args: &[&str]) -> io::Result<Output> {
    Command::new(binary)
        .current_dir(cwd)
        .args(args)
        .env_remove("RIFFDB_ENDPOINT")
        .env_remove("RIFFDB_CONFIG")
        .env_remove("RIFFDB_CREDENTIAL_FILE")
        .env_remove("RIFFDB_DATABASE")
        .output()
}

fn run_cli_json(binary: &Path, cwd: &Path, args: &[&str]) -> TestResult<Value> {
    let out = run_cli(binary, cwd, args)?;
    if !out.status.success() {
        return Err(err(format!(
            "CLI command {args:?} failed ({:?}): stdout={} stderr={}",
            out.status.code(),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        )));
    }
    Ok(serde_json::from_slice(&out.stdout)?)
}

fn deterministic_uuid(seed: u32) -> String {
    format!("018f0f8b-7c6d-7e31-8a4f-{seed:012x}")
}

fn app_uuid(seed: u32) -> ApplicationValue {
    let mut bytes = [
        0x01, 0x8f, 0x0f, 0x8b, 0x7c, 0x6d, 0x7e, 0x31, 0x8a, 0x4f, 0, 0, 0, 0, 0, 0,
    ];
    let tail = u64::from(seed).to_be_bytes();
    bytes[10..16].copy_from_slice(&tail[2..8]);
    ApplicationValue::Uuid(bytes.into())
}

fn decode_hex32(hex: &str) -> TestResult<[u8; 32]> {
    if hex.len() != 64 {
        return Err(err(format!("expected 64-hex string, got {}", hex.len())));
    }
    let mut out = [0_u8; 32];
    for (idx, chunk) in hex.as_bytes().chunks_exact(2).enumerate() {
        out[idx] = u8::from_str_radix(std::str::from_utf8(chunk)?, 16)?;
    }
    Ok(out)
}

fn reserve_loopback_port() -> io::Result<u16> {
    Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?.port())
}

fn write_mode_0600(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

fn path_str(path: &Path) -> TestResult<&str> {
    path.to_str()
        .ok_or_else(|| err(format!("non-UTF-8 path: {}", path.display())))
}

fn err(message: impl Into<String>) -> Box<dyn Error + Send + Sync> {
    Box::new(io::Error::other(message.into()))
}
