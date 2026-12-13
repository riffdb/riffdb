#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! End-to-end public-boundary proof for online-by-default `riffdb migrate up`,
//! operator controls (`migrate status | pause | resume | abort`), explicit
//! `--offline` scoping (`MIG-007`), and unified single-command `riffdb push --migrate`
//! + `riffdb application deploy --migrate` (`MIG-024`).

// req: MIG-007, MIG-024

use std::collections::BTreeMap;
use std::error::Error;
use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use riffdb_client_rust::{
    ApplicationContract, ApplicationLiveQueryUpdate, ApplicationReactiveOperation,
    ApplicationValue, CallMetadata, NamedQuery, StableApplicationClient,
    load_protected_bearer_credential,
};
use riffdb_config::{
    CanonicalHttpsEndpoint, ProtectedFilePath, TlsClientConfig, TlsServerIdentity,
};
use serde_json::{Value, json};

const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const START_TIMEOUT: Duration = Duration::from_secs(20);
const STOP_TIMEOUT: Duration = Duration::from_secs(15);
const SERVER_AUDIENCE: &str = "riffdb-online-migration-workflow";
const LINEAGE: &str = "OnlineWorkflowSuite";
const APP_ROLE: &str = "AppWorker";

const CAPABILITY_KEYS: &[u8] = b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEYS: &[u8] = b"riffdb-idempotency-digest-keys-v1\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

const V1_CONTRACT: &str = r#"
contract OnlineWorkflowSuite version 1 {
  entity Ticket {
    key (org_id: uuid, ticket_id: uuid)
    field title: string<128>
    field points: i64
    index by_org_points (org_id, points, ticket_id)
    invariant non_negative_points: points >= 0
  }

  aggregate Tickets {
    root Ticket
    partition_by org_id
    conflict_key (org_id, ticket_id)
  }

  event TicketRecorded {
    partition_by (org_id)
    org_id: uuid
    ticket_id: uuid
    points: i64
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
    emit TicketRecorded {
      org_id: org_id,
      ticket_id: ticket_id,
      points: ticket.points
    }
    return Created { points: ticket.points }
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
            title
            points
        }
    }

    outcomes Found | NotFound
}
"#;

const QUERY_LIST_V1: &str = r#"
query ListTickets(
    $org_id: Ticket.org_id,
) {
    many tickets from Ticket
        where org_id == $org_id
        order by points asc, ticket_id asc
        take 25

    return Found {
        tickets: tickets {
            ticket_id
            title
            points
        }
    }

    outcomes Found
}
"#;

fn reactive_module_source(_version: u64) -> String {
    r#"reactive TicketActivity version 1 {
  stream TicketEvents($org_id: Ticket.org_id) {
    partition (org_id = $org_id);
    event TicketRecorded select (
      org_id,
      ticket_id,
      points
    );
  }

  watch WatchTickets(
    $org_id: Ticket.org_id
  ) query ListTickets updates reset;
}
"#
    .to_owned()
}

const V2_CONTRACT: &str = r#"
contract OnlineWorkflowSuite version 2 {
  entity Ticket {
    key (org_id: uuid, ticket_id: uuid)
    field title: string<128>
    field points: i64
    field priority_score: i64
    index by_org_points (org_id, points, ticket_id)
    invariant non_negative_points: points >= 0
  }

  aggregate Tickets {
    root Ticket
    partition_by org_id
    conflict_key (org_id, ticket_id)
  }

  event TicketRecorded {
    partition_by (org_id)
    org_id: uuid
    ticket_id: uuid
    points: i64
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
    set ticket.priority_score = points + 10
    emit TicketRecorded {
      org_id: org_id,
      ticket_id: ticket_id,
      points: ticket.points
    }
    return Created { points: ticket.points }
  }
}
"#;

const V1_TO_V2_MIGRATION: &str = r#"
migration OnlineWorkflowSuite from 1 to 2 {
  transform Ticket {
    set priority_score = old.points + 10
  }
}
"#;

const QUERY_GET_V2: &str = r#"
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
            title
            points
            priority_score
        }
    }

    outcomes Found | NotFound
}
"#;

const V3_CONTRACT: &str = r#"
contract OnlineWorkflowSuite version 3 {
  entity Ticket {
    key (org_id: uuid, ticket_id: uuid)
    field title: string<128>
    field points: i64
    field priority_score: i64
    field escalation_tier: i64
    index by_org_points (org_id, points, ticket_id)
    invariant non_negative_points: points >= 0
  }

  aggregate Tickets {
    root Ticket
    partition_by org_id
    conflict_key (org_id, ticket_id)
  }

  event TicketRecorded {
    partition_by (org_id)
    org_id: uuid
    ticket_id: uuid
    points: i64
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
    set ticket.priority_score = points + 10
    set ticket.escalation_tier = points + 100
    emit TicketRecorded {
      org_id: org_id,
      ticket_id: ticket_id,
      points: ticket.points
    }
    return Created { points: ticket.points }
  }

  command BoostTicket {
    input req_key: string<128>
    input org_id: uuid
    input ticket_id: uuid
    input bonus: i64
    idempotency_key req_key
    mutate Ticket(org_id, ticket_id) as ticket
      else MissingTicket {}
    set ticket.points = ticket.points + bonus
    set ticket.priority_score = ticket.priority_score + bonus
    set ticket.escalation_tier = ticket.escalation_tier + bonus
    return Boosted { escalation_tier: ticket.escalation_tier }
  }
}
"#;

const V2_TO_V3_MIGRATION: &str = r#"
migration OnlineWorkflowSuite from 2 to 3 {
  transform Ticket {
    set escalation_tier = old.points + 100
  }
}
"#;

const QUERY_GET_V3: &str = r#"
query GetTicketV3(
    $org_id: Ticket.org_id,
    $ticket_id: Ticket.ticket_id,
) {
    one ticket from Ticket
        where org_id == $org_id && ticket_id == $ticket_id
        else NotFound

    return Found {
        ticket: ticket {
            ticket_id
            title
            points
            priority_score
            escalation_tier
        }
    }

    outcomes Found | NotFound
}
"#;

const V4_CONTRACT: &str = r#"
contract OnlineWorkflowSuite version 4 {
  entity Ticket {
    key (org_id: uuid, ticket_id: uuid)
    field title: string<128>
    field points: i64
    field priority_score: i64
    field escalation_tier: i64
    field audit_stamp: i64
    index by_org_points (org_id, points, ticket_id)
    invariant non_negative_points: points >= 0
  }

  aggregate Tickets {
    root Ticket
    partition_by org_id
    conflict_key (org_id, ticket_id)
  }

  event TicketRecorded {
    partition_by (org_id)
    org_id: uuid
    ticket_id: uuid
    points: i64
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
    set ticket.priority_score = points + 10
    set ticket.escalation_tier = points + 100
    set ticket.audit_stamp = points + 1000
    emit TicketRecorded {
      org_id: org_id,
      ticket_id: ticket_id,
      points: ticket.points
    }
    return Created { points: ticket.points }
  }

  command BoostTicket {
    input req_key: string<128>
    input org_id: uuid
    input ticket_id: uuid
    input bonus: i64
    idempotency_key req_key
    mutate Ticket(org_id, ticket_id) as ticket
      else MissingTicket {}
    set ticket.points = ticket.points + bonus
    set ticket.priority_score = ticket.priority_score + bonus
    set ticket.escalation_tier = ticket.escalation_tier + bonus
    set ticket.audit_stamp = ticket.audit_stamp + bonus
    return Boosted { escalation_tier: ticket.escalation_tier }
  }
}
"#;

const V3_TO_V4_MIGRATION: &str = r#"
migration OnlineWorkflowSuite from 3 to 4 {
  transform Ticket {
    set audit_stamp = old.points + 1000
  }
}
"#;

const QUERY_GET_V4: &str = r#"
query GetTicketV4(
    $org_id: Ticket.org_id,
    $ticket_id: Ticket.ticket_id,
) {
    one ticket from Ticket
        where org_id == $org_id && ticket_id == $ticket_id
        else NotFound

    return Found {
        ticket: ticket {
            ticket_id
            title
            points
            priority_score
            escalation_tier
            audit_stamp
        }
    }

    outcomes Found | NotFound
}
"#;

const SIBLING_CONTRACT: &str = r#"
contract SiblingHeartbeat version 1 {
  entity Ping {
    key (ping_id: uuid)
    field seq: i64
  }

  aggregate Pings {
    root Ping
    partition_by ping_id
    conflict_key (ping_id)
  }

  command RecordPing {
    input req_key: string<128>
    input ping_id: uuid
    input seq: i64
    idempotency_key req_key
    create Ping(ping_id) as p
      else Duplicate {}
    set p.seq = seq
    return Recorded { seq: p.seq }
  }
}
"#;

// req: MIG-007, MIG-024
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn online_migration_cli_controls_offline_flag_and_unified_push_deploy() -> TestResult<()> {
    let work = tempfile::Builder::new()
        .prefix("riffdb-online-mig-wf-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let bins = WorkspaceBinaries::resolve(work.path())?;

    let server_port = reserve_loopback_port()?;
    let certs = TlsMaterial::copy_from_fixtures(work.path())?;
    let server_config = write_multi_db_server_config(work.path(), server_port, &certs)?;

    let mut server = DaemonProcess::spawn(&bins.riffdbd, &server_config)?;
    let bound = server.wait_ready()?;
    assert_eq!(bound.port(), server_port);

    let endpoint = format!("https://127.0.0.1:{server_port}");
    let op_default_cred = work.path().join("operator-default.credential");
    let op_sibling_cred = work.path().join("operator-sibling.credential");
    let non_mig_cred = work.path().join("deploy-only.credential");

    bootstrap_operator_with_migration(
        &bins.riffdb,
        work.path(),
        &endpoint,
        &certs.ca_pem,
        "default",
        LINEAGE,
        &op_default_cred,
    )?;
    bootstrap_operator_with_migration(
        &bins.riffdb,
        work.path(),
        &endpoint,
        &certs.ca_pem,
        "sibling",
        "SiblingHeartbeat",
        &op_sibling_cred,
    )?;

    // Create a credential with DeployContract + ReadHealth but WITHOUT MigrateContract (`MIG-006`).
    create_non_migration_credential(
        &bins.riffdb,
        work.path(),
        &endpoint,
        &certs.ca_pem,
        &op_default_cred,
        &non_mig_cred,
    )?;

    // Deploy sibling contract so sibling can serve continuous writes across all tests.
    let sibling_contract_path = work.path().join("sibling.riff");
    fs::write(&sibling_contract_path, SIBLING_CONTRACT)?;
    let sib_deploy = run_cli_json(
        &bins.riffdb,
        work.path(),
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
            "sibling",
            "--credential-file",
            path_str(&op_sibling_cred)?,
            "contract",
            "deploy",
            path_str(&sibling_contract_path)?,
        ],
    )?;
    assert_eq!(sib_deploy["ok"], true);

    // Prepare project workspace for `default` database (`v1`).
    let app_dir = work.path().join("app");
    fs::create_dir_all(app_dir.join("riffdb/queries"))?;
    fs::create_dir_all(app_dir.join("riffdb/reactive"))?;
    fs::create_dir_all(app_dir.join("riffdb/migrations"))?;
    fs::create_dir_all(app_dir.join("riffdb/parents"))?;
    fs::create_dir_all(app_dir.join("generated"))?;

    write_project_toml(&app_dir, server_port, &op_default_cred, &certs.ca_pem)?;
    stage_app_version(
        &app_dir,
        1,
        V1_CONTRACT,
        None,
        ("GetTicket", QUERY_GET_V1),
        QUERY_LIST_V1,
        &reactive_module_source(1),
        &["CreateTicket"],
    )?;

    // Initial `riffdb push --provision-role AppWorker` deploys v1 contract, queries, reactive, and role!
    let active_app_cred = work.path().join("active-app.credential");
    let push_v1 = run_cli_json(
        &bins.riffdb,
        &app_dir,
        &[
            "push",
            "--provision-role",
            APP_ROLE,
            "--credential-output",
            path_str(&active_app_cred)?,
        ],
    )?;
    assert_eq!(push_v1["ok"], true);
    assert_eq!(push_v1["result"]["contract_version"], "1");
    assert_eq!(push_v1["result"]["provisioned"], true);

    // Seed 2,500 v1 Ticket rows so online backfill spans ~40 bounded 64-row stage batches.
    let org_id = deterministic_uuid(1);
    let seed_jsonl = work.path().join("seed-v1.jsonl");
    {
        let mut buf = String::new();
        for idx in 1..=2500_u32 {
            let line = json!({
                "req_key": format!("seed-v1-{idx}"),
                "org_id": org_id,
                "ticket_id": deterministic_uuid(10_000 + idx),
                "title": format!("Ticket #{idx}"),
                "points": i64::from(idx),
            });
            buf.push_str(&line.to_string());
            buf.push('\n');
        }
        fs::write(&seed_jsonl, buf)?;
    }
    let batch_out = run_cli_json(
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
            path_str(&active_app_cred)?,
            "command",
            "batch",
            "CreateTicket",
            path_str(&seed_jsonl)?,
            "--application",
            "riffdb.application.json",
            "--concurrency",
            "16",
        ],
    )?;
    assert_eq!(batch_out["ok"], true);
    assert_eq!(batch_out["result"]["succeeded"], 2500);

    // 1. Interface safety (`MIG-006`, `MIG-018`): non-migration credential MUST be denied on status/pause/resume/abort.
    for subcmd in ["status", "pause", "resume", "abort"] {
        let denied = run_cli(
            &bins.riffdb,
            &app_dir,
            &[
                "--credential-file",
                path_str(&non_mig_cred)?,
                "migrate",
                subcmd,
            ],
        )?;
        assert!(
            !denied.status.success(),
            "migrate {subcmd} unexpectedly succeeded without MigrateContract"
        );
        let denied_json: Value = serde_json::from_slice(&denied.stdout)?;
        assert_eq!(denied_json["ok"], false);
        assert_eq!(
            denied_json["error"]["code"], "authorization_denied",
            "expected authorization_denied for migrate {subcmd}, got {denied_json}"
        );
    }

    // 2. Stage v2 (Gate A transform) and lock via `application lock --write`.
    stage_app_version(
        &app_dir,
        2,
        V2_CONTRACT,
        Some(("0001_v2", V1_TO_V2_MIGRATION)),
        ("GetTicket", QUERY_GET_V2),
        QUERY_LIST_V1,
        &reactive_module_source(2),
        &["CreateTicket"],
    )?;
    let lock_v2 = run_admin_cli_json(
        &bins.riffdb,
        &app_dir,
        &endpoint,
        &certs.ca_pem,
        &op_default_cred,
        &["application", "lock", "--write"],
    )?;
    assert_eq!(lock_v2["ok"], true);

    // Start detached online migration #1, then immediately pause -> status -> abort (`MIG-024`).
    let detach_1 = run_cli_json(&bins.riffdb, &app_dir, &["migrate", "up", "--detach"])?;
    assert_eq!(detach_1["ok"], true);
    let op_id_1 = detach_1["result"]["migration_operation_id"]
        .as_str()
        .ok_or_else(|| err("missing migration_operation_id on detach #1"))?
        .to_owned();
    assert!(
        detach_1["result"]["online_phase"].is_string(),
        "expected online_phase on detached online migrate up: {detach_1}"
    );

    let pause_1 = run_cli_json(&bins.riffdb, &app_dir, &["migrate", "pause"])?;
    assert_eq!(pause_1["ok"], true);
    let pause_1_phase = pause_1["result"]["online_phase"]
        .as_str()
        .unwrap_or_default();
    assert!(
        matches!(pause_1_phase, "paused" | "complete"),
        "expected paused (or already complete if ultra-fast), got {pause_1}"
    );

    if pause_1_phase == "paused" {
        let status_1 = run_cli_json(&bins.riffdb, &app_dir, &["migrate", "status"])?;
        assert_eq!(status_1["ok"], true);
        assert_eq!(status_1["result"]["migration_operation_id"], op_id_1);
        assert_eq!(status_1["result"]["online_phase"], "paused");
        assert!(status_1["result"]["checked_rows"].is_u64());
        assert!(status_1["result"]["changed_rows"].is_u64());
        assert!(status_1["result"]["delta_commits_applied"].is_u64());
        assert!(status_1["result"]["lag_commits"].is_u64());
        assert!(status_1["result"]["catch_up_lagging"].is_boolean());

        // Live v1 writes continue succeeding while online migration is paused!
        let live_while_paused = run_cli_json(
            &bins.riffdb,
            work.path(),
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
                path_str(&active_app_cred)?,
                "command",
                "run",
                "CreateTicket",
                "--expected-version",
                "1",
                "--input-json",
                &json!({
                    "req_key": "live-during-pause-1",
                    "org_id": org_id,
                    "ticket_id": deterministic_uuid(20_001),
                    "title": "Written while paused",
                    "points": 42
                })
                .to_string(),
            ],
        )?;
        assert_eq!(live_while_paused["ok"], true);

        // Abort migration #1 cleanly; database stays on v1 with zero disruption!
        let abort_1 = run_cli_json(&bins.riffdb, &app_dir, &["migrate", "abort"])?;
        assert_eq!(abort_1["ok"], true);
        assert_eq!(abort_1["result"]["migration_operation_id"], op_id_1);
        assert_eq!(abort_1["result"]["online_phase"], "aborted");

        // Now start detached migration #2 -> pause -> resume -> default `migrate up` / status to completion!
        let detach_2 = run_cli_json(&bins.riffdb, &app_dir, &["migrate", "up", "--detach"])?;
        assert_eq!(detach_2["ok"], true);
        let op_id_2 = detach_2["result"]["migration_operation_id"]
            .as_str()
            .ok_or_else(|| err("missing migration_operation_id on detach #2"))?
            .to_owned();
        assert_ne!(op_id_1, op_id_2);

        let pause_2 = run_cli_json(&bins.riffdb, &app_dir, &["migrate", "pause"])?;
        assert_eq!(pause_2["ok"], true);
        if pause_2["result"]["online_phase"] == "paused" {
            let resume_2 = run_cli_json(&bins.riffdb, &app_dir, &["migrate", "resume"])?;
            assert_eq!(resume_2["ok"], true);
            assert_eq!(resume_2["result"]["migration_operation_id"], op_id_2);
        }

        // Passing `--operation-id <op_id_2>` to `migrate up` (default `--wait`) waits until cutover succeeds!
        let wait_2 = run_cli_json(
            &bins.riffdb,
            &app_dir,
            &["migrate", "up", "--operation-id", &op_id_2],
        )?;
        assert_eq!(wait_2["ok"], true);
        assert_eq!(wait_2["result"]["phase"], "succeeded");
        assert_eq!(wait_2["result"]["online_phase"], "complete");
    }

    // Deploy v2 modules & role to bring deployment state to v2 before testing single-command v2->v3 `push --migrate`.
    let deploy_v2 = run_admin_cli_json(
        &bins.riffdb,
        &app_dir,
        &endpoint,
        &certs.ca_pem,
        &op_default_cred,
        &[
            "application",
            "deploy",
            "--provision-role",
            APP_ROLE,
            "--replace-role-credential",
            "--credential-output",
            path_str(&active_app_cred)?,
        ],
    )?;
    assert_eq!(deploy_v2["ok"], true);
    assert_eq!(deploy_v2["result"]["contract_version"], "2");

    // 3. Unified `riffdb push --migrate` (`v2 -> v3`) under continuous `default` v2 writes AND `sibling` writes (`MIG-024`)!
    stage_app_version(
        &app_dir,
        3,
        V3_CONTRACT,
        Some(("0002_v3", V2_TO_V3_MIGRATION)),
        ("GetTicketV3", QUERY_GET_V3),
        QUERY_LIST_V1,
        &reactive_module_source(3),
        &["BoostTicket", "CreateTicket"],
    )?;

    // First `riffdb push` without `--accept-lock` returns exact `proposed_lock_hash`.
    let push_v3_review = run_cli(&bins.riffdb, &app_dir, &["push", "--migrate"])?;
    assert!(!push_v3_review.status.success());
    let review_json: Value = serde_json::from_slice(&push_v3_review.stdout)?;
    assert_eq!(
        review_json["error"]["code"],
        "project_push_acceptance_required"
    );
    let proposed_v3_lock = review_json["error"]["details"]["proposed_lock_hash"]
        .as_str()
        .or_else(|| review_json["error"]["proposed_lock_hash"].as_str())
        .ok_or_else(|| err(format!("missing proposed_lock_hash in {review_json}")))?
        .to_owned();

    // Start background writers on BOTH `default` (v2 writes) and `sibling`!
    let stop_writers = Arc::new(AtomicBool::new(false));
    let default_write_errors = Arc::new(AtomicU64::new(0));
    let default_write_ok = Arc::new(AtomicU64::new(0));
    let sibling_write_errors = Arc::new(AtomicU64::new(0));
    let sibling_write_ok = Arc::new(AtomicU64::new(0));

    let default_writer = {
        let bin = bins.riffdb.clone();
        let dir = work.path().to_path_buf();
        let ep = endpoint.clone();
        let ca = certs.ca_pem.clone();
        let cred = op_default_cred.clone();
        let stop = Arc::clone(&stop_writers);
        let errs = Arc::clone(&default_write_errors);
        let oks = Arc::clone(&default_write_ok);
        let org = org_id.clone();
        thread::spawn(move || {
            let mut seq = 1_u32;
            while !stop.load(Ordering::Acquire) {
                let payload = json!({
                    "req_key": format!("bg-v2-{seq}"),
                    "org_id": org,
                    "ticket_id": deterministic_uuid(50_000 + seq),
                    "title": format!("BG v2 #{seq}"),
                    "points": i64::from(seq),
                })
                .to_string();
                let ca_s = ca.to_string_lossy().into_owned();
                let cred_s = cred.to_string_lossy().into_owned();
                match run_cli(
                    &bin,
                    &dir,
                    &[
                        "--output",
                        "json",
                        "--endpoint",
                        &ep,
                        "--tls-trust-root",
                        &ca_s,
                        "--tls-server-name",
                        "127.0.0.1",
                        "--database",
                        "default",
                        "--credential-file",
                        &cred_s,
                        "--max-attempts",
                        "5",
                        "command",
                        "run",
                        "CreateTicket",
                        "--input-json",
                        &payload,
                    ],
                ) {
                    Ok(out) if out.status.success() => {
                        oks.fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {
                        errs.fetch_add(1, Ordering::Relaxed);
                    }
                }
                seq += 1;
            }
        })
    };

    let sibling_writer = {
        let bin = bins.riffdb.clone();
        let cwd = work.path().to_path_buf();
        let ep = endpoint.clone();
        let ca = certs.ca_pem.clone();
        let cred = op_sibling_cred.clone();
        let stop = Arc::clone(&stop_writers);
        let errs = Arc::clone(&sibling_write_errors);
        let oks = Arc::clone(&sibling_write_ok);
        thread::spawn(move || {
            let mut seq = 1_u32;
            while !stop.load(Ordering::Acquire) {
                let payload = json!({
                    "req_key": format!("sib-{seq}"),
                    "ping_id": deterministic_uuid(80_000 + seq),
                    "seq": i64::from(seq),
                })
                .to_string();
                let ca_s = ca.to_string_lossy().into_owned();
                let cred_s = cred.to_string_lossy().into_owned();
                match run_cli(
                    &bin,
                    &cwd,
                    &[
                        "--output",
                        "json",
                        "--endpoint",
                        &ep,
                        "--tls-trust-root",
                        &ca_s,
                        "--tls-server-name",
                        "127.0.0.1",
                        "--database",
                        "sibling",
                        "--credential-file",
                        &cred_s,
                        "--max-attempts",
                        "5",
                        "command",
                        "run",
                        "RecordPing",
                        "--input-json",
                        &payload,
                    ],
                ) {
                    Ok(out) if out.status.success() => {
                        oks.fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {
                        errs.fetch_add(1, Ordering::Relaxed);
                    }
                }
                seq += 1;
            }
        })
    };

    // Wait until both writers have committed at least 1 live write before launching `push --migrate`.
    let writer_ready_deadline = Instant::now() + Duration::from_secs(10);
    while (default_write_ok.load(Ordering::Acquire) == 0
        || sibling_write_ok.load(Ordering::Acquire) == 0)
        && Instant::now() < writer_ready_deadline
    {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        default_write_ok.load(Ordering::Acquire) > 0
            && sibling_write_ok.load(Ordering::Acquire) > 0,
        "both concurrent writers must commit before launching `push --migrate`"
    );

    // ONE SINGLE INVOCATION of `riffdb push --migrate` must run online migration to cutover
    // AND deploy v3 QueryModule (`GetTicketV3`), v3 ReactiveModule, AND rotated v3 `AppWorker` role!
    let push_v3 = run_cli_json(
        &bins.riffdb,
        &app_dir,
        &[
            "push",
            "--accept-lock",
            &proposed_v3_lock,
            "--migrate",
            "--provision-role",
            APP_ROLE,
            "--replace-role-credential",
            "--credential-output",
            path_str(&active_app_cred)?,
        ],
    )?;

    stop_writers.store(true, Ordering::Release);
    default_writer
        .join()
        .map_err(|_| err("default writer panicked"))?;
    sibling_writer
        .join()
        .map_err(|_| err("sibling writer panicked"))?;

    assert_eq!(
        default_write_errors.load(Ordering::Acquire),
        0,
        "continuous v2 writes on `default` experienced errors during online `riffdb push --migrate`"
    );
    assert_eq!(
        sibling_write_errors.load(Ordering::Acquire),
        0,
        "continuous writes on `sibling` experienced errors during online `riffdb push --migrate`"
    );
    assert_eq!(push_v3["ok"], true);
    assert_eq!(push_v3["result"]["contract_version"], "3");
    assert_eq!(push_v3["result"]["provisioned"], true);
    assert!(
        push_v3["result"]["migration_operation_id"].is_string(),
        "expected migration_operation_id in unified push --migrate output: {push_v3}"
    );

    // Prove WITHOUT any second deploy command that:
    // (a) the new v3 command `BoostTicket` is authorized on the rotated `AppWorker` credential,
    // (b) the new v3 named query `GetTicketV3` is deployed and returns transformed `escalation_tier`, and
    // (c) the v3 reactive module `WatchTickets` streams live snapshots!
    let app_cred_path = active_app_cred.clone();
    let boost_out = run_cli_json(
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
            path_str(&app_cred_path)?,
            "command",
            "run",
            "BoostTicket",
            "--expected-version",
            "3",
            "--input-json",
            &json!({
                "req_key": "boost-v3-1",
                "org_id": org_id,
                "ticket_id": deterministic_uuid(10_001),
                "bonus": 5,
            })
            .to_string(),
        ],
    )?;
    assert_eq!(boost_out["ok"], true);
    assert_eq!(
        boost_out["result"]["outcome"]["fields"][0]["value"]["value"],
        "106"
    );

    verify_deployed_query_and_reactive_modules(
        server_port,
        &certs.ca_pem,
        &app_dir,
        &app_cred_path,
        3,
        "GetTicketV3",
        1,
        10_001,
        "escalation_tier",
        106, // seed points=1 -> v3 escalation_tier=101 -> +5 boost = 106
    )
    .await?;

    // 4. Explicit `--offline` via unified `riffdb application deploy --migrate --offline` (`v3 -> v4`, `MIG-007`)
    //    while `sibling` database continues serving uninterrupted!
    stage_app_version(
        &app_dir,
        4,
        V4_CONTRACT,
        Some(("0003_v4", V3_TO_V4_MIGRATION)),
        ("GetTicketV4", QUERY_GET_V4),
        QUERY_LIST_V1,
        &reactive_module_source(4),
        &["BoostTicket", "CreateTicket"],
    )?;
    let lock_v4 = run_admin_cli_json(
        &bins.riffdb,
        &app_dir,
        &endpoint,
        &certs.ca_pem,
        &op_default_cred,
        &["application", "lock", "--write"],
    )?;
    assert_eq!(lock_v4["ok"], true);

    let stop_sib_offline = Arc::new(AtomicBool::new(false));
    let sib_offline_errors = Arc::new(AtomicU64::new(0));
    let sib_offline_ok = Arc::new(AtomicU64::new(0));
    let sib_offline_writer = {
        let bin = bins.riffdb.clone();
        let cwd = work.path().to_path_buf();
        let ep = endpoint.clone();
        let ca = certs.ca_pem.clone();
        let cred = op_sibling_cred.clone();
        let stop = Arc::clone(&stop_sib_offline);
        let errs = Arc::clone(&sib_offline_errors);
        let oks = Arc::clone(&sib_offline_ok);
        thread::spawn(move || {
            let mut seq = 1_u32;
            while !stop.load(Ordering::Acquire) {
                let payload = json!({
                    "req_key": format!("sib-offline-{seq}"),
                    "ping_id": deterministic_uuid(90_000 + seq),
                    "seq": i64::from(seq),
                })
                .to_string();
                let ca_s = ca.to_string_lossy().into_owned();
                let cred_s = cred.to_string_lossy().into_owned();
                match run_cli(
                    &bin,
                    &cwd,
                    &[
                        "--output",
                        "json",
                        "--endpoint",
                        &ep,
                        "--tls-trust-root",
                        &ca_s,
                        "--tls-server-name",
                        "127.0.0.1",
                        "--database",
                        "sibling",
                        "--credential-file",
                        &cred_s,
                        "--max-attempts",
                        "5",
                        "command",
                        "run",
                        "RecordPing",
                        "--input-json",
                        &payload,
                    ],
                ) {
                    Ok(out) if out.status.success() => {
                        oks.fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {
                        errs.fetch_add(1, Ordering::Relaxed);
                    }
                }
                seq += 1;
            }
        })
    };

    let sib_ready_deadline = Instant::now() + Duration::from_secs(10);
    while sib_offline_ok.load(Ordering::Acquire) == 0 && Instant::now() < sib_ready_deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        sib_offline_ok.load(Ordering::Acquire) > 0,
        "sibling writer must commit before launching `--offline` migration"
    );

    let deploy_v4_offline = run_admin_cli_json(
        &bins.riffdb,
        &app_dir,
        &endpoint,
        &certs.ca_pem,
        &op_default_cred,
        &[
            "application",
            "deploy",
            "--migrate",
            "--offline",
            "--provision-role",
            APP_ROLE,
            "--replace-role-credential",
            "--credential-output",
            path_str(&active_app_cred)?,
        ],
    )?;

    stop_sib_offline.store(true, Ordering::Release);
    sib_offline_writer
        .join()
        .map_err(|_| err("sibling offline writer panicked"))?;

    assert_eq!(
        sib_offline_errors.load(Ordering::Acquire),
        0,
        "sibling database failed requests while `default` ran `--offline` migration (`MIG-007`)"
    );
    assert_eq!(deploy_v4_offline["ok"], true);
    assert_eq!(deploy_v4_offline["result"]["contract_version"], "4");
    let offline_op_id = deploy_v4_offline["result"]["migration_operation_id"]
        .as_str()
        .ok_or_else(|| err("missing migration_operation_id on offline application deploy"))?;

    // Verify `migrate status --operation-id <offline_op_id>` shows succeeded offline migration (no `online_phase`).
    let offline_status = run_cli_json(
        &bins.riffdb,
        &app_dir,
        &["migrate", "status", "--operation-id", offline_op_id],
    )?;
    assert_eq!(offline_status["ok"], true);
    assert_eq!(offline_status["result"]["phase"], "succeeded");
    assert!(
        offline_status["result"].get("online_phase").is_none(),
        "offline migration must not report an online_phase: {offline_status}"
    );

    verify_deployed_query_and_reactive_modules(
        server_port,
        &certs.ca_pem,
        &app_dir,
        &app_cred_path,
        4,
        "GetTicketV4",
        1,
        10_001,
        "audit_stamp",
        1006, // points after boost = 6 -> v4 transform points + 1000 = 1006
    )
    .await?;

    server.stop()?;
    Ok(())
}

// An operator abort is reported as `operator_aborted`, with the
// `pre-migration-<operation-id>` backup it keeps, by `riffdb migration status`
// (ADR-0388). The daemon parks its online worker inside the Snapshotting stage
// copy, after the backup is published, so the abort lands deterministically.
// req: OAB-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_migration_status_reports_operator_aborted_and_the_retained_backup() -> TestResult<()> {
    let work = tempfile::Builder::new()
        .prefix("riffdb-online-mig-abort-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let riffdb = PathBuf::from(env!("CARGO_BIN_EXE_riffdb"));
    let cutover_daemon = resolve_online_cutover_fixture_daemon(work.path())?;

    let server_port = reserve_loopback_port()?;
    let certs = TlsMaterial::copy_from_fixtures(work.path())?;
    let server_config = write_multi_db_server_config(work.path(), server_port, &certs)?;
    let barriers = work.path().join("cutover-barriers");
    fs::create_dir_all(&barriers)?;
    let mut server = DaemonProcess::spawn_with_env(
        &cutover_daemon,
        &server_config,
        &[
            ("RIFFDB_ONLINE_CUTOVER_BARRIER_DIR", path_str(&barriers)?),
            ("RIFFDB_CUTOVER_PAUSE_IN_SNAPSHOT", "1"),
        ],
    )?;
    server.wait_ready()?;

    let endpoint = format!("https://127.0.0.1:{server_port}");
    let op_cred = work.path().join("operator-default.credential");
    bootstrap_operator_with_migration(
        &riffdb,
        work.path(),
        &endpoint,
        &certs.ca_pem,
        "default",
        LINEAGE,
        &op_cred,
    )?;

    let app_dir = work.path().join("app");
    for dir in [
        "riffdb/queries",
        "riffdb/reactive",
        "riffdb/migrations",
        "riffdb/parents",
        "generated",
    ] {
        fs::create_dir_all(app_dir.join(dir))?;
    }
    write_project_toml(&app_dir, server_port, &op_cred, &certs.ca_pem)?;
    stage_app_version(
        &app_dir,
        1,
        V1_CONTRACT,
        None,
        ("GetTicket", QUERY_GET_V1),
        QUERY_LIST_V1,
        &reactive_module_source(1),
        &["CreateTicket"],
    )?;
    let app_cred = work.path().join("app.credential");
    let push = run_cli_json(
        &riffdb,
        &app_dir,
        &[
            "push",
            "--provision-role",
            APP_ROLE,
            "--credential-output",
            path_str(&app_cred)?,
        ],
    )?;
    assert_eq!(push["ok"], true);
    stage_app_version(
        &app_dir,
        2,
        V2_CONTRACT,
        Some(("0001_v2", V1_TO_V2_MIGRATION)),
        ("GetTicket", QUERY_GET_V2),
        QUERY_LIST_V1,
        &reactive_module_source(2),
        &["CreateTicket"],
    )?;
    let lock = run_admin_cli_json(
        &riffdb,
        &app_dir,
        &endpoint,
        &certs.ca_pem,
        &op_cred,
        &["application", "lock", "--write"],
    )?;
    assert_eq!(lock["ok"], true);

    let detach = run_cli_json(&riffdb, &app_dir, &["migrate", "up", "--detach"])?;
    assert_eq!(detach["ok"], true);
    let operation_id = detach["result"]["migration_operation_id"]
        .as_str()
        .ok_or_else(|| err("missing migration_operation_id"))?
        .to_owned();
    wait_for_barrier(&barriers, "reached.SnapshotStageCopy")?;

    // The worker is parked, so the abort is recorded as pending and is
    // honoured once the worker runs again; the CLI reports the unconfirmed
    // stop as an error.
    let pending_abort = run_cli(
        &riffdb,
        &app_dir,
        &["migrate", "abort", "--operation-id", &operation_id],
    )?;
    assert!(
        !pending_abort.status.success(),
        "an abort cannot be confirmed while the worker is parked: {}",
        String::from_utf8_lossy(&pending_abort.stdout)
    );
    release_barrier(&barriers, "release.SnapshotStageCopy")?;

    let deadline = Instant::now() + START_TIMEOUT;
    let status = loop {
        let status = run_admin_cli_json(
            &riffdb,
            &app_dir,
            &endpoint,
            &certs.ca_pem,
            &op_cred,
            &["migration", "status", "--operation-id", &operation_id],
        )?;
        if status["result"]["online_phase"] == "aborted" {
            break status;
        }
        if Instant::now() >= deadline {
            return Err(err(format!("the abort was never honoured: {status}")));
        }
        thread::yield_now();
    };
    assert_eq!(status["ok"], true);
    assert_eq!(status["result"]["migration_operation_id"], operation_id);
    assert_eq!(status["result"]["phase"], "failed_closed", "{status}");
    assert_eq!(
        status["result"]["failure"], "operator_aborted",
        "an operator abort is reported as operator_aborted: {status}"
    );
    assert_eq!(
        status["result"]["backup_name"],
        format!("pre-migration-{operation_id}"),
        "the receipt names the backup the abort keeps: {status}"
    );
    assert!(
        status["result"]["backup_manifest_hash"]
            .as_str()
            .is_some_and(|hash| hash.len() == 64),
        "{status}"
    );
    assert!(
        work.path()
            .join("backups-default")
            .join(format!("pre-migration-{operation_id}"))
            .is_dir(),
        "the retained backup still exists"
    );

    server.stop()?;
    Ok(())
}

/// A successor whose migration the stored predecessor rows cannot satisfy.
const V1_TO_V2_REFUSED_MIGRATION: &str = r#"
migration OnlineWorkflowSuite from 1 to 2 {
  transform Ticket {
    require old.points >= 1000
    set priority_score = old.points + 10
  }
}
"#;

/// A unified deploy or push whose migration check fails closed must itself
/// fail: a non-zero exit, `ok: false`, and the typed failure of the check.
/// Reporting the refused check as success would let an operator, or a script
/// gating on the exit status, believe the successor is live.
// req: MIG-024
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unified_deploy_and_push_fail_when_the_migration_check_fails() -> TestResult<()> {
    let work = tempfile::Builder::new()
        .prefix("riffdb-online-mig-refused-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let bins = WorkspaceBinaries::resolve(work.path())?;
    let server_port = reserve_loopback_port()?;
    let certs = TlsMaterial::copy_from_fixtures(work.path())?;
    let server_config = write_multi_db_server_config(work.path(), server_port, &certs)?;
    let mut server = DaemonProcess::spawn(&bins.riffdbd, &server_config)?;
    server.wait_ready()?;

    let endpoint = format!("https://127.0.0.1:{server_port}");
    let op_cred = work.path().join("operator-default.credential");
    bootstrap_operator_with_migration(
        &bins.riffdb,
        work.path(),
        &endpoint,
        &certs.ca_pem,
        "default",
        LINEAGE,
        &op_cred,
    )?;

    let app_dir = work.path().join("app");
    for dir in [
        "riffdb/queries",
        "riffdb/reactive",
        "riffdb/migrations",
        "riffdb/parents",
        "generated",
    ] {
        fs::create_dir_all(app_dir.join(dir))?;
    }
    write_project_toml(&app_dir, server_port, &op_cred, &certs.ca_pem)?;
    stage_app_version(
        &app_dir,
        1,
        V1_CONTRACT,
        None,
        ("GetTicket", QUERY_GET_V1),
        QUERY_LIST_V1,
        &reactive_module_source(1),
        &["CreateTicket"],
    )?;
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
    assert_eq!(push["ok"], true);
    let payload = json!({
        "req_key": "refused-1",
        "org_id": deterministic_uuid(1),
        "ticket_id": deterministic_uuid(2),
        "title": "below the required points",
        "points": 5,
    })
    .to_string();
    let created = run_admin_cli_json(
        &bins.riffdb,
        &app_dir,
        &endpoint,
        &certs.ca_pem,
        &app_cred,
        &["command", "run", "CreateTicket", "--input-json", &payload],
    )?;
    assert_eq!(created["ok"], true, "{created}");

    stage_app_version(
        &app_dir,
        2,
        V2_CONTRACT,
        Some(("0001_v2", V1_TO_V2_REFUSED_MIGRATION)),
        ("GetTicket", QUERY_GET_V2),
        QUERY_LIST_V1,
        &reactive_module_source(2),
        &["CreateTicket"],
    )?;
    let lock = run_admin_cli_json(
        &bins.riffdb,
        &app_dir,
        &endpoint,
        &certs.ca_pem,
        &op_cred,
        &["application", "lock", "--write"],
    )?;
    assert_eq!(lock["ok"], true);

    let role_flags = [
        "--provision-role",
        APP_ROLE,
        "--replace-role-credential",
        "--credential-output",
        path_str(&app_cred)?,
    ];
    let connection = [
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
        path_str(&op_cred)?,
    ];
    let deploy = [
        &connection[..],
        &["application", "deploy", "--migrate"],
        &role_flags,
    ]
    .concat();
    let push = [&connection[..], &["push", "--migrate"], &role_flags].concat();
    let up = [&connection[..], &["migrate", "up"]].concat();
    for args in [&deploy, &push, &up] {
        let out = run_cli(&bins.riffdb, &app_dir, args)?;
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success(),
            "{args:?} must exit non-zero when the migration check fails: {stdout}"
        );
        let body: Value = serde_json::from_slice(&out.stdout)
            .map_err(|error| err(format!("{args:?}: {error}: {stdout} {stderr}")))?;
        assert_eq!(body["ok"], false, "{args:?}: {body}");
        assert_eq!(body["error"]["kind"], "check", "{args:?}: {body}");
        assert_eq!(body["error"]["phase"], "failed_closed", "{args:?}: {body}");
        assert_eq!(
            body["error"]["failure"], "invalid_predecessor",
            "{args:?} names the typed check failure: {body}"
        );
    }

    server.stop()?;
    Ok(())
}

const DESK_LINEAGE: &str = "ChildDesk";

/// The WP-973 campaign's aggregate shape: a log root and its element child.
/// The child names the root key fields with its own field IDs.
const DESK_V1_CONTRACT: &str = r#"
contract ChildDesk version 1 {
  entity DeskLog {
    key (organization_id: uuid, log_id: uuid)
    field length: u64
  }

  entity DeskElement {
    key (organization_id: uuid, log_id: uuid, element_id: uuid)
    field position: u64
    field assignee_id: uuid
    field day: u64
    field weight: u64
    index by_position (organization_id, log_id, position)
  }

  aggregate DeskLogs {
    root DeskLog
    child DeskElement
    partition_by organization_id
    conflict_key (organization_id, log_id)
  }

  command Append {
    input idempotency_key: string<128>
    input organization_id: uuid
    input log_id: uuid
    input element_id: uuid
    input assignee_id: uuid
    idempotency_key idempotency_key
    create DeskLog(organization_id, log_id) as log
      else LogExists { log_id: log_id }
    create DeskElement(organization_id, log_id, element_id) as element
      else ElementExists { element_id: element_id }
    set log.length = 1
    set element.position = 0
    set element.assignee_id = assignee_id
    set element.day = 1
    set element.weight = 2
    return Appended { length: log.length }
  }

  command Touch {
    input idempotency_key: string<128>
    input organization_id: uuid
    input log_id: uuid
    idempotency_key idempotency_key
    create DeskLog(organization_id, log_id) as log
      else LogExists { log_id: log_id }
    set log.length = 0
    return Touched { length: log.length }
  }

  role DeskAgent {
    commands (Append)
  }
}
"#;

const DESK_QUERY_GET_LOG: &str = r#"
query GetLog(
    $organization_id: DeskLog.organization_id,
    $log_id: DeskLog.log_id,
) {
    one log from DeskLog
        where organization_id == $organization_id && log_id == $log_id
        else NotFound

    return Found {
        log: log {
            log_id
            length
        }
    }

    outcomes Found | NotFound
}
"#;

/// The WP-973 campaign's migration: the successor changes only a role, so
/// the migration acknowledges it and rewrites no row. The check still derives
/// the partition of every stored row, including the aggregate's child rows,
/// and must accept them.
// req: MIG-024
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unified_deploy_migrates_a_database_holding_aggregate_child_rows() -> TestResult<()> {
    let successor = DESK_V1_CONTRACT
        .replace("version 1", "version 2")
        .replace("    commands (Append)\n", "    commands (Append, Touch)\n");
    assert!(successor.contains("(Append, Touch)"), "fixture rewrite");
    let migration = "migration ChildDesk from 1 to 2 {\n  acknowledge role DeskAgent\n}\n";

    let work = tempfile::Builder::new()
        .prefix("riffdb-online-mig-child-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let bins = WorkspaceBinaries::resolve(work.path())?;
    let server_port = reserve_loopback_port()?;
    let certs = TlsMaterial::copy_from_fixtures(work.path())?;
    let server_config = write_multi_db_server_config(work.path(), server_port, &certs)?;
    let mut server = DaemonProcess::spawn(&bins.riffdbd, &server_config)?;
    server.wait_ready()?;

    let endpoint = format!("https://127.0.0.1:{server_port}");
    let op_cred = work.path().join("operator-default.credential");
    bootstrap_operator_with_migration(
        &bins.riffdb,
        work.path(),
        &endpoint,
        &certs.ca_pem,
        "default",
        DESK_LINEAGE,
        &op_cred,
    )?;
    let app_dir = work.path().join("app");
    for dir in ["riffdb/migrations", "riffdb/parents", "generated"] {
        fs::create_dir_all(app_dir.join(dir))?;
    }
    write_project_toml(&app_dir, server_port, &op_cred, &certs.ca_pem)?;
    stage_desk_app_version(&app_dir, 1, DESK_V1_CONTRACT, None)?;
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
    let payload = json!({
        "idempotency_key": "append-1",
        "organization_id": deterministic_uuid(1),
        "log_id": deterministic_uuid(2),
        "element_id": deterministic_uuid(3),
        "assignee_id": deterministic_uuid(4),
    })
    .to_string();
    let appended = run_admin_cli_json(
        &bins.riffdb,
        &app_dir,
        &endpoint,
        &certs.ca_pem,
        &app_cred,
        &["command", "run", "Append", "--input-json", &payload],
    )?;
    assert_eq!(appended["ok"], true, "{appended}");

    stage_desk_app_version(&app_dir, 2, &successor, Some(("0001_v2", migration)))?;
    let lock = run_admin_cli_json(
        &bins.riffdb,
        &app_dir,
        &endpoint,
        &certs.ca_pem,
        &op_cred,
        &["application", "lock", "--write"],
    )?;
    assert_eq!(lock["ok"], true, "{lock}");
    let deploy = run_cli(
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
            path_str(&op_cred)?,
            "application",
            "deploy",
            "--migrate",
            "--provision-role",
            APP_ROLE,
            "--replace-role-credential",
            "--credential-output",
            path_str(&app_cred)?,
        ],
    )?;
    let body: Value = serde_json::from_slice(&deploy.stdout)?;
    assert_ne!(
        body["error"]["failure"], "invalid_predecessor",
        "the check must not refuse a stored aggregate child row: {body}"
    );
    assert!(deploy.status.success(), "{body}");
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["result"]["contract_version"], "2", "{body}");

    server.stop()?;
    Ok(())
}

/// `riffdb push --migrate --migration-credential-file <path>` separates migration
/// authority (`migrate_contract`) from deployment authority (`deploy_contract`,
/// `create_capability`) and fails closed when the migration credential is missing
/// or lacks migration authority (`ADR-0432`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_migrate_with_separate_migration_credential_file_separates_authority() -> TestResult<()>
{
    let successor = DESK_V1_CONTRACT
        .replace("version 1", "version 2")
        .replace("    commands (Append)\n", "    commands (Append, Touch)\n");
    let migration = "migration ChildDesk from 1 to 2 {\n  acknowledge role DeskAgent\n}\n";

    let work = tempfile::Builder::new()
        .prefix("riffdb-push-mig-cred-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let bins = WorkspaceBinaries::resolve(work.path())?;
    let server_port = reserve_loopback_port()?;
    let certs = TlsMaterial::copy_from_fixtures(work.path())?;
    let server_config = write_multi_db_server_config(work.path(), server_port, &certs)?;
    let mut server = DaemonProcess::spawn(&bins.riffdbd, &server_config)?;
    server.wait_ready()?;

    let endpoint = format!("https://127.0.0.1:{server_port}");
    let admin_cred = work.path().join("admin.credential");
    bootstrap_operator_with_migration(
        &bins.riffdb,
        work.path(),
        &endpoint,
        &certs.ca_pem,
        "default",
        DESK_LINEAGE,
        &admin_cred,
    )?;

    // Issue two least-authority credentials:
    // 1. deploy_only_cred: contract/module/role deployment, NO migrate_contract.
    // 2. mig_only_cred: migrate_contract + read_contract ONLY, NO deploy_contract.
    let deploy_only_cred = work.path().join("deploy-only.credential");
    create_non_migration_credential(
        &bins.riffdb,
        work.path(),
        &endpoint,
        &certs.ca_pem,
        &admin_cred,
        &deploy_only_cred,
    )?;
    let mig_only_req = work.path().join("mig-only-cap.json");
    let mig_only_cred = work.path().join("migration-only.credential");
    write_mode_0600(
        &mig_only_req,
        &serde_json::to_vec(&json!({
            "principal_id": "migration-only-operator",
            "actor_kind": "service",
            "requested_lifetime_seconds": 3600,
            "audiences": [SERVER_AUDIENCE],
            "grant": {
                "tenant_scope": {"type": "global"},
                "partition_scope": {"type": "all"},
                "permissions": [
                    {"type": "read_contract"},
                    {"type": "migrate_contract", "contract_lineage": DESK_LINEAGE}
                ],
                "field_visibility": [],
                "max_scan_rows": 1000,
                "approval_required": []
            }
        }))?,
    )?;
    let created = run_admin_cli_json(
        &bins.riffdb,
        work.path(),
        &endpoint,
        &certs.ca_pem,
        &admin_cred,
        &[
            "capability",
            "create",
            "--request",
            path_str(&mig_only_req)?,
            "--credential-output",
            path_str(&mig_only_cred)?,
        ],
    )?;
    assert_eq!(created["ok"], true, "{created}");

    let app_dir = work.path().join("app");
    for dir in ["riffdb/migrations", "riffdb/parents", "generated"] {
        fs::create_dir_all(app_dir.join(dir))?;
    }
    write_project_toml(&app_dir, server_port, &deploy_only_cred, &certs.ca_pem)?;
    stage_desk_app_version(&app_dir, 1, DESK_V1_CONTRACT, None)?;
    let initial_push = run_cli_json(&bins.riffdb, &app_dir, &["push"])?;
    assert_eq!(initial_push["ok"], true, "{initial_push}");

    // Stage v2 + lock with the deploy-only credential.
    stage_desk_app_version(&app_dir, 2, &successor, Some(("0001_v2", migration)))?;
    let lock = run_admin_cli_json(
        &bins.riffdb,
        &app_dir,
        &endpoint,
        &certs.ca_pem,
        &deploy_only_cred,
        &["application", "lock", "--write"],
    )?;
    assert_eq!(lock["ok"], true, "{lock}");

    // 1. Missing --migration-credential-file with deploy-only credential fails closed.
    let missing_file = run_cli(
        &bins.riffdb,
        &app_dir,
        &[
            "--output",
            "json",
            "push",
            "--migrate",
            "--migration-credential-file",
            path_str(&work.path().join("does-not-exist.credential"))?,
        ],
    )?;
    assert!(
        !missing_file.status.success(),
        "missing migration credential file must fail closed: {}",
        String::from_utf8_lossy(&missing_file.stdout)
    );

    // 2. Without --migration-credential-file, deploy-only credential cannot migrate.
    let without_mig_cred = run_cli(
        &bins.riffdb,
        &app_dir,
        &["--output", "json", "push", "--migrate"],
    )?;
    assert!(
        !without_mig_cred.status.success(),
        "deploy-only credential must not be able to run migration without --migration-credential-file"
    );

    // 3. With --migration-credential-file, migration runs under mig_only_cred while
    //    contract activation & query module deployment run under deploy_only_cred.
    let split_push = run_cli_json(
        &bins.riffdb,
        &app_dir,
        &[
            "--output",
            "json",
            "push",
            "--migrate",
            "--migration-credential-file",
            path_str(&mig_only_cred)?,
        ],
    )?;
    assert_eq!(split_push["ok"], true, "{split_push}");
    assert_eq!(
        split_push["result"]["contract_version"], "2",
        "{split_push}"
    );

    server.stop()?;
    Ok(())
}

/// `application deploy --migrate` and `push --migrate` must never treat a
/// locked migration they cannot load as "no migration". Here the lock names
/// two direct-parent migrations into v3 (from v1 and from v2), which the
/// unified commands cannot select between, and in a second case a locked
/// migration artifact is corrupt. Each must exit non-zero with `ok: false`, a
/// typed code and a recovery action, and must leave the active contract at v2.
// req: MIG-024
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unified_deploy_and_push_refuse_an_unloadable_locked_migration() -> TestResult<()> {
    let v2 = DESK_V1_CONTRACT
        .replace("version 1", "version 2")
        .replace("    commands (Append)\n", "    commands (Append, Touch)\n");
    let v3 = v2
        .replace("version 2", "version 3")
        .replace(
            "    field length: u64\n",
            "    field length: u64\n    field revision: u64\n",
        )
        .replace(
            "    set log.length = 1\n",
            "    set log.length = 1\n    set log.revision = 0\n",
        )
        .replace(
            "    set log.length = 0\n",
            "    set log.length = 0\n    set log.revision = 0\n",
        );
    assert!(v3.contains("field revision: u64"), "fixture rewrite");
    let v1_to_v2 = "migration ChildDesk from 1 to 2 {\n  acknowledge role DeskAgent\n}\n";
    let v1_to_v3 = "migration ChildDesk from 1 to 3 {\n  acknowledge role DeskAgent\n  transform DeskLog { set revision = old.length }\n}\n";
    let v2_to_v3 =
        "migration ChildDesk from 2 to 3 {\n  transform DeskLog { set revision = old.length }\n}\n";

    let work = tempfile::Builder::new()
        .prefix("riffdb-online-mig-unloadable-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let bins = WorkspaceBinaries::resolve(work.path())?;
    let server_port = reserve_loopback_port()?;
    let certs = TlsMaterial::copy_from_fixtures(work.path())?;
    let server_config = write_multi_db_server_config(work.path(), server_port, &certs)?;
    let mut server = DaemonProcess::spawn(&bins.riffdbd, &server_config)?;
    server.wait_ready()?;

    let endpoint = format!("https://127.0.0.1:{server_port}");
    let op_cred = work.path().join("operator-default.credential");
    bootstrap_operator_with_migration(
        &bins.riffdb,
        work.path(),
        &endpoint,
        &certs.ca_pem,
        "default",
        DESK_LINEAGE,
        &op_cred,
    )?;
    let app_dir = work.path().join("app");
    for dir in ["riffdb/migrations", "riffdb/parents", "generated"] {
        fs::create_dir_all(app_dir.join(dir))?;
    }
    write_project_toml(&app_dir, server_port, &op_cred, &certs.ca_pem)?;
    stage_desk_app_version(&app_dir, 1, DESK_V1_CONTRACT, None)?;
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

    let connection = [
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
        path_str(&op_cred)?,
    ];
    let role_flags = [
        "--provision-role",
        APP_ROLE,
        "--replace-role-credential",
        "--credential-output",
        path_str(&app_cred)?,
    ];
    let deploy = [
        &connection[..],
        &["application", "deploy", "--migrate"],
        &role_flags,
    ]
    .concat();
    let push = [&connection[..], &["push", "--migrate"], &role_flags].concat();
    let health = [&connection[..], &["server", "health"]].concat();

    stage_desk_app_version(&app_dir, 2, &v2, Some(("0001_v2", v1_to_v2)))?;
    let lock = run_admin_cli_json(
        &bins.riffdb,
        &app_dir,
        &endpoint,
        &certs.ca_pem,
        &op_cred,
        &["application", "lock", "--write"],
    )?;
    assert_eq!(lock["ok"], true, "{lock}");
    let deploy_v2 = run_cli_json(&bins.riffdb, &app_dir, &deploy)?;
    assert_eq!(deploy_v2["ok"], true, "{deploy_v2}");
    assert_eq!(deploy_v2["result"]["contract_version"], "2", "{deploy_v2}");

    fs::copy(
        app_dir.join("generated/riffdb.contract.bundle"),
        app_dir.join("riffdb/parents/v2.contract.bundle"),
    )?;
    stage_desk_app_with_migrations(
        &app_dir,
        3,
        &v3,
        &[
            ("0001_v3", v1_to_v3, "riffdb/parents/v1.contract.bundle"),
            ("0002_v3", v2_to_v3, "riffdb/parents/v2.contract.bundle"),
        ],
    )?;
    let lock = run_admin_cli_json(
        &bins.riffdb,
        &app_dir,
        &endpoint,
        &certs.ca_pem,
        &op_cred,
        &["application", "lock", "--write"],
    )?;
    assert_eq!(lock["ok"], true, "{lock}");

    let assert_refused = |args: &[&str], code: &str| -> TestResult<()> {
        let out = run_cli(&bins.riffdb, &app_dir, args)?;
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success(),
            "{args:?} must exit non-zero for an unloadable locked migration: {stdout} {stderr}"
        );
        let body: Value = serde_json::from_slice(&out.stdout)
            .map_err(|error| err(format!("{args:?}: {error}: {stdout} {stderr}")))?;
        assert_eq!(body["ok"], false, "{args:?}: {body}");
        assert_eq!(body["error"]["code"], code, "{args:?}: {body}");
        assert!(
            body["error"]["recovery_action"]
                .as_str()
                .is_some_and(|action| !action.is_empty()),
            "{args:?} names a recovery action: {body}"
        );
        let active = run_cli_json(&bins.riffdb, &app_dir, &health)?;
        assert_eq!(
            active["result"]["active_contract_version"], "2",
            "{args:?} must deploy nothing: {active}"
        );
        Ok(())
    };
    for args in [&deploy, &push] {
        assert_refused(args, "deploy_migration_ambiguous")?;
    }

    // A locked migration artifact that no longer matches the lock is refused
    // before anything is deployed.
    let corrupt = app_dir.join("generated/migrations/2-to-3.riffdb.migration.bundle");
    let mut bytes = fs::read(&corrupt)?;
    let last = bytes
        .last_mut()
        .ok_or_else(|| err("empty migration bundle"))?;
    *last ^= 0xff;
    fs::write(&corrupt, &bytes)?;
    let out = run_cli(&bins.riffdb, &app_dir, &deploy)?;
    assert!(
        !out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let body: Value = serde_json::from_slice(&out.stdout)?;
    let diagnostic = &body["diagnostics"][0];
    assert_eq!(diagnostic["code"], "RDB-AL008", "{body}");
    assert_eq!(diagnostic["cause"], "identity_drift", "{body}");
    assert!(
        diagnostic["fixes"]
            .as_array()
            .is_some_and(|fixes| !fixes.is_empty()),
        "the refusal names a remedy: {body}"
    );
    let active = run_cli_json(&bins.riffdb, &app_dir, &health)?;
    assert_eq!(active["result"]["active_contract_version"], "2", "{active}");

    server.stop()?;
    Ok(())
}

fn stage_desk_app_version(
    app_dir: &Path,
    version: u64,
    contract_src: &str,
    migration: Option<(&str, &str)>,
) -> TestResult<()> {
    match migration {
        Some((mig_name, mig_src)) => {
            let prev_bundle_rel = format!("riffdb/parents/v{}.contract.bundle", version - 1);
            fs::copy(
                app_dir.join("generated/riffdb.contract.bundle"),
                app_dir.join(&prev_bundle_rel),
            )?;
            stage_desk_app_with_migrations(
                app_dir,
                version,
                contract_src,
                &[(mig_name, mig_src, &prev_bundle_rel)],
            )
        }
        None => stage_desk_app_with_migrations(app_dir, version, contract_src, &[]),
    }
}

fn stage_desk_app_with_migrations(
    app_dir: &Path,
    version: u64,
    contract_src: &str,
    migrations: &[(&str, &str, &str)],
) -> TestResult<()> {
    let mut migrations_json = Vec::with_capacity(migrations.len());
    for (mig_name, mig_src, parent_rel) in migrations {
        let mig_rel = format!("riffdb/migrations/{mig_name}.riffm");
        fs::write(app_dir.join(&mig_rel), mig_src)?;
        migrations_json.push(json!({ "source": mig_rel, "parent_bundle": parent_rel }));
    }
    fs::write(app_dir.join("riffdb/contract.riff"), contract_src)?;
    fs::create_dir_all(app_dir.join("riffdb/queries"))?;
    fs::write(
        app_dir.join("riffdb/queries/get_log.riffq"),
        DESK_QUERY_GET_LOG,
    )?;
    let manifest = json!({
        "schema": "riffdb.application-source/v7",
        "application": "child-desk",
        "contract": {
            "source": "riffdb/contract.riff",
            "lineage": DESK_LINEAGE,
            "version": version
        },
        "generation": { "rust": "generated/rust/client.rs" },
        "migrations": migrations_json,
        "query_modules": [{
            "name": "desk_queries",
            "version": version,
            "queries": [{ "name": "GetLog", "source": "riffdb/queries/get_log.riffq" }]
        }],
        "reactive_modules": [],
        "roles": [
            {
                "name": APP_ROLE,
                "environment": "development",
                "tenant_scope": "global",
                "queries": ["GetLog"],
                "commands": ["Append", "Touch"],
                "event_streams": [],
                "watch_queries": [],
                "agent_subscriptions": [],
                "row_policies": []
            }
        ],
        "seed_inputs": []
    });
    fs::write(
        app_dir.join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    Ok(())
}

/// Resolves the real daemon with fixture-only online cutover barriers.
fn resolve_online_cutover_fixture_daemon(work: &Path) -> TestResult<PathBuf> {
    const NAME: &str = "riffdbd-online-cutover-fixture";
    // Built before the run by scripts/nextest-sibling-binaries.
    if let Some(built) = std::env::var_os("RIFFDB_TEST_RIFFDBD_ONLINE_CUTOVER_FIXTURE_BIN") {
        return Ok(PathBuf::from(built));
    }
    let riffdb = PathBuf::from(env!("CARGO_BIN_EXE_riffdb"));
    let profile_dir = riffdb
        .parent()
        .ok_or_else(|| err("CARGO_BIN_EXE_riffdb has no parent"))?;
    let shared = profile_dir.join(NAME);
    if shared.is_file() {
        return Ok(shared);
    }
    let isolated_target = work.join("riffdbd-fixture-target");
    let status = Command::new(env!("CARGO"))
        .current_dir(workspace_root())
        .args([
            "build",
            "--locked",
            "--quiet",
            "-p",
            "riffdb-server",
            "--features",
            "test-fixtures",
            "--bin",
            NAME,
            "--target-dir",
        ])
        .arg(&isolated_target)
        .status()?;
    if !status.success() {
        return Err(err(format!("failed to build {NAME}")));
    }
    Ok(isolated_target.join("debug").join(NAME))
}

fn wait_for_barrier(dir: &Path, name: &str) -> TestResult<()> {
    let target = dir.join(name);
    let deadline = Instant::now() + START_TIMEOUT;
    while !target.exists() {
        if Instant::now() >= deadline {
            return Err(err(format!("timed out waiting for barrier {name}")));
        }
        thread::yield_now();
    }
    Ok(())
}

fn release_barrier(dir: &Path, name: &str) -> TestResult<()> {
    let pending = dir.join(format!("{name}.pending"));
    fs::write(&pending, b"1")?;
    fs::rename(pending, dir.join(name))?;
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "test helper asserts exact deployed query module, reactive module, and role credential together"
)]
async fn verify_deployed_query_and_reactive_modules(
    port: u16,
    ca_pem: &Path,
    app_dir: &Path,
    cred_path: &Path,
    version: u64,
    get_query_name: &str,
    org_idx: u32,
    ticket_idx: u32,
    expected_field: &str,
    expected_val: i64,
) -> TestResult<()> {
    let lock_json: Value =
        serde_json::from_slice(&fs::read(app_dir.join("riffdb.application.lock.json"))?)?;
    let bundle_hex = lock_json["contract"]["bundle_hash"]
        .as_str()
        .ok_or_else(|| err("missing contract.bundle_hash in lock"))?;
    let qm_hex = lock_json["modules"][0]["module_hash"]
        .as_str()
        .ok_or_else(|| err("missing modules[0].module_hash in lock"))?;
    let rm_hex = lock_json["reactive_modules"][0]["module_hash"]
        .as_str()
        .ok_or_else(|| err("missing reactive_modules[0].module_hash in lock"))?;

    let bundle_hash = decode_hex32(bundle_hex)?;
    let qm_hash = decode_hex32(qm_hex)?;
    let rm_hash = decode_hex32(rm_hex)?;

    let tls = TlsClientConfig::new(
        CanonicalHttpsEndpoint::parse(&format!("https://127.0.0.1:{port}"))?,
        ProtectedFilePath::new(ca_pem.to_path_buf())?,
        TlsServerIdentity::parse("127.0.0.1")?,
        Duration::from_secs(5),
        Duration::from_secs(30),
        std::num::NonZeroU32::new(4).expect("pool bound"),
        std::num::NonZeroU32::new(64).expect("stream bound"),
    )?;
    let cred = load_protected_bearer_credential(cred_path)?;
    let meta = CallMetadata::authenticated(cred)
        .with_database(riffdb_types::DatabaseAlias::new("default")?);
    let mut transport = StableApplicationClient::connect_verified_tls(&tls).await?;

    let query = NamedQuery::new(
        ApplicationContract::Exact {
            lineage: LINEAGE.to_owned(),
            version,
            bundle_hash: Some(bundle_hash),
        },
        get_query_name,
        Some(qm_hash),
        BTreeMap::from([
            ("org_id".to_owned(), app_uuid(org_idx)),
            ("ticket_id".to_owned(), app_uuid(ticket_idx)),
        ]),
        None,
    )?;
    let result = transport.execute_named_query(query, &meta).await?;
    assert_eq!(result.outcome, "Found");
    let ticket_rec = result.fields["ticket"]
        .records
        .first()
        .ok_or_else(|| err("missing ticket record"))?;
    assert_eq!(
        ticket_rec.fields.get(expected_field),
        Some(&ApplicationValue::I64(expected_val))
    );

    let watch_op = ApplicationReactiveOperation::new(
        rm_hash,
        "WatchTickets",
        BTreeMap::from([("org_id".to_owned(), app_uuid(org_idx))]),
    )?;
    let mut stream = transport.watch_named_query(&watch_op, None, &meta).await?;
    let first = tokio::time::timeout(Duration::from_secs(10), stream.message())
        .await
        .map_err(|_| err("watch_named_query timed out"))?
        .map_err(|e| err(format!("watch_named_query failed: {e:?}")))?
        .ok_or_else(|| err("watch stream closed before initial snapshot"))?;
    match first {
        ApplicationLiveQueryUpdate::Snapshot { result, .. } => {
            assert_eq!(result.outcome, "Found");
            assert!(!result.fields["tickets"].records.is_empty());
        }
        other => return Err(err(format!("expected Snapshot, got {other:?}"))),
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "stages contract, optional migration, queries, reactive module, and role manifest in one step"
)]
fn stage_app_version(
    app_dir: &Path,
    version: u64,
    contract_src: &str,
    migration: Option<(&str, &str)>,
    get_query: (&str, &str),
    list_query_src: &str,
    reactive_src: &str,
    commands: &[&str],
) -> TestResult<()> {
    let migrations_json = if let Some((mig_name, mig_src)) = migration {
        let prev_version = version - 1;
        let prev_bundle_rel = format!("riffdb/parents/v{prev_version}.contract.bundle");
        let prev_src = if app_dir.join("generated/riffdb.contract.bundle").is_file() {
            app_dir.join("generated/riffdb.contract.bundle")
        } else {
            let lock_json: Value =
                serde_json::from_slice(&fs::read(app_dir.join("riffdb.application.lock.json"))?)?;
            let rel = lock_json["contract"]["pinned_bundle"]
                .as_str()
                .unwrap_or("generated/riffdb.contract.bundle");
            app_dir.join(rel)
        };
        fs::copy(prev_src, app_dir.join(&prev_bundle_rel))?;
        let mig_rel = format!("riffdb/migrations/{mig_name}.riffm");
        fs::write(app_dir.join(&mig_rel), mig_src)?;
        vec![json!({
            "source": mig_rel,
            "parent_bundle": prev_bundle_rel,
        })]
    } else {
        Vec::new()
    };

    fs::write(app_dir.join("riffdb/contract.riff"), contract_src)?;
    fs::write(app_dir.join("riffdb/queries/get_ticket.riffq"), get_query.1)?;
    fs::write(
        app_dir.join("riffdb/queries/list_tickets.riffq"),
        list_query_src,
    )?;
    fs::write(
        app_dir.join("riffdb/reactive/ticket_activity.riffr"),
        reactive_src,
    )?;

    let mut sorted_commands: Vec<&str> = commands.to_vec();
    sorted_commands.sort_unstable();
    let mut sorted_queries: Vec<&str> = vec![get_query.0, "ListTickets"];
    sorted_queries.sort_unstable();

    let manifest = json!({
        "schema": "riffdb.application-source/v7",
        "application": "online-workflow-suite",
        "contract": {
            "source": "riffdb/contract.riff",
            "lineage": LINEAGE,
            "version": version
        },
        "generation": {
            "rust": "generated/rust/client.rs"
        },
        "migrations": migrations_json,
        "query_modules": [
            {
                "name": "ticket_queries",
                "version": version,
                "queries": [
                    { "name": get_query.0, "source": "riffdb/queries/get_ticket.riffq" },
                    { "name": "ListTickets", "source": "riffdb/queries/list_tickets.riffq" }
                ]
            }
        ],
        "reactive_modules": [
            {
                "name": "TicketActivity",
                "version": 1,
                "source": "riffdb/reactive/ticket_activity.riffr"
            }
        ],
        "roles": [
            {
                "name": APP_ROLE,
                "environment": "development",
                "tenant_scope": "global",
                "queries": sorted_queries,
                "commands": sorted_commands,
                "event_streams": ["TicketEvents"],
                "watch_queries": ["WatchTickets"],
                "agent_subscriptions": [],
                "row_policies": []
            }
        ],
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
    let path = app_dir.join("riffdb.toml");
    write_mode_0600(&path, body.as_bytes())?;
    Ok(())
}

fn bootstrap_operator_with_migration(
    riffdb: &Path,
    work: &Path,
    endpoint: &str,
    ca_pem: &Path,
    database: &str,
    lineage: &str,
    out_cred: &Path,
) -> TestResult<()> {
    let req_path = work.join(format!("bootstrap-{database}.json"));
    let mat_path = work.join(format!("bootstrap-{database}.material"));
    let req = json!({
        "principal_id": format!("operator-{database}"),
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
                {"type": "invoke_command", "contract_lineage": lineage, "stable_id": 1},
                {"type": "read_health"},
                {"type": "create_capability"},
                {"type": "revoke_capability"},
                {"type": "administer_capabilities"},
                {"type": "migrate_contract", "contract_lineage": lineage},
                {"type": "install_application", "contract_lineage": lineage}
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
            database,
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

fn create_non_migration_credential(
    riffdb: &Path,
    work: &Path,
    endpoint: &str,
    ca_pem: &Path,
    op_cred: &Path,
    out_cred: &Path,
) -> TestResult<()> {
    let req_path = work.join("deploy-only-cap.json");
    let req = json!({
        "principal_id": "deploy-only-operator",
        "actor_kind": "service",
        "requested_lifetime_seconds": 3600,
        "audiences": [SERVER_AUDIENCE],
        "grant": {
            "tenant_scope": {"type": "global"},
            "partition_scope": {"type": "all"},
            "permissions": [
                {"type": "validate_contract"},
                {"type": "read_contract"},
                {"type": "deploy_contract"},
                {"type": "read_health"}
            ],
            "field_visibility": [],
            "max_scan_rows": 1000,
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
            "--credential-file",
            path_str(op_cred)?,
            "capability",
            "create",
            "--request",
            path_str(&req_path)?,
            "--credential-output",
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
    fn resolve(work: &Path) -> TestResult<Self> {
        let riffdb = PathBuf::from(env!("CARGO_BIN_EXE_riffdb"));
        // Built before the run by scripts/nextest-sibling-binaries.
        if let Some(built) = std::env::var_os("RIFFDB_TEST_RIFFDBD_BIN") {
            return Ok(Self {
                riffdb,
                riffdbd: PathBuf::from(built),
            });
        }
        let profile_dir = riffdb
            .parent()
            .ok_or_else(|| err("CARGO_BIN_EXE_riffdb has no parent"))?;
        let shared_riffdbd = profile_dir.join("riffdbd");
        if shared_riffdbd.is_file() {
            return Ok(Self {
                riffdb,
                riffdbd: shared_riffdbd,
            });
        }
        let isolated_target = work.join("riffdbd-target");
        let status = Command::new(env!("CARGO"))
            .current_dir(workspace_root())
            .args([
                "build",
                "--locked",
                "--quiet",
                "-p",
                "riffdb-server",
                "--bin",
                "riffdbd",
                "--target-dir",
            ])
            .arg(&isolated_target)
            .status()?;
        if !status.success() {
            return Err(err("failed to build riffdbd"));
        }
        Ok(Self {
            riffdb,
            riffdbd: isolated_target.join("debug/riffdbd"),
        })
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

fn write_multi_db_server_config(
    work: &Path,
    port: u16,
    certs: &TlsMaterial,
) -> TestResult<PathBuf> {
    let cap_keys = work.join("capability.keys");
    let idem_keys = work.join("idempotency.keys");
    write_mode_0600(&cap_keys, CAPABILITY_KEYS)?;
    write_mode_0600(&idem_keys, IDEMPOTENCY_KEYS)?;

    let data_dir = work.join("data");
    let backups_default = work.join("backups-default");
    let backups_sibling = work.join("backups-sibling");
    let projections_default = work.join("projections-default");
    let projections_sibling = work.join("projections-sibling");
    let outbox_default = work.join("outbox-default");
    for dir in [
        &data_dir,
        &backups_default,
        &backups_sibling,
        &projections_default,
        &projections_sibling,
        &outbox_default,
    ] {
        fs::create_dir_all(dir)?;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }

    let config_path = work.join("riffdbd.toml");
    let toml_body = format!(
        r#"[server]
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

[databases.default]
path = "{default_db}"
backup_root = "{backups_default}"
projections_root = "{projections_default}"
environment = "development"

[databases.default.outbox]
kind = "durable_local"
directory = "{outbox_default}"
quota_encoded_bytes = 67108864

[databases.sibling]
path = "{sibling_db}"
backup_root = "{backups_sibling}"
projections_root = "{projections_sibling}"
environment = "development"
"#,
        cap_keys = path_str(&cap_keys)?,
        idem_keys = path_str(&idem_keys)?,
        server_pem = path_str(&certs.server_pem)?,
        server_key = path_str(&certs.server_key)?,
        default_db = path_str(&data_dir.join("default.redb"))?,
        backups_default = path_str(&backups_default)?,
        projections_default = path_str(&projections_default)?,
        outbox_default = path_str(&outbox_default)?,
        sibling_db = path_str(&data_dir.join("sibling.redb"))?,
        backups_sibling = path_str(&backups_sibling)?,
        projections_sibling = path_str(&projections_sibling)?,
    );
    write_mode_0600(&config_path, toml_body.as_bytes())?;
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
        Self::spawn_with_env(binary, config, &[])
    }

    fn spawn_with_env(binary: &Path, config: &Path, envs: &[(&str, &str)]) -> io::Result<Self> {
        let mut child = Command::new(binary)
            .arg("--config")
            .arg(config)
            .envs(envs.iter().copied())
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
        let addr_str = line
            .strip_prefix(READY_PREFIX)
            .ok_or_else(|| err(format!("unexpected readiness line: {line}")))?;
        Ok(addr_str.parse()?)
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

#[track_caller]
fn run_admin_cli_json(
    binary: &Path,
    cwd: &Path,
    endpoint: &str,
    ca_pem: &Path,
    cred: &Path,
    sub_args: &[&str],
) -> TestResult<Value> {
    let caller = std::panic::Location::caller();
    let mut args = vec![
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
        "--credential-file",
        path_str(cred)?,
    ];
    args.extend_from_slice(sub_args);
    run_cli_json_at(binary, cwd, &args, caller)
}

#[track_caller]
fn run_cli_json(binary: &Path, cwd: &Path, args: &[&str]) -> TestResult<Value> {
    run_cli_json_at(binary, cwd, args, std::panic::Location::caller())
}

fn run_cli_json_at(
    binary: &Path,
    cwd: &Path,
    args: &[&str],
    caller: &'static std::panic::Location<'static>,
) -> TestResult<Value> {
    let out = run_cli(binary, cwd, args)?;
    if !out.status.success() {
        return Err(err(format!(
            "at {}:{}: CLI command {args:?} failed ({:?}): stdout={} stderr={}",
            caller.file(),
            caller.line(),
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
        let s = std::str::from_utf8(chunk)?;
        out[idx] = u8::from_str_radix(s, 16)?;
    }
    Ok(out)
}

fn reserve_loopback_port() -> io::Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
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
