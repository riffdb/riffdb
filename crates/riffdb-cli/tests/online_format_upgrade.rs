#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! End-to-end public-boundary proof for `ADR-0353` Decisions 1 & 2 (`WP-941`):
//! - `.riffdb-format-v2` SemVer decoupling and `<1s` in-place `OnlineCompatibleAdvance`
//!   on both primaries and attached followers without offline backup or `2x`-disk copies (`AFC-013`).
//! - Fail-closed refusal before mutating any byte when `min_reader_version > binary_reader_version`
//!   or `(storage_epoch, physical_layout_version)` mismatches (`AFC-013`).
//! - `riffdb server upgrade-check`, `cargo riffdb upgrade`, and `riffdb storage upgrade --online`
//!   loopback `Changelog V3` staging + RPO=0 handoff under live foreground load (`AFC-014`).

// req: AFC-013, AFC-014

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

use riffdb_storage_redb::{
    DurableFormatMarker, DurableFormatReaderVersion, FormatWriter, REDB_LAYOUT_VERSION,
    StorageFormatEpoch, current_durable_format_marker, decode_durable_format_marker,
    durable_format_marker_path, encode_durable_format_marker, read_live_journal_database_id,
};
use serde_json::{Value, json};

const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const START_TIMEOUT: Duration = Duration::from_secs(20);
const SERVER_AUDIENCE: &str = "riffdb-online-format-upgrade";
const ORG_ID: &str = "018f0000-0000-7000-8000-000000000100";

const CAPABILITY_KEYS: &[u8] = b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEYS: &[u8] = b"riffdb-idempotency-digest-keys-v1\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

const CONTRACT_SOURCE: &str = r#"
contract UpgradeEvolutionSuite version 1 {
  entity Account {
    key (org_id: uuid, account_id: uuid)
    field label: string<128>
    field balance: i64
    invariant non_negative_balance: balance >= 0
  }

  aggregate Accounts {
    root Account
    partition_by org_id
    conflict_key (org_id, account_id)
  }

  command UpsertAccount {
    input req_key: string<128>
    input org_id: uuid
    input account_id: uuid
    input label: string<128>
    input balance: i64
    idempotency_key req_key
    create Account(org_id, account_id) as account
      else AlreadyExists {}
    set account.label = label
    set account.balance = balance
    return Created { balance: account.balance }
  }
}
"#;

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
#[test]
fn compatible_advance_refusal_upgrade_check_and_online_epoch_staging_end_to_end() -> TestResult<()>
{
    let temp = tempfile::Builder::new()
        .prefix("riffdb-online-format-upgrade-")
        .tempdir()?;
    let work = temp.path();
    let bins = Binaries::resolve(work)?;
    let certs = TlsMaterial::copy_from_fixtures(work)?;

    // -------------------------------------------------------------------------
    // Phase 1: Initialize primary on StorageFormatEpoch(2) / FormatWriter(1),
    // deploy contract, write rows, attach a follower, and verify replication.
    // -------------------------------------------------------------------------
    let primary_port = reserve_loopback_port()?;
    let primary_endpoint = format!("https://127.0.0.1:{primary_port}");
    let primary_dir = work.join("primary");
    fs::create_dir_all(&primary_dir)?;
    fs::set_permissions(&primary_dir, fs::Permissions::from_mode(0o700))?;
    let primary_cfg = write_primary_config(&primary_dir, primary_port, &certs)?;
    let primary_db = primary_dir.join("data/default.redb");

    let mut primary = DaemonProcess::spawn(&bins.riffdbd, &primary_cfg, None)?;
    primary.wait_ready()?;

    let admin_cred = work.join("admin.credential");
    bootstrap_admin(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
    )?;

    let contract_file = work.join("contract.riff");
    fs::write(&contract_file, CONTRACT_SOURCE)?;
    let deploy = run_admin_cli_json(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        &["contract", "deploy", path_str(&contract_file)?],
    )?;
    assert_eq!(deploy["ok"], true);

    for idx in 1..=25_u64 {
        execute_upsert(
            &bins.riffdb,
            work,
            &primary_endpoint,
            &certs.ca_pem,
            &admin_cred,
            idx,
        )?;
    }

    // Attach a follower so we can prove `<1s` OnlineCompatibleAdvance on BOTH primary and follower!
    let health = run_admin_cli_json(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        &["follower", "status"],
    )?;
    assert_eq!(health["ok"], true);
    let database_id = read_live_journal_database_id(&primary_db)?.to_string();
    let history_incarnation: u64 = health["result"]["history_incarnation"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let leadership_epoch = 1_u64;
    let follower_hold_id = "11111111111111111111111111111111";

    let repl_cred = work.join("follower-repl.credential");
    create_service_capability(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        "follower-node",
        &[json!({"type": "replicate_changelog"})],
        &repl_cred,
    )?;

    let fence_cred = work.join("fence-admin.credential");
    create_service_capability(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        "fence-operator",
        &[
            json!({"type": "read_health"}),
            json!({"type": "read_statistics"}),
            json!({"type": "create_capability"}),
            json!({"type": "administer_capabilities"}),
            json!({"type": "fence_replication_primary"}),
        ],
        &fence_cred,
    )?;

    let reg = run_admin_cli_json(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &fence_cred,
        &[
            "follower",
            "register",
            "--database-id",
            &database_id,
            "--history-incarnation",
            &history_incarnation.to_string(),
            "--leadership-epoch",
            &leadership_epoch.to_string(),
            "--hold-id",
            follower_hold_id,
            "--hold-budget-sequences",
            "100000",
        ],
    )?;
    assert_eq!(reg["ok"], true);

    let follower_port = reserve_loopback_port()?;
    let follower_endpoint = format!("https://127.0.0.1:{follower_port}");
    let follower_dir = work.join("follower");
    fs::create_dir_all(&follower_dir)?;
    fs::set_permissions(&follower_dir, fs::Permissions::from_mode(0o700))?;
    let follower_cfg = write_follower_config(
        &follower_dir,
        follower_port,
        &certs,
        &primary_endpoint,
        &repl_cred,
        &database_id,
        history_incarnation,
        leadership_epoch,
        follower_hold_id,
    )?;
    let follower_db = follower_dir.join("data/default.redb");

    let mut follower = DaemonProcess::spawn(&bins.riffdbd, &follower_cfg, Some("follower"))?;
    follower.wait_ready()?;
    wait_until_follower_caught_up(
        &bins.riffdb,
        work,
        &follower_endpoint,
        &certs.ca_pem,
        &admin_cred,
        25,
    )?;

    // Cleanly stop follower and primary so `locator.riffsnapshot` + `clean_close` are written.
    follower.stop()?;
    primary.stop()?;

    // -------------------------------------------------------------------------
    // Phase 2: Fail-closed incompatible reader / layout / epoch refusal BEFORE
    // mutating any byte (`AFC-013`).
    // -------------------------------------------------------------------------
    let primary_marker_path = durable_format_marker_path(&primary_db);
    let saved_marker_bytes = fs::read(&primary_marker_path)?;
    let saved_db_bytes = fs::read(&primary_db)?;

    let incompatible_reader = DurableFormatMarker::new(
        StorageFormatEpoch::new(2).unwrap(),
        REDB_LAYOUT_VERSION,
        DurableFormatReaderVersion::new(9).unwrap(),
        FormatWriter::new(1),
    );
    let incompatible_bytes = encode_durable_format_marker(incompatible_reader);
    fs::write(&primary_marker_path, incompatible_bytes)?;

    // `server upgrade-check --offline` MUST refuse with exit code 2 without mutating a byte!
    let refused_check = run_cli(
        &bins.riffdb,
        work,
        &[
            "--output",
            "json",
            "server",
            "upgrade-check",
            "--offline",
            "--database-path",
            path_str(&primary_db)?,
        ],
    )?;
    assert_eq!(
        refused_check.status.code(),
        Some(2),
        "incompatible reader must fail upgrade-check: {}",
        String::from_utf8_lossy(&refused_check.stdout)
    );
    assert!(
        fs::read(&primary_db)? == saved_db_bytes,
        "upgrade-check must not mutate database bytes"
    );
    assert_eq!(fs::read(&primary_marker_path)?, incompatible_bytes);

    // `riffdbd` startup MUST also fail closed without mutating a single byte!
    let mut refused_daemon = DaemonProcess::spawn(&bins.riffdbd, &primary_cfg, None)?;
    assert!(refused_daemon.wait_ready().is_err());
    assert!(
        fs::read(&primary_db)? == saved_db_bytes,
        "riffdbd refused startup must not mutate database bytes"
    );
    assert_eq!(fs::read(&primary_marker_path)?, incompatible_bytes);

    // -------------------------------------------------------------------------
    // Phase 3: `<1s` in-place `OnlineCompatibleAdvance` on BOTH primary and
    // attached follower without backup or `2x`-disk copy (`AFC-013`).
    // -------------------------------------------------------------------------
    let compatible_predecessor = DurableFormatMarker::new(
        StorageFormatEpoch::new(2).unwrap(),
        REDB_LAYOUT_VERSION,
        DurableFormatReaderVersion::new(1).unwrap(),
        FormatWriter::new(0),
    );
    fs::write(
        &primary_marker_path,
        encode_durable_format_marker(compatible_predecessor),
    )?;
    let follower_marker_path = durable_format_marker_path(&follower_db);
    fs::write(
        &follower_marker_path,
        encode_durable_format_marker(compatible_predecessor),
    )?;

    // `server upgrade-check --offline` prescribes `compatible_restart`!
    let compat_check = run_cli_json(
        &bins.riffdb,
        work,
        &[
            "--output",
            "json",
            "server",
            "upgrade-check",
            "--offline",
            "--database-path",
            path_str(&primary_db)?,
            "--database-path",
            path_str(&follower_db)?,
        ],
    )?;
    assert_eq!(compat_check["ok"], true);
    assert_eq!(compat_check["result"]["strategy"], "compatible_restart");

    let primary_start = Instant::now();
    let mut primary = DaemonProcess::spawn(&bins.riffdbd, &primary_cfg, None)?;
    primary.wait_ready()?;
    let primary_open_elapsed = primary_start.elapsed();
    assert!(
        primary_open_elapsed < Duration::from_millis(1000),
        "primary OnlineCompatibleAdvance must complete in <1s (ADR-0353 AFC-013), took {primary_open_elapsed:?}"
    );
    assert_eq!(
        decode_durable_format_marker(&fs::read(&primary_marker_path)?)?,
        current_durable_format_marker()
    );

    let follower_start = Instant::now();
    let mut follower = DaemonProcess::spawn(&bins.riffdbd, &follower_cfg, Some("follower"))?;
    follower.wait_ready()?;
    let follower_open_elapsed = follower_start.elapsed();
    assert!(
        follower_open_elapsed < Duration::from_millis(1000),
        "follower OnlineCompatibleAdvance must complete in <1s (ADR-0353 AFC-013), took {follower_open_elapsed:?}"
    );
    assert_eq!(
        decode_durable_format_marker(&fs::read(&follower_marker_path)?)?,
        current_durable_format_marker()
    );

    // Live `server upgrade-check` against running primary reports `already_current` + live health!
    let live_check = run_admin_cli_json(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        &[
            "server",
            "upgrade-check",
            "--database-path",
            path_str(&primary_db)?,
        ],
    )?;
    assert_eq!(live_check["ok"], true);
    assert_eq!(live_check["result"]["strategy"], "already_current");
    assert_eq!(live_check["result"]["live_server_reachable"], true);

    follower.stop()?;

    // -------------------------------------------------------------------------
    // Phase 4: `cargo riffdb upgrade` (`scripts/release-source-upgrade --config-root`)
    // automates candidate preflight, compatible restart, and post-start health check (`AFC-014`).
    // -------------------------------------------------------------------------
    let managed_root = primary_dir.clone();
    setup_managed_config_root(
        &managed_root,
        &bins,
        &primary_cfg,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        primary.pid().expect("primary pid"),
    )?;
    // Disarm DaemonProcess ownership of the old PID since `release-source-upgrade` restarts it!
    primary.disarm();

    let candidate_bins_dir = work.join("candidate-bins");
    fs::create_dir_all(&candidate_bins_dir)?;
    for name in ["riffdbd", "riffdb", "riffdb-mcp"] {
        let src = if name == "riffdbd" {
            &bins.riffdbd
        } else if name == "riffdb" {
            &bins.riffdb
        } else {
            &bins.riffdb_mcp
        };
        let dst = candidate_bins_dir.join(name);
        fs::copy(src, &dst)?;
        fs::set_permissions(&dst, fs::Permissions::from_mode(0o755))?;
    }
    let upgrade_script = workspace_root().join("scripts/release-source-upgrade");
    let script_out = Command::new(&upgrade_script)
        .current_dir(workspace_root())
        .args([
            "upgrade",
            "--config-root",
            path_str(&managed_root)?,
            "--from-binaries",
            path_str(&candidate_bins_dir)?,
        ])
        .output()?;
    assert!(
        script_out.status.success(),
        "release-source-upgrade failed: stdout={} stderr={}",
        String::from_utf8_lossy(&script_out.stdout),
        String::from_utf8_lossy(&script_out.stderr)
    );
    let restarted_pid: u32 = fs::read_to_string(managed_root.join("riffdbd.pid"))?
        .trim()
        .parse()?;
    struct PidGuard(Option<u32>);
    impl Drop for PidGuard {
        fn drop(&mut self) {
            if let Some(pid) = self.0 {
                let _ = Command::new("/bin/kill")
                    .args(["-TERM", &pid.to_string()])
                    .status();
            }
        }
    }
    let mut restarted_guard = PidGuard(Some(restarted_pid));

    // -------------------------------------------------------------------------
    // Phase 5: `riffdb storage upgrade --online` stages a sibling successor store
    // over loopback `Changelog V3` bootstrap + live delta catch-up under live foreground
    // load, completes RPO=0 handoff + swap, and reopens with zero lost writes (`AFC-014`).
    // -------------------------------------------------------------------------
    let stop_writers = Arc::new(AtomicBool::new(false));
    let committed_max = Arc::new(AtomicU64::new(25));
    let writer_stop = Arc::clone(&stop_writers);
    let writer_max = Arc::clone(&committed_max);
    let writer_cli = bins.riffdb.clone();
    let writer_cwd = work.to_path_buf();
    let writer_ep = primary_endpoint.clone();
    let writer_ca = certs.ca_pem.clone();
    let writer_cred = admin_cred.clone();
    let writer_handle = thread::spawn(move || {
        let mut next = 26_u64;
        while !writer_stop.load(Ordering::Acquire) && next <= 120 {
            if execute_upsert(
                &writer_cli,
                &writer_cwd,
                &writer_ep,
                &writer_ca,
                &writer_cred,
                next,
            )
            .is_ok()
            {
                writer_max.store(next, Ordering::Release);
                next += 1;
            } else {
                // Once primary fences for cutover, foreground writes stop cleanly.
                break;
            }
        }
    });
    let writer_warmup = Instant::now() + Duration::from_secs(10);
    while committed_max.load(Ordering::Acquire) < 28 && Instant::now() < writer_warmup {
        thread::yield_now();
    }

    let online_upgrade = run_admin_cli_json(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &fence_cred,
        &[
            "storage",
            "upgrade",
            "--online",
            "--database-path",
            path_str(&primary_db)?,
            "--candidate-binary",
            path_str(&bins.riffdbd)?,
            "--server-config",
            path_str(&primary_cfg)?,
            "--predecessor-pid",
            &restarted_pid.to_string(),
        ],
    )?;
    stop_writers.store(true, Ordering::Release);
    let _ = writer_handle.join();

    assert_eq!(online_upgrade["ok"], true, "{online_upgrade}");
    assert_eq!(online_upgrade["result"]["status"], "upgraded_online");
    restarted_guard.0 = None;

    // Start upgraded `riffdbd` on the swapped `primary_db` and verify EVERY committed row!
    let mut upgraded_primary = DaemonProcess::spawn(&bins.riffdbd, &primary_cfg, None)?;
    upgraded_primary.wait_ready()?;

    let final_committed = committed_max.load(Ordering::Acquire);
    assert!(
        final_committed >= 26,
        "foreground writer must have committed live delta rows during online staging"
    );
    let reported_final_seq: u64 = online_upgrade["result"]["final_application_sequence"]
        .as_str()
        .ok_or_else(|| {
            err(format!(
                "missing final_application_sequence: {online_upgrade}"
            ))
        })?
        .parse()?;
    assert!(
        reported_final_seq >= final_committed,
        "online upgrade final_application_sequence ({reported_final_seq}) must cover committed_max ({final_committed})"
    );
    for idx in 1..=final_committed {
        let entity = get_account(
            &bins.riffdb,
            work,
            &primary_endpoint,
            &certs.ca_pem,
            &admin_cred,
            idx,
        )?;
        assert_eq!(
            entity["result"]["status"], "found",
            "account {idx} missing after online upgrade: {entity}"
        );
    }

    // Write one more row on the newly promoted Epoch-2 primary to prove full write readiness!
    execute_upsert(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        final_committed + 1,
    )?;

    upgraded_primary.stop()?;
    let _ = saved_marker_bytes;
    Ok(())
}

// req: AFC-014, REC-001
#[test]
fn online_upgrade_stage_sigkill_aborts_fast_cleans_up_and_retries_cleanly() -> TestResult<()> {
    let temp = tempfile::Builder::new()
        .prefix("riffdb-online-upgrade-crash-")
        .tempdir()?;
    let work = temp.path();
    let bins = Binaries::resolve(work)?;
    let certs = TlsMaterial::copy_from_fixtures(work)?;

    let primary_port = reserve_loopback_port()?;
    let primary_endpoint = format!("https://127.0.0.1:{primary_port}");
    let primary_dir = work.join("primary");
    fs::create_dir_all(&primary_dir)?;
    fs::set_permissions(&primary_dir, fs::Permissions::from_mode(0o700))?;
    let primary_cfg = write_primary_config(&primary_dir, primary_port, &certs)?;
    let primary_db = primary_dir.join("data/default.redb");

    let mut primary = DaemonProcess::spawn(&bins.riffdbd, &primary_cfg, None)?;
    primary.wait_ready()?;
    let primary_pid = primary.pid().ok_or_else(|| err("missing primary pid"))?;

    let admin_cred = work.join("admin.credential");
    bootstrap_admin(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
    )?;

    let contract_file = work.join("contract.riff");
    fs::write(&contract_file, CONTRACT_SOURCE)?;
    let deploy = run_admin_cli_json(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        &["contract", "deploy", path_str(&contract_file)?],
    )?;
    assert_eq!(deploy["ok"], true);

    for idx in 1..=20_u64 {
        execute_upsert(
            &bins.riffdb,
            work,
            &primary_endpoint,
            &certs.ca_pem,
            &admin_cred,
            idx,
        )?;
    }

    let fence_cred = work.join("fence-admin.credential");
    create_service_capability(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        "fence-operator-crash-test",
        &[
            json!({"type": "read_health"}),
            json!({"type": "read_statistics"}),
            json!({"type": "create_capability"}),
            json!({"type": "administer_capabilities"}),
            json!({"type": "fence_replication_primary"}),
        ],
        &fence_cred,
    )?;

    // Build a candidate that becomes the real `riffdbd` (`exec`), so the
    // process the command supervises is the daemon itself, as in production.
    // A wrapper that stayed the supervised child would outlive the daemon it
    // killed, and the command would then correctly report an unreachable but
    // still running stage instead of an exited one. The daemon's stdout goes
    // to a file; a helper waits deterministically for the `riffdbd-ready-v1`
    // line, relays it, and delivers SIGKILL immediately, without an arbitrary
    // post-readiness sleep. `$$` in the helper is the pid the daemon took over.
    let ready_log = work.join("stage-ready.log");
    let crashing_candidate = work.join("crashing-riffdbd.sh");
    let script = format!(
        concat!(
            "#!/bin/sh\n",
            "rm -f {ready_log:?}\n",
            "(\n",
            "  while ! grep -q 'riffdbd-ready-v1' {ready_log:?}; do\n",
            "    kill -0 $$ || exit 0\n",
            "    sleep 0.01\n",
            "  done\n",
            "  cat {ready_log:?}\n",
            "  kill -KILL $$\n",
            ") 2>/dev/null &\n",
            "exec {riffdbd:?} \"$@\" > {ready_log:?}\n",
        ),
        ready_log = ready_log,
        riffdbd = bins.riffdbd,
    );
    fs::write(&crashing_candidate, script.as_bytes())?;
    fs::set_permissions(&crashing_candidate, fs::Permissions::from_mode(0o700))?;

    // Start continuous foreground writers during the crashed attempt; none may fail!
    let stop_bg = Arc::new(AtomicBool::new(false));
    let bg_committed = Arc::new(AtomicU64::new(20));
    let bg_failures = Arc::new(AtomicU64::new(0));
    let bg_handle = {
        let stop = Arc::clone(&stop_bg);
        let committed = Arc::clone(&bg_committed);
        let failures = Arc::clone(&bg_failures);
        let cli = bins.riffdb.clone();
        let cwd = work.to_path_buf();
        let ep = primary_endpoint.clone();
        let ca = certs.ca_pem.clone();
        let cred = admin_cred.clone();
        thread::spawn(move || {
            let mut next = 21_u64;
            while !stop.load(Ordering::Acquire) && next <= 80 {
                if execute_upsert(&cli, &cwd, &ep, &ca, &cred, next).is_ok() {
                    committed.store(next, Ordering::Release);
                    next += 1;
                    thread::sleep(Duration::from_millis(25));
                } else {
                    failures.fetch_add(1, Ordering::AcqRel);
                    break;
                }
            }
        })
    };

    // Pass `--max-cutover-lag 0` while foreground writes stream, and spawn the CLI with an 8s ceiling
    // so an unpatched 60s hang fails immediately (`RED`).
    let crash_start = Instant::now();
    let mut crashed_cli = Command::new(&bins.riffdb)
        .current_dir(work)
        .env_remove("RIFFDB_CONFIG")
        .env_remove("RIFFDB_ENDPOINT")
        .env_remove("RIFFDB_CREDENTIAL_FILE")
        .env_remove("RIFFDB_DATABASE")
        .args([
            "--output",
            "json",
            "--endpoint",
            &primary_endpoint,
            "--tls-trust-root",
            path_str(&certs.ca_pem)?,
            "--tls-server-name",
            "127.0.0.1",
            "--database",
            "default",
            "--credential-file",
            path_str(&fence_cred)?,
            "storage",
            "upgrade",
            "--online",
            "--database-path",
            path_str(&primary_db)?,
            "--candidate-binary",
            path_str(&crashing_candidate)?,
            "--server-config",
            path_str(&primary_cfg)?,
            "--max-cutover-lag",
            "0",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;

    let crash_deadline = Instant::now() + Duration::from_secs(8);
    let exited_in_time = loop {
        if crashed_cli.try_wait()?.is_some() {
            break true;
        }
        if Instant::now() >= crash_deadline {
            let _ = crashed_cli.kill();
            break false;
        }
        thread::sleep(Duration::from_millis(25));
    };
    let crash_out = crashed_cli.wait_with_output()?;
    let crash_elapsed = crash_start.elapsed();
    stop_bg.store(true, Ordering::Release);
    let _ = bg_handle.join();

    assert!(
        exited_in_time && crash_elapsed < Duration::from_secs(8),
        "SIGKILL of stage riffdbd must abort storage upgrade --online immediately without hanging 60s (elapsed={crash_elapsed:?})"
    );
    assert_eq!(
        bg_failures.load(Ordering::Acquire),
        0,
        "crashed stage upgrade must cause zero foreground write failures on primary"
    );
    let crash_json: Value = serde_json::from_slice(&crash_out.stdout)?;
    assert_eq!(crash_json["ok"], false, "{crash_json}");
    assert_eq!(
        crash_json["error"]["code"], "stage_daemon_exited",
        "expected stage_daemon_exited error code, got: {crash_json}"
    );

    let data_dir = primary_dir.join("data");
    let leaked_stage_dirs: Vec<_> = fs::read_dir(&data_dir)?
        .filter_map(Result::ok)
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with(".riffdb-online-upgrade-")
        })
        .collect();
    assert!(
        leaked_stage_dirs.is_empty(),
        "pre-fence stage crash must clean up .riffdb-online-upgrade-* directories, found: {leaked_stage_dirs:?}"
    );

    let post_crash_status = run_admin_cli_json(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        &["follower", "status"],
    )?;
    assert_eq!(
        post_crash_status["result"]["registered_followers"], 0,
        "pre-fence stage crash must retire its hold_id on primary: {post_crash_status}"
    );

    // Simulate a second crash mode: CLI orchestrator itself was SIGKILLed after registering a
    // stage hold_id and writing `stage-meta.json` inside an unswapped `.riffdb-online-upgrade-*` dir.
    let database_id = read_live_journal_database_id(&primary_db)?.to_string();
    let orphan_hold_id = "deadbeefdeadbeefdeadbeefdeadbeef";
    let orphan_reg = run_admin_cli_json(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &fence_cred,
        &[
            "follower",
            "register",
            "--database-id",
            &database_id,
            "--history-incarnation",
            "1",
            "--leadership-epoch",
            "1",
            "--hold-id",
            orphan_hold_id,
            "--hold-budget-sequences",
            "100000",
        ],
    )?;
    assert_eq!(orphan_reg["ok"], true, "{orphan_reg}");
    let orphan_gen: u64 = orphan_reg["result"]["registration_generation"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .or_else(|| orphan_reg["result"]["registration_generation"].as_u64())
        .ok_or_else(|| err(format!("missing registration_generation in {orphan_reg}")))?;
    let orphan_dir = data_dir.join(".riffdb-online-upgrade-deadbeef00000000deadbeef00000000");
    fs::create_dir_all(orphan_dir.join("predecessor-retained"))?;
    fs::set_permissions(&orphan_dir, fs::Permissions::from_mode(0o700))?;
    let orphan_meta = json!({
        "database_id": database_id,
        "history_incarnation": 1_u64,
        "leadership_epoch": 1_u64,
        "hold_id": orphan_hold_id,
        "registration_generation": orphan_gen,
        "stage_pid": null,
    });
    write_mode_0600(
        &orphan_dir.join("stage-meta.json"),
        serde_json::to_vec(&orphan_meta)?.as_slice(),
    )?;

    let before_retry_status = run_admin_cli_json(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        &["follower", "status"],
    )?;
    assert_eq!(before_retry_status["result"]["registered_followers"], 1);

    // Retry `riffdb storage upgrade --online` with the real `riffdbd` candidate binary!
    let retry_upgrade = run_admin_cli_json(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &fence_cred,
        &[
            "storage",
            "upgrade",
            "--online",
            "--database-path",
            path_str(&primary_db)?,
            "--candidate-binary",
            path_str(&bins.riffdbd)?,
            "--server-config",
            path_str(&primary_cfg)?,
            "--predecessor-pid",
            &primary_pid.to_string(),
        ],
    )?;
    assert_eq!(retry_upgrade["ok"], true, "{retry_upgrade}");
    assert_eq!(retry_upgrade["result"]["status"], "upgraded_online");
    primary.disarm();

    assert!(
        !orphan_dir.exists(),
        "retry of storage upgrade --online must sweep unswapped orphan staging directory"
    );

    // Boot upgraded primary on swapped database and verify RPO = 0 across all committed rows!
    let mut upgraded = DaemonProcess::spawn(&bins.riffdbd, &primary_cfg, None)?;
    upgraded.wait_ready()?;
    let final_committed = bg_committed.load(Ordering::Acquire);
    assert!(final_committed >= 21);
    for idx in 1..=final_committed {
        let entity = get_account(
            &bins.riffdb,
            work,
            &primary_endpoint,
            &certs.ca_pem,
            &admin_cred,
            idx,
        )?;
        assert_eq!(
            entity["result"]["status"], "found",
            "account {idx} missing after crash-retry online upgrade: {entity}"
        );
    }
    upgraded.stop()?;
    Ok(())
}

// req: AFC-014, REC-001
#[test]
fn active_and_sibling_database_online_upgrade_stages_are_not_destroyed_by_cleanup() -> TestResult<()>
{
    let temp = tempfile::Builder::new()
        .prefix("riffdb-online-upgrade-stage-lock-")
        .tempdir()?;
    let work = temp.path();
    let bins = Binaries::resolve(work)?;
    let certs = TlsMaterial::copy_from_fixtures(work)?;

    // One daemon serves both databases from one shared data directory, the
    // only way two stores share one (`ADR-0353` decision 4): `alpha.redb` as
    // `alpha` and `beta.redb` as `default`. Only the `default` database's
    // online upgrade completes here; `alpha`'s stays active, paused at its
    // candidate, while `beta`'s cleanup sweeps the directory around it.
    let shared_data_dir = work.join("shared-data");
    let server_dir = work.join("server");
    for dir in [&shared_data_dir, &server_dir] {
        fs::create_dir_all(dir)?;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    let cap_keys = server_dir.join("capability.keys");
    let idem_keys = server_dir.join("idempotency.keys");
    write_mode_0600(&cap_keys, CAPABILITY_KEYS)?;
    write_mode_0600(&idem_keys, IDEMPOTENCY_KEYS)?;
    let port = reserve_loopback_port()?;
    let endpoint = format!("https://127.0.0.1:{port}");
    let alpha_db = shared_data_dir.join("alpha.redb");
    let beta_db = shared_data_dir.join("beta.redb");
    let mut sections = String::new();
    for (alias, db_path) in [("alpha", &alpha_db), ("default", &beta_db)] {
        let backups = server_dir.join(format!("{alias}-backups"));
        let projections = server_dir.join(format!("{alias}-projections"));
        for dir in [&backups, &projections] {
            fs::create_dir_all(dir)?;
            fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
        }
        sections.push_str(&format!(
            r#"
[databases.{alias}]
path = {db:?}
backup_root = {backups:?}
projections_root = {projections:?}
environment = "development"
"#,
            db = path_str(db_path)?,
            backups = path_str(&backups)?,
            projections = path_str(&projections)?,
        ));
    }
    let cfg = server_dir.join("server.toml");
    let body = format!(
        r#"[server]
audience = {SERVER_AUDIENCE:?}
capability_keys = {cap:?}
idempotency_keys = {idem:?}

[server.application_listener]
mode = "direct_tls"
listen = "127.0.0.1:{port}"
public_endpoint = "https://127.0.0.1:{port}"
certificate_chain = {cert:?}
private_key = {key:?}
{sections}"#,
        cap = path_str(&cap_keys)?,
        idem = path_str(&idem_keys)?,
        cert = path_str(&certs.server_pem)?,
        key = path_str(&certs.server_key)?,
    );
    write_mode_0600(&cfg, body.as_bytes())?;

    let mut daemon = DaemonProcess::spawn(&bins.riffdbd, &cfg, None)?;
    daemon.wait_ready()?;
    let daemon_pid = daemon.pid().ok_or_else(|| err("missing primary pid"))?;

    // Each database gets its own administrator, contract, accounts and fence
    // capability, with its CLI working files in its own directory.
    let setup_database = |alias: &str| -> TestResult<(PathBuf, PathBuf, PathBuf)> {
        let node_dir = work.join(alias);
        fs::create_dir_all(&node_dir)?;
        fs::set_permissions(&node_dir, fs::Permissions::from_mode(0o700))?;
        let admin_cred = node_dir.join("admin.credential");
        bootstrap_admin_on(
            &bins.riffdb,
            &node_dir,
            &endpoint,
            alias,
            &certs.ca_pem,
            &admin_cred,
        )?;
        let contract_file = node_dir.join("contract.riff");
        fs::write(&contract_file, CONTRACT_SOURCE)?;
        let deploy = run_admin_cli_json_on(
            &bins.riffdb,
            &node_dir,
            &endpoint,
            alias,
            &certs.ca_pem,
            &admin_cred,
            &["contract", "deploy", path_str(&contract_file)?],
        )?;
        assert_eq!(deploy["ok"], true, "{deploy}");
        for idx in 1..=5_u64 {
            execute_upsert_on(
                &bins.riffdb,
                &node_dir,
                &endpoint,
                alias,
                &certs.ca_pem,
                &admin_cred,
                idx,
            )?;
        }
        let fence_cred = node_dir.join("fence.credential");
        create_service_capability_on(
            &bins.riffdb,
            &node_dir,
            &endpoint,
            alias,
            &certs.ca_pem,
            &admin_cred,
            &format!("fence-{alias}"),
            &[
                json!({"type": "read_health"}),
                json!({"type": "read_statistics"}),
                json!({"type": "create_capability"}),
                json!({"type": "administer_capabilities"}),
                json!({"type": "fence_replication_primary"}),
            ],
            &fence_cred,
        )?;
        Ok((node_dir, admin_cred, fence_cred))
    };
    let (alpha_dir, alpha_admin_cred, alpha_fence_cred) = setup_database("alpha")?;
    let (beta_dir, beta_admin_cred, beta_fence_cred) = setup_database("default")?;

    // Candidate wrapper for `alpha.redb` that pauses before emitting readiness until `release_flag`
    // appears, then `exec`s real `riffdbd` so its PID stays identical and `/proc/<pid>/cmdline`
    // continuously carries `<stage_dir>/follower.toml`. This test never releases it: the stage
    // stays active, with a live `stage_pid`, for as long as it matters.
    let release_flag = work.join("release-alpha-stage.flag");
    let pausing_candidate = work.join("pausing-riffdbd.sh");
    let script = format!(
        concat!(
            "#!/bin/sh\n",
            "while [ ! -f {release_flag:?} ]; do sleep 0.02; done\n",
            "exec {riffdbd:?} \"$@\"\n",
        ),
        release_flag = release_flag,
        riffdbd = bins.riffdbd,
    );
    fs::write(&pausing_candidate, script.as_bytes())?;
    fs::set_permissions(&pausing_candidate, fs::Permissions::from_mode(0o700))?;

    struct ChildKillGuard(Option<Child>);
    impl Drop for ChildKillGuard {
        fn drop(&mut self) {
            if let Some(mut child) = self.0.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    // Launch active online upgrade #1 on `alpha.redb`; it stays paused at its candidate.
    let active_alpha_cli = Command::new(&bins.riffdb)
        .current_dir(work)
        .env_remove("RIFFDB_CONFIG")
        .env_remove("RIFFDB_ENDPOINT")
        .env_remove("RIFFDB_CREDENTIAL_FILE")
        .env_remove("RIFFDB_DATABASE")
        .args([
            "--output",
            "json",
            "--endpoint",
            &endpoint,
            "--tls-trust-root",
            path_str(&certs.ca_pem)?,
            "--tls-server-name",
            "127.0.0.1",
            "--database",
            "alpha",
            "--credential-file",
            path_str(&alpha_fence_cred)?,
            "storage",
            "upgrade",
            "--online",
            "--database-path",
            path_str(&alpha_db)?,
            "--candidate-binary",
            path_str(&pausing_candidate)?,
            "--server-config",
            path_str(&cfg)?,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut active_alpha_cli = ChildKillGuard(Some(active_alpha_cli));

    // Wait until `alpha`'s active `.riffdb-online-upgrade-*` stage has written `stage-meta.json` with a live `stage_pid`.
    let stage_ready_deadline = Instant::now() + Duration::from_secs(10);
    let (active_alpha_stage_dir, active_alpha_stage_pid) = loop {
        if let Some(status) = active_alpha_cli.0.as_mut().unwrap().try_wait()? {
            let out = active_alpha_cli.0.take().unwrap().wait_with_output()?;
            return Err(err(format!(
                "alpha active upgrade exited prematurely ({status}): stdout={} stderr={}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            )));
        }
        let mut found = None;
        for entry in fs::read_dir(&shared_data_dir)?.flatten() {
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if !name_str.starts_with(".riffdb-online-upgrade-") || !entry.file_type()?.is_dir() {
                continue;
            }
            let meta_path = entry.path().join("stage-meta.json");
            if let Ok(raw) = fs::read(&meta_path)
                && let Ok(meta) = serde_json::from_slice::<Value>(&raw)
                && let Some(pid) = meta["stage_pid"].as_u64()
            {
                found = Some((entry.path(), pid as u32));
                break;
            }
        }
        if let Some(pair) = found {
            break pair;
        }
        if Instant::now() >= stage_ready_deadline {
            return Err(err(
                "timed out waiting for alpha stage-meta.json with stage_pid",
            ));
        }
        thread::sleep(Duration::from_millis(20));
    };

    let pid_is_alive = |pid: u32| -> bool {
        #[cfg(target_os = "linux")]
        {
            if let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) {
                // Exclude zombie ('Z') processes so SIGKILL of a child is detected immediately!
                return !stat.contains(") Z ");
            }
            false
        }
        #[cfg(not(target_os = "linux"))]
        {
            Command::new("kill")
                .args(["-0", &pid.to_string()])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|s| s.success())
        }
    };
    assert!(
        pid_is_alive(active_alpha_stage_pid),
        "active alpha stage_pid {active_alpha_stage_pid} must be alive before concurrent probes"
    );

    // 1. Concurrent upgrade against the SAME database (`alpha.redb`) MUST fail closed without
    // killing `active_alpha_stage_pid` or deleting `active_alpha_stage_dir`!
    let concurrent_same_db = run_admin_cli_json_on(
        &bins.riffdb,
        work,
        &endpoint,
        "alpha",
        &certs.ca_pem,
        &alpha_fence_cred,
        &[
            "storage",
            "upgrade",
            "--online",
            "--database-path",
            path_str(&alpha_db)?,
            "--candidate-binary",
            path_str(&bins.riffdbd)?,
            "--server-config",
            path_str(&cfg)?,
        ],
    )?;
    assert_eq!(
        concurrent_same_db["ok"], false,
        "concurrent same-database online upgrade must fail closed: {concurrent_same_db}"
    );
    assert!(
        active_alpha_stage_dir.is_dir(),
        "concurrent same-database online upgrade destroyed active stage directory {}",
        active_alpha_stage_dir.display()
    );
    assert!(
        pid_is_alive(active_alpha_stage_pid),
        "concurrent same-database online upgrade killed active stage_pid {active_alpha_stage_pid}"
    );

    // Seed two unowned dead orphan stage directories in `shared-data/`: one belonging to `alpha.redb`
    // and one belonging to `beta.redb`. Upgrading `beta.redb` must sweep ONLY `beta`'s orphan and
    // leave BOTH `alpha`'s active stage AND `alpha`'s dead orphan untouched!
    let alpha_db_id = read_live_journal_database_id(&alpha_db)?.to_string();
    let beta_db_id = read_live_journal_database_id(&beta_db)?.to_string();
    let alpha_orphan_dir =
        shared_data_dir.join(".riffdb-online-upgrade-aaaa000000000000aaaa000000000000");
    let beta_orphan_dir =
        shared_data_dir.join(".riffdb-online-upgrade-bbbb000000000000bbbb000000000000");
    for (dir, db_id, hold) in [
        (
            &alpha_orphan_dir,
            &alpha_db_id,
            "aaaa000000000000aaaa000000000000",
        ),
        (
            &beta_orphan_dir,
            &beta_db_id,
            "bbbb000000000000bbbb000000000000",
        ),
    ] {
        fs::create_dir_all(dir.join("predecessor-retained"))?;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
        let meta = json!({
            "database_id": db_id,
            "history_incarnation": 1_u64,
            "leadership_epoch": 1_u64,
            "hold_id": hold,
            "registration_generation": 0_u64,
            "stage_pid": null,
        });
        write_mode_0600(
            &dir.join("stage-meta.json"),
            serde_json::to_vec(&meta)?.as_slice(),
        )?;
    }

    // 2. Concurrent upgrade of SIBLING database `beta.redb` sharing `shared_data_dir` MUST succeed,
    // sweep `beta_orphan_dir`, and NEVER touch `active_alpha_stage_dir`, `active_alpha_stage_pid`,
    // or `alpha_orphan_dir`! It stops the shared daemon and swaps `beta`'s successor into place.
    let beta_upgrade = run_admin_cli_json(
        &bins.riffdb,
        work,
        &endpoint,
        &certs.ca_pem,
        &beta_fence_cred,
        &[
            "storage",
            "upgrade",
            "--online",
            "--database-path",
            path_str(&beta_db)?,
            "--candidate-binary",
            path_str(&bins.riffdbd)?,
            "--server-config",
            path_str(&cfg)?,
            "--predecessor-pid",
            &daemon_pid.to_string(),
        ],
    )?;
    assert_eq!(beta_upgrade["ok"], true, "{beta_upgrade}");
    assert_eq!(beta_upgrade["result"]["status"], "upgraded_online");
    daemon.disarm();

    assert!(
        !beta_orphan_dir.exists(),
        "beta online upgrade must sweep beta's dead orphan stage directory"
    );
    assert!(
        active_alpha_stage_dir.is_dir(),
        "sibling beta online upgrade destroyed alpha's active stage directory"
    );
    assert!(
        pid_is_alive(active_alpha_stage_pid),
        "sibling beta online upgrade killed alpha's active stage_pid {active_alpha_stage_pid}"
    );
    assert!(
        alpha_orphan_dir.exists(),
        "sibling beta online upgrade must not sweep alpha's stage directory"
    );

    // 3. End `alpha`'s paused upgrade: its candidate dies before anything was fenced, so the
    // upgrade fails closed and `alpha`'s store is left as it was.
    let killed = Command::new("kill")
        .args(["-9", &active_alpha_stage_pid.to_string()])
        .status()?;
    assert!(
        killed.success(),
        "alpha's paused candidate must be killable"
    );
    let alpha_out = active_alpha_cli.0.take().unwrap().wait_with_output()?;
    let alpha_json: Value = serde_json::from_slice(&alpha_out.stdout).map_err(|e| {
        err(format!(
            "alpha upgrade invalid JSON ({e}): stdout={} stderr={}",
            String::from_utf8_lossy(&alpha_out.stdout),
            String::from_utf8_lossy(&alpha_out.stderr)
        ))
    })?;
    assert_eq!(alpha_json["ok"], false, "{alpha_json}");

    // Boot the one daemon again over `beta`'s upgraded store and `alpha`'s untouched one, and
    // verify all 5 accounts exist in each database.
    let mut upgraded = DaemonProcess::spawn(&bins.riffdbd, &cfg, None)?;
    upgraded.wait_ready()?;
    for idx in 1..=5_u64 {
        let a = get_account_on(
            &bins.riffdb,
            &alpha_dir,
            &endpoint,
            "alpha",
            &certs.ca_pem,
            &alpha_admin_cred,
            idx,
        )?;
        assert_eq!(a["result"]["status"], "found", "{a}");
        let b = get_account_on(
            &bins.riffdb,
            &beta_dir,
            &endpoint,
            "default",
            &certs.ca_pem,
            &beta_admin_cred,
            idx,
        )?;
        assert_eq!(b["result"]["status"], "found", "{b}");
    }
    upgraded.stop()?;
    Ok(())
}

// req: AFC-014, REC-001
#[test]
fn upgrade_retry_preserves_durably_promoted_and_ambiguous_stages() -> TestResult<()> {
    let temp = tempfile::Builder::new()
        .prefix("riffdb-upgrade-retry-promoted-preserve-")
        .tempdir()?;
    let work = temp.path();
    let bins = Binaries::resolve(work)?;
    let certs = TlsMaterial::copy_from_fixtures(work)?;

    let primary_port = reserve_loopback_port()?;
    let primary_endpoint = format!("https://127.0.0.1:{primary_port}");
    let primary_dir = work.join("primary");
    fs::create_dir_all(&primary_dir)?;
    fs::set_permissions(&primary_dir, fs::Permissions::from_mode(0o700))?;
    let primary_cfg = write_primary_config(&primary_dir, primary_port, &certs)?;
    let primary_db = primary_dir.join("data/default.redb");
    let data_dir = primary_dir.join("data");

    let mut primary = DaemonProcess::spawn(&bins.riffdbd, &primary_cfg, None)?;
    primary.wait_ready()?;

    let admin_cred = work.join("admin.credential");
    bootstrap_admin(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
    )?;

    let contract_file = work.join("contract.riff");
    fs::write(&contract_file, CONTRACT_SOURCE)?;
    let deploy = run_admin_cli_json(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        &["contract", "deploy", path_str(&contract_file)?],
    )?;
    assert_eq!(deploy["ok"], true);

    for idx in 1..=8_u64 {
        execute_upsert(
            &bins.riffdb,
            work,
            &primary_endpoint,
            &certs.ca_pem,
            &admin_cred,
            idx,
        )?;
    }

    let upgrade_cred = work.join("upgrade-operator.credential");
    create_service_capability(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        "retry-upgrade-operator",
        &[
            json!({"type": "read_health"}),
            json!({"type": "read_statistics"}),
            json!({"type": "create_capability"}),
            json!({"type": "administer_capabilities"}),
            json!({"type": "replicate_changelog"}),
            json!({"type": "fence_replication_primary"}),
        ],
        &upgrade_cred,
    )?;

    let epoch_1_marker = DurableFormatMarker::new(
        StorageFormatEpoch::new(1).unwrap(),
        REDB_LAYOUT_VERSION,
        DurableFormatReaderVersion::new(1).unwrap(),
        FormatWriter::new(1),
    );
    let marker_path = durable_format_marker_path(&primary_db);
    fs::write(&marker_path, encode_durable_format_marker(epoch_1_marker))?;

    // First online upgrade without `--predecessor-pid`: fences primary and leaves the durably
    // promoted Epoch-2 store inside `<stage_dir>/data/default.redb`.
    let first_upgrade = run_admin_cli_json(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &upgrade_cred,
        &[
            "storage",
            "upgrade",
            "--online",
            "--database-path",
            path_str(&primary_db)?,
            "--candidate-binary",
            path_str(&bins.riffdbd)?,
            "--server-config",
            path_str(&primary_cfg)?,
        ],
    )?;
    assert_eq!(first_upgrade["ok"], true, "{first_upgrade}");
    assert_eq!(first_upgrade["result"]["status"], "upgraded_online");

    let promoted_db_path = PathBuf::from(
        first_upgrade["result"]["promoted_database_path"]
            .as_str()
            .ok_or_else(|| err("missing promoted_database_path"))?,
    );
    assert!(promoted_db_path.is_file());
    let promoted_stage_dir = promoted_db_path
        .parent()
        .and_then(Path::parent)
        .ok_or_else(|| err("unexpected promoted_database_path layout"))?
        .to_path_buf();

    // Simulate a crash after durable promotion by restoring pre-promotion `stage-meta.json`
    // (`promoted: false`) on the durably promoted stage directory.
    let existing_meta: Value =
        serde_json::from_slice(&fs::read(promoted_stage_dir.join("stage-meta.json"))?)?;
    let db_id = existing_meta["database_id"]
        .as_str()
        .ok_or_else(|| err("missing database_id"))?
        .to_owned();
    let hold_id = existing_meta["hold_id"]
        .as_str()
        .ok_or_else(|| err("missing hold_id"))?
        .to_owned();
    let reg_gen = existing_meta["registration_generation"]
        .as_u64()
        .unwrap_or(1);
    let pre_promotion_meta = json!({
        "database_id": db_id,
        "database_file_name": "default.redb",
        "history_incarnation": 1_u64,
        "leadership_epoch": 1_u64,
        "hold_id": hold_id,
        "registration_generation": reg_gen,
        "stage_pid": null,
        "promoted": false,
    });
    write_mode_0600(
        &promoted_stage_dir.join("stage-meta.json"),
        serde_json::to_vec(&pre_promotion_meta)?.as_slice(),
    )?;

    // Also create a second stage directory containing ONLY the durably promoted `.redb` store
    // (no external promotion receipts or role-state JSON) + `promoted: false` metadata, proving
    // authoritative `.redb` inspection independently prevents deletion.
    let redb_only_stage =
        data_dir.join(".riffdb-online-upgrade-default.redb-22222222222222222222222222222222");
    fs::create_dir_all(redb_only_stage.join("data"))?;
    fs::set_permissions(&redb_only_stage, fs::Permissions::from_mode(0o700))?;
    fs::copy(&promoted_db_path, redb_only_stage.join("data/default.redb"))?;
    let redb_only_meta = json!({
        "database_id": db_id,
        "database_file_name": "default.redb",
        "history_incarnation": 1_u64,
        "leadership_epoch": 1_u64,
        "hold_id": "22222222222222222222222222222222",
        "registration_generation": 0_u64,
        "stage_pid": null,
        "promoted": false,
    });
    write_mode_0600(
        &redb_only_stage.join("stage-meta.json"),
        serde_json::to_vec(&redb_only_meta)?.as_slice(),
    )?;

    // Also seed two ambiguous stage directories (corrupt `stage-meta.json` and missing `stage-meta.json`)
    // plus one genuinely unpromoted empty orphan stage directory that SHOULD be swept.
    let corrupt_meta_stage =
        data_dir.join(".riffdb-online-upgrade-default.redb-33333333333333333333333333333333");
    fs::create_dir_all(corrupt_meta_stage.join("data"))?;
    fs::set_permissions(&corrupt_meta_stage, fs::Permissions::from_mode(0o700))?;
    write_mode_0600(
        &corrupt_meta_stage.join("stage-meta.json"),
        b"{truncated-json",
    )?;
    write_mode_0600(&corrupt_meta_stage.join("data/sentinel"), b"keep")?;

    let missing_meta_stage =
        data_dir.join(".riffdb-online-upgrade-default.redb-44444444444444444444444444444444");
    fs::create_dir_all(missing_meta_stage.join("data"))?;
    fs::set_permissions(&missing_meta_stage, fs::Permissions::from_mode(0o700))?;
    write_mode_0600(&missing_meta_stage.join("data/sentinel"), b"keep")?;

    let unpromoted_orphan_stage =
        data_dir.join(".riffdb-online-upgrade-default.redb-55555555555555555555555555555555");
    fs::create_dir_all(unpromoted_orphan_stage.join("data"))?;
    fs::set_permissions(&unpromoted_orphan_stage, fs::Permissions::from_mode(0o700))?;
    let unpromoted_meta = json!({
        "database_id": db_id,
        "database_file_name": "default.redb",
        "history_incarnation": 1_u64,
        "leadership_epoch": 1_u64,
        "hold_id": "55555555555555555555555555555555",
        "registration_generation": 0_u64,
        "stage_pid": null,
        "promoted": false,
    });
    write_mode_0600(
        &unpromoted_orphan_stage.join("stage-meta.json"),
        serde_json::to_vec(&unpromoted_meta)?.as_slice(),
    )?;

    // Retry `riffdb storage upgrade --online` while the fenced predecessor is still up.
    let retry_upgrade = run_admin_cli_json(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &upgrade_cred,
        &[
            "storage",
            "upgrade",
            "--online",
            "--database-path",
            path_str(&primary_db)?,
            "--candidate-binary",
            path_str(&bins.riffdbd)?,
            "--server-config",
            path_str(&primary_cfg)?,
        ],
    )?;
    assert_eq!(retry_upgrade["ok"], false, "{retry_upgrade}");

    // CRITICAL INVARIANT: None of the durably promoted or ambiguous stages may be deleted!
    assert!(
        promoted_db_path.is_file(),
        "upgrade retry deleted durably promoted store at {} when stage-meta.json had promoted=false!",
        promoted_db_path.display()
    );
    assert!(
        redb_only_stage.join("data/default.redb").is_file(),
        "upgrade retry deleted stage store with authoritative StoredPromotionAdministrationV1 in .redb!"
    );
    assert!(
        corrupt_meta_stage.join("data/sentinel").is_file(),
        "upgrade retry deleted stage directory with corrupt/ambiguous stage-meta.json!"
    );
    assert!(
        missing_meta_stage.join("data/sentinel").is_file(),
        "upgrade retry deleted stage directory with missing/ambiguous stage-meta.json!"
    );
    assert!(
        !unpromoted_orphan_stage.exists(),
        "proven-unpromoted empty orphan stage directory should still be swept"
    );

    // Prove the preserved promoted store is completely intact and bootable as the new primary!
    primary.stop()?;
    let promo_src = promoted_stage_dir.join("backups/.maintenance/replication_promotion");
    let maint_dst = primary_dir.join("backups/.maintenance");
    let promo_dst = maint_dst.join("replication_promotion");
    fs::create_dir_all(&promo_dst)?;
    fs::set_permissions(&maint_dst, fs::Permissions::from_mode(0o700))?;
    fs::set_permissions(&promo_dst, fs::Permissions::from_mode(0o700))?;
    for entry in fs::read_dir(&promo_src)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            let dst = promo_dst.join(entry.file_name());
            write_mode_0600(&dst, &fs::read(entry.path())?)?;
        }
    }
    for suffix in [
        "",
        ".riffdb-format-v2",
        ".riffdb-format-v1",
        ".riffjournal",
        ".riffjournal.checkpoint",
        ".riffjournal.spare",
        ".locator.riffsnapshot",
    ] {
        let mut old_s = primary_db.as_os_str().to_os_string();
        old_s.push(suffix);
        let old_p = PathBuf::from(old_s);
        if old_p.exists() {
            fs::remove_file(&old_p)?;
        }
        let mut new_s = promoted_db_path.as_os_str().to_os_string();
        new_s.push(suffix);
        let new_p = PathBuf::from(new_s);
        if new_p.exists() {
            fs::rename(&new_p, &old_p)?;
        }
    }

    let mut recovered_primary = DaemonProcess::spawn(&bins.riffdbd, &primary_cfg, None)?;
    recovered_primary.wait_ready()?;
    for idx in 1..=8_u64 {
        let account = get_account(
            &bins.riffdb,
            work,
            &primary_endpoint,
            &certs.ca_pem,
            &admin_cred,
            idx,
        )?;
        assert_eq!(account["result"]["status"], "found", "{account}");
    }
    execute_upsert(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        9,
    )?;
    recovered_primary.stop()?;
    Ok(())
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: AFC-014
#[test]
fn systemd_user_and_system_online_epoch_upgrades_stop_unit_and_install_promoted_store()
-> TestResult<()> {
    for scope in ["user", "system"] {
        verify_systemd_online_epoch_upgrade_scope(scope)?;
    }
    Ok(())
}

fn verify_systemd_online_epoch_upgrade_scope(scope: &str) -> TestResult<()> {
    let temp = tempfile::Builder::new()
        .prefix(&format!("riffdb-systemd-upgrade-{scope}-"))
        .tempdir()?;
    let work = temp.path();
    let bins = Binaries::resolve(work)?;
    let certs = TlsMaterial::copy_from_fixtures(work)?;

    let primary_port = reserve_loopback_port()?;
    let primary_endpoint = format!("https://127.0.0.1:{primary_port}");

    let (home_dir, xdg_cfg_dir, cfg_dir, bin_dir) = if scope == "user" {
        let home = work.join("home");
        let xdg = home.join(".config");
        let cfg = xdg.join("riffdb");
        let bin = home.join(".local/bin");
        fs::create_dir_all(&cfg)?;
        fs::create_dir_all(&bin)?;
        fs::set_permissions(&cfg, fs::Permissions::from_mode(0o700))?;
        (home, xdg, cfg, bin)
    } else {
        let home = work.join("home");
        let xdg = home.join(".config");
        let cfg = work.join("etc-riffdb");
        let bin = work.join("usr-local-bin");
        fs::create_dir_all(&home)?;
        fs::create_dir_all(&cfg)?;
        fs::create_dir_all(&bin)?;
        fs::set_permissions(&cfg, fs::Permissions::from_mode(0o700))?;
        (home, xdg, cfg, bin)
    };

    let primary_dir = work.join("primary-state");
    fs::create_dir_all(&primary_dir)?;
    fs::set_permissions(&primary_dir, fs::Permissions::from_mode(0o700))?;
    let base_server_cfg = write_primary_config(&primary_dir, primary_port, &certs)?;
    let server_toml = cfg_dir.join("server.toml");
    fs::copy(&base_server_cfg, &server_toml)?;
    fs::set_permissions(&server_toml, fs::Permissions::from_mode(0o600))?;
    let primary_db = primary_dir.join("data/default.redb");

    // Pre-populate installed binary dir with initial binaries.
    for (name, src) in [
        ("riffdbd", &bins.riffdbd),
        ("riffdb", &bins.riffdb),
        ("riffdb-mcp", &bins.riffdb_mcp),
    ] {
        let dst = bin_dir.join(name);
        fs::copy(src, &dst)?;
        fs::set_permissions(&dst, fs::Permissions::from_mode(0o755))?;
    }

    let mut primary = DaemonProcess::spawn(&bins.riffdbd, &server_toml, None)?;
    primary.wait_ready()?;
    let initial_pid = primary.pid().ok_or_else(|| err("missing primary pid"))?;

    let admin_cred = work.join("admin.credential");
    bootstrap_admin(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
    )?;

    let contract_file = work.join("contract.riff");
    fs::write(&contract_file, CONTRACT_SOURCE)?;
    let deploy = run_admin_cli_json(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        &["contract", "deploy", path_str(&contract_file)?],
    )?;
    assert_eq!(deploy["ok"], true);

    for idx in 1..=12_u64 {
        execute_upsert(
            &bins.riffdb,
            work,
            &primary_endpoint,
            &certs.ca_pem,
            &admin_cred,
            idx,
        )?;
    }

    // Issue replication + fence operator credential configured in `client.toml`.
    let upgrade_cred = cfg_dir.join("upgrade-operator.credential");
    create_service_capability(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        "systemd-upgrade-operator",
        &[
            json!({"type": "read_health"}),
            json!({"type": "read_statistics"}),
            json!({"type": "create_capability"}),
            json!({"type": "administer_capabilities"}),
            json!({"type": "replicate_changelog"}),
            json!({"type": "fence_replication_primary"}),
        ],
        &upgrade_cred,
    )?;
    let client_toml_body = format!(
        "[client]\nendpoint = {endpoint:?}\ndatabase = \"default\"\ncredential_file = {cred:?}\ntls_trust_root = {ca:?}\ntls_server_name = \"127.0.0.1\"\n",
        endpoint = primary_endpoint,
        cred = path_str(&upgrade_cred)?,
        ca = path_str(&certs.ca_pem)?,
    );
    write_mode_0600(&cfg_dir.join("client.toml"), client_toml_body.as_bytes())?;

    // Stamp `.riffdb-format-v2` as Epoch 1 while `riffdbd` is live so `server upgrade-check`
    // prescribes `online_epoch_upgrade`!
    let epoch_1_marker = DurableFormatMarker::new(
        StorageFormatEpoch::new(1).unwrap(),
        REDB_LAYOUT_VERSION,
        DurableFormatReaderVersion::new(1).unwrap(),
        FormatWriter::new(1),
    );
    let marker_path = durable_format_marker_path(&primary_db);
    fs::write(&marker_path, encode_durable_format_marker(epoch_1_marker))?;

    let candidate_bins_dir = work.join("candidate-bins");
    fs::create_dir_all(&candidate_bins_dir)?;
    for (name, src) in [
        ("riffdbd", &bins.riffdbd),
        ("riffdb", &bins.riffdb),
        ("riffdb-mcp", &bins.riffdb_mcp),
    ] {
        let dst = candidate_bins_dir.join(name);
        fs::copy(src, &dst)?;
        fs::set_permissions(&dst, fs::Permissions::from_mode(0o755))?;
    }

    // Build mock `systemctl` + `sudo` shims managing `riffdbd.service` backed by real `riffdbd`!
    let mock_systemd_dir = work.join("mock-systemd");
    let mock_shim_bin = work.join("mock-shim-bin");
    fs::create_dir_all(&mock_systemd_dir)?;
    fs::create_dir_all(&mock_shim_bin)?;
    fs::write(
        mock_systemd_dir.join("service.pid"),
        format!("{initial_pid}\n"),
    )?;
    primary.disarm();

    struct SystemdPidCleanup(PathBuf);
    impl Drop for SystemdPidCleanup {
        fn drop(&mut self) {
            if let Ok(text) = fs::read_to_string(&self.0)
                && let Ok(pid) = text.trim().parse::<u32>()
            {
                let _ = Command::new("/bin/kill")
                    .args(["-TERM", &pid.to_string()])
                    .status();
            }
        }
    }
    let _pid_cleanup = SystemdPidCleanup(mock_systemd_dir.join("service.pid"));

    let systemctl_shim = mock_shim_bin.join("systemctl");
    let systemctl_script = format!(
        r#"#!/usr/bin/env bash
set -euo pipefail
state_dir={state_dir:?}
bin_dir={bin_dir:?}
server_toml={server_toml:?}
predecessor_extent={predecessor_extent:?}
pid_file="$state_dir/service.pid"
log_file="$state_dir/systemctl.log"
printf '%s\n' "$*" >>"$log_file"

is_user=0
args=()
for arg in "$@"; do
    case "$arg" in
        --user) is_user=1 ;;
        --quiet) ;;
        *) args+=("$arg") ;;
    esac
done
_=$is_user

pid_alive() {{
    local p="$1"
    [[ -n "$p" && "$p" != "0" ]] || return 1
    if [[ -r "/proc/$p/status" ]]; then
        grep -Eq '^State:[[:space:]]+[ZX]' "/proc/$p/status" && return 1
        return 0
    fi
    kill -0 "$p" 2>/dev/null
}}

current_pid() {{
    if [[ -f "$pid_file" ]]; then
        tr -d '[:space:]' <"$pid_file"
    fi
}}

stop_unit() {{
    local p
    p="$(current_pid)"
    if pid_alive "$p"; then
        kill -TERM "$p" 2>/dev/null || true
        for ((i = 0; i < 400; i++)); do
            pid_alive "$p" || break
            sleep 0.05
        done
    fi
    rm -f "$pid_file"
    if [[ ! -e "$state_dir/predecessor-extent-written" ]]; then
        # Leave a non-authoritative interrupted spare workspace after the
        # predecessor stops, while the swap owns the configured path.
        printf '%s\n' 'predecessor spare workspace' >"$predecessor_extent"
        touch "$state_dir/predecessor-extent-written"
    fi
}}

start_unit() {{
    local out="$state_dir/riffdbd.stdout.log"
    local err="$state_dir/riffdbd.stderr.log"
    : >"$out"
    : >"$err"
    "$bin_dir/riffdbd" --config "$server_toml" </dev/null >>"$out" 2>>"$err" &
    local np=$!
    printf '%s\n' "$np" >"$pid_file"
    for ((i = 0; i < 400; i++)); do
        if grep -q '^riffdbd-ready-v1	' "$out" 2>/dev/null; then
            return 0
        fi
        if ! pid_alive "$np"; then
            cat "$err" >&2 || true
            exit 1
        fi
        sleep 0.05
    done
    exit 1
}}

cmd="${{args[0]:-}}"
case "$cmd" in
    is-active)
        p="$(current_pid)"
        pid_alive "$p"
        ;;
    show)
        p="$(current_pid)"
        if pid_alive "$p"; then
            printf '%s\n' "$p"
        else
            printf '0\n'
        fi
        ;;
    stop)
        stop_unit
        ;;
    start)
        start_unit
        ;;
    restart)
        stop_unit
        start_unit
        ;;
    *)
        echo "unexpected mock systemctl args: $*" >&2
        exit 2
        ;;
esac
"#,
        state_dir = mock_systemd_dir,
        bin_dir = bin_dir,
        server_toml = server_toml,
        predecessor_extent = primary_db.with_extension("redb.riffjournal.next.prep"),
    );
    fs::write(&systemctl_shim, systemctl_script.as_bytes())?;
    fs::set_permissions(&systemctl_shim, fs::Permissions::from_mode(0o755))?;

    let sudo_shim = mock_shim_bin.join("sudo");
    let sudo_script = format!(
        "#!/usr/bin/env bash\nset -euo pipefail\nprintf '%s\\n' \"$*\" >>{:?}\nexec \"$@\"\n",
        mock_systemd_dir.join("sudo.log"),
    );
    fs::write(&sudo_shim, sudo_script.as_bytes())?;
    fs::set_permissions(&sudo_shim, fs::Permissions::from_mode(0o755))?;

    let orig_path = std::env::var("PATH").unwrap_or_default();
    let combined_path = format!("{}:{orig_path}", path_str(&mock_shim_bin)?);
    let upgrade_script = workspace_root().join("scripts/release-source-upgrade");
    let scope_flag = format!("--{scope}");
    let out = Command::new(&upgrade_script)
        .current_dir(workspace_root())
        .env("PATH", &combined_path)
        .env("HOME", &home_dir)
        .env("XDG_CONFIG_HOME", &xdg_cfg_dir)
        .env("RIFFDB_UPGRADE_SYSTEM_CFG_DIR", &cfg_dir)
        .env("RIFFDB_UPGRADE_SYSTEM_BIN_DIR", &bin_dir)
        .args([
            "upgrade",
            &scope_flag,
            "--from-binaries",
            path_str(&candidate_bins_dir)?,
        ])
        .output()?;

    assert!(
        out.status.success(),
        "cargo riffdb upgrade {scope_flag} failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );

    // Promoted Epoch-2 store must be swapped into `primary_db`!
    assert_eq!(
        decode_durable_format_marker(&fs::read(&marker_path)?)?,
        current_durable_format_marker(),
        "{scope_flag} online epoch upgrade must swap promoted Epoch-2 store into place"
    );
    let stage_root = primary_db.parent().ok_or("database directory")?;
    let retained = fs::read_dir(stage_root)?
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with(".riffdb-online-upgrade-")
        })
        .map(|entry| {
            entry
                .path()
                .join("predecessor-retained/default.redb.riffjournal.next.prep")
        })
        .find(|extent| extent.is_file())
        .ok_or("the predecessor's interrupted spare was left at the promoted database path")?;
    assert_eq!(fs::read(retained)?, b"predecessor spare workspace\n");

    // Verify every pre-upgrade row AND a new post-upgrade write succeed on the restarted unit!
    for idx in 1..=12_u64 {
        let entity = get_account(
            &bins.riffdb,
            work,
            &primary_endpoint,
            &certs.ca_pem,
            &admin_cred,
            idx,
        )?;
        assert_eq!(
            entity["result"]["status"], "found",
            "account {idx} missing after {scope_flag} online epoch upgrade: {entity}"
        );
    }
    execute_upsert(
        &bins.riffdb,
        work,
        &primary_endpoint,
        &certs.ca_pem,
        &admin_cred,
        13,
    )?;
    if scope == "system" {
        let sudo_log = fs::read_to_string(mock_systemd_dir.join("sudo.log"))?;
        assert!(
            sudo_log.contains("--predecessor-systemd system"),
            "--system online epoch upgrade must invoke storage upgrade via sudo with --predecessor-systemd system, got:\n{sudo_log}"
        );
    }

    // Stop the restarted daemon cleanly.
    let _ = Command::new(&systemctl_shim)
        .args(["stop", "riffdbd.service"])
        .status();
    Ok(())
}

fn execute_upsert(
    cli: &Path,
    cwd: &Path,
    endpoint: &str,
    ca_pem: &Path,
    cred: &Path,
    idx: u64,
) -> TestResult<()> {
    execute_upsert_on(cli, cwd, endpoint, "default", ca_pem, cred, idx)
}

/// [`execute_upsert`] on database `alias` of the daemon at `endpoint`.
fn execute_upsert_on(
    cli: &Path,
    cwd: &Path,
    endpoint: &str,
    alias: &str,
    ca_pem: &Path,
    cred: &Path,
    idx: u64,
) -> TestResult<()> {
    let account_id = format!("018f0000-0000-7000-8000-{idx:012x}");
    let payload = json!({
        "req_key": format!("upsert-{idx}"),
        "org_id": ORG_ID,
        "account_id": account_id,
        "label": format!("acct-{idx}"),
        "balance": (idx as i64) * 100
    });
    let payload_str = serde_json::to_string(&payload)?;
    let value = run_admin_cli_json_on(
        cli,
        cwd,
        endpoint,
        alias,
        ca_pem,
        cred,
        &[
            "command",
            "run",
            "UpsertAccount",
            "--input-json",
            &payload_str,
        ],
    )?;
    if value["ok"] != true {
        return Err(err(format!("UpsertAccount failed: {value}")));
    }
    Ok(())
}

fn get_account(
    cli: &Path,
    cwd: &Path,
    endpoint: &str,
    ca_pem: &Path,
    cred: &Path,
    idx: u64,
) -> TestResult<Value> {
    get_account_on(cli, cwd, endpoint, "default", ca_pem, cred, idx)
}

/// [`get_account`] on database `alias` of the daemon at `endpoint`.
fn get_account_on(
    cli: &Path,
    cwd: &Path,
    endpoint: &str,
    alias: &str,
    ca_pem: &Path,
    cred: &Path,
    idx: u64,
) -> TestResult<Value> {
    let account_id = format!("018f0000-0000-7000-8000-{idx:012x}");
    let key_json = serde_json::to_string(&json!({
        "org_id": ORG_ID,
        "account_id": account_id
    }))?;
    let contract_file = cwd.join("contract.riff");
    run_admin_cli_json_on(
        cli,
        cwd,
        endpoint,
        alias,
        ca_pem,
        cred,
        &[
            "entity",
            "get",
            "Account",
            "--contract-lineage",
            "UpgradeEvolutionSuite",
            "--contract-version",
            "1",
            "--contract-source",
            path_str(&contract_file)?,
            "--key-json",
            &key_json,
        ],
    )
}

fn wait_until_follower_caught_up(
    cli: &Path,
    cwd: &Path,
    follower_endpoint: &str,
    ca_pem: &Path,
    cred: &Path,
    min_seq: u64,
) -> TestResult<()> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(status) = run_admin_cli_json(
            cli,
            cwd,
            follower_endpoint,
            ca_pem,
            cred,
            &["follower", "status"],
        ) && status["ok"] == true
        {
            let applied = status["result"]["applied_frontier"]["application"]["sequence"]
                .as_str()
                .and_then(|s| s.parse::<u64>().ok())
                .or_else(|| {
                    status["result"]["applied_frontier"]["application"]["sequence"].as_u64()
                })
                .unwrap_or(0);
            if applied >= min_seq {
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            return Err(err("timed out waiting for follower catch-up"));
        }
        thread::sleep(Duration::from_millis(25));
    }
}

fn setup_managed_config_root(
    managed_root: &Path,
    bins: &Binaries,
    server_cfg: &Path,
    endpoint: &str,
    ca_pem: &Path,
    cred: &Path,
    running_pid: u32,
) -> TestResult<()> {
    let bin_dir = managed_root.join("bin");
    fs::create_dir_all(&bin_dir)?;
    fs::set_permissions(managed_root, fs::Permissions::from_mode(0o700))?;
    for (name, path) in [
        ("riffdbd", &bins.riffdbd),
        ("riffdb", &bins.riffdb),
        ("riffdb-mcp", &bins.riffdb_mcp),
    ] {
        let dst = bin_dir.join(name);
        fs::copy(path, &dst)?;
        fs::set_permissions(&dst, fs::Permissions::from_mode(0o755))?;
    }
    let target_cfg = managed_root.join("server.toml");
    if server_cfg != target_cfg {
        fs::copy(server_cfg, &target_cfg)?;
    }
    let client_toml = format!(
        "[client]\nendpoint = {endpoint:?}\ndatabase = \"default\"\ncredential_file = {cred:?}\ntls_trust_root = {ca:?}\ntls_server_name = \"127.0.0.1\"\n",
        cred = path_str(cred)?,
        ca = path_str(ca_pem)?,
    );
    write_mode_0600(&managed_root.join("client.toml"), client_toml.as_bytes())?;
    fs::write(managed_root.join("riffdbd.pid"), format!("{running_pid}\n"))?;
    Ok(())
}

fn bootstrap_admin(
    cli: &Path,
    cwd: &Path,
    endpoint: &str,
    ca_pem: &Path,
    cred_out: &Path,
) -> TestResult<()> {
    bootstrap_admin_on(cli, cwd, endpoint, "default", ca_pem, cred_out)
}

/// [`bootstrap_admin`] for database `alias` of the daemon at `endpoint`.
fn bootstrap_admin_on(
    cli: &Path,
    cwd: &Path,
    endpoint: &str,
    alias: &str,
    ca_pem: &Path,
    cred_out: &Path,
) -> TestResult<()> {
    let req_path = cwd.join("bootstrap-req.json");
    let mat_path = cwd.join("bootstrap.material");
    let req = json!({
        "principal_id": "upgrade-admin",
        "actor_kind": "human",
        "requested_lifetime_seconds": 3600,
        "audiences": [SERVER_AUDIENCE],
        "grant": {
            "tenant_scope": {"type": "global"},
            "partition_scope": {"type": "all"},
            "permissions": [
                {"type": "validate_contract"},
                {"type": "read_contract"},
                {"type": "deploy_contract"},
                {"type": "invoke_command", "contract_lineage": "UpgradeEvolutionSuite", "stable_id": 1},
                {"type": "read_entity", "contract_lineage": "UpgradeEvolutionSuite", "stable_id": 1},
                {"type": "read_health"},
                {"type": "read_statistics"},
                {"type": "create_capability"},
                {"type": "revoke_capability"},
                {"type": "administer_capabilities"}
            ],
            "field_visibility": [],
            "max_scan_rows": 5000,
            "approval_required": []
        }
    });
    write_mode_0600(&req_path, &serde_json::to_vec(&req)?)?;
    let res = run_cli_json(
        cli,
        cwd,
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
            alias,
            "capability",
            "bootstrap",
            "--request",
            path_str(&req_path)?,
            "--generate",
            path_str(&mat_path)?,
            "--bearer-output",
            path_str(cred_out)?,
        ],
    )?;
    if res["ok"] != true {
        return Err(err(format!("bootstrap failed: {res}")));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn create_service_capability(
    cli: &Path,
    cwd: &Path,
    endpoint: &str,
    ca_pem: &Path,
    op_cred: &Path,
    principal: &str,
    permissions: &[Value],
    cred_out: &Path,
) -> TestResult<()> {
    create_service_capability_on(
        cli,
        cwd,
        endpoint,
        "default",
        ca_pem,
        op_cred,
        principal,
        permissions,
        cred_out,
    )
}

/// [`create_service_capability`] on database `alias` of the daemon at `endpoint`.
#[allow(clippy::too_many_arguments)]
fn create_service_capability_on(
    cli: &Path,
    cwd: &Path,
    endpoint: &str,
    alias: &str,
    ca_pem: &Path,
    op_cred: &Path,
    principal: &str,
    permissions: &[Value],
    cred_out: &Path,
) -> TestResult<()> {
    let req_path = cwd.join(format!("cap-{principal}.json"));
    let req = json!({
        "principal_id": principal,
        "actor_kind": "service",
        "requested_lifetime_seconds": 3600,
        "audiences": [SERVER_AUDIENCE],
        "grant": {
            "tenant_scope": {"type": "global"},
            "partition_scope": {"type": "all"},
            "permissions": permissions,
            "field_visibility": [],
            "max_scan_rows": 1000,
            "approval_required": []
        }
    });
    write_mode_0600(&req_path, &serde_json::to_vec(&req)?)?;
    let res = run_admin_cli_json_on(
        cli,
        cwd,
        endpoint,
        alias,
        ca_pem,
        op_cred,
        &[
            "capability",
            "create",
            "--request",
            path_str(&req_path)?,
            "--credential-output",
            path_str(cred_out)?,
        ],
    )?;
    if res["ok"] != true {
        return Err(err(format!("capability create failed: {res}")));
    }
    Ok(())
}

struct Binaries {
    riffdb: PathBuf,
    riffdbd: PathBuf,
    riffdb_mcp: PathBuf,
}

impl Binaries {
    fn resolve(work: &Path) -> TestResult<Self> {
        let riffdb = PathBuf::from(env!("CARGO_BIN_EXE_riffdb"));
        let profile_dir = riffdb
            .parent()
            .ok_or_else(|| err("riffdb binary parent missing"))?;
        let candidate_daemon = profile_dir.join("riffdbd");
        let candidate_mcp = profile_dir.join("riffdb-mcp");
        let riffdbd = if let Ok(path) = std::env::var("RIFFDB_SERVER_BIN") {
            let path = PathBuf::from(path);
            if !path.is_file() {
                return Err(err(format!(
                    "RIFFDB_SERVER_BIN does not point to a file: {}",
                    path.display()
                )));
            }
            path
        } else if candidate_daemon.is_file() {
            candidate_daemon
        } else {
            let workspace_debug = workspace_root().join("target/debug/riffdbd");
            if workspace_debug.is_file() {
                workspace_debug
            } else {
                return Err(err(
                    "missing prebuilt riffdbd binary; run `cargo build -p riffdb-server --bin riffdbd` or set RIFFDB_SERVER_BIN",
                ));
            }
        };
        let riffdb_mcp = if candidate_mcp.is_file() {
            candidate_mcp
        } else {
            // In isolated CLI test runs without riffdb-mcp built, copy `riffdb` as a regular executable placeholder.
            let stub = work.join("riffdb-mcp-stub");
            fs::copy(&riffdb, &stub)?;
            fs::set_permissions(&stub, fs::Permissions::from_mode(0o755))?;
            stub
        };
        Ok(Self {
            riffdb,
            riffdbd,
            riffdb_mcp,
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

fn write_primary_config(work: &Path, port: u16, certs: &TlsMaterial) -> TestResult<PathBuf> {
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
    let cfg = work.join("server.toml");
    let body = format!(
        r#"[server]
database = {db:?}
environment = "development"
audience = {SERVER_AUDIENCE:?}
capability_keys = {cap:?}
idempotency_keys = {idem:?}

[server.application_listener]
mode = "direct_tls"
listen = "127.0.0.1:{port}"
public_endpoint = "https://127.0.0.1:{port}"
certificate_chain = {cert:?}
private_key = {key:?}

[maintenance]
backup_root = {backups:?}
projections_root = {projections:?}
"#,
        db = path_str(&data_dir.join("default.redb"))?,
        cap = path_str(&cap_keys)?,
        idem = path_str(&idem_keys)?,
        cert = path_str(&certs.server_pem)?,
        key = path_str(&certs.server_key)?,
        backups = path_str(&backups)?,
        projections = path_str(&projections)?,
    );
    write_mode_0600(&cfg, body.as_bytes())?;
    Ok(cfg)
}

#[allow(clippy::too_many_arguments)]
fn write_follower_config(
    work: &Path,
    port: u16,
    certs: &TlsMaterial,
    primary_endpoint: &str,
    repl_cred: &Path,
    database_id: &str,
    history_incarnation: u64,
    leadership_epoch: u64,
    hold_id: &str,
) -> TestResult<PathBuf> {
    let base = write_primary_config(work, port, certs)?;
    let mut body = fs::read_to_string(&base)?;
    body.push_str(&format!(
        r#"
[server.replication_source]
endpoint = {primary_endpoint:?}
trust_root = {ca:?}
server_name = "127.0.0.1"
credential_file = {cred:?}
database = "default"
database_id = {database_id:?}
history_incarnation = {history_incarnation}
leadership_epoch = {leadership_epoch}
hold_id = {hold_id:?}
"#,
        ca = path_str(&certs.ca_pem)?,
        cred = path_str(repl_cred)?,
    ));
    write_mode_0600(&base, body.as_bytes())?;
    Ok(base)
}

struct DaemonProcess {
    stdin: Option<ChildStdin>,
    child: Option<Child>,
    ready: Receiver<io::Result<String>>,
    stdout: Option<JoinHandle<io::Result<()>>>,
    stderr: Option<JoinHandle<io::Result<String>>>,
}

impl DaemonProcess {
    fn spawn(binary: &Path, config: &Path, mode: Option<&str>) -> io::Result<Self> {
        let mut cmd = Command::new(binary);
        cmd.arg("--config").arg(config);
        if let Some(m) = mode {
            cmd.arg("--mode").arg(m);
        }
        Self::spawn_command(cmd)
    }

    /// Starts the daemon with its configuration named by `RIFFDB_CONFIG` instead
    /// of `--config`, plus any further environment overrides.
    fn spawn_configured_by_environment(
        binary: &Path,
        config: &Path,
        overrides: &[(&str, &Path)],
    ) -> io::Result<Self> {
        let mut cmd = Command::new(binary);
        cmd.env("RIFFDB_CONFIG", config);
        for (name, value) in overrides {
            cmd.env(name, value);
        }
        Self::spawn_command(cmd)
    }

    fn spawn_command(mut cmd: Command) -> io::Result<Self> {
        let mut child = cmd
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

    fn pid(&self) -> Option<u32> {
        self.child.as_ref().map(Child::id)
    }

    /// Waits for a daemon that something else already told to stop, so no child
    /// outlives the test.
    fn reap(&mut self) -> io::Result<()> {
        self.stdin.take();
        if let Some(mut child) = self.child.take() {
            child.wait()?;
        }
        if let Some(handle) = self.stdout.take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.stderr.take() {
            let _ = handle.join();
        }
        Ok(())
    }

    fn disarm(&mut self) {
        self.stdin.take();
        if let Some(mut child) = self.child.take() {
            thread::spawn(move || {
                let _ = child.wait();
            });
        }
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
            let status = child.wait()?;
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
    let value: Value = serde_json::from_slice(&out.stdout).map_err(|e| {
        err(format!(
            "invalid JSON stdout ({e}): stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        ))
    })?;
    Ok(value)
}

fn run_admin_cli_json(
    binary: &Path,
    cwd: &Path,
    endpoint: &str,
    ca_pem: &Path,
    cred: &Path,
    sub_args: &[&str],
) -> TestResult<Value> {
    run_admin_cli_json_on(binary, cwd, endpoint, "default", ca_pem, cred, sub_args)
}

/// [`run_admin_cli_json`] against database `alias` of the daemon at `endpoint`.
fn run_admin_cli_json_on(
    binary: &Path,
    cwd: &Path,
    endpoint: &str,
    alias: &str,
    ca_pem: &Path,
    cred: &Path,
    sub_args: &[&str],
) -> TestResult<Value> {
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
        alias,
        "--credential-file",
        path_str(cred)?,
    ];
    args.extend_from_slice(sub_args);
    run_cli_json(binary, cwd, &args)
}

fn reserve_loopback_port() -> io::Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

fn write_mode_0600(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

fn path_str(path: &Path) -> TestResult<&str> {
    path.to_str().ok_or_else(|| err("non-UTF8 path"))
}

fn err(msg: impl Into<String>) -> Box<dyn Error + Send + Sync> {
    msg.into().into()
}

/// F-68: `scripts/release-source-upgrade --config-root` rollback behaviour, driven
/// through the real script with test doubles for `riffdbd` and `riffdb`.
///
/// The doubles re-execute themselves with `argv[0] = riffdbd`, so the script's
/// `/proc/<pid>/cmdline` identity check passes on its own terms and the stop,
/// rollback, and restart code is really reached. They block on a private FIFO
/// instead of sleeping, record every start and signal in `<state>/events`, and
/// hold `<state>/lifeline` open so the fixture can wait for all of them to be gone.
#[cfg(target_os = "linux")]
mod release_source_upgrade_rollback {
    use super::*;

    const PREDECESSOR_MARKER: &str = "PREDECESSOR_MARKER";
    const CANDIDATE_MARKER: &str = "CANDIDATE_MARKER";

    const DAEMON_DOUBLE_PREAMBLE: &str = r#"#!/usr/bin/env bash
# @MARKER@
if [[ "${F68_STUB_REEXEC:-}" != 1 ]]; then
    export F68_STUB_REEXEC=1
    exec -a riffdbd bash "$0" "$@"
fi
unset F68_STUB_REEXEC
state="$F68_STATE"
role=@ROLE@
exec 9>"$state/lifeline"
mkfifo "$state/block.$$"
exec 3<>"$state/block.$$"
log() { printf '%s %s %s\n' "$role" "$1" "$$" >>"$state/events"; }
park() { while :; do read -r _ <&3 || :; done; }
ready() { printf 'riffdbd-ready-v1\tok\n'; }
log start
"#;

    /// Exits cleanly on SIGTERM.
    const GRACEFUL: &str = "trap 'log term; exit 0' TERM\nready\npark\n";
    /// Ignores SIGTERM and keeps serving.
    const IGNORES_TERM: &str = "trap 'log term-ignored' TERM\nready\npark\n";
    /// Starts shutting down on SIGTERM but only exits when `SLEEP_RELEASES_AFTER_ROLLBACK`
    /// releases it, i.e. after the stop timeout has expired and the binaries are restored.
    const EXITS_AFTER_ROLLBACK: &str = r#"exec 7<>"$state/slow.alive"
finish_when_released() {
    log term
    : >"$state/term-seen"
    read -r _ <"$state/slow.release"
    log exit
    exit 0
}
trap finish_when_released TERM
ready
park
"#;
    /// Stands in for `sleep` on the script's `PATH`. The script's stop windows count
    /// `sleep` calls, so this makes the slow shutdown independent of wall-clock time:
    /// the first `sleep` after the rollback releases the predecessor and returns only
    /// once that process has exited (end-of-file on a FIFO it alone holds open).
    const SLEEP_RELEASES_AFTER_ROLLBACK: &str = r#"#!/usr/bin/env bash
state="$F68_STATE"
if [[ -e "$state/term-seen" && ! -e "$state/released" ]] \
    && ! compgen -G "$F68_BIN_DIR/.riffdbd.prev.*" >/dev/null; then
    : >"$state/released"
    echo go >"$state/slow.release"
    read -r _ <"$state/slow.alive" || :
fi
exec "$F68_REAL_SLEEP" "$@"
"#;
    /// The first instance turns into a process that is not riffdbd when the candidate
    /// CLI asks, modelling a recycled pid. Later instances serve normally.
    const BECOMES_BYSTANDER: &str = r#"trap 'log term; exit 0' TERM
ready
if [[ ! -e "$state/morphed" ]]; then
    read -r _ <"$state/morph.req"
    : >"$state/morphed"
    exec -a bystander bash "$state/bystander.sh"
fi
park
"#;
    const BYSTANDER: &str = r#"printf 'bystander start %s\n' "$$" >>"$F68_STATE/events"
trap 'printf "bystander term %s\n" "$$" >>"$F68_STATE/events"; exit 0' TERM
echo ack >"$F68_STATE/morph.ack"
while :; do read -r _ <&3 || :; done
"#;
    /// Never reports readiness and ignores SIGTERM.
    const STUCK: &str = "trap 'log term-ignored' TERM\npark\n";

    const CANDIDATE_CLI: &str = "#!/usr/bin/env bash\n# CANDIDATE_MARKER\nprintf '{\"result\":{\"strategy\":\"compatible_restart\"}}\\n'\n";
    /// Makes the running predecessor change identity before answering, so the pid
    /// passes the script's first identity check and fails the one before SIGTERM.
    const CANDIDATE_CLI_TRIGGERS_BYSTANDER: &str = r#"#!/usr/bin/env bash
# CANDIDATE_MARKER
if [[ ! -e "$F68_STATE/morphed" ]]; then
    echo go >"$F68_STATE/morph.req"
    read -r _ <"$F68_STATE/morph.ack"
fi
printf '{"result":{"strategy":"compatible_restart"}}\n'
"#;

    fn daemon_double(marker: &str, role: &str, behaviour: &str) -> String {
        let mut script = DAEMON_DOUBLE_PREAMBLE
            .replace("@MARKER@", marker)
            .replace("@ROLE@", role);
        script.push_str(behaviour);
        script
    }

    fn write_exec(path: &Path, body: &str) -> io::Result<()> {
        fs::write(path, body)?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o755))
    }

    fn pid_is_live(pid: u32) -> bool {
        fs::read_to_string(format!("/proc/{pid}/status")).is_ok_and(|status| {
            !status
                .lines()
                .any(|line| line.starts_with("State:\tZ") || line.starts_with("State:\tX"))
        })
    }

    fn argv0_name(pid: u32) -> Option<String> {
        let raw = fs::read(format!("/proc/{pid}/cmdline")).ok()?;
        let first = raw.split(|byte| *byte == 0).next()?;
        Path::new(std::str::from_utf8(first).ok()?)
            .file_name()
            .and_then(|name| name.to_str())
            .map(str::to_owned)
    }

    struct Fixture {
        _temp: tempfile::TempDir,
        cfg_dir: PathBuf,
        bin_dir: PathBuf,
        candidate_dir: PathBuf,
        state_dir: PathBuf,
        server_toml: PathBuf,
        lifeline: Option<fs::File>,
        predecessor: Option<Child>,
    }

    impl Fixture {
        fn new(
            predecessor_behaviour: &str,
            candidate_daemon: &str,
            candidate_cli: &str,
        ) -> TestResult<Self> {
            let temp = tempfile::Builder::new()
                .prefix("riffdb-f68-rollback-")
                .tempdir()?;
            let cfg_dir = temp.path().join("cfg");
            let bin_dir = cfg_dir.join("bin");
            let candidate_dir = temp.path().join("candidate");
            let state_dir = temp.path().join("state");
            for dir in [&bin_dir, &candidate_dir, &state_dir] {
                fs::create_dir_all(dir)?;
            }
            let db_path = cfg_dir.join("default.redb");
            fs::write(&db_path, b"stub-db")?;
            let server_toml = cfg_dir.join("server.toml");
            fs::write(
                &server_toml,
                format!("[server]\ndatabase = \"{}\"\n", path_str(&db_path)?),
            )?;

            let inert = format!("#!/usr/bin/env bash\n# {PREDECESSOR_MARKER}\nexit 0\n");
            write_exec(
                &bin_dir.join("riffdbd"),
                &daemon_double(PREDECESSOR_MARKER, "predecessor", predecessor_behaviour),
            )?;
            write_exec(&bin_dir.join("riffdb"), &inert)?;
            write_exec(&bin_dir.join("riffdb-mcp"), &inert)?;
            write_exec(&candidate_dir.join("riffdbd"), candidate_daemon)?;
            write_exec(&candidate_dir.join("riffdb"), candidate_cli)?;
            write_exec(
                &candidate_dir.join("riffdb-mcp"),
                &format!("#!/usr/bin/env bash\n# {CANDIDATE_MARKER}\nexit 0\n"),
            )?;
            fs::write(state_dir.join("bystander.sh"), BYSTANDER)?;
            fs::write(state_dir.join("events"), b"")?;

            fs::create_dir_all(state_dir.join("tools"))?;
            for fifo in [
                "lifeline",
                "morph.req",
                "morph.ack",
                "slow.release",
                "slow.alive",
            ] {
                let made = Command::new("mkfifo").arg(state_dir.join(fifo)).status()?;
                if !made.success() {
                    return Err(err(format!("mkfifo {fifo} failed")));
                }
            }
            // A read-write open of a FIFO never blocks; it lets the read-only handle
            // open too, and is then dropped so only daemon doubles remain as writers.
            let lifeline_path = state_dir.join("lifeline");
            let opener = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&lifeline_path)?;
            let lifeline = fs::File::open(&lifeline_path)?;
            drop(opener);

            Ok(Self {
                _temp: temp,
                cfg_dir,
                bin_dir,
                candidate_dir,
                state_dir,
                server_toml,
                lifeline: Some(lifeline),
                predecessor: None,
            })
        }

        /// Starts the installed predecessor, records its pid file, and returns its
        /// pid once it has reported readiness.
        fn start_predecessor(&mut self) -> TestResult<u32> {
            let mut child = Command::new(self.bin_dir.join("riffdbd"))
                .args(["--config", path_str(&self.server_toml)?])
                .env("F68_STATE", &self.state_dir)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()?;
            let pid = child.id();
            let stdout = child.stdout.take();
            self.predecessor = Some(child);
            let mut ready = String::new();
            BufReader::new(stdout.ok_or_else(|| err("predecessor stdout missing"))?)
                .read_line(&mut ready)?;
            if !ready.starts_with(READY_PREFIX) {
                return Err(err(format!("predecessor double not ready: {ready:?}")));
            }
            if argv0_name(pid).as_deref() != Some("riffdbd") {
                return Err(err("predecessor double does not present as riffdbd"));
            }
            fs::write(self.cfg_dir.join("riffdbd.pid"), format!("{pid}\n"))?;
            Ok(pid)
        }

        fn run_upgrade(&self, extra_env: &[(&str, &str)]) -> TestResult<Output> {
            let mut command = Command::new(workspace_root().join("scripts/release-source-upgrade"));
            let search_path = std::env::var_os("PATH").ok_or_else(|| err("PATH is not set"))?;
            let real_sleep = std::env::split_paths(&search_path)
                .map(|dir| dir.join("sleep"))
                .find(|candidate| candidate.is_file())
                .ok_or_else(|| err("sleep not found on PATH"))?;
            let mut tool_path = vec![self.state_dir.join("tools")];
            tool_path.extend(std::env::split_paths(&search_path));
            command
                .current_dir(workspace_root())
                .env("PATH", std::env::join_paths(tool_path)?)
                .env("F68_STATE", &self.state_dir)
                .env("F68_BIN_DIR", &self.bin_dir)
                .env("F68_REAL_SLEEP", real_sleep)
                .env("RIFFDB_UPGRADE_STOP_TIMEOUT_SECS", "1")
                .args([
                    "upgrade",
                    "--config-root",
                    path_str(&self.cfg_dir)?,
                    "--from-binaries",
                    path_str(&self.candidate_dir)?,
                ])
                .stdin(Stdio::null());
            for (key, value) in extra_env {
                command.env(key, value);
            }
            Ok(command.output()?)
        }

        /// `(role, event, pid)` for everything the doubles recorded, in order.
        fn events(&self) -> TestResult<Vec<(String, String, u32)>> {
            let text = fs::read_to_string(self.state_dir.join("events"))?;
            text.lines()
                .map(|line| {
                    let mut parts = line.split(' ');
                    match (parts.next(), parts.next(), parts.next()) {
                        (Some(role), Some(event), Some(pid)) => {
                            Ok((role.to_owned(), event.to_owned(), pid.parse()?))
                        }
                        _ => Err(err(format!("malformed event line: {line}"))),
                    }
                })
                .collect()
        }

        fn pids_with(&self, role: &str, event: &str) -> TestResult<Vec<u32>> {
            Ok(self
                .events()?
                .into_iter()
                .filter(|(r, e, _)| r == role && e == event)
                .map(|(_, _, pid)| pid)
                .collect())
        }

        /// Predecessor instances that are alive and still present as riffdbd.
        fn live_predecessors(&self) -> TestResult<Vec<u32>> {
            Ok(self
                .pids_with("predecessor", "start")?
                .into_iter()
                .filter(|pid| pid_is_live(*pid) && argv0_name(*pid).as_deref() == Some("riffdbd"))
                .collect())
        }

        fn pid_file(&self) -> PathBuf {
            self.cfg_dir.join("riffdbd.pid")
        }

        fn pid_file_pid(&self) -> TestResult<u32> {
            Ok(fs::read_to_string(self.pid_file())?.trim().parse()?)
        }

        fn installed_daemon_is_predecessor(&self) -> TestResult<bool> {
            Ok(fs::read_to_string(self.bin_dir.join("riffdbd"))?.contains(PREDECESSOR_MARKER))
        }

        fn no_staged_binaries_remain(&self) -> TestResult<bool> {
            for entry in fs::read_dir(&self.bin_dir)? {
                if entry?.file_name().to_string_lossy().starts_with('.') {
                    return Ok(false);
                }
            }
            Ok(true)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            // SIGKILL every double that ever started, then block until each one has
            // released the lifeline, so no process outlives the test.
            if let Ok(events) = self.events() {
                for (_, event, pid) in events {
                    if event == "start" && pid_is_live(pid) {
                        let _ = Command::new("kill")
                            .args(["-KILL", &pid.to_string()])
                            .stdout(Stdio::null())
                            .stderr(Stdio::null())
                            .status();
                    }
                }
            }
            if let Some(mut child) = self.predecessor.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
            if let Some(mut lifeline) = self.lifeline.take() {
                let mut sink = Vec::new();
                let _ = lifeline.read_to_end(&mut sink);
            }
        }
    }

    fn stderr_text(output: &Output) -> String {
        String::from_utf8_lossy(&output.stderr).into_owned()
    }

    // req: AFC-014, REC-001
    #[test]
    fn f68_release_source_upgrade_rolls_back_on_candidate_failure_and_stop_timeout()
    -> TestResult<()> {
        // Stopped daemon + failing candidate: roll back and remove the stale pid file.
        let failing_candidate = format!("#!/usr/bin/env bash\n# {CANDIDATE_MARKER}\nexit 1\n");
        let stopped = Fixture::new(GRACEFUL, &failing_candidate, CANDIDATE_CLI)?;
        let out = stopped.run_upgrade(&[])?;
        assert!(
            !out.status.success(),
            "failing candidate must cause upgrade to fail"
        );
        assert!(
            stopped.installed_daemon_is_predecessor()?,
            "candidate failure must roll back riffdbd to predecessor"
        );
        assert!(
            !stopped.pid_file().exists(),
            "candidate failure when previously stopped must remove stale riffdbd.pid"
        );
        drop(stopped);

        // Stop timeout, predecessor never exits: roll back, leave the one original
        // predecessor running, never SIGKILL it, and do not start a second one.
        let healthy_candidate = daemon_double(CANDIDATE_MARKER, "candidate", GRACEFUL);
        let mut stubborn = Fixture::new(IGNORES_TERM, &healthy_candidate, CANDIDATE_CLI)?;
        let original = stubborn.start_predecessor()?;
        let out = stubborn.run_upgrade(&[])?;
        let stderr = stderr_text(&out);
        assert!(!out.status.success(), "stop timeout must fail: {stderr}");
        assert_eq!(
            stubborn.pids_with("predecessor", "term-ignored")?,
            vec![original],
            "the script must have reached SIGTERM of the verified predecessor: {stderr}"
        );
        assert!(stubborn.installed_daemon_is_predecessor()?, "{stderr}");
        assert!(stubborn.no_staged_binaries_remain()?, "{stderr}");
        assert_eq!(
            stubborn.live_predecessors()?,
            vec![original],
            "the original predecessor must survive and stay the only one: {stderr}"
        );
        assert_eq!(stubborn.pid_file_pid()?, original);
        assert!(
            stubborn.pids_with("candidate", "start")?.is_empty(),
            "no candidate may start while the predecessor still runs"
        );
        assert!(
            stderr.contains("is still running"),
            "stop timeout with a surviving predecessor needs its own message: {stderr}"
        );
        drop(stubborn);

        // Stop timeout, predecessor finishes shutting down just after the rollback:
        // the service must not be left down behind a stale pid file.
        let mut slow = Fixture::new(EXITS_AFTER_ROLLBACK, &healthy_candidate, CANDIDATE_CLI)?;
        write_exec(
            &slow.state_dir.join("tools/sleep"),
            SLEEP_RELEASES_AFTER_ROLLBACK,
        )?;
        let original = slow.start_predecessor()?;
        let out = slow.run_upgrade(&[])?;
        assert!(
            slow.state_dir.join("released").is_file(),
            "the predecessor must have been released only after the rollback"
        );
        let stderr = stderr_text(&out);
        assert!(!out.status.success(), "stop timeout must fail: {stderr}");
        assert_eq!(
            slow.pids_with("predecessor", "exit")?,
            vec![original],
            "the original predecessor must exit on its own, never by SIGKILL: {stderr}"
        );
        assert!(slow.installed_daemon_is_predecessor()?, "{stderr}");
        assert!(slow.no_staged_binaries_remain()?, "{stderr}");
        let running = slow.live_predecessors()?;
        assert_eq!(
            running.len(),
            1,
            "exactly one predecessor must run from the restored binaries: {stderr}"
        );
        assert_ne!(running[0], original);
        assert_eq!(slow.pid_file_pid()?, running[0], "{stderr}");
        assert!(
            slow.pids_with("candidate", "start")?.is_empty(),
            "the candidate must not be started after a failed stop"
        );
        assert!(
            stderr.contains("restarted the predecessor"),
            "a restarted predecessor needs its own message: {stderr}"
        );
        Ok(())
    }

    // req: AFC-014, REC-001
    #[test]
    fn f68_release_source_upgrade_rolls_back_when_pid_stops_being_riffdbd_after_install()
    -> TestResult<()> {
        let healthy_candidate = daemon_double(CANDIDATE_MARKER, "candidate", GRACEFUL);
        let mut fixture = Fixture::new(
            BECOMES_BYSTANDER,
            &healthy_candidate,
            CANDIDATE_CLI_TRIGGERS_BYSTANDER,
        )?;
        let recycled = fixture.start_predecessor()?;
        let out = fixture.run_upgrade(&[])?;
        let stderr = stderr_text(&out);
        assert!(!out.status.success(), "pid mismatch must fail: {stderr}");
        assert_eq!(
            fixture.pids_with("bystander", "start")?,
            vec![recycled],
            "the pid must have changed identity after the first check: {stderr}"
        );
        assert!(
            fixture.pids_with("bystander", "term")?.is_empty() && pid_is_live(recycled),
            "a pid that is no longer riffdbd must not be signalled: {stderr}"
        );
        assert!(fixture.installed_daemon_is_predecessor()?, "{stderr}");
        assert!(fixture.no_staged_binaries_remain()?, "{stderr}");
        let running = fixture.live_predecessors()?;
        assert_eq!(
            running.len(),
            1,
            "the vanished predecessor must be restarted from the restored binaries: {stderr}"
        );
        assert_ne!(running[0], recycled);
        assert_eq!(fixture.pid_file_pid()?, running[0], "{stderr}");
        assert!(
            fixture.pids_with("candidate", "start")?.is_empty(),
            "the candidate must not be started after a failed stop"
        );
        Ok(())
    }

    // req: AFC-014, REC-001
    #[test]
    fn f68_release_source_upgrade_sigkills_only_the_stuck_candidate() -> TestResult<()> {
        let stuck_candidate = daemon_double(CANDIDATE_MARKER, "candidate", STUCK);
        let mut fixture = Fixture::new(GRACEFUL, &stuck_candidate, CANDIDATE_CLI)?;
        let original = fixture.start_predecessor()?;
        let out = fixture.run_upgrade(&[("RIFFDB_UPGRADE_READY_TIMEOUT_SECS", "1")])?;
        let stderr = stderr_text(&out);
        assert!(!out.status.success(), "stuck candidate must fail: {stderr}");
        assert_eq!(
            fixture.pids_with("predecessor", "term")?,
            vec![original],
            "the predecessor must be stopped with SIGTERM: {stderr}"
        );
        let candidates = fixture.pids_with("candidate", "start")?;
        assert_eq!(candidates.len(), 1, "{stderr}");
        assert_eq!(
            fixture.pids_with("candidate", "term-ignored")?,
            candidates,
            "the stuck candidate must get SIGTERM before SIGKILL: {stderr}"
        );
        assert!(
            !pid_is_live(candidates[0]),
            "a candidate that ignores SIGTERM must be SIGKILLed before rollback: {stderr}"
        );
        assert!(fixture.installed_daemon_is_predecessor()?, "{stderr}");
        assert!(fixture.no_staged_binaries_remain()?, "{stderr}");
        let running = fixture.live_predecessors()?;
        assert_eq!(
            running.len(),
            1,
            "the predecessor must be restarted from the restored binaries: {stderr}"
        );
        assert_ne!(running[0], original);
        assert_eq!(fixture.pid_file_pid()?, running[0], "{stderr}");
        Ok(())
    }

    // req: AFC-014, REC-001
    #[test]
    fn f68_release_source_upgrade_rejects_malformed_timeout_overrides() -> TestResult<()> {
        let healthy_candidate = daemon_double(CANDIDATE_MARKER, "candidate", GRACEFUL);
        for variable in [
            "RIFFDB_UPGRADE_STOP_TIMEOUT_SECS",
            "RIFFDB_UPGRADE_READY_TIMEOUT_SECS",
        ] {
            for value in ["", "0", "abc", "010", "1.5", "-1", " 5"] {
                let fixture = Fixture::new(GRACEFUL, &healthy_candidate, CANDIDATE_CLI)?;
                let out = fixture.run_upgrade(&[(variable, value)])?;
                let stderr = stderr_text(&out);
                assert!(
                    !out.status.success(),
                    "{variable}={value:?} must be rejected: {stderr}"
                );
                assert!(
                    stderr.contains(variable),
                    "the error must name {variable} for value {value:?}: {stderr}"
                );
                assert!(
                    fixture.installed_daemon_is_predecessor()?
                        && fixture.no_staged_binaries_remain()?
                        && fixture.events()?.is_empty(),
                    "{variable}={value:?} must be rejected before anything is installed or started: {stderr}"
                );
            }
        }
        Ok(())
    }

    // req: AFC-014, REC-001
    #[test]
    fn f68_release_source_upgrade_reports_failed_predecessor_restart_and_removes_pid_file()
    -> TestResult<()> {
        // The predecessor stops cleanly, the candidate fails, and the restored
        // predecessor binary then refuses to start: nothing is running, so the
        // pid file must not keep naming a dead process.
        let failing_candidate = format!("#!/usr/bin/env bash\n# {CANDIDATE_MARKER}\nexit 1\n");
        let starts_once = "trap 'log term; exit 0' TERM\nif [[ -e \"$state/started\" ]]; then exit 1; fi\n: >\"$state/started\"\nready\npark\n";
        let mut fixture = Fixture::new(starts_once, &failing_candidate, CANDIDATE_CLI)?;
        let original = fixture.start_predecessor()?;
        let out = fixture.run_upgrade(&[])?;
        let stderr = stderr_text(&out);
        assert!(!out.status.success(), "{stderr}");
        assert_eq!(fixture.pids_with("predecessor", "term")?, vec![original]);
        assert!(fixture.installed_daemon_is_predecessor()?, "{stderr}");
        assert!(fixture.live_predecessors()?.is_empty(), "{stderr}");
        assert!(
            !fixture.pid_file().exists(),
            "a failed predecessor restart must remove the stale pid file: {stderr}"
        );
        assert!(
            stderr.contains("riffdbd is not running"),
            "a failed predecessor restart needs its own message: {stderr}"
        );
        Ok(())
    }
}

/// A live Epoch-1 primary prepared for `riffdb storage upgrade --online`, used by the
/// F-09/F-49 predecessor lock and identity regressions.
struct OnlineUpgradeFixture {
    bins: Binaries,
    certs: TlsMaterial,
    primary: DaemonProcess,
    primary_endpoint: String,
    primary_cfg: PathBuf,
    primary_db: PathBuf,
    upgrade_cred: PathBuf,
}

impl OnlineUpgradeFixture {
    fn start(work: &Path) -> TestResult<Self> {
        Self::start_with(work, false, &[])
    }

    /// `config_from_environment` starts the primary with `RIFFDB_CONFIG` instead of
    /// `--config`; `overrides` are further daemon environment variables.
    fn start_with(
        work: &Path,
        config_from_environment: bool,
        overrides: &[(&str, &Path)],
    ) -> TestResult<Self> {
        let bins = Binaries::resolve(work)?;
        let certs = TlsMaterial::copy_from_fixtures(work)?;
        let primary_port = reserve_loopback_port()?;
        let primary_endpoint = format!("https://127.0.0.1:{primary_port}");
        let primary_dir = work.join("primary");
        fs::create_dir_all(&primary_dir)?;
        fs::set_permissions(&primary_dir, fs::Permissions::from_mode(0o700))?;
        let primary_cfg = write_primary_config(&primary_dir, primary_port, &certs)?;
        let primary_db = primary_dir.join("data/default.redb");

        let mut primary = if config_from_environment || !overrides.is_empty() {
            DaemonProcess::spawn_configured_by_environment(&bins.riffdbd, &primary_cfg, overrides)?
        } else {
            DaemonProcess::spawn(&bins.riffdbd, &primary_cfg, None)?
        };
        primary.wait_ready()?;

        let admin_cred = work.join("admin.credential");
        bootstrap_admin(
            &bins.riffdb,
            work,
            &primary_endpoint,
            &certs.ca_pem,
            &admin_cred,
        )?;
        let contract_file = work.join("contract.riff");
        fs::write(&contract_file, CONTRACT_SOURCE)?;
        let deploy = run_admin_cli_json(
            &bins.riffdb,
            work,
            &primary_endpoint,
            &certs.ca_pem,
            &admin_cred,
            &["contract", "deploy", path_str(&contract_file)?],
        )?;
        assert_eq!(deploy["ok"], true, "{deploy}");
        for idx in 1..=4_u64 {
            execute_upsert(
                &bins.riffdb,
                work,
                &primary_endpoint,
                &certs.ca_pem,
                &admin_cred,
                idx,
            )?;
        }
        let upgrade_cred = work.join("upgrade-operator.credential");
        create_service_capability(
            &bins.riffdb,
            work,
            &primary_endpoint,
            &certs.ca_pem,
            &admin_cred,
            "lock-probe-upgrade-operator",
            &[
                json!({"type": "read_health"}),
                json!({"type": "read_statistics"}),
                json!({"type": "create_capability"}),
                json!({"type": "administer_capabilities"}),
                json!({"type": "replicate_changelog"}),
                json!({"type": "fence_replication_primary"}),
            ],
            &upgrade_cred,
        )?;
        let epoch_1_marker = DurableFormatMarker::new(
            StorageFormatEpoch::new(1).unwrap(),
            REDB_LAYOUT_VERSION,
            DurableFormatReaderVersion::new(1).unwrap(),
            FormatWriter::new(1),
        );
        fs::write(
            durable_format_marker_path(&primary_db),
            encode_durable_format_marker(epoch_1_marker),
        )?;
        Ok(Self {
            bins,
            certs,
            primary,
            primary_endpoint,
            primary_cfg,
            primary_db,
            upgrade_cred,
        })
    }

    fn online_upgrade(&self, work: &Path, predecessor_pid: Option<u32>) -> TestResult<Value> {
        self.online_upgrade_with_backup_root(work, predecessor_pid, None)
    }

    /// `backup_root` sets `RIFFDB_BACKUP_ROOT` in the CLI's environment.
    fn online_upgrade_with_backup_root(
        &self,
        work: &Path,
        predecessor_pid: Option<u32>,
        backup_root: Option<&Path>,
    ) -> TestResult<Value> {
        self.run_online_upgrade(work, predecessor_pid, backup_root, None)
    }

    /// `systemctl_dir` selects `--predecessor-systemd user` with that directory
    /// first on `PATH`.
    fn run_online_upgrade(
        &self,
        work: &Path,
        predecessor_pid: Option<u32>,
        backup_root: Option<&Path>,
        systemctl_dir: Option<&Path>,
    ) -> TestResult<Value> {
        let pid_text = predecessor_pid.map(|pid| pid.to_string());
        let mut args = vec![
            "storage",
            "upgrade",
            "--online",
            "--database-path",
            path_str(&self.primary_db)?,
            "--candidate-binary",
            path_str(&self.bins.riffdbd)?,
            "--server-config",
            path_str(&self.primary_cfg)?,
        ];
        if let Some(pid) = pid_text.as_deref() {
            args.extend_from_slice(&["--predecessor-pid", pid]);
        }
        if systemctl_dir.is_some() {
            args.extend_from_slice(&["--predecessor-systemd", "user"]);
        }
        let mut full = vec![
            "--output",
            "json",
            "--endpoint",
            self.primary_endpoint.as_str(),
            "--tls-trust-root",
            path_str(&self.certs.ca_pem)?,
            "--tls-server-name",
            "127.0.0.1",
            "--database",
            "default",
            "--credential-file",
            path_str(&self.upgrade_cred)?,
        ];
        full.extend_from_slice(&args);
        let mut command = Command::new(&self.bins.riffdb);
        command
            .current_dir(work)
            .args(&full)
            .env_remove("RIFFDB_ENDPOINT")
            .env_remove("RIFFDB_CONFIG")
            .env_remove("RIFFDB_CREDENTIAL_FILE")
            .env_remove("RIFFDB_DATABASE")
            .env_remove("RIFFDB_BACKUP_ROOT");
        if let Some(root) = backup_root {
            command.env("RIFFDB_BACKUP_ROOT", root);
        }
        if let Some(dir) = systemctl_dir {
            let mut search = vec![dir.to_path_buf()];
            search.extend(std::env::split_paths(
                &std::env::var_os("PATH").ok_or_else(|| err("PATH is not set"))?,
            ));
            command.env("PATH", std::env::join_paths(search)?);
        }
        let out = command.output()?;
        serde_json::from_slice(&out.stdout).map_err(|e| {
            err(format!(
                "invalid JSON stdout ({e}): stdout={} stderr={}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            ))
        })
    }

    /// Inode of the configured database path: a swap replaces it, a refusal must not.
    fn database_inode(&self) -> io::Result<u64> {
        use std::os::unix::fs::MetadataExt;
        Ok(fs::metadata(&self.primary_db)?.ino())
    }

    fn retained_predecessor_stores(&self) -> TestResult<Vec<PathBuf>> {
        let data_dir = self
            .primary_db
            .parent()
            .ok_or_else(|| err("database parent missing"))?;
        let mut retained = Vec::new();
        for entry in fs::read_dir(data_dir)? {
            let candidate = entry?
                .path()
                .join("predecessor-retained")
                .join("default.redb");
            if candidate.exists() {
                retained.push(candidate);
            }
        }
        Ok(retained)
    }
}

/// PID of a process that has already exited and been reaped.
fn reaped_process_pid() -> io::Result<u32> {
    let mut child = Command::new("true")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let pid = child.id();
    child.wait()?;
    Ok(pid)
}

/// A live process that is not `riffdbd`. It blocks reading stdin, so SIGTERM kills it
/// (default disposition) while closing stdin lets it exit with status zero.
struct BystanderProcess {
    child: Option<Child>,
}

impl BystanderProcess {
    fn spawn() -> io::Result<Self> {
        let child = Command::new("cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        Ok(Self { child: Some(child) })
    }

    fn pid(&self) -> u32 {
        self.child.as_ref().map_or(0, Child::id)
    }

    /// Closes stdin and reports whether the process exited on its own with status zero,
    /// which is only possible when no signal terminated it first.
    fn finish_unsignalled(mut self) -> io::Result<bool> {
        let Some(mut child) = self.child.take() else {
            return Ok(false);
        };
        drop(child.stdin.take());
        Ok(child.wait()?.success())
    }
}

impl Drop for BystanderProcess {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

// F-09/F-49: the fresh swap path must probe the database lock itself. A stale
// `--predecessor-pid` (already dead) while the real predecessor still holds the
// database lock must refuse the swap instead of renaming files under it.
// req: REP-005, REC-001
#[test]
fn f09_f49_fresh_online_swap_refuses_dead_predecessor_pid_while_database_lock_is_held()
-> TestResult<()> {
    let temp = tempfile::Builder::new()
        .prefix("riffdb-f09-fresh-swap-lock-probe-")
        .tempdir()?;
    let work = temp.path();
    let mut fixture = OnlineUpgradeFixture::start(work)?;
    let inode_before = fixture.database_inode()?;

    let refused = fixture.online_upgrade(work, Some(reaped_process_pid()?))?;
    assert_eq!(refused["ok"], false, "{refused}");
    assert_eq!(
        refused["error"]["code"], "predecessor_still_running",
        "{refused}"
    );
    assert_eq!(
        fixture.database_inode()?,
        inode_before,
        "refused fresh swap must leave the live predecessor database in place"
    );
    assert!(
        fixture.retained_predecessor_stores()?.is_empty(),
        "refused fresh swap must not move predecessor files into a retained directory"
    );

    fixture.primary.stop()?;
    Ok(())
}

// F-09/F-49: the promoted-stopped resume path must verify `--predecessor-pid`
// names a riffdbd before signalling it, and must probe the database lock before
// swapping even when the named pid is already dead.
// req: REP-005, REC-001
#[test]
fn f09_f49_promoted_stopped_resume_verifies_pid_identity_and_probes_database_lock() -> TestResult<()>
{
    let temp = tempfile::Builder::new()
        .prefix("riffdb-f09-resume-swap-lock-probe-")
        .tempdir()?;
    let work = temp.path();
    let mut fixture = OnlineUpgradeFixture::start(work)?;

    // No `--predecessor-pid`: the promoted successor stays in its stage directory.
    let staged = fixture.online_upgrade(work, None)?;
    assert_eq!(staged["ok"], true, "{staged}");
    assert_eq!(staged["result"]["status"], "upgraded_online");
    let inode_before = fixture.database_inode()?;

    // A live process that is not riffdbd must be refused without being signalled.
    let bystander = BystanderProcess::spawn()?;
    let not_riffdbd = fixture.online_upgrade(work, Some(bystander.pid()))?;
    assert_eq!(not_riffdbd["ok"], false, "{not_riffdbd}");
    assert_eq!(
        not_riffdbd["error"]["code"], "predecessor_identity_unverified",
        "{not_riffdbd}"
    );
    assert!(
        bystander.finish_unsignalled()?,
        "a --predecessor-pid that is not riffdbd must never be signalled"
    );
    assert_eq!(fixture.database_inode()?, inode_before);

    // A dead pid counts as stopped, but the live predecessor still holds the lock.
    let refused = fixture.online_upgrade(work, Some(reaped_process_pid()?))?;
    assert_eq!(refused["ok"], false, "{refused}");
    assert_eq!(
        refused["error"]["code"], "predecessor_still_running",
        "{refused}"
    );
    assert_eq!(
        fixture.database_inode()?,
        inode_before,
        "refused resume must leave the live predecessor database in place"
    );
    assert!(
        fixture.retained_predecessor_stores()?.is_empty(),
        "refused resume must not move predecessor files into a retained directory"
    );

    // The real predecessor pid is verified, stopped, and the swap completes.
    let predecessor_pid = fixture
        .primary
        .pid()
        .ok_or_else(|| err("predecessor pid missing"))?;
    let resumed = fixture.online_upgrade(work, Some(predecessor_pid))?;
    assert_eq!(resumed["ok"], true, "{resumed}");
    assert_eq!(resumed["result"]["status"], "upgraded_online");
    assert_ne!(
        fixture.database_inode()?,
        inode_before,
        "verified resume must install the promoted successor"
    );
    assert_eq!(fixture.retained_predecessor_stores()?.len(), 1);
    fixture.primary.reap()?;
    Ok(())
}

// F-09/F-49: a riffdbd configured through `RIFFDB_CONFIG` has no `--config`
// operand; its identity is proven from its environment instead.
// req: REP-005, REC-001
#[cfg(target_os = "linux")]
#[test]
fn f09_f49_predecessor_configured_by_environment_is_verified_and_stopped() -> TestResult<()> {
    let temp = tempfile::Builder::new()
        .prefix("riffdb-f09-env-config-identity-")
        .tempdir()?;
    let work = temp.path();
    let mut fixture = OnlineUpgradeFixture::start_with(work, true, &[])?;
    let inode_before = fixture.database_inode()?;
    let predecessor_pid = fixture
        .primary
        .pid()
        .ok_or_else(|| err("predecessor pid missing"))?;

    let upgraded = fixture.online_upgrade(work, Some(predecessor_pid))?;
    assert_eq!(upgraded["ok"], true, "{upgraded}");
    assert_eq!(upgraded["result"]["status"], "upgraded_online");
    assert_ne!(fixture.database_inode()?, inode_before);
    fixture.primary.reap()?;
    Ok(())
}

// F-09/F-49: the daemon honours `RIFFDB_BACKUP_ROOT`, so its `owner.lock` is not
// under the backup root named by the config file. The CLI must refuse to work
// against the wrong root, and must use the daemon's root when told about it.
// req: REP-005, REC-001
#[cfg(target_os = "linux")]
#[test]
fn f09_f49_online_upgrade_uses_the_backup_root_the_daemon_runs_with() -> TestResult<()> {
    let temp = tempfile::Builder::new()
        .prefix("riffdb-f09-env-backup-root-")
        .tempdir()?;
    let work = temp.path();
    let daemon_backups = work.join("daemon-backups");
    fs::create_dir_all(&daemon_backups)?;
    fs::set_permissions(&daemon_backups, fs::Permissions::from_mode(0o700))?;
    let mut fixture = OnlineUpgradeFixture::start_with(
        work,
        true,
        &[("RIFFDB_BACKUP_ROOT", daemon_backups.as_path())],
    )?;
    assert!(
        daemon_backups.join(".maintenance/owner.lock").is_file(),
        "the daemon must hold its owner lock under RIFFDB_BACKUP_ROOT"
    );
    let inode_before = fixture.database_inode()?;
    let predecessor_pid = fixture
        .primary
        .pid()
        .ok_or_else(|| err("predecessor pid missing"))?;

    // The CLI resolves the config file's backup root; the daemon uses another.
    let mismatch = fixture.online_upgrade(work, Some(predecessor_pid))?;
    assert_eq!(mismatch["ok"], false, "{mismatch}");
    assert_eq!(
        mismatch["error"]["code"], "predecessor_backup_root_mismatch",
        "{mismatch}"
    );
    assert_eq!(fixture.database_inode()?, inode_before);
    let health = run_admin_cli_json(
        &fixture.bins.riffdb,
        work,
        &fixture.primary_endpoint,
        &fixture.certs.ca_pem,
        &fixture.upgrade_cred,
        &["server", "health"],
    )?;
    assert_eq!(
        health["ok"], true,
        "a backup root mismatch must be found before the daemon is fenced or signalled: {health}"
    );

    // A stale pid with the daemon's root: its owner lock is found and held.
    let refused = fixture.online_upgrade_with_backup_root(
        work,
        Some(reaped_process_pid()?),
        Some(&daemon_backups),
    )?;
    assert_eq!(refused["ok"], false, "{refused}");
    assert_eq!(
        refused["error"]["code"], "predecessor_still_running",
        "{refused}"
    );
    assert_eq!(fixture.database_inode()?, inode_before);

    let upgraded = fixture.online_upgrade_with_backup_root(
        work,
        Some(predecessor_pid),
        Some(&daemon_backups),
    )?;
    assert_eq!(upgraded["ok"], true, "{upgraded}");
    assert_ne!(fixture.database_inode()?, inode_before);
    assert!(
        daemon_backups
            .join(".maintenance/replication_promotion")
            .is_dir(),
        "promotion receipts must be installed under the backup root the daemon reads"
    );
    fixture.primary.reap()?;
    Ok(())
}

// F-09/F-49: `--predecessor-systemd` must verify the unit's MainPID like
// `--predecessor-pid`: a unit running with another backup root is not stopped.
// req: REP-005, REC-001
#[cfg(target_os = "linux")]
#[test]
fn f09_f49_systemd_unit_with_another_backup_root_is_refused_before_it_is_stopped() -> TestResult<()>
{
    let temp = tempfile::Builder::new()
        .prefix("riffdb-f09-systemd-backup-root-")
        .tempdir()?;
    let work = temp.path();
    let daemon_backups = work.join("daemon-backups");
    fs::create_dir_all(&daemon_backups)?;
    fs::set_permissions(&daemon_backups, fs::Permissions::from_mode(0o700))?;
    let mut fixture = OnlineUpgradeFixture::start_with(
        work,
        true,
        &[("RIFFDB_BACKUP_ROOT", daemon_backups.as_path())],
    )?;
    let inode_before = fixture.database_inode()?;
    let main_pid = fixture
        .primary
        .pid()
        .ok_or_else(|| err("predecessor pid missing"))?;

    // A `systemctl` that reports the daemon as the unit's MainPID and records,
    // but refuses, any attempt to stop the unit.
    let shim_dir = work.join("systemctl-shim");
    fs::create_dir_all(&shim_dir)?;
    let stop_log = work.join("systemctl-stop.log");
    let shim = shim_dir.join("systemctl");
    fs::write(
        &shim,
        format!(
            "#!/usr/bin/env bash\ncase \"$*\" in\n    *show*MainPID*) echo {main_pid} ;;\n    *is-active*) exit 0 ;;\n    *stop*) echo stop >>{log:?}; exit 1 ;;\nesac\n",
            log = path_str(&stop_log)?
        ),
    )?;
    fs::set_permissions(&shim, fs::Permissions::from_mode(0o755))?;

    let refused = fixture.run_online_upgrade(work, None, None, Some(&shim_dir))?;
    assert_eq!(refused["ok"], false, "{refused}");
    assert_eq!(
        refused["error"]["code"], "predecessor_backup_root_mismatch",
        "{refused}"
    );
    assert!(
        !stop_log.exists(),
        "a unit with another backup root must not be stopped"
    );
    assert_eq!(fixture.database_inode()?, inode_before);
    let health = run_admin_cli_json(
        &fixture.bins.riffdb,
        work,
        &fixture.primary_endpoint,
        &fixture.certs.ca_pem,
        &fixture.upgrade_cred,
        &["server", "health"],
    )?;
    assert_eq!(
        health["ok"], true,
        "the mismatch must be found before the daemon is fenced: {health}"
    );
    fixture.primary.stop()?;
    Ok(())
}

impl OnlineUpgradeFixture {
    fn assert_daemon_still_serves(&self, work: &Path, case: &str) -> TestResult<()> {
        let health = run_admin_cli_json(
            &self.bins.riffdb,
            work,
            &self.primary_endpoint,
            &self.certs.ca_pem,
            &self.upgrade_cred,
            &["server", "health"],
        )?;
        assert_eq!(
            health["ok"], true,
            "{case}: the refusal must leave the predecessor serving: {health}"
        );
        Ok(())
    }
}

// F-09/F-49: `RIFFDB_BACKUP_ROOT` must be absolute, as the daemon requires.
// A relative root is refused before the predecessor is verified, fenced, or
// signalled.
// req: REP-005, REC-001
#[test]
fn f09_f49_relative_backup_root_is_refused_with_backup_root_invalid() -> TestResult<()> {
    let temp = tempfile::Builder::new()
        .prefix("riffdb-f09-relative-backup-root-")
        .tempdir()?;
    let work = temp.path();
    let mut fixture = OnlineUpgradeFixture::start(work)?;
    let inode_before = fixture.database_inode()?;
    let predecessor_pid = fixture
        .primary
        .pid()
        .ok_or_else(|| err("predecessor pid missing"))?;

    let refused = fixture.online_upgrade_with_backup_root(
        work,
        Some(predecessor_pid),
        Some(Path::new("relative-backups")),
    )?;
    assert_eq!(refused["ok"], false, "{refused}");
    assert_eq!(refused["error"]["code"], "backup_root_invalid", "{refused}");
    assert_eq!(fixture.database_inode()?, inode_before);
    assert!(fixture.retained_predecessor_stores()?.is_empty());
    assert!(
        !work.join("relative-backups").exists(),
        "a refused backup root must not be created"
    );
    fixture.assert_daemon_still_serves(work, "backup_root_invalid")?;
    fixture.primary.stop()?;
    Ok(())
}

// F-09/F-49: a swap whose lock state cannot be established is refused
// fail-closed, here because the owner lock is not a lockable file.
// req: REP-005, REC-001
#[test]
fn f09_f49_unverifiable_owner_lock_refuses_the_swap_with_predecessor_lock_probe_failed()
-> TestResult<()> {
    let temp = tempfile::Builder::new()
        .prefix("riffdb-f09-lock-probe-failed-")
        .tempdir()?;
    let work = temp.path();
    let mut fixture = OnlineUpgradeFixture::start(work)?;

    // No `--predecessor-pid`: the promoted successor stays in its stage directory.
    let staged = fixture.online_upgrade(work, None)?;
    assert_eq!(staged["ok"], true, "{staged}");
    assert_eq!(staged["result"]["status"], "upgraded_online");
    fixture.primary.stop()?;
    let inode_before = fixture.database_inode()?;

    // The predecessor is gone, but its owner lock cannot be opened as a file.
    let owner_lock = work.join("primary/backups/.maintenance/owner.lock");
    assert!(
        owner_lock.is_file(),
        "the daemon left its owner lock behind"
    );
    fs::remove_file(&owner_lock)?;
    fs::create_dir(&owner_lock)?;

    let refused = fixture.online_upgrade(work, Some(reaped_process_pid()?))?;
    assert_eq!(refused["ok"], false, "{refused}");
    assert_eq!(
        refused["error"]["code"], "predecessor_lock_probe_failed",
        "{refused}"
    );
    assert_eq!(
        fixture.database_inode()?,
        inode_before,
        "an unverifiable lock must leave the predecessor database in place"
    );
    assert!(
        fixture.retained_predecessor_stores()?.is_empty(),
        "an unverifiable lock must not move predecessor files"
    );
    assert!(
        owner_lock.is_dir(),
        "the refused swap must not replace the owner lock"
    );
    Ok(())
}

// F-09/F-49: an unreadable swap journal of this database blocks the upgrade
// and names its own path; another database's corrupt journal in the same
// directory, which sorts first, does not.
// req: REP-005, REC-001
#[test]
fn f09_f49_corrupt_swap_journal_is_scoped_to_its_database_and_reports_journal_path()
-> TestResult<()> {
    let temp = tempfile::Builder::new()
        .prefix("riffdb-f09-corrupt-swap-journal-")
        .tempdir()?;
    let work = temp.path();
    let mut fixture = OnlineUpgradeFixture::start(work)?;
    let inode_before = fixture.database_inode()?;
    let data_dir = work.join("primary/data");
    let corrupt_stage = |database_file: &str| -> TestResult<PathBuf> {
        let stage = data_dir.join(format!(
            ".riffdb-online-upgrade-{database_file}-0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f"
        ));
        fs::create_dir_all(&stage)?;
        fs::set_permissions(&stage, fs::Permissions::from_mode(0o700))?;
        let journal = stage.join("swap-journal.json");
        write_mode_0600(&journal, b"{not-valid-json")?;
        Ok(journal)
    };
    let other_database_journal = corrupt_stage("aaa.redb")?;
    let own_journal = corrupt_stage("default.redb")?;
    let predecessor_pid = fixture
        .primary
        .pid()
        .ok_or_else(|| err("predecessor pid missing"))?;

    let refused = fixture.online_upgrade(work, Some(predecessor_pid))?;
    assert_eq!(refused["ok"], false, "{refused}");
    assert_eq!(
        refused["error"]["code"], "corrupt_swap_journal",
        "{refused}"
    );
    let reported = refused["error"]["journal_path"].as_str().ok_or_else(|| {
        err(format!(
            "corrupt_swap_journal omitted journal_path: {refused}"
        ))
    })?;
    assert_eq!(
        fs::canonicalize(reported)?,
        fs::canonicalize(&own_journal)?,
        "the error must name this database's journal: {refused}"
    );
    assert_eq!(fs::read(&own_journal)?, b"{not-valid-json");
    assert_eq!(fs::read(&other_database_journal)?, b"{not-valid-json");
    assert_eq!(fixture.database_inode()?, inode_before);
    assert!(fixture.retained_predecessor_stores()?.is_empty());
    fixture.assert_daemon_still_serves(work, "corrupt_swap_journal")?;
    fixture.primary.stop()?;
    Ok(())
}
