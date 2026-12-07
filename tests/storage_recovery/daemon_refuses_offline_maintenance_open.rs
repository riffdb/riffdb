#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon multi-process proof of ADR-0419 decisions 5 and 6: while a live
//! `riffdbd` daemon holds a store under production-default `Standard`
//! durability, a second daemon and every offline maintenance open from a second
//! OS process (capability inventory, compaction, retention status, retention
//! prune, `RedbStore::open`, and raw exclusive or read-only redb engine opens)
//! are refused cleanly without disturbing the live daemon or corrupting the
//! store, while format preflight reads only the marker files. Conversely, while
//! a second process holds an offline status view lock, `riffdbd` refuses to
//! open the store, and once released both offline maintenance and a restarted
//! daemon see every committed command intact.
// req: STO-001, STO-020, REC-001

#[allow(
    dead_code,
    reason = "each journal daemon test uses part of the shared harness"
)]
#[path = "journal_daemon_support.rs"]
mod support;

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};

use riffdb_storage_api::StorageErrorKind;
use riffdb_storage_redb::{
    RedbDurableFormatPreflight, RedbOfflineCapabilityInventory, RedbOfflineCompaction,
    RedbOfflineRetention, RedbStore, preflight_durable_format_path,
};
use support::*;

const CHILD_MODE_ENV: &str = "RIFFDB_TEST_ADR0419_CHILD_MODE";
const CHILD_STORE_ENV: &str = "RIFFDB_TEST_ADR0419_STORE_PATH";
const TEST_NAME: &str = "a_live_daemon_refuses_second_process_offline_maintenance_opens";
const BATCH_COMMANDS: u64 = 16;

fn assert_unavailable<T: std::fmt::Debug>(
    label: &str,
    result: Result<T, riffdb_storage_api::StorageError>,
) -> TestResult<()> {
    match result {
        Ok(value) => Err(failure(format!(
            "{label} unexpectedly succeeded while the daemon held the store: {value:?}"
        ))),
        Err(error) if error.kind() == StorageErrorKind::Unavailable => Ok(()),
        Err(error) => Err(failure(format!(
            "{label} failed with {:?} instead of Unavailable: {error}",
            error.kind()
        ))),
    }
}

fn run_refused_child(store: &Path) -> TestResult<()> {
    let preflight = preflight_durable_format_path(store)
        .map_err(|error| failure(format!("format preflight failed on live store: {error}")))?;
    if preflight != RedbDurableFormatPreflight::OpenCurrent {
        return Err(failure(format!(
            "expected OpenCurrent from marker-only format preflight, got {preflight:?}"
        )));
    }
    assert_unavailable(
        "offline capability inventory",
        RedbOfflineCapabilityInventory::list(store, None, 16, None, None),
    )?;
    assert_unavailable(
        "offline storage compaction",
        RedbOfflineCompaction::bind(store).compact(),
    )?;
    assert_unavailable(
        "offline retention status",
        RedbOfflineRetention::bind(store).status(),
    )?;
    assert_unavailable(
        "offline retention prune",
        RedbOfflineRetention::bind(store).prune_to(1),
    )?;
    assert_unavailable("RedbStore::open", RedbStore::open(store))?;
    match redb::Database::open(store) {
        Err(redb::DatabaseError::DatabaseAlreadyOpen) => {}
        Ok(_) => return Err(failure("raw redb::Database::open unexpectedly succeeded")),
        Err(other) => {
            return Err(failure(format!(
                "raw redb::Database::open returned {other:?} instead of DatabaseAlreadyOpen"
            )));
        }
    }
    match redb::ReadOnlyDatabase::open(store) {
        Err(redb::DatabaseError::DatabaseAlreadyOpen) => {}
        Ok(_) => {
            return Err(failure(
                "raw redb::ReadOnlyDatabase::open unexpectedly succeeded",
            ));
        }
        Err(other) => {
            return Err(failure(format!(
                "raw redb::ReadOnlyDatabase::open returned {other:?} instead of DatabaseAlreadyOpen"
            )));
        }
    }
    Ok(())
}

fn run_quiescent_child(store: &Path) -> TestResult<()> {
    let capabilities = RedbOfflineCapabilityInventory::list(store, None, 16, None, None)?;
    if capabilities.capabilities.is_empty() {
        return Err(failure("quiescent capability inventory returned no items"));
    }
    let retention = RedbOfflineRetention::bind(store).status()?;
    if retention.history_incarnation == 0 {
        return Err(failure("quiescent retention status returned incarnation 0"));
    }
    let compacted = RedbOfflineCompaction::bind(store).compact()?;
    if compacted.history_incarnation != retention.history_incarnation {
        return Err(failure(
            "quiescent compaction reported mismatched incarnation",
        ));
    }
    Ok(())
}

fn run_hold_view_child(store: &Path) -> TestResult<()> {
    let hold = RedbOfflineRetention::bind(store).hold_status_view_for_test()?;
    println!("ADR0419_VIEW_HELD");
    std::io::stdout().flush()?;
    let mut line = String::new();
    let _ = std::io::stdin().read_line(&mut line)?;
    drop(hold);
    Ok(())
}

fn invoke_child(mode: &str, store: &Path) -> TestResult<()> {
    let output = Command::new(std::env::current_exe()?)
        .args(["--exact", TEST_NAME, "--nocapture"])
        .env(CHILD_MODE_ENV, mode)
        .env(CHILD_STORE_ENV, store)
        .output()?;
    if !output.status.success() {
        return Err(failure(format!(
            "second-process {mode} check exited {}: stdout={} stderr={}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        )));
    }
    Ok(())
}

// req: STO-001, STO-020, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_daemon_refuses_second_process_offline_maintenance_opens() -> TestResult<()> {
    if let Ok(mode) = std::env::var(CHILD_MODE_ENV) {
        let store = std::path::PathBuf::from(
            std::env::var_os(CHILD_STORE_ENV).ok_or_else(|| failure("missing child store path"))?,
        );
        return match mode.as_str() {
            "refused_while_live" => run_refused_child(&store),
            "quiescent_after_stop" => run_quiescent_child(&store),
            "hold_status_view" => run_hold_view_child(&store),
            other => Err(failure(format!("unknown child mode {other}"))),
        };
    }

    let mut database = Database::new("daemon-refuses-offline-open", Profile::Standard)?;
    let mut daemon = Daemon::spawn(&database, &[])?;
    let address = match daemon.address() {
        Ok(address) => address,
        Err(error) => {
            let _ = daemon.wait_for_exit(PROCESS_STOP_TIMEOUT);
            return Err(failure(format!(
                "riffdbd did not start: {error}: {}",
                daemon.tail()
            )));
        }
    };
    database.bootstrap_and_deploy(address).await?;

    let mut acknowledged = Vec::new();
    let first = database
        .submit(address, Workload::Create, 0, BATCH_COMMANDS, Refusals::Fail)
        .await?;
    if !first.refusals.is_empty() || u64::try_from(first.acknowledged.len())? != BATCH_COMMANDS {
        return Err(failure(format!(
            "initial writes did not all commit: refusals={:?} acks={}",
            first.refusals,
            first.acknowledged.len()
        )));
    }
    acknowledged.extend(first.acknowledged);
    database.next_command = BATCH_COMMANDS;

    // 1. A second daemon pointed at the same store is refused before engine open.
    let mut second_daemon = Daemon::spawn(&database, &[])?;
    if second_daemon.address().is_ok() {
        drop(second_daemon);
        return Err(failure(
            "a second riffdbd reached readiness on a held store",
        ));
    }
    let second_status = second_daemon.wait_for_exit(PROCESS_STOP_TIMEOUT)?;
    if second_status.success() {
        return Err(failure(
            "a second riffdbd exited 0 instead of refusing a held store",
        ));
    }

    // 2. From a separate OS process, every offline maintenance and engine open
    // is refused cleanly while format preflight reads only the markers.
    invoke_child("refused_while_live", &database.database)?;

    // 3. The live daemon continues committing and serving reads without corruption.
    let second = database
        .submit(
            address,
            Workload::Create,
            BATCH_COMMANDS,
            BATCH_COMMANDS,
            Refusals::Fail,
        )
        .await?;
    if !second.refusals.is_empty() || u64::try_from(second.acknowledged.len())? != BATCH_COMMANDS {
        return Err(failure(format!(
            "post-refusal writes did not all commit: refusals={:?} acks={}",
            second.refusals,
            second.acknowledged.len()
        )));
    }
    acknowledged.extend(second.acknowledged);
    database.next_command = BATCH_COMMANDS * 2;
    database.verify_recovered(address, &acknowledged).await?;
    let _ = daemon.shutdown()?;

    // 4. While a second process holds an offline status view lock, a daemon
    // start is refused; once released, offline maintenance and daemon reopen succeed.
    let mut holder = Command::new(std::env::current_exe()?)
        .args(["--exact", TEST_NAME, "--nocapture"])
        .env(CHILD_MODE_ENV, "hold_status_view")
        .env(CHILD_STORE_ENV, &database.database)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let holder_stdout = holder
        .stdout
        .take()
        .ok_or_else(|| failure("missing holder stdout"))?;
    let mut reader = BufReader::new(holder_stdout);
    let mut held = false;
    let mut line = String::new();
    while reader.read_line(&mut line)? > 0 {
        if line.trim() == "ADR0419_VIEW_HELD" {
            held = true;
            break;
        }
        line.clear();
    }
    if !held {
        let _ = holder.kill();
        let _ = holder.wait();
        return Err(failure("holder child never acquired offline status view"));
    }

    let mut blocked_daemon = Daemon::spawn(&database, &[])?;
    if blocked_daemon.address().is_ok() {
        drop(blocked_daemon);
        let _ = holder.kill();
        let _ = holder.wait();
        return Err(failure(
            "riffdbd reached readiness while a second process held the offline status view",
        ));
    }
    let blocked_status = blocked_daemon.wait_for_exit(PROCESS_STOP_TIMEOUT)?;
    if blocked_status.success() {
        let _ = holder.kill();
        let _ = holder.wait();
        return Err(failure(
            "riffdbd exited 0 instead of refusing an offline-locked store",
        ));
    }

    if let Some(mut stdin) = holder.stdin.take() {
        let _ = writeln!(stdin, "release");
    }
    let holder_status = holder.wait()?;
    if !holder_status.success() {
        return Err(failure(format!(
            "holder child exited non-zero: {holder_status}"
        )));
    }

    invoke_child("quiescent_after_stop", &database.database)?;

    let mut reopened = Daemon::spawn(&database, &[])?;
    let reopened_address = match reopened.address() {
        Ok(address) => address,
        Err(error) => {
            let _ = reopened.wait_for_exit(PROCESS_STOP_TIMEOUT);
            return Err(failure(format!(
                "riffdbd did not reopen after offline maintenance: {error}: {}",
                reopened.tail()
            )));
        }
    };
    database
        .verify_recovered(reopened_address, &acknowledged)
        .await?;
    let _ = reopened.shutdown()?;
    Ok(())
}
