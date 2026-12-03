#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof of ADR-0420 decision 8 (OBL-0420-6): a write refused
//! for overlay pressure reaches the SDK as `Overloaded`
//! (`RDB-CAPACITY-0101`), one refused for exhausted storage as
//! `StorageCapacityExhausted` (`RDB-CAPACITY-0102`), never as
//! `StorageUnavailable`; each reason writes one redacted, rate-limited
//! `RDB-LOG-0311` line, and every acknowledged write survives.
// req: TXN-042, REC-001
#[allow(
    dead_code,
    reason = "each journal daemon test uses part of the shared harness"
)]
#[path = "journal_daemon_support.rs"]
mod support;

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use riffdb_client_rust::{ClientError, GeneratedExecutionError};
use support::*;

const OVERLAY_CEILING_ARM: &str = "RIFFDB_TEST_OVERLAY_CEILING_ARM";
const STORAGE_EXHAUSTED_ARM: &str = "RIFFDB_TEST_STORAGE_EXHAUSTED_ARM";
/// A low scheduled checkpoint trigger, so the armed storage exhaustion is
/// reached by a few ordinary writes.
const SCHEDULED_TRANSITIONS: &str = "8";
/// Refused writes submitted per reason: more than one, so the log line's
/// once-a-minute limit is observable.
const REFUSALS_PER_REASON: u64 = 3;
/// Bound on the writes that may still commit before a refusal is observed.
const MAX_WRITES_BEFORE_REFUSAL: u64 = 256;
/// Bound on one refused write: the refusal must arrive, not a client timeout.
const REFUSAL_DEADLINE: Duration = Duration::from_secs(30);
const OVERLOADED: &str = "RDB-CAPACITY-0101";
const STORAGE_CAPACITY_EXHAUSTED: &str = "RDB-CAPACITY-0102";
const STORAGE_UNAVAILABLE: &str = "RDB-STORAGE-0101";
const CAPACITY_EVENT: &str = "RDB-LOG-0311";

// req: TXN-042, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn storage_capacity_refusals_are_typed_and_logged() -> TestResult<()> {
    let mut database = Database::new("storage-capacity-refusals", Profile::Standard)?;
    let overlay_arm = database.root.join("overlay-ceiling.arm");
    let exhausted_arm = database.root.join("storage-exhausted.arm");
    let overlay_env = overlay_arm.to_str().ok_or_else(|| failure("arm path"))?;
    let exhausted_env = exhausted_arm.to_str().ok_or_else(|| failure("arm path"))?;
    let daemon = Daemon::spawn(
        &database,
        &[
            (OVERLAY_CEILING_ARM, overlay_env),
            (STORAGE_EXHAUSTED_ARM, exhausted_env),
            (SCHEDULED_CHECKPOINT_TRANSITIONS, SCHEDULED_TRANSITIONS),
        ],
    )?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = database.write(address, 16, false).await?;

    // Overlay pressure: the admission bound drops to zero and the checkpoint
    // that would drain the overlay is held, so each write's bounded wait
    // expires and it is refused as retryable overload.
    std::fs::write(&overlay_arm, b"armed")?;
    let refusals = refuse(&mut database, address, &mut acknowledged, true).await?;
    assert_refusals(&refusals, OVERLOADED)?;
    std::fs::remove_file(&overlay_arm)?;
    // The held checkpoint drains the overlay; writes commit again.
    acknowledged.extend(database.write(address, 16, false).await?);

    // Exhausted storage: the next checkpoint fails as a full device would;
    // every later write is refused for storage capacity.
    std::fs::write(&exhausted_arm, b"armed")?;
    let refusals = refuse(&mut database, address, &mut acknowledged, false).await?;
    assert_refusals(&refusals, STORAGE_CAPACITY_EXHAUSTED)?;

    let stderr = daemon
        .stderr
        .lock()
        .map(|lines| lines.clone())
        .map_err(|_| failure("stderr lines"))?;
    assert_one_redacted_event(&stderr, "overlay_ceiling", &database)?;
    assert_one_redacted_event(&stderr, "storage_exhausted", &database)?;
    drop(daemon);

    // Acknowledged writes are untouched: a restart without the fixture
    // replays every one of them at its original sequence.
    std::fs::remove_file(&exhausted_arm)?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &acknowledged).await?;
    let more = database.write(address, 8, false).await?;
    if more.len() != 8 {
        return Err(failure("the restarted daemon refused new writes"));
    }
    daemon.shutdown()?;
    Ok(())
}

/// Submits single writes until [`REFUSALS_PER_REASON`] are refused and
/// returns each refused write's SDK-visible codes. A `transient` refusal
/// (overlay pressure) may be followed by commits once the overlay drains;
/// exhausted storage refuses every later write.
async fn refuse(
    database: &mut Database,
    address: SocketAddr,
    acknowledged: &mut Vec<Acknowledged>,
    transient: bool,
) -> TestResult<Vec<Vec<String>>> {
    let metadata = database.authenticated()?;
    let mut client = connect(address).await?;
    let mut refusals = Vec::new();
    let mut written = 0;
    while u64::try_from(refusals.len())? < REFUSALS_PER_REASON {
        if written >= MAX_WRITES_BEFORE_REFUSAL {
            return Err(failure(format!(
                "no refusal after {written} writes: {refusals:?}"
            )));
        }
        let index = database.next_command;
        database.next_command += 1;
        written += 1;
        let submitted = tokio::time::timeout(
            REFUSAL_DEADLINE,
            execute(
                &mut client,
                Workload::Create,
                index,
                one_attempt(),
                &metadata,
            ),
        )
        .await
        .map_err(|_| failure(format!("write {index} was neither committed nor refused")))?;
        match submitted {
            Ok((_, commit_sequence)) if refusals.is_empty() || transient => {
                acknowledged.push(Acknowledged {
                    workload: Workload::Create,
                    index,
                    commit_sequence,
                })
            }
            Ok(_) => {
                return Err(failure(format!(
                    "write {index} committed after a capacity refusal"
                )));
            }
            Err(error) => refusals.push(codes(&error)),
        }
    }
    Ok(refusals)
}

/// The registry codes an SDK caller can read from a refusal: the
/// application error's code and the public error's.
fn codes(error: &GeneratedExecutionError) -> Vec<String> {
    let mut codes = Vec::new();
    if let GeneratedExecutionError::Client(client) = error {
        if let ClientError::Application(application) = client {
            codes.push(application.code().as_str().to_owned());
        }
        if let Some(public) = client.public_error() {
            codes.push(
                riffdb_client_rust::ApplicationErrorCode::from_public_kind(public.kind())
                    .as_str()
                    .to_owned(),
            );
        }
    }
    if codes.is_empty() {
        codes.push(format!("{error:?}"));
    }
    codes
}

fn assert_refusals(refusals: &[Vec<String>], expected: &str) -> TestResult<()> {
    for codes in refusals {
        if codes.iter().any(|code| code == STORAGE_UNAVAILABLE)
            || codes.iter().any(|code| code != expected)
        {
            return Err(failure(format!(
                "a capacity refusal reached the SDK as {codes:?}, not {expected}"
            )));
        }
    }
    Ok(())
}

/// Exactly one `RDB-LOG-0311` line names `reason` although several writes
/// were refused for it, and it carries only the database alias and the
/// closed reason: no key, value, path or principal.
fn assert_one_redacted_event(
    stderr: &[String],
    reason: &str,
    database: &Database,
) -> TestResult<()> {
    let records = stderr
        .iter()
        .filter(|line| line.contains(CAPACITY_EVENT))
        .filter(|line| line.contains(&format!("\"reason\":\"{reason}\"")))
        .collect::<Vec<_>>();
    if records.len() != 1 {
        return Err(failure(format!(
            "{} {CAPACITY_EVENT} lines name {reason}: {records:?}",
            records.len()
        )));
    }
    let line = records[0];
    if !line.contains(" WARN ") || !line.contains("[storage]") {
        return Err(failure(format!(
            "{CAPACITY_EVENT} is not a storage warning: {line}"
        )));
    }
    // The attributes object; the request span's correlation follows it.
    let start = line.find('{').ok_or_else(|| failure("no attributes"))?;
    let end = line.rfind('}').ok_or_else(|| failure("no attributes"))?;
    let attributes: serde_json::Value = serde_json::from_str(&line[start..=end])?;
    let keys = attributes
        .as_object()
        .ok_or_else(|| failure("attributes are not an object"))?
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    if keys != ["database_alias", "reason"] {
        return Err(failure(format!("{CAPACITY_EVENT} carries {keys:?}")));
    }
    let token = database.token.as_deref().unwrap_or("no-token");
    for secret in [
        path_text(&database.root),
        "lazy-spare".to_owned(),
        "maintainer".to_owned(),
        token.to_owned(),
    ] {
        if line.contains(&secret) {
            return Err(failure(format!(
                "{CAPACITY_EVENT} discloses {secret}: {line}"
            )));
        }
    }
    Ok(())
}

fn path_text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}
