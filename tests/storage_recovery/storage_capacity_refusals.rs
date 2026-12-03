#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof of ADR-0420 decision 8 (OBL-0420-6): a write refused
//! for overlay pressure reaches the SDK as `Overloaded`
//! (`RDB-CAPACITY-0101`) by its own deadline, one refused for exhausted
//! storage as `StorageCapacityExhausted` (`RDB-CAPACITY-0102`), never as
//! `StorageUnavailable`; refusals never stop readiness, each reason writes
//! one redacted, rate-limited `RDB-LOG-0311` line, and every acknowledged
//! write survives. Exhausted storage is injected where the file system
//! reports it: at the redb commit.
// req: TXN-042, REC-001
#[allow(
    dead_code,
    reason = "each journal daemon test uses part of the shared harness"
)]
#[path = "journal_daemon_support.rs"]
mod support;

use std::net::SocketAddr;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use riffdb_client_rust::{CallMetadata, ClientError, GeneratedExecutionError, RiffDbClient};
use riffdb_proto::v1;
use support::*;

const OVERLAY_CEILING_ARM: &str = "RIFFDB_TEST_OVERLAY_CEILING_ARM";
const CHECKPOINT_HOLD: &str = "RIFFDB_TEST_CHECKPOINT_HOLD";
const STORAGE_EXHAUSTED_ARM: &str = "RIFFDB_TEST_STORAGE_EXHAUSTED_ARM";
/// A low scheduled checkpoint trigger, so the armed storage exhaustion is
/// reached by a few ordinary writes.
const SCHEDULED_TRANSITIONS: &str = "8";
/// Overlay refusals: more than the eight consecutive request-scoped audit
/// failures that would stop readiness, which a refusal must never count as.
const OVERLAY_REFUSALS: u64 = 9;
/// Exhausted-storage refusals: more than one, so the log line's
/// once-a-minute limit is observable.
const EXHAUSTED_REFUSALS: u64 = 3;
/// Bound on the writes that may still commit before a refusal is observed.
const MAX_WRITES_BEFORE_REFUSAL: u64 = 256;
/// Each refused write's own request deadline.
const REQUEST_BUDGET: Duration = Duration::from_secs(2);
/// Scheduling slack past the request deadline within which the refusal
/// must have arrived.
const ARRIVAL_SLACK: Duration = Duration::from_secs(2);
const OVERLOADED: &str = "RDB-CAPACITY-0101";
const STORAGE_CAPACITY_EXHAUSTED: &str = "RDB-CAPACITY-0102";
const STORAGE_UNAVAILABLE: &str = "RDB-STORAGE-0101";
const OUTCOME_UNKNOWN: &str = "RDB-UNCERTAIN-0101";
const CAPACITY_EVENT: &str = "RDB-LOG-0311";

// req: TXN-042, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn storage_capacity_refusals_are_typed_and_logged() -> TestResult<()> {
    let mut database = Database::new("storage-capacity-refusals", Profile::Standard)?;
    let overlay_arm = database.root.join("overlay-ceiling.arm");
    let hold = database.root.join("checkpoint.hold");
    let exhausted_arm = database.root.join("storage-exhausted.arm");
    let daemon = Daemon::spawn(
        &database,
        &[
            (OVERLAY_CEILING_ARM, path_str(&overlay_arm)?),
            (CHECKPOINT_HOLD, path_str(&hold)?),
            (STORAGE_EXHAUSTED_ARM, path_str(&exhausted_arm)?),
            (SCHEDULED_CHECKPOINT_TRANSITIONS, SCHEDULED_TRANSITIONS),
        ],
    )?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = database.write(address, 16, false).await?;

    // Overlay pressure: the admission bound drops to zero and every
    // checkpoint that would drain the overlay is held until the test
    // releases it, so each write waits off the writer lease until its own
    // deadline and is then refused as retryable overload.
    make_fifo(&hold)?;
    std::fs::write(&overlay_arm, b"armed")?;
    let refusals = refuse(
        &mut database,
        address,
        &mut acknowledged,
        OVERLAY_REFUSALS,
        true,
    )
    .await?;
    assert_refusals(&refusals, &[OVERLOADED])?;
    // A refusal is not an audit outage: nine of them leave the daemon ready.
    assert_ready(address, &database.authenticated()?).await?;
    std::fs::remove_file(&overlay_arm)?;
    release_checkpoint(&hold)?;
    // The released checkpoint drains the overlay; writes commit again.
    acknowledged.extend(database.write(address, 16, false).await?);

    // Exhausted storage: the next redb commit, a checkpoint's, fails as a
    // full device reports it; every later write is refused for storage
    // capacity, an administration write included.
    std::fs::write(&exhausted_arm, b"armed")?;
    let refusals = refuse(
        &mut database,
        address,
        &mut acknowledged,
        EXHAUSTED_REFUSALS,
        false,
    )
    .await?;
    assert_refusals(&refusals, &[STORAGE_CAPACITY_EXHAUSTED])?;
    let administration = create_capability(address, &database.authenticated()?).await?;
    assert_refusals(&[administration], &[STORAGE_CAPACITY_EXHAUSTED])?;

    let stderr = daemon
        .stderr
        .lock()
        .map(|lines| lines.clone())
        .map_err(|_| failure("stderr lines"))?;
    assert_one_redacted_event(&stderr, "overlay_ceiling", &database)?;
    assert_one_redacted_event(&stderr, "storage_exhausted", &database)?;
    drop(daemon);

    std::fs::remove_file(&exhausted_arm)?;
    restart_and_verify(&mut database, &acknowledged).await
}

/// A direct commit, the control-plane write of a capability creation, that
/// the file system refuses as full is never `StorageUnavailable`: its own
/// outcome is unknown or refused for capacity, and every later write is
/// refused for capacity while the daemon stays ready.
// req: TXN-042, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exhausted_storage_at_a_direct_commit_is_a_capacity_refusal() -> TestResult<()> {
    let mut database = Database::new("storage-capacity-direct", Profile::Standard)?;
    let exhausted_arm = database.root.join("storage-exhausted.arm");
    let daemon = Daemon::spawn(
        &database,
        &[(STORAGE_EXHAUSTED_ARM, path_str(&exhausted_arm)?)],
    )?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = database.write(address, 8, false).await?;
    std::fs::write(&exhausted_arm, b"armed")?;
    let metadata = database.authenticated()?;
    let administration = create_capability(address, &metadata).await?;
    assert_refusals(
        &[administration],
        &[OUTCOME_UNKNOWN, STORAGE_CAPACITY_EXHAUSTED],
    )?;
    let refusals = refuse(
        &mut database,
        address,
        &mut acknowledged,
        EXHAUSTED_REFUSALS,
        false,
    )
    .await?;
    assert_refusals(&refusals, &[STORAGE_CAPACITY_EXHAUSTED])?;
    assert_ready(address, &metadata).await?;
    drop(daemon);
    std::fs::remove_file(&exhausted_arm)?;
    restart_and_verify(&mut database, &acknowledged).await
}

/// Under the `Hardened` profile a command commits synchronously; the full
/// device fails that commit, whose outcome is unknown unless proven not
/// committed, then refused for capacity; every later write is refused for
/// capacity and the daemon keeps serving.
// req: TXN-042, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exhausted_storage_at_a_hardened_commit_is_a_capacity_refusal() -> TestResult<()> {
    let mut database = Database::hardened("storage-capacity-hardened")?;
    let exhausted_arm = database.root.join("storage-exhausted.arm");
    let daemon = Daemon::spawn(
        &database,
        &[(STORAGE_EXHAUSTED_ARM, path_str(&exhausted_arm)?)],
    )?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = database.write(address, 8, false).await?;
    std::fs::write(&exhausted_arm, b"armed")?;
    let refusals = refuse(
        &mut database,
        address,
        &mut acknowledged,
        EXHAUSTED_REFUSALS,
        false,
    )
    .await?;
    // The first refused commit may be reported as an unknown outcome; every
    // refusal after it is the typed capacity refusal.
    let (first, later) = refusals
        .split_first()
        .ok_or_else(|| failure("no refusal"))?;
    assert_refusals(
        std::slice::from_ref(first),
        &[OUTCOME_UNKNOWN, STORAGE_CAPACITY_EXHAUSTED],
    )?;
    assert_refusals(later, &[STORAGE_CAPACITY_EXHAUSTED])?;
    drop(daemon);
    std::fs::remove_file(&exhausted_arm)?;
    restart_and_verify(&mut database, &acknowledged).await
}

/// Acknowledged writes are untouched: a restart without the fixture replays
/// every one of them at its original sequence, and new writes commit.
async fn restart_and_verify(
    database: &mut Database,
    acknowledged: &[Acknowledged],
) -> TestResult<()> {
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, acknowledged).await?;
    let more = database.write(address, 8, false).await?;
    if more.len() != 8 {
        return Err(failure("the restarted daemon refused new writes"));
    }
    daemon.shutdown()?;
    Ok(())
}

/// Submits single writes, each with its own [`REQUEST_BUDGET`] deadline,
/// until `wanted` are refused, and returns each refused write's SDK-visible
/// codes. Every refusal must arrive by its deadline. A `transient` refusal
/// (overlay pressure) may be followed by commits; exhausted storage refuses
/// every later write.
async fn refuse(
    database: &mut Database,
    address: SocketAddr,
    acknowledged: &mut Vec<Acknowledged>,
    wanted: u64,
    transient: bool,
) -> TestResult<Vec<Vec<String>>> {
    let authenticated = database.authenticated()?;
    let mut client = connect(address).await?;
    let mut refusals = Vec::new();
    let mut written = 0;
    while u64::try_from(refusals.len())? < wanted {
        if written >= MAX_WRITES_BEFORE_REFUSAL {
            return Err(failure(format!(
                "no refusal after {written} writes: {refusals:?}"
            )));
        }
        let index = database.next_command;
        database.next_command += 1;
        written += 1;
        let started = Instant::now();
        let metadata = authenticated
            .clone()
            .with_request_deadline(started + REQUEST_BUDGET);
        let submitted = tokio::time::timeout(
            REQUEST_BUDGET + ARRIVAL_SLACK,
            execute(
                &mut client,
                Workload::Create,
                index,
                one_attempt(),
                &metadata,
            ),
        )
        .await
        .map_err(|_| {
            failure(format!(
                "write {index} was neither committed nor refused by its deadline"
            ))
        })?;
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

/// Creates a capability: an administration write through the control plane.
/// Returns the refusal's codes; a creation that succeeds is a failure.
async fn create_capability(
    address: SocketAddr,
    metadata: &CallMetadata,
) -> TestResult<Vec<String>> {
    use v1::capability_permission::Permission;

    let mut client = connect(address).await?;
    let request = v1::CreateCapabilityRequest {
        request_id: request_id()?,
        mode: v1::CapabilityCreateMode::Normal as i32,
        capability_id: request_id()?,
        principal_id: "capacity-reader".to_owned(),
        actor_kind: v1::ActorKind::Service as i32,
        requested_lifetime_seconds: CAPABILITY_LIFETIME_SECONDS,
        audiences: vec![AUDIENCE.to_owned()],
        grant: Some(v1::CapabilityGrant {
            tenant_scope: Some(v1::TenantScope {
                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
            }),
            partition_scope: Some(v1::PartitionScope {
                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
            }),
            permissions: vec![v1::CapabilityPermission {
                permission: Some(Permission::ReadHealth(v1::Unit {})),
            }],
            max_scan_rows: 100,
            ..Default::default()
        }),
    };
    let created = tokio::time::timeout(
        RPC_TIMEOUT,
        client.create_capability(request, &metadata.clone()),
    )
    .await
    .map_err(|_| failure("the capability creation was neither committed nor refused"))?;
    match created {
        Ok(_) => Err(failure("a capability was created on exhausted storage")),
        Err(error) => Ok(client_codes(&error)),
    }
}

async fn assert_ready(address: SocketAddr, metadata: &CallMetadata) -> TestResult<()> {
    let mut client: RiffDbClient = connect(address).await?;
    let health = client
        .health(
            v1::HealthRequest {
                request_id: Some(request_id()?),
            },
            metadata,
        )
        .await?;
    let Some(v1::health_response::Result::Authenticated(health)) = health.result else {
        return Err(failure("authenticated health"));
    };
    if health.status != v1::HealthStatus::Ready as i32 {
        return Err(failure(format!(
            "capacity refusals stopped readiness: {health:?}"
        )));
    }
    Ok(())
}

/// The registry codes an SDK caller can read from a refusal: the
/// application error's code and the public error's.
fn codes(error: &GeneratedExecutionError) -> Vec<String> {
    match error {
        GeneratedExecutionError::Client(client) => client_codes(client),
        other => vec![format!("{other:?}")],
    }
}

fn client_codes(client: &ClientError) -> Vec<String> {
    let mut codes = Vec::new();
    if let ClientError::Application(application) = client {
        codes.push(application.code().as_str().to_owned());
    }
    if let ClientError::OutcomeUnknown(_) = client {
        codes.push(OUTCOME_UNKNOWN.to_owned());
    }
    if let Some(public) = client.public_error() {
        codes.push(
            riffdb_client_rust::ApplicationErrorCode::from_public_kind(public.kind())
                .as_str()
                .to_owned(),
        );
    }
    if codes.is_empty() {
        codes.push(format!("{client:?}"));
    }
    codes
}

fn assert_refusals(refusals: &[Vec<String>], expected: &[&str]) -> TestResult<()> {
    for codes in refusals {
        if codes.iter().any(|code| code == STORAGE_UNAVAILABLE)
            || codes.iter().any(|code| !expected.contains(&code.as_str()))
        {
            return Err(failure(format!(
                "a capacity refusal reached the SDK as {codes:?}, not {expected:?}"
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

/// Creates the named pipe that holds every checkpoint while it exists.
fn make_fifo(path: &Path) -> TestResult<()> {
    let made = Command::new("mkfifo").arg(path).status()?;
    if !made.success() {
        return Err(failure("mkfifo failed"));
    }
    Ok(())
}

/// Releases a held checkpoint and ends the hold: opening the pipe for
/// reading and writing never blocks, admits the checkpoint blocked opening
/// it, and closing it after the unlink ends that checkpoint's read. A
/// checkpoint that starts later finds no pipe.
fn release_checkpoint(hold: &Path) -> TestResult<()> {
    let pipe = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(hold)?;
    std::fs::remove_file(hold)?;
    drop(pipe);
    Ok(())
}

fn path_str(path: &Path) -> TestResult<&str> {
    path.to_str().ok_or_else(|| failure("non-UTF-8 test path"))
}

fn path_text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}
