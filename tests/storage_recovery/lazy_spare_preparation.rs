#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof of ADR-0317 Amendments 1 and 2: a journal spare extent
//! is prepared only once the active extent's checkpoint progress reaches a
//! quarter, is paced to be ready before the rotation that consumes it, and a
//! crash anywhere in a paced preparation loses no acknowledged command. An
//! on-demand rotation never fills a spare under the writer lease, a failed
//! fill refuses one admission instead of fencing the store, and preparation
//! never waits for an in-flight checkpoint to read progress.
// req: STO-032, REC-001, PERF-008

use std::collections::BTreeMap;
use std::error::Error;
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::SocketAddr;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::str;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use riffdb_auth::bootstrap_secret::{
    BootstrapCredential as RetainedBootstrapCredential, SystemEntropy,
    generate_bootstrap_credential, load_bootstrap_credential_file,
};
use riffdb_client_rust::generated::legal_spend::{
    AllocateBudget, Amount, CONTRACT_LINEAGE, CreateBudget,
};
use riffdb_client_rust::{
    ApplicationErrorCode, AttemptBudget, BearerCredential, BootstrapCallMetadata,
    BootstrapCredential as TransportBootstrapCredential, CallMetadata, ClientError,
    GeneratedExecutionError, PublicErrorKind, RiffDbClient, generate_request_id,
};
use riffdb_proto::v1;
use tokio::time::timeout;
use tonic::transport::Endpoint;

const AUDIENCE: &str = "riffdb-grpc-loopback";
const ENVIRONMENT: &str = "lazy-spare-test";
const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const SPARE_CENSUS_PREFIX: &str = "riffdb-journal-spare-census-v1\t";
const CHECKPOINT_CENSUS_PREFIX: &str = "riffdb-writer-checkpoint-census-v1\t";
const FAILPOINT: &str = "RIFFDB_TEST_SPARE_PREPARATION_FAILPOINT";
const SOURCE_DRAIN_LAG: &str = "RIFFDB_TEST_SOURCE_DRAIN_LAG";
const MAX_RETAINED_LINES: usize = 4_096;
const PROCESS_START_TIMEOUT: Duration = Duration::from_secs(120);
const PROCESS_STOP_TIMEOUT: Duration = Duration::from_secs(120);
const PROCESS_KILL_TIMEOUT: Duration = Duration::from_secs(10);
const PROCESS_REAPER_POLL: Duration = Duration::from_millis(10);
const RPC_TIMEOUT: Duration = Duration::from_secs(60);
const BOOTSTRAP_UNIX_MILLISECONDS: u64 = 1_700_000_000_000;
const CAPABILITY_LIFETIME_SECONDS: u32 = 86_400;
const CAPABILITY_KEY_DOCUMENT: &[u8] = b"riffdb-capability-digest-keys-v1\n7:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEY_DOCUMENT: &[u8] = b"riffdb-idempotency-digest-keys-v1\n9:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";
const BUDGET_CONTRACT: &str = include_str!("../../contracts/examples/budget.riff");
/// Concurrent writers. Each owns a connection, so group commit engages.
const WRITERS: usize = 8;
/// Commands per load round, between observations of the extent files.
const ROUND_COMMANDS: u64 = 64;
/// Bound on any one load phase, so a broken threshold fails instead of hanging.
const MAX_LOAD_COMMANDS: u64 = 60_000;
/// A quarter of checkpoint progress, in the census's millionths.
const QUARTER_PROGRESS: u64 = 250_000;
/// Compact extent file: 8 MiB of data behind the 8 KiB dual-slot header.
const COMPACT_EXTENT_FILE_BYTES: u64 = 8 * 1024 * 1024 + 8 * 1024;
/// Compact extents, so rotations come quickly.
const COMPACT_CONFIGURATION: &str = "[maintenance.limits]\nextent_profile = \"compact\"\n";
/// Delivery of emitted events to the daemon's durable local outbox spool, so
/// outbox transitions drain the journal suffix on demand.
const OUTBOX_CONFIGURATION: &str = "[maintenance.outbox]\nkind = \"durable_local\"\n";
/// Commands per load round while an outbox drains beside the writers.
const OUTBOX_ROUND_COMMANDS: u64 = 256;

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Profile {
    Standard,
    Compact,
}

/// One database directory and the credentials that survive its restarts.
struct Database {
    _scratch: riffdb_testkit::scratch::ScratchDir,
    root: PathBuf,
    database: PathBuf,
    configured: bool,
    /// The outbox drains only a suffix past the 256-transition source bound,
    /// as an outbox behind its ordered writers does.
    lagging_outbox: bool,
    token: Option<String>,
    next_command: u64,
    next_allocation: u64,
}

impl Database {
    fn new(label: &str, profile: Profile) -> TestResult<Self> {
        Self::configured(label, profile, false)
    }

    /// A compact database whose emitted events are delivered to the durable
    /// local outbox spool.
    fn with_outbox(label: &str) -> TestResult<Self> {
        Self::configured(label, Profile::Compact, true)
    }

    fn configured(label: &str, profile: Profile, outbox: bool) -> TestResult<Self> {
        let scratch = riffdb_testkit::scratch::ScratchDir::new(label)?;
        let root = scratch.path().to_path_buf();
        write_protected_file(&root.join("capability.keys"), CAPABILITY_KEY_DOCUMENT)?;
        write_protected_file(&root.join("idempotency.keys"), IDEMPOTENCY_KEY_DOCUMENT)?;
        let mut configuration = String::new();
        if profile == Profile::Compact {
            configuration.push_str(COMPACT_CONFIGURATION);
        }
        if outbox {
            configuration.push_str(OUTBOX_CONFIGURATION);
        }
        let configured = !configuration.is_empty();
        if configured {
            write_protected_file(&root.join("riffdbd.toml"), configuration.as_bytes())?;
        }
        Ok(Self {
            _scratch: scratch,
            database: root.join("riffdb.redb"),
            root,
            configured,
            lagging_outbox: outbox,
            token: None,
            next_command: 0,
            next_allocation: 0,
        })
    }

    fn spawn(&self, failpoint: Option<&str>) -> TestResult<Daemon> {
        Daemon::spawn(self, failpoint)
    }

    fn sibling(&self, suffix: &str) -> PathBuf {
        let mut path = self.database.as_os_str().to_os_string();
        path.push(suffix);
        PathBuf::from(path)
    }

    fn spare(&self) -> PathBuf {
        self.sibling(".riffjournal.next")
    }

    fn scratch_spare(&self) -> PathBuf {
        self.sibling(".riffjournal.next.prep")
    }

    /// The extent an in-flight checkpoint covers, until it installs.
    fn checkpoint_extent(&self) -> PathBuf {
        self.sibling(".riffjournal.checkpoint")
    }

    /// Creating this file releases the checkpoint that the
    /// `hold_first_checkpoint` test-fixtures hook holds.
    fn checkpoint_release(&self) -> PathBuf {
        self.sibling(".test-release-checkpoint")
    }

    /// Sealed extents: one per completed rotation.
    fn sealed_extents(&self) -> TestResult<usize> {
        let name = self
            .database
            .file_name()
            .ok_or_else(|| failure("database has no file name"))?
            .to_string_lossy()
            .into_owned();
        let prefix = format!("{name}.riffjournal.sealed.");
        let mut count = 0;
        for entry in std::fs::read_dir(&self.root)? {
            if entry?.file_name().to_string_lossy().starts_with(&prefix) {
                count += 1;
            }
        }
        Ok(count)
    }

    fn assert_no_spare_or_scratch(&self, moment: &str) -> TestResult<()> {
        if self.spare().exists() || self.scratch_spare().exists() {
            return Err(failure(format!(
                "{moment}: a spare ({}) or scratch spare ({}) exists",
                self.spare().exists(),
                self.scratch_spare().exists()
            )));
        }
        Ok(())
    }

    /// The extent files a kill at `point` leaves behind: before publication
    /// only the scratch name exists, partially filled until the header point
    /// and wholly filled at it; after the publishing rename only the spare.
    fn assert_killed_at(&self, point: &str) -> TestResult<()> {
        let scratch = file_length(&self.scratch_spare())?;
        let spare = file_length(&self.spare())?;
        let expected = match point {
            "abort_in_pause" | "abort_between_chunks" => {
                spare.is_none()
                    && scratch
                        .is_some_and(|length| length > 0 && length < COMPACT_EXTENT_FILE_BYTES)
            }
            "abort_before_header" => spare.is_none() && scratch == Some(COMPACT_EXTENT_FILE_BYTES),
            "abort_before_publication_sync" => {
                scratch.is_none() && spare == Some(COMPACT_EXTENT_FILE_BYTES)
            }
            _ => return Err(failure(format!("unknown kill point {point}"))),
        };
        if !expected {
            return Err(failure(format!(
                "the kill left scratch {scratch:?} and spare {spare:?} bytes"
            )));
        }
        Ok(())
    }

    fn authenticated(&self) -> TestResult<CallMetadata> {
        let token = self
            .token
            .as_deref()
            .ok_or_else(|| failure("database was never bootstrapped"))?;
        Ok(CallMetadata::authenticated(BearerCredential::new(token)?))
    }

    async fn bootstrap_and_deploy(&mut self, address: SocketAddr) -> TestResult<Duration> {
        let path = self.root.join("bootstrap.credential");
        let generated = generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS, &SystemEntropy)?;
        write_protected_file(&path, generated.render_document().expose_secret())?;
        drop(generated);
        let retained = load_bootstrap_credential_file(&path)?;
        let token = str::from_utf8(retained.token().expose_secret())?.to_owned();
        let mut client = connect(address).await?;
        let started = Instant::now();
        rpc(
            "bootstrap capability creation",
            client.create_bootstrap_capability(
                bootstrap_request(&retained)?,
                &BootstrapCallMetadata::new(TransportBootstrapCredential::new(&token)?),
            ),
        )
        .await?;
        let authenticated = CallMetadata::authenticated(BearerCredential::new(&token)?);
        let deployment = rpc(
            "contract deployment",
            client.deploy_contract(
                v1::DeployContractRequest {
                    request_id: request_id()?,
                    source: BUDGET_CONTRACT.to_owned(),
                    expected_active_version: None,
                    expected_active_bundle_hash: Vec::new(),
                    expected_candidate_bundle_hash: Vec::new(),
                    retire_serving_versions_before: None,
                },
                &authenticated,
            ),
        )
        .await?;
        let elapsed = started.elapsed();
        if !matches!(
            deployment.result,
            Some(v1::deploy_contract_response::Result::Activated(_))
        ) {
            return Err(failure("fresh contract deployment did not activate"));
        }
        self.token = Some(token);
        Ok(elapsed)
    }

    /// Writes `count` new budgets with [`WRITERS`] concurrent clients and
    /// returns those acknowledged. With `tolerate_failure`, a refused or lost
    /// command ends that writer instead of failing the test (the daemon is
    /// expected to die mid-load).
    async fn write(
        &mut self,
        address: SocketAddr,
        count: u64,
        tolerate_failure: bool,
    ) -> TestResult<Vec<Acknowledged>> {
        let first = self.next_command;
        self.next_command += count;
        let mode = if tolerate_failure {
            Refusals::EndWriter
        } else {
            Refusals::Fail
        };
        Ok(self
            .submit(address, Workload::Create, first, count, mode)
            .await?
            .acknowledged)
    }

    /// Allocates from the [`WRITERS`] budgets created first, one budget per
    /// writer so no two writers conflict. Each allocation emits an event the
    /// outbox delivers.
    async fn allocate(&mut self, address: SocketAddr, count: u64) -> TestResult<Vec<Acknowledged>> {
        let first = self.next_allocation;
        self.next_allocation += count;
        Ok(self
            .submit(address, Workload::Allocate, first, count, Refusals::Fail)
            .await?
            .acknowledged)
    }

    /// Writes `count` new budgets, retrying each refused command with its
    /// own idempotency key until it commits, and returns every refusal seen.
    async fn write_retrying_refusals(
        &mut self,
        address: SocketAddr,
        count: u64,
    ) -> TestResult<Submitted> {
        let first = self.next_command;
        self.next_command += count;
        self.submit(address, Workload::Create, first, count, Refusals::Retry)
            .await
    }

    async fn submit(
        &self,
        address: SocketAddr,
        workload: Workload,
        first: u64,
        count: u64,
        refusals: Refusals,
    ) -> TestResult<Submitted> {
        let metadata = self.authenticated()?;
        let mut tasks = Vec::with_capacity(WRITERS);
        for writer in 0..WRITERS {
            let metadata = metadata.clone();
            tasks.push(tokio::spawn(async move {
                let mut submitted = Submitted::default();
                let mut client = match connect(address).await {
                    Ok(client) => client,
                    Err(_) if refusals == Refusals::EndWriter => return Ok(submitted),
                    Err(error) => return Err(error),
                };
                let mut index = first + u64::try_from(writer).unwrap_or(0);
                while index < first + count {
                    match timeout(
                        RPC_TIMEOUT,
                        execute(&mut client, workload, index, one_attempt(), &metadata),
                    )
                    .await
                    {
                        Ok(Ok((status, commit_sequence))) => {
                            if status
                                != v1::execute_command_response::CompletionStatus::Committed as i32
                            {
                                return Err(failure(format!(
                                    "new {workload:?} command {index} completed as {status}"
                                )));
                            }
                            submitted.acknowledged.push(Acknowledged {
                                workload,
                                index,
                                commit_sequence,
                            });
                        }
                        Ok(Err(_)) if refusals == Refusals::EndWriter => break,
                        Ok(Err(error)) if refusals == Refusals::Retry => {
                            // A refused command was never accepted: its
                            // retry under the same key must commit it afresh,
                            // not replay it.
                            submitted.refusals.push(refusal_kind(&error));
                            if submitted.refusals.len() > 64 {
                                return Err(failure(format!(
                                    "the store kept refusing: {:?}",
                                    submitted.refusals
                                )));
                            }
                            continue;
                        }
                        Ok(Err(error)) => {
                            return Err(failure(format!(
                                "{workload:?} command {index} failed: {error:?}"
                            )));
                        }
                        Err(_) if refusals == Refusals::EndWriter => break,
                        Err(_) => return Err(failure(format!("command {index} timed out"))),
                    }
                    index += u64::try_from(WRITERS).unwrap_or(1);
                }
                Ok::<_, Box<dyn Error + Send + Sync>>(submitted)
            }));
        }
        let mut submitted = Submitted::default();
        for task in tasks {
            let writer = task.await??;
            submitted.acknowledged.extend(writer.acknowledged);
            submitted.refusals.extend(writer.refusals);
        }
        submitted
            .acknowledged
            .sort_by_key(|entry| (entry.workload, entry.index));
        Ok(submitted)
    }

    /// Every acknowledged command replays its original durable result.
    async fn verify_recovered(
        &self,
        address: SocketAddr,
        acknowledged: &[Acknowledged],
    ) -> TestResult<()> {
        let metadata = self.authenticated()?;
        let chunks = acknowledged.chunks(acknowledged.len().div_ceil(WRITERS).max(1));
        let mut tasks = Vec::new();
        for chunk in chunks {
            let chunk = chunk.to_vec();
            let metadata = metadata.clone();
            let mut client = connect(address).await?;
            tasks.push(tokio::spawn(async move {
                for entry in chunk {
                    let (status, commit_sequence) = rpc(
                        "acknowledged command replay",
                        execute(&mut client, entry.workload, entry.index, retries(), &metadata),
                    )
                    .await?;
                    if status != v1::execute_command_response::CompletionStatus::Replayed as i32
                        || commit_sequence != entry.commit_sequence
                    {
                        return Err(failure(format!(
                            "acknowledged {:?} command {} at sequence {} was lost: it completed as {status} at {commit_sequence}",
                            entry.workload, entry.index, entry.commit_sequence,
                        )));
                    }
                }
                Ok::<(), Box<dyn Error + Send + Sync>>(())
            }));
        }
        for task in tasks {
            task.await??;
        }
        Ok(())
    }

    /// Loads until `done` holds, observing between rounds.
    async fn load_until(
        &mut self,
        address: SocketAddr,
        mut done: impl FnMut(&Self) -> TestResult<bool>,
        acknowledged: &mut Vec<Acknowledged>,
    ) -> TestResult<()> {
        let mut written = 0;
        while !done(self)? {
            if written >= MAX_LOAD_COMMANDS {
                return Err(failure(format!(
                    "condition not reached after {written} commands"
                )));
            }
            acknowledged.extend(self.write(address, ROUND_COMMANDS, false).await?);
            written += ROUND_COMMANDS;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Workload {
    /// `CreateBudget`, one new budget per index.
    Create,
    /// `AllocateBudget` from the budget of the writer's own index class.
    Allocate,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Refusals {
    /// Any failure fails the test.
    Fail,
    /// A failure ends that writer (the daemon is expected to die).
    EndWriter,
    /// A failure is recorded and the same command retried.
    Retry,
}

#[derive(Clone, Copy, Debug)]
struct Acknowledged {
    workload: Workload,
    index: u64,
    commit_sequence: u64,
}

#[derive(Debug, Default)]
struct Submitted {
    acknowledged: Vec<Acknowledged>,
    /// Each refused submission.
    refusals: Vec<Refusal>,
}

/// How a one-attempt submission was refused.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Refusal {
    /// The server's typed retryable storage refusal, as a public error or as
    /// the generated command's application error.
    StorageUnavailable,
    /// The server's refusal carried commit uncertainty, so the SDK reports
    /// the outcome as unknown: the defect a failed fill must never produce.
    OutcomeUnknown,
    /// Anything else.
    Other(String),
}

fn budget(index: u64) -> CreateBudget {
    let mut organization_id = [0x5c_u8; 16];
    organization_id[..8].copy_from_slice(&index.to_be_bytes());
    CreateBudget {
        idempotency_key: format!("lazy-spare-{index}"),
        organization_id,
        fiscal_year: 2027,
        approved_amount: Amount::from_minor_units(10_000)
            .expect("the fixed amount fits the generated decimal"),
    }
}

/// One cent from budget `index % WRITERS`, which [`budget`] created first.
fn allocation(index: u64) -> AllocateBudget {
    let mut organization_id = [0x5c_u8; 16];
    organization_id[..8].copy_from_slice(&(index % WRITERS as u64).to_be_bytes());
    let mut matter_id = [0x3a_u8; 16];
    matter_id[..8].copy_from_slice(&index.to_be_bytes());
    AllocateBudget {
        idempotency_key: format!("lazy-spare-allocation-{index}"),
        organization_id,
        fiscal_year: 2027,
        matter_id,
        amount: Amount::from_minor_units(1).expect("one cent fits the generated decimal"),
    }
}

/// Submits one command and returns its completion status and sequence.
async fn execute(
    client: &mut RiffDbClient,
    workload: Workload,
    index: u64,
    attempts: AttemptBudget,
    metadata: &CallMetadata,
) -> Result<(i32, u64), GeneratedExecutionError> {
    let response = match workload {
        Workload::Create => client
            .execute_generated(&budget(index), attempts, metadata)
            .await?
            .response()
            .clone(),
        Workload::Allocate => client
            .execute_generated(&allocation(index), attempts, metadata)
            .await?
            .response()
            .clone(),
    };
    Ok((response.status, response.commit_sequence))
}

fn refusal_kind(error: &GeneratedExecutionError) -> Refusal {
    match error {
        GeneratedExecutionError::Client(ClientError::OutcomeUnknown(_)) => Refusal::OutcomeUnknown,
        GeneratedExecutionError::Client(ClientError::Application(application))
            if application.code() == ApplicationErrorCode::StorageUnavailable =>
        {
            Refusal::StorageUnavailable
        }
        GeneratedExecutionError::Client(client)
            if client
                .public_error()
                .is_some_and(|public| public.kind() == PublicErrorKind::StorageUnavailable) =>
        {
            Refusal::StorageUnavailable
        }
        _ => Refusal::Other(format!("{error:?}")),
    }
}

/// The spare census a graceful shutdown emitted.
#[derive(Debug)]
struct SpareCensus {
    values: BTreeMap<String, u64>,
}

impl SpareCensus {
    fn parse(lines: &[String]) -> TestResult<Self> {
        let line = lines
            .iter()
            .rev()
            .find_map(|line| line.strip_prefix(SPARE_CENSUS_PREFIX))
            .ok_or_else(|| failure("shutdown emitted no journal spare census"))?;
        let mut values = BTreeMap::new();
        for field in line.split('\t') {
            let (name, value) = field
                .split_once('=')
                .ok_or_else(|| failure(format!("malformed spare census field {field}")))?;
            values.insert(name.to_owned(), value.parse()?);
        }
        Ok(Self { values })
    }

    fn get(&self, name: &str) -> TestResult<u64> {
        self.values
            .get(name)
            .copied()
            .ok_or_else(|| failure(format!("spare census has no {name}: {self:?}")))
    }
}

/// Asynchronous checkpoint (rotation) starts from the stdout census.
fn checkpoint_starts(stdout: &[String]) -> TestResult<u64> {
    let line = stdout
        .iter()
        .rev()
        .find_map(|line| line.strip_prefix(CHECKPOINT_CENSUS_PREFIX))
        .ok_or_else(|| failure("shutdown emitted no checkpoint census"))?;
    Ok(line
        .split(',')
        .next()
        .ok_or_else(|| failure("empty checkpoint census"))?
        .parse()?)
}

// req: STO-032, REC-001, PERF-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fresh_database_first_deploy_prepares_no_spare_extent() -> TestResult<()> {
    let mut database = Database::new("lazy-spare-first-deploy", Profile::Standard)?;

    // Bootstrap and the first deploy write a few dozen transitions, far below
    // a quarter of checkpoint progress: nothing is zero-filled.
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    database.assert_no_spare_or_scratch("after the first deploy")?;
    let (stdout, stderr) = daemon.shutdown()?;
    database.assert_no_spare_or_scratch("after a clean close")?;
    let census = SpareCensus::parse(&stderr)?;
    if census.get("started")? != 0 || census.get("maintenance_jobs")? != 0 {
        return Err(failure(format!(
            "bootstrap and the first deploy entered extent maintenance: {census:?}"
        )));
    }
    if checkpoint_starts(&stdout)? != 0 {
        return Err(failure("the first deploy rotated the journal"));
    }

    // Load past a quarter of checkpoint progress publishes a spare before
    // the rotation that will consume it.
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.assert_no_spare_or_scratch("after reopening")?;
    let mut acknowledged = Vec::new();
    database
        .load_until(
            address,
            |database| Ok(database.spare().is_file()),
            &mut acknowledged,
        )
        .await?;
    if database.sealed_extents()? != 0 {
        return Err(failure(
            "the journal rotated before the spare was published",
        ));
    }
    database.verify_recovered(address, &acknowledged).await?;
    let (stdout, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    if census.get("started")? != 1
        || census.get("prepared")? != 1
        || census.get("rotation_waits")? != 0
        || census.get("min_start_progress_ppm")? < QUARTER_PROGRESS
    {
        return Err(failure(format!(
            "load past a quarter did not prepare exactly one spare at the threshold: {census:?}"
        )));
    }
    if checkpoint_starts(&stdout)? != 0 {
        return Err(failure("the journal rotated before the spare was used"));
    }
    Ok(())
}

// req: STO-032, REC-001, PERF-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sustained_writes_never_rotate_onto_an_unprepared_spare() -> TestResult<()> {
    // At the test clients' maximum rate, through at least four rotations,
    // every rotation consumes a published spare.
    let mut database = Database::new("lazy-spare-sustained", Profile::Compact)?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = Vec::new();
    database
        .load_until(
            address,
            |database| Ok(database.sealed_extents()? >= 5),
            &mut acknowledged,
        )
        .await?;
    let (stdout, stderr) = daemon.shutdown()?;
    let rotations = checkpoint_starts(&stdout)?;
    let census = SpareCensus::parse(&stderr)?;
    if rotations < 4
        || census.get("rotation_waits")? != 0
        || census.get("prepared")? < 4
        || census.get("min_start_progress_ppm")? < QUARTER_PROGRESS
    {
        return Err(failure(format!(
            "{rotations} rotations did not all consume a published spare: {census:?}"
        )));
    }

    // Control: the first preparation is held at a test-fixtures hook, so the
    // first rotation finds no spare, completes one synchronously, and counts
    // one wait. No acknowledged command is lost.
    let mut database = Database::new("lazy-spare-held", Profile::Compact)?;
    let daemon = database.spawn(Some("hold_first"))?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = Vec::new();
    database
        .load_until(
            address,
            |database| Ok(database.sealed_extents()? >= 2),
            &mut acknowledged,
        )
        .await?;
    let (stdout, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    if checkpoint_starts(&stdout)? < 2 || census.get("rotation_waits")? != 1 {
        return Err(failure(format!(
            "a held preparation did not make exactly one rotation wait: {census:?}"
        )));
    }
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &acknowledged).await?;
    daemon.shutdown()?;
    Ok(())
}

// req: STO-032, REC-001, PERF-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crash_during_paced_spare_preparation_recovers_and_reprepares_at_threshold()
-> TestResult<()> {
    for point in [
        "abort_in_pause",
        "abort_between_chunks",
        "abort_before_header",
        "abort_before_publication_sync",
    ] {
        crash_at(point)
            .await
            .map_err(|error| failure(format!("{point}: {error}")))?;
    }
    Ok(())
}

async fn crash_at(point: &str) -> TestResult<()> {
    let mut database = Database::new("lazy-spare-crash", Profile::Compact)?;
    let mut daemon = database.spawn(Some(point))?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    // Load until the armed preparation kills the process.
    let mut acknowledged = Vec::new();
    let mut written = 0;
    while !daemon.exited() {
        if written >= MAX_LOAD_COMMANDS {
            return Err(failure(
                "the armed preparation never reached its kill point",
            ));
        }
        acknowledged.extend(database.write(address, ROUND_COMMANDS, true).await?);
        written += ROUND_COMMANDS;
    }
    let status = daemon.wait_for_exit(PROCESS_STOP_TIMEOUT)?;
    if status.success() {
        return Err(failure(
            "the daemon exited cleanly instead of at its kill point",
        ));
    }
    if acknowledged.is_empty() {
        return Err(failure("no command was acknowledged before the crash"));
    }
    database.assert_killed_at(point)?;

    for reopen in 1..=2 {
        let daemon = database.spawn(None)?;
        let address = daemon.address()?;
        // Recovery deletes any scratch or spare before the writer opens, and
        // the next preparation waits for the threshold again.
        database.assert_no_spare_or_scratch(&format!("reopen {reopen} before writes"))?;
        database.verify_recovered(address, &acknowledged).await?;
        database
            .load_until(
                address,
                |database| Ok(database.spare().is_file()),
                &mut acknowledged,
            )
            .await?;
        database.verify_recovered(address, &acknowledged).await?;
        let (_, stderr) = daemon.shutdown()?;
        let census = SpareCensus::parse(&stderr)?;
        if census.get("started")? == 0 || census.get("min_start_progress_ppm")? < QUARTER_PROGRESS {
            return Err(failure(format!(
                "reopen {reopen} prepared below a quarter of checkpoint progress: {census:?}"
            )));
        }
    }
    Ok(())
}

/// Every rotation that completed a spare on its own path waited; for each
/// trigger the count must be zero.
fn assert_no_rotation_waited(census: &SpareCensus, moment: &str) -> TestResult<()> {
    if census.get("rotation_waits")? != 0 {
        return Err(failure(format!(
            "{moment}: a rotation filled a spare under the writer lease: {census:?}"
        )));
    }
    for trigger in ["waits_ceiling", "waits_reanchor", "waits_on_demand"] {
        if census.get(trigger)? != 0 {
            return Err(failure(format!(
                "{moment}: {trigger} is not zero: {census:?}"
            )));
        }
    }
    Ok(())
}

/// The client side of one failed fill: at least one refused submission, each
/// a typed retryable storage refusal, never an unknown outcome. Every
/// refused command then committed afresh under its own key.
fn assert_retryable_refusals(refusals: &[Refusal]) -> TestResult<()> {
    if refusals.is_empty() {
        return Err(failure("the failed fill refused no admission"));
    }
    if let Some(refusal) = refusals
        .iter()
        .find(|refusal| **refusal != Refusal::StorageUnavailable)
    {
        return Err(failure(format!(
            "a failed fill was refused as {refusal:?}, not a retryable storage refusal: \
             {refusals:?}"
        )));
    }
    Ok(())
}

// req: STO-032, REC-001, PERF-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbox_load_never_fills_a_spare_under_the_writer_lease() -> TestResult<()> {
    // Each allocation emits an event the outbox delivers. An outbox
    // transition drains at most 256 suffix transitions under the writer
    // lease, so while it runs the store rotates on demand about every 256
    // ordered transitions, far below a quarter of checkpoint progress.
    let mut database = Database::with_outbox("lazy-spare-outbox")?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = database.write(address, WRITERS as u64, false).await?;
    let mut written = 0;
    while database.sealed_extents()? < 5 {
        if written >= MAX_LOAD_COMMANDS {
            return Err(failure(format!(
                "five rotations not reached after {written} allocations"
            )));
        }
        acknowledged.extend(database.allocate(address, OUTBOX_ROUND_COMMANDS).await?);
        written += OUTBOX_ROUND_COMMANDS;
    }
    database.verify_recovered(address, &acknowledged).await?;
    let (stdout, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    // No rotation, of any trigger, completed a spare under the lease: every
    // one consumed a published spare, so no ordered admission queued behind
    // a fill.
    assert_no_rotation_waited(&census, "outbox load")?;
    let on_demand = census.get("on_demand_rotations")?;
    if on_demand < 4
        || checkpoint_starts(&stdout)? < on_demand
        || census.get("prepared")? < on_demand
        || census.get("fill_refusals")? != 0
    {
        return Err(failure(format!(
            "the outbox did not rotate on demand onto published spares: {census:?}"
        )));
    }
    // Deferrals are counted, whether or not a preparation was still running
    // when its rotation came.
    census.get("on_demand_deferrals")?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &acknowledged).await?;
    daemon.shutdown()?;
    Ok(())
}

// req: STO-032, REC-001, PERF-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_spare_fill_refuses_one_admission_and_keeps_serving() -> TestResult<()> {
    // In line: the threshold preparation is held until a ceiling-driven
    // rotation needs it, then fails, and the rotation's own unpaced fill
    // fails once too. The rotation refuses that one admission with a typed
    // retryable error; the store is not fenced.
    let mut database = Database::new("lazy-spare-inline-failure", Profile::Compact)?;
    let daemon = database.spawn(Some("hold_first_fail_inline"))?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = Vec::new();
    let mut refusals = Vec::new();
    let mut written = 0;
    while database.sealed_extents()? < 2 {
        if written >= MAX_LOAD_COMMANDS {
            return Err(failure(format!(
                "two rotations not reached after {written} commands: {refusals:?}"
            )));
        }
        let submitted = database
            .write_retrying_refusals(address, ROUND_COMMANDS)
            .await?;
        acknowledged.extend(submitted.acknowledged);
        refusals.extend(submitted.refusals);
        written += ROUND_COMMANDS;
    }
    assert_retryable_refusals(&refusals)?;
    // Reads still serve: every acknowledged command replays without reopen.
    database.verify_recovered(address, &acknowledged).await?;
    let (_, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    if census.get("fill_refusals")? != 1
        || census.get("failed")? < 2
        || census.get("prepared")? < 1
        || census.get("waits_ceiling")? < 1
    {
        return Err(failure(format!(
            "an in-line fill failure did not refuse exactly one admission: {census:?}"
        )));
    }
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &acknowledged).await?;
    daemon.shutdown()?;

    // Awaited: the first on-demand rotation defers to a preparation that
    // fails. The outbox admission waiting for it is refused, ordered writes
    // never are, and the next outbox admission prepares a spare afresh.
    let mut database = Database::with_outbox("lazy-spare-awaited-failure")?;
    let daemon = database.spawn(Some("fail_first_awaited"))?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = database.write(address, WRITERS as u64, false).await?;
    let mut written = 0;
    while database.sealed_extents()? < 3 {
        if written >= MAX_LOAD_COMMANDS {
            return Err(failure(format!(
                "three rotations not reached after {written} allocations"
            )));
        }
        acknowledged.extend(database.allocate(address, OUTBOX_ROUND_COMMANDS).await?);
        written += OUTBOX_ROUND_COMMANDS;
    }
    database.verify_recovered(address, &acknowledged).await?;
    let (_, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    assert_no_rotation_waited(&census, "awaited failure")?;
    if census.get("fill_refusals")? != 1
        || census.get("failed")? < 1
        || census.get("on_demand_rotations")? < 2
    {
        return Err(failure(format!(
            "an awaited fill failure did not refuse exactly one admission: {census:?}"
        )));
    }
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &acknowledged).await?;
    daemon.shutdown()?;
    Ok(())
}

// req: STO-032, REC-001, PERF-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_progress_never_delays_spare_preparation() -> TestResult<()> {
    // The first checkpoint is held at a test-fixtures hook, so its extent
    // stays at the checkpoint name until the test releases it.
    let mut database = Database::new("lazy-spare-stale-progress", Profile::Compact)?;
    let daemon = database.spawn(Some("hold_first_checkpoint"))?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = Vec::new();
    let mut to_rotation = 0;
    while !database.checkpoint_extent().is_file() {
        if to_rotation >= MAX_LOAD_COMMANDS {
            return Err(failure("the first rotation never came"));
        }
        acknowledged.extend(database.write(address, ROUND_COMMANDS, false).await?);
        to_rotation += ROUND_COMMANDS;
    }
    // Writes now fill the new active extent while the checkpoint is in
    // flight. Past a quarter of its progress, and well before its ceiling,
    // preparation must start without waiting for the checkpoint.
    let bound = to_rotation * 3 / 4;
    let mut written = 0;
    while !database.spare().exists() && !database.scratch_spare().exists() {
        if !database.checkpoint_extent().is_file() {
            return Err(failure("the held checkpoint installed"));
        }
        if written >= bound {
            return Err(failure(format!(
                "no preparation started in {written} commands (three quarters of the \
                 {to_rotation} that rotated) while the checkpoint was held"
            )));
        }
        acknowledged.extend(database.write(address, ROUND_COMMANDS, false).await?);
        written += ROUND_COMMANDS;
    }
    if !database.checkpoint_extent().is_file() {
        return Err(failure(
            "preparation started only once the checkpoint was no longer held",
        ));
    }
    write_protected_file(&database.checkpoint_release(), b"release\n")?;
    database
        .load_until(
            address,
            |database| Ok(database.sealed_extents()? >= 1),
            &mut acknowledged,
        )
        .await?;
    database.verify_recovered(address, &acknowledged).await?;
    let (_, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    if census.get("started")? < 2 || census.get("min_start_progress_ppm")? < QUARTER_PROGRESS {
        return Err(failure(format!(
            "preparation started below a quarter of progress: {census:?}"
        )));
    }
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &acknowledged).await?;
    daemon.shutdown()?;
    Ok(())
}

async fn rpc<T, E: std::fmt::Debug>(
    label: &str,
    future: impl Future<Output = Result<T, E>>,
) -> TestResult<T> {
    match timeout(RPC_TIMEOUT, future).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => Err(failure(format!("{label} failed: {error:?}"))),
        Err(_) => Err(failure(format!("{label} exceeded its deadline"))),
    }
}

async fn connect(address: SocketAddr) -> TestResult<RiffDbClient> {
    let endpoint = Endpoint::from_shared(format!("http://{address}"))?
        .connect_timeout(RPC_TIMEOUT)
        .timeout(RPC_TIMEOUT);
    rpc("gRPC connection", RiffDbClient::connect(endpoint)).await
}

fn bootstrap_request(
    credential: &RetainedBootstrapCredential,
) -> TestResult<v1::CreateCapabilityRequest> {
    use v1::capability_permission::Permission;

    let scoped = |stable_id| v1::LineageScopedStableId {
        contract_lineage: CONTRACT_LINEAGE.to_owned(),
        stable_id,
    };
    Ok(v1::CreateCapabilityRequest {
        request_id: request_id()?,
        mode: v1::CapabilityCreateMode::Bootstrap as i32,
        capability_id: credential.capability_id().into_bytes().to_vec(),
        principal_id: "lazy-spare-maintainer".to_owned(),
        actor_kind: v1::ActorKind::Human as i32,
        requested_lifetime_seconds: CAPABILITY_LIFETIME_SECONDS,
        audiences: vec![AUDIENCE.to_owned()],
        grant: Some(v1::CapabilityGrant {
            tenant_scope: Some(v1::TenantScope {
                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
            }),
            partition_scope: Some(v1::PartitionScope {
                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
            }),
            permissions: vec![
                v1::CapabilityPermission {
                    permission: Some(Permission::DeployContract(v1::Unit {})),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::InvokeCommand(scoped(1))),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::InvokeCommand(scoped(2))),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::ReadHealth(v1::Unit {})),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::AdministerCapabilities(v1::Unit {})),
                },
            ],
            field_visibility: vec![v1::EntityFieldVisibility {
                contract_lineage: CONTRACT_LINEAGE.to_owned(),
                entity_type_id: 1,
                field_ids: vec![1, 2, 3, 4, 5],
                secret_field_ids: Vec::new(),
            }],
            max_scan_rows: 100,
            approval_required: Vec::new(),
            row_policy: None,
            export: None,
            reimport: None,
            vector_inspection: None,
        }),
    })
}

fn request_id() -> TestResult<Vec<u8>> {
    Ok(generate_request_id()?.into_bytes().to_vec())
}

fn one_attempt() -> AttemptBudget {
    AttemptBudget::new(1).expect("one is a nonzero submission bound")
}

fn retries() -> AttemptBudget {
    AttemptBudget::new(3).expect("three is a nonzero submission bound")
}

fn write_protected_file(path: &Path, document: &[u8]) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(document)?;
    file.sync_all()?;
    File::open(
        path.parent()
            .ok_or_else(|| io::Error::other("secret path has no parent"))?,
    )?
    .sync_all()
}

fn file_length(path: &Path) -> TestResult<Option<u64>> {
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(Some(metadata.len())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn failure(message: impl Into<String>) -> Box<dyn Error + Send + Sync> {
    Box::new(io::Error::other(message.into()))
}

enum ReaperCommand {
    Kill,
}

/// One `riffdbd` process with retained stdout and stderr lines.
struct Daemon {
    ready: Receiver<io::Result<String>>,
    stdin: Option<ChildStdin>,
    commands: SyncSender<ReaperCommand>,
    exited: Receiver<io::Result<ExitStatus>>,
    reaper: Option<JoinHandle<()>>,
    readers: Vec<JoinHandle<()>>,
    stdout: Arc<Mutex<Vec<String>>>,
    stderr: Arc<Mutex<Vec<String>>>,
    exit: Option<io::Result<ExitStatus>>,
}

impl Daemon {
    fn spawn(database: &Database, failpoint: Option<&str>) -> TestResult<Self> {
        let root = &database.root;
        let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
        if database.configured {
            command.arg("--config").arg(root.join("riffdbd.toml"));
        }
        command
            .arg("--database")
            .arg(&database.database)
            .arg("--listen")
            .arg("127.0.0.1:0")
            .arg("--environment")
            .arg(ENVIRONMENT)
            .arg("--audience")
            .arg(AUDIENCE)
            .arg("--backup-root")
            .arg(root.join("backups"))
            .arg("--projections-root")
            .arg(database.database.with_extension("projections"))
            .arg("--capability-keys")
            .arg(root.join("capability.keys"))
            .arg("--idempotency-keys")
            .arg(root.join("idempotency.keys"))
            .env_remove(FAILPOINT)
            .env_remove(SOURCE_DRAIN_LAG)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(point) = failpoint {
            command.env(FAILPOINT, point);
        }
        if database.lagging_outbox {
            command.env(SOURCE_DRAIN_LAG, "1");
        }
        let mut child = command.spawn()?;
        let stdin = child.stdin.take();
        let child_stdout = child
            .stdout
            .take()
            .ok_or_else(|| failure("stdout missing"))?;
        let child_stderr = child
            .stderr
            .take()
            .ok_or_else(|| failure("stderr missing"))?;
        let stdout = Arc::new(Mutex::new(Vec::new()));
        let stderr = Arc::new(Mutex::new(Vec::new()));
        let (ready_tx, ready) = mpsc::sync_channel(1);
        let stdout_lines = Arc::clone(&stdout);
        let stdout_reader = thread::spawn(move || {
            retain_lines(child_stdout, &stdout_lines, Some(ready_tx));
        });
        let stderr_lines = Arc::clone(&stderr);
        let stderr_reader = thread::spawn(move || retain_lines(child_stderr, &stderr_lines, None));
        let (commands, reaper_commands) = mpsc::sync_channel(1);
        let (exit_tx, exited) = mpsc::sync_channel(1);
        let reaper = thread::spawn(move || reap_child(child, &reaper_commands, &exit_tx));
        Ok(Self {
            ready,
            stdin,
            commands,
            exited,
            reaper: Some(reaper),
            readers: vec![stdout_reader, stderr_reader],
            stdout,
            stderr,
            exit: None,
        })
    }

    fn address(&self) -> TestResult<SocketAddr> {
        let line = self
            .ready
            .recv_timeout(PROCESS_START_TIMEOUT)
            .map_err(|_| failure(format!("riffdbd readiness timed out: {}", self.tail())))??;
        line.strip_prefix(READY_PREFIX)
            .ok_or_else(|| failure(format!("unknown readiness line {line}")))?
            .parse()
            .map_err(Into::into)
    }

    fn tail(&self) -> String {
        let lines = self
            .stderr
            .lock()
            .map(|lines| lines.clone())
            .unwrap_or_default();
        lines[lines.len().saturating_sub(10)..].join(" | ")
    }

    fn exited(&mut self) -> bool {
        if self.exit.is_none()
            && let Ok(result) = self.exited.try_recv()
        {
            self.exit = Some(result);
        }
        self.exit.is_some()
    }

    fn wait_for_exit(&mut self, deadline: Duration) -> TestResult<ExitStatus> {
        if self.exit.is_none() {
            let result = self
                .exited
                .recv_timeout(deadline)
                .map_err(|_| failure("riffdbd did not exit within its deadline"))?;
            self.exit = Some(result);
        }
        self.join_threads();
        match self.exit.as_ref() {
            Some(Ok(status)) => Ok(*status),
            Some(Err(error)) => Err(failure(format!("riffdbd wait failed: {error}"))),
            None => Err(failure("riffdbd exit was not observed")),
        }
    }

    /// Asks for a clean close; returns the stdout and stderr lines.
    fn shutdown(mut self) -> TestResult<(Vec<String>, Vec<String>)> {
        if let Some(mut stdin) = self.stdin.take() {
            stdin.write_all(b"shutdown\n")?;
            stdin.flush()?;
        }
        let status = self.wait_for_exit(PROCESS_STOP_TIMEOUT)?;
        if !status.success() {
            return Err(failure(format!(
                "riffdbd did not close cleanly ({status}): {}",
                self.tail()
            )));
        }
        let stdout = self
            .stdout
            .lock()
            .map(|lines| lines.clone())
            .unwrap_or_default();
        let stderr = self
            .stderr
            .lock()
            .map(|lines| lines.clone())
            .unwrap_or_default();
        Ok((stdout, stderr))
    }

    fn join_threads(&mut self) {
        if let Some(reaper) = self.reaper.take() {
            let _ = reaper.join();
        }
        for reader in self.readers.drain(..) {
            let _ = reader.join();
        }
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if self.exit.is_none() {
            drop(self.stdin.take());
            let _ = self.commands.send(ReaperCommand::Kill);
            if let Ok(result) = self.exited.recv_timeout(PROCESS_KILL_TIMEOUT) {
                self.exit = Some(result);
            }
        }
        self.join_threads();
    }
}

fn reap_child(
    mut child: Child,
    commands: &Receiver<ReaperCommand>,
    exited: &SyncSender<io::Result<ExitStatus>>,
) {
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let _ = exited.send(Ok(status));
                return;
            }
            Ok(None) => {}
            Err(error) => {
                let _ = exited.send(Err(error));
                return;
            }
        }
        match commands.recv_timeout(PROCESS_REAPER_POLL) {
            Ok(ReaperCommand::Kill) | Err(RecvTimeoutError::Disconnected) => {
                let _ = child.kill();
                let _ = exited.send(child.wait());
                return;
            }
            Err(RecvTimeoutError::Timeout) => {}
        }
    }
}

fn retain_lines(
    stream: impl Read,
    retained: &Mutex<Vec<String>>,
    mut ready: Option<SyncSender<io::Result<String>>>,
) {
    for line in BufReader::new(stream).lines() {
        let Ok(line) = line else { break };
        if let Some(sender) = ready.take() {
            if line.starts_with(READY_PREFIX) {
                let _ = sender.send(Ok(line.clone()));
            } else {
                ready = Some(sender);
            }
        }
        if let Ok(mut lines) = retained.lock() {
            if lines.len() >= MAX_RETAINED_LINES {
                lines.remove(0);
            }
            lines.push(line);
        }
    }
    if let Some(sender) = ready {
        let _ = sender.send(Err(io::Error::from(io::ErrorKind::UnexpectedEof)));
    }
}
