//! Shared real-daemon harness for the journal extent tests (ADR-0317,
//! ADR-0417): one database directory, its `riffdbd` process with retained
//! output, concurrent generated-command load, and the journal censuses a
//! graceful shutdown emits.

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

pub(crate) const AUDIENCE: &str = "riffdb-grpc-loopback";
pub(crate) const ENVIRONMENT: &str = "lazy-spare-test";
pub(crate) const READY_PREFIX: &str = "riffdbd-ready-v1\t";
pub(crate) const SPARE_CENSUS_PREFIX: &str = "riffdb-journal-spare-census-v1\t";
pub(crate) const CHECKPOINT_CENSUS_PREFIX: &str = "riffdb-writer-checkpoint-census-v1\t";
pub(crate) const FAILPOINT: &str = "RIFFDB_TEST_SPARE_PREPARATION_FAILPOINT";
/// Arms one kill point around an in-place checkpoint's anchored header.
pub(crate) const IN_PLACE_ANCHOR_FAILPOINT: &str = "RIFFDB_TEST_IN_PLACE_ANCHOR_FAILPOINT";
/// Lowers the scheduled checkpoint's 32,768-transition trigger in a
/// `test-fixtures` daemon.
pub(crate) const SCHEDULED_CHECKPOINT_TRANSITIONS: &str =
    "RIFFDB_TEST_SCHEDULED_CHECKPOINT_TRANSITIONS";
/// The file an armed in-place kill point names itself in before aborting.
pub(crate) const KILL_MARKER: &str = "RIFFDB_TEST_KILL_MARKER";
/// Every spawned daemon appends its derived-row evidence here (test fixtures).
pub(crate) const DERIVATION_EVIDENCE: &str = "RIFFDB_TEST_DERIVATION_EVIDENCE";
pub(crate) const MAX_RETAINED_LINES: usize = 4_096;
pub(crate) const PROCESS_START_TIMEOUT: Duration = Duration::from_secs(120);
pub(crate) const PROCESS_STOP_TIMEOUT: Duration = Duration::from_secs(120);
pub(crate) const PROCESS_KILL_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const PROCESS_REAPER_POLL: Duration = Duration::from_millis(10);
pub(crate) const RPC_TIMEOUT: Duration = Duration::from_secs(60);
/// Bound on waiting for the outbox to drain its pending deliveries.
pub(crate) const OUTBOX_IDLE_TIMEOUT: Duration = Duration::from_secs(120);
pub(crate) const BOOTSTRAP_UNIX_MILLISECONDS: u64 = 1_700_000_000_000;
pub(crate) const CAPABILITY_LIFETIME_SECONDS: u32 = 86_400;
pub(crate) const CAPABILITY_KEY_DOCUMENT: &[u8] = b"riffdb-capability-digest-keys-v1\n7:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
pub(crate) const IDEMPOTENCY_KEY_DOCUMENT: &[u8] = b"riffdb-idempotency-digest-keys-v1\n9:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";
pub(crate) const BUDGET_CONTRACT: &str = include_str!("../../contracts/examples/budget.riff");
/// Concurrent writers. Each owns a connection, so group commit engages.
pub(crate) const WRITERS: usize = 8;
/// Commands per load round, between observations of the extent files.
pub(crate) const ROUND_COMMANDS: u64 = 64;
/// Bound on any one load phase, so a broken threshold fails instead of hanging.
pub(crate) const MAX_LOAD_COMMANDS: u64 = 120_000;
/// A quarter of extent fullness, in the census's millionths.
pub(crate) const QUARTER_PROGRESS: u64 = 250_000;
/// Compact extent file: 8 MiB of data behind the 8 KiB dual-slot header.
pub(crate) const COMPACT_EXTENT_FILE_BYTES: u64 = 8 * 1024 * 1024 + 8 * 1024;
/// Compact extents, so rotations come quickly.
pub(crate) const COMPACT_CONFIGURATION: &str =
    "[maintenance.limits]\nextent_profile = \"compact\"\n";
/// Delivery of emitted events to the daemon's durable local outbox spool, so
/// outbox transitions checkpoint the journal suffix on demand.
pub(crate) const OUTBOX_CONFIGURATION: &str = "[maintenance.outbox]\nkind = \"durable_local\"\n";

pub(crate) type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Profile {
    Standard,
    Compact,
}

/// One database directory and the credentials that survive its restarts.
pub(crate) struct Database {
    pub(crate) _scratch: riffdb_testkit::scratch::ScratchDir,
    pub(crate) root: PathBuf,
    pub(crate) database: PathBuf,
    pub(crate) configured: bool,
    pub(crate) token: Option<String>,
    pub(crate) next_command: u64,
    pub(crate) next_allocation: u64,
    /// The activated contract's lineage, version and bundle hash.
    pub(crate) active_contract: Option<(String, u64, Vec<u8>)>,
    /// The configuration document's parts: the extent profile, whether the
    /// durable local outbox delivers, and any further sections.
    pub(crate) profile: Profile,
    pub(crate) outbox: bool,
    /// A memory-backed directory the durable local outbox spools to instead
    /// of `<database>.riffoutbox`, so the sink is not slow (see
    /// [`Self::spool_outbox_in_memory`]); the database stays where it is.
    pub(crate) outbox_spool: Option<riffdb_testkit::scratch::ScratchDir>,
    pub(crate) extra: String,
    /// A direct-TLS application listener on a reserved port, for a node of
    /// a replicated pair (replication runs only over verified TLS).
    pub(crate) tls: Option<TlsListener>,
    /// The `[server.replication_source]` section a follower node starts
    /// with; `None` for a primary, and once a switchover promotes the node.
    pub(crate) source: Option<String>,
}

impl Database {
    pub(crate) fn new(label: &str, profile: Profile) -> TestResult<Self> {
        Self::configured(label, profile, false)
    }

    /// A database whose emitted events are delivered to the durable local
    /// outbox spool.
    pub(crate) fn with_outbox(label: &str, profile: Profile) -> TestResult<Self> {
        Self::configured(label, profile, true)
    }

    pub(crate) fn configured(label: &str, profile: Profile, outbox: bool) -> TestResult<Self> {
        Self::configured_with(label, profile, outbox, "")
    }

    /// As [`Self::with_outbox`], with the online retention lane keeping
    /// `retained_sequences` below the head.
    pub(crate) fn with_outbox_and_retention(
        label: &str,
        profile: Profile,
        retained_sequences: u64,
    ) -> TestResult<Self> {
        let retention = format!(
            "[maintenance.retention]\nretained_sequences = {retained_sequences}\nsequences_per_epoch = 2\n"
        );
        Self::configured_with(label, profile, true, &retention)
    }

    /// As [`Self::with_outbox`], in a scratch directory under the build's
    /// target directory rather than the test data root, which may be
    /// RAM-backed: for a test that measures the cost of the device's syncs.
    pub(crate) fn with_outbox_on_disk(label: &str, profile: Profile) -> TestResult<Self> {
        let scratch = riffdb_testkit::scratch::ScratchDir::new_in(
            Path::new(env!("CARGO_TARGET_TMPDIR")).join("riffdb-disk-tests"),
            label,
        )?;
        Self::in_scratch(scratch, profile, true, "")
    }

    /// A database whose application commits use the `Hardened` redb commit
    /// profile: each command commits synchronously, with no journal.
    pub(crate) fn hardened(label: &str) -> TestResult<Self> {
        Self::configured_with(
            label,
            Profile::Standard,
            false,
            "[server]\nredb_commit_profile = \"hardened\"\n",
        )
    }

    pub(crate) fn configured_with(
        label: &str,
        profile: Profile,
        outbox: bool,
        extra: &str,
    ) -> TestResult<Self> {
        Self::in_scratch(
            riffdb_testkit::scratch::ScratchDir::new(label)?,
            profile,
            outbox,
            extra,
        )
    }

    fn in_scratch(
        scratch: riffdb_testkit::scratch::ScratchDir,
        profile: Profile,
        outbox: bool,
        extra: &str,
    ) -> TestResult<Self> {
        let root = scratch.path().to_path_buf();
        write_protected_file(&root.join("capability.keys"), CAPABILITY_KEY_DOCUMENT)?;
        write_protected_file(&root.join("idempotency.keys"), IDEMPOTENCY_KEY_DOCUMENT)?;
        let mut database = Self {
            _scratch: scratch,
            database: root.join("riffdb.redb"),
            root,
            configured: false,
            token: None,
            next_command: 0,
            next_allocation: 0,
            active_contract: None,
            profile,
            outbox,
            outbox_spool: None,
            extra: extra.to_owned(),
            tls: None,
            source: None,
        };
        database.write_configuration()?;
        Ok(database)
    }

    /// The daemon's configuration document for its current role: a follower
    /// runs no outbox (`riffdbd` refuses one in follower mode), and a
    /// promoted node delivers again once it restarts as a primary.
    pub(crate) fn configuration(&self) -> String {
        let mut configuration = String::new();
        if self.profile == Profile::Compact {
            configuration.push_str(COMPACT_CONFIGURATION);
        }
        if self.outbox && self.source.is_none() {
            configuration.push_str(OUTBOX_CONFIGURATION);
            if let Some(spool) = &self.outbox_spool {
                configuration.push_str(&format!(
                    "directory = \"{}\"\n",
                    spool.path().join("riffoutbox").display()
                ));
            }
        }
        configuration.push_str(&self.extra);
        if let Some(tls) = &self.tls {
            configuration.push_str(&tls.section(&self.root));
        }
        if let Some(source) = &self.source {
            configuration.push_str(source);
        }
        configuration
    }

    /// Writes [`Self::configuration`] to `riffdbd.toml`, replacing any
    /// earlier document, or removes it when there is nothing to configure.
    pub(crate) fn write_configuration(&mut self) -> TestResult<()> {
        let path = self.root.join("riffdbd.toml");
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let configuration = self.configuration();
        self.configured = !configuration.is_empty();
        if self.configured {
            write_protected_file(&path, configuration.as_bytes())?;
        }
        Ok(())
    }

    /// Spools the durable local outbox to a directory on `/dev/shm`, where
    /// the archive's per-event Immediate commit costs no device flush, so the
    /// sink's capacity does not follow other I/O on the database's device.
    /// The database, its journal and their syncs stay on that device. Where
    /// `/dev/shm` is absent the spool stays beside the database.
    pub(crate) fn spool_outbox_in_memory(&mut self, label: &str) -> TestResult<()> {
        let memory = Path::new("/dev/shm");
        if memory.is_dir() {
            self.outbox_spool = Some(riffdb_testkit::scratch::ScratchDir::new_in(
                memory.join("riffdb-test-spools"),
                label,
            )?);
            self.write_configuration()?;
        }
        Ok(())
    }

    /// The durable local outbox archive directory.
    pub(crate) fn outbox_directory(&self) -> PathBuf {
        self.outbox_spool.as_ref().map_or_else(
            || self.sibling(".riffoutbox"),
            |spool| spool.path().join("riffoutbox"),
        )
    }

    pub(crate) fn spawn(&self, failpoint: Option<&str>) -> TestResult<Daemon> {
        let environment = failpoint.map(|point| (FAILPOINT, point));
        Daemon::spawn(self, environment.as_slice())
    }

    /// Spawns the daemon with an in-place anchor kill point armed. The kill
    /// point writes its name to [`Self::kill_marker`] before it aborts.
    pub(crate) fn spawn_killing_in_place_anchor(&self, point: &str) -> TestResult<Daemon> {
        let marker = self.kill_marker();
        let marker = marker.to_str().ok_or_else(|| failure("marker path"))?;
        Daemon::spawn(
            self,
            &[(IN_PLACE_ANCHOR_FAILPOINT, point), (KILL_MARKER, marker)],
        )
    }

    /// Spawns the daemon with an in-place anchor kill point armed and the
    /// scheduled checkpoint's transition trigger lowered to `transitions`,
    /// so a scheduled checkpoint starts long before the extent fills.
    pub(crate) fn spawn_killing_scheduled_anchor(
        &self,
        point: &str,
        transitions: u64,
    ) -> TestResult<Daemon> {
        let transitions = transitions.to_string();
        let marker = self.kill_marker();
        let marker = marker.to_str().ok_or_else(|| failure("marker path"))?;
        Daemon::spawn(
            self,
            &[
                (IN_PLACE_ANCHOR_FAILPOINT, point),
                (SCHEDULED_CHECKPOINT_TRANSITIONS, &transitions),
                (KILL_MARKER, marker),
            ],
        )
    }

    /// Spawns the daemon with the scheduled checkpoint's transition trigger
    /// lowered to `transitions`, and nothing armed.
    pub(crate) fn spawn_with_scheduled_transitions(&self, transitions: u64) -> TestResult<Daemon> {
        let transitions = transitions.to_string();
        Daemon::spawn(self, &[(SCHEDULED_CHECKPOINT_TRANSITIONS, &transitions)])
    }

    /// The derived-row evidence every daemon of this database appended: one
    /// line per checkpoint that wrote locator rows and per outbox backlog
    /// count, in order. Absent means none.
    pub(crate) fn derivation_evidence(&self) -> TestResult<Vec<String>> {
        match std::fs::read_to_string(self.root.join("derivation-evidence.log")) {
            Ok(text) => Ok(text.lines().map(str::to_owned).collect()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(error) => Err(error.into()),
        }
    }

    /// Where an armed in-place kill point writes `<point>:<trigger>` just
    /// before it aborts.
    pub(crate) fn kill_marker(&self) -> PathBuf {
        self.root.join("kill-point.marker")
    }

    /// Takes the online backup `name` through the public offline
    /// maintenance API and returns its directory once it has succeeded.
    pub(crate) async fn backup(&self, address: SocketAddr, name: &str) -> TestResult<PathBuf> {
        let metadata = self.authenticated()?;
        let mut client = self.connect(address).await?;
        let operation = request_id()?;
        let started = rpc(
            "CreateOfflineBackup",
            client.create_offline_backup(
                v1::CreateOfflineBackupRequest {
                    request_id: request_id()?,
                    operation_id: operation.clone(),
                    backup_name: name.to_owned(),
                },
                &metadata,
            ),
        )
        .await?;
        if started.disposition != v1::OfflineMaintenanceStartDisposition::Accepted as i32 {
            return Err(failure(format!(
                "the backup was not accepted: {}",
                started.disposition
            )));
        }
        let deadline = Instant::now() + RPC_TIMEOUT;
        loop {
            if Instant::now() > deadline {
                return Err(failure("the backup never succeeded"));
            }
            let observed = rpc(
                "GetOfflineMaintenanceOperation",
                client.get_offline_maintenance_operation(
                    v1::GetOfflineMaintenanceOperationRequest {
                        request_id: request_id()?,
                        operation_id: operation.clone(),
                    },
                    &metadata,
                ),
            )
            .await?;
            if let Some(v1::get_offline_maintenance_operation_response::Result::Found(receipt)) =
                observed.result
            {
                if receipt.phase == v1::OfflineMaintenancePhase::FailedClosed as i32 {
                    return Err(failure(format!("the backup failed closed: {receipt:?}")));
                }
                if receipt.phase == v1::OfflineMaintenancePhase::Succeeded as i32 {
                    return Ok(self.root.join("backups").join(name));
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Restores the offline backup at `backup` into a fresh directory with
    /// this database's keys, configuration and credential, through the
    /// offline storage restore. The result serves the same commands.
    pub(crate) fn restored_from(&self, backup: &Path, label: &str) -> TestResult<Self> {
        let scratch = riffdb_testkit::scratch::ScratchDir::new(label)?;
        let root = scratch.path().to_path_buf();
        for name in ["capability.keys", "idempotency.keys"] {
            write_protected_file(&root.join(name), &std::fs::read(self.root.join(name))?)?;
        }
        if self.configured {
            write_protected_file(
                &root.join("riffdbd.toml"),
                &std::fs::read(self.root.join("riffdbd.toml"))?,
            )?;
        }
        let target = root.join("restored");
        std::fs::create_dir_all(&target)?;
        use riffdb_storage_api::OfflineRestorePersistencePort as _;
        let restored = riffdb_storage_redb::RedbOfflineRestore::bind(backup, &target)
            .restore_offline_backup(
                riffdb_storage_api::OfflineRestoreOverwritePolicyV1::RefuseNonEmpty,
            )
            .map_err(|error| failure(format!("offline restore refused: {error:?}")))?;
        if !matches!(
            restored,
            riffdb_storage_api::OfflineRestoreResultV1::Restored { .. }
        ) {
            return Err(failure(format!(
                "offline restore did not restore: {restored:?}"
            )));
        }
        Ok(Self {
            _scratch: scratch,
            database: target.join("database.redb"),
            root,
            configured: self.configured,
            token: self.token.clone(),
            next_command: self.next_command,
            next_allocation: self.next_allocation,
            active_contract: self.active_contract.clone(),
            profile: self.profile,
            outbox: self.outbox,
            outbox_spool: None,
            extra: self.extra.clone(),
            tls: None,
            source: None,
        })
    }

    /// The names of the sealed extents on disk now.
    pub(crate) fn sealed_extent_names(&self) -> TestResult<std::collections::BTreeSet<String>> {
        let name = self
            .database
            .file_name()
            .ok_or_else(|| failure("database name"))?
            .to_string_lossy()
            .into_owned();
        let prefix = format!("{name}.riffjournal.sealed.");
        let directory = self
            .database
            .parent()
            .ok_or_else(|| failure("database parent"))?;
        let mut sealed = std::collections::BTreeSet::new();
        for entry in std::fs::read_dir(directory)? {
            let file = entry?.file_name().to_string_lossy().into_owned();
            if file.starts_with(&prefix) {
                sealed.insert(file);
            }
        }
        Ok(sealed)
    }

    /// The active journal extent.
    pub(crate) fn active_extent(&self) -> PathBuf {
        self.sibling(".riffjournal")
    }

    pub(crate) fn sibling(&self, suffix: &str) -> PathBuf {
        let mut path = self.database.as_os_str().to_os_string();
        path.push(suffix);
        PathBuf::from(path)
    }

    pub(crate) fn spare(&self) -> PathBuf {
        self.sibling(".riffjournal.next")
    }

    pub(crate) fn scratch_spare(&self) -> PathBuf {
        self.sibling(".riffjournal.next.prep")
    }

    /// The extent an in-flight checkpoint covers, until it installs.
    pub(crate) fn checkpoint_extent(&self) -> PathBuf {
        self.sibling(".riffjournal.checkpoint")
    }

    /// Creating this file releases the checkpoint that the
    /// `hold_first_checkpoint` test-fixtures hook holds.
    pub(crate) fn checkpoint_release(&self) -> PathBuf {
        self.sibling(".test-release-checkpoint")
    }

    /// Sealed extents: one per completed rotation.
    pub(crate) fn sealed_extents(&self) -> TestResult<usize> {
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

    pub(crate) fn assert_no_spare_or_scratch(&self, moment: &str) -> TestResult<()> {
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
    pub(crate) fn assert_killed_at(&self, point: &str) -> TestResult<()> {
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

    pub(crate) fn authenticated(&self) -> TestResult<CallMetadata> {
        let token = self
            .token
            .as_deref()
            .ok_or_else(|| failure("database was never bootstrapped"))?;
        Ok(CallMetadata::authenticated(BearerCredential::new(token)?))
    }

    pub(crate) async fn bootstrap_and_deploy(
        &mut self,
        address: SocketAddr,
    ) -> TestResult<Duration> {
        self.bootstrap_and_deploy_source(address, BUDGET_CONTRACT)
            .await
    }

    /// As [`Self::bootstrap_and_deploy`], deploying `source` instead of the
    /// budget contract.
    pub(crate) async fn bootstrap_and_deploy_source(
        &mut self,
        address: SocketAddr,
        source: &str,
    ) -> TestResult<Duration> {
        let path = self.root.join("bootstrap.credential");
        let generated = generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS, &SystemEntropy)?;
        write_protected_file(&path, generated.render_document().expose_secret())?;
        drop(generated);
        let retained = load_bootstrap_credential_file(&path)?;
        let token = str::from_utf8(retained.token().expose_secret())?.to_owned();
        let mut client = self.connect(address).await?;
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
                    source: source.to_owned(),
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
        let Some(v1::deploy_contract_response::Result::Activated(active)) = deployment.result
        else {
            return Err(failure(format!(
                "fresh contract deployment did not activate: {:?}",
                deployment.result
            )));
        };
        self.active_contract = Some((
            active.contract_lineage,
            active.contract_version,
            active.bundle_hash,
        ));
        self.token = Some(token);
        Ok(elapsed)
    }

    /// Writes `count` new budgets with [`WRITERS`] concurrent clients and
    /// returns those acknowledged. With `tolerate_failure`, a refused or lost
    /// command ends that writer instead of failing the test (the daemon is
    /// expected to die mid-load).
    pub(crate) async fn write(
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
    pub(crate) async fn allocate(
        &mut self,
        address: SocketAddr,
        count: u64,
    ) -> TestResult<Vec<Acknowledged>> {
        let first = self.next_allocation;
        self.next_allocation += count;
        Ok(self
            .submit(address, Workload::Allocate, first, count, Refusals::Fail)
            .await?
            .acknowledged)
    }

    /// As [`Self::allocate`], but a refused or lost command ends that writer
    /// instead of failing the test (the daemon is expected to die mid-load).
    pub(crate) async fn allocate_until_failure(
        &mut self,
        address: SocketAddr,
        count: u64,
    ) -> TestResult<Vec<Acknowledged>> {
        let first = self.next_allocation;
        self.next_allocation += count;
        Ok(self
            .submit(
                address,
                Workload::Allocate,
                first,
                count,
                Refusals::EndWriter,
            )
            .await?
            .acknowledged)
    }

    /// Writes `count` new budgets, retrying each refused command with its
    /// own idempotency key until it commits, and returns every refusal seen.
    pub(crate) async fn write_retrying_refusals(
        &mut self,
        address: SocketAddr,
        count: u64,
    ) -> TestResult<Submitted> {
        let first = self.next_command;
        self.next_command += count;
        self.submit(address, Workload::Create, first, count, Refusals::Retry)
            .await
    }

    pub(crate) async fn submit(
        &self,
        address: SocketAddr,
        workload: Workload,
        first: u64,
        count: u64,
        refusals: Refusals,
    ) -> TestResult<Submitted> {
        let metadata = self.authenticated()?;
        let connector = self.connector(address)?;
        let mut tasks = Vec::with_capacity(WRITERS);
        for writer in 0..WRITERS {
            let metadata = metadata.clone();
            let connector = connector.clone();
            tasks.push(tokio::spawn(async move {
                let mut submitted = Submitted::default();
                let mut client = match connector.connect().await {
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
                        Ok(Err(_)) if refusals == Refusals::EndWriter => {
                            submitted.unresolved.push((workload, index));
                            break;
                        }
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
                        Err(_) if refusals == Refusals::EndWriter => {
                            submitted.unresolved.push((workload, index));
                            break;
                        }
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
            submitted.unresolved.extend(writer.unresolved);
        }
        submitted
            .acknowledged
            .sort_by_key(|entry| (entry.workload, entry.index));
        Ok(submitted)
    }

    /// Every acknowledged command replays its original durable result.
    pub(crate) async fn verify_recovered(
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
            let mut client = self.connect(address).await?;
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

    /// Waits until the outbox has delivered every emitted event: the
    /// server's pending delivery count reads zero. The deadline only detects
    /// a stalled outbox.
    pub(crate) async fn wait_for_outbox_idle(&self, address: SocketAddr) -> TestResult<()> {
        let metadata = self.authenticated()?;
        let mut client = self.connect(address).await?;
        let started = Instant::now();
        loop {
            let stats = rpc(
                "server statistics",
                client.stats(
                    v1::StatsRequest {
                        request_id: request_id()?,
                    },
                    &metadata,
                ),
            )
            .await?;
            if stats.pending_outbox_deliveries == Some(0) {
                return Ok(());
            }
            if started.elapsed() > OUTBOX_IDLE_TIMEOUT {
                return Err(failure(format!(
                    "the outbox kept {:?} deliveries pending",
                    stats.pending_outbox_deliveries
                )));
            }
            tokio::task::yield_now().await;
        }
    }

    /// The server's statistics: its commit tail and history incarnation.
    pub(crate) async fn stats(&self, address: SocketAddr) -> TestResult<v1::StatsResponse> {
        let mut client = self.connect(address).await?;
        rpc(
            "server statistics",
            client.stats(
                v1::StatsRequest {
                    request_id: request_id()?,
                },
                &self.authenticated()?,
            ),
        )
        .await
    }

    /// The durable local outbox archive of a stopped daemon, validated, and
    /// the database identity its record keys begin with.
    pub(crate) fn archive(
        &self,
    ) -> TestResult<(riffdb_outbox::DurableLocalArchive, riffdb_types::DatabaseId)> {
        use riffdb_storage_api::{DatabaseIdentityProbe, DatabaseIdentityProbePort};
        let store = riffdb_storage_redb::RedbStore::open(&self.database)?;
        let DatabaseIdentityProbe::Existing(binding) = store.probe_database_identity()? else {
            return Err(failure("the database has no identity"));
        };
        drop(store);
        let mut archive =
            riffdb_outbox::DurableLocalArchive::open_existing(&self.outbox_directory(), binding)?;
        while !archive.validate_next_page()? {}
        Ok((archive, binding))
    }

    /// The events the durable local outbox archive of a stopped daemon holds.
    pub(crate) fn archived_events(&self) -> TestResult<u64> {
        Ok(self.archive()?.0.observation()?.records())
    }

    /// Loads until `done` holds, observing between rounds.
    pub(crate) async fn load_until(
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
pub(crate) enum Workload {
    /// `CreateBudget`, one new budget per index.
    Create,
    /// `AllocateBudget` from the budget of the writer's own index class.
    Allocate,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Refusals {
    /// Any failure fails the test.
    Fail,
    /// A failure ends that writer (the daemon is expected to die).
    EndWriter,
    /// A failure is recorded and the same command retried.
    Retry,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Acknowledged {
    pub(crate) workload: Workload,
    pub(crate) index: u64,
    pub(crate) commit_sequence: u64,
}

#[derive(Debug, Default)]
pub(crate) struct Submitted {
    pub(crate) acknowledged: Vec<Acknowledged>,
    /// Each refused submission.
    pub(crate) refusals: Vec<Refusal>,
    /// Commands whose submission failed and ended their writer, so their
    /// outcome is unknown: at most one per writer.
    pub(crate) unresolved: Vec<(Workload, u64)>,
}

/// How a one-attempt submission was refused.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Refusal {
    /// The server's typed retryable storage refusal, as a public error or as
    /// the generated command's application error.
    StorageUnavailable,
    /// The server's typed resource-limit refusal of a command it never
    /// accepted (storage `LimitExceeded`): a public execution failure with
    /// the resource-limit code, or the generated command's application
    /// error, whose registry code carries no further detail.
    ResourceLimit,
    /// The server's refusal carried commit uncertainty, so the SDK reports
    /// the outcome as unknown: the defect a failed fill must never produce.
    OutcomeUnknown,
    /// Anything else.
    Other(String),
}

pub(crate) fn budget(index: u64) -> CreateBudget {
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
pub(crate) fn allocation(index: u64) -> AllocateBudget {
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
pub(crate) async fn execute(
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

pub(crate) fn refusal_kind(error: &GeneratedExecutionError) -> Refusal {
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
        GeneratedExecutionError::Client(client)
            if client.public_error().is_some_and(|public| {
                matches!(
                    public.details(),
                    riffdb_client_rust::PublicErrorDetails::CommandExecutionFailed {
                        code: riffdb_types::ExecutionFailureCode::ResourceLimit
                    }
                )
            }) =>
        {
            Refusal::ResourceLimit
        }
        GeneratedExecutionError::Client(ClientError::Application(application))
            if application.code() == ApplicationErrorCode::CommandExecutionFailed =>
        {
            Refusal::ResourceLimit
        }
        _ => Refusal::Other(format!("{error:?}")),
    }
}

/// The spare census a graceful shutdown emitted.
#[derive(Debug)]
pub(crate) struct SpareCensus {
    pub(crate) values: BTreeMap<String, u64>,
}

impl SpareCensus {
    pub(crate) fn parse(lines: &[String]) -> TestResult<Self> {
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

    pub(crate) fn get(&self, name: &str) -> TestResult<u64> {
        self.values
            .get(name)
            .copied()
            .ok_or_else(|| failure(format!("spare census has no {name}: {self:?}")))
    }

    /// Rotations of the active extent, of any trigger.
    pub(crate) fn rotations(&self) -> TestResult<u64> {
        Ok(self.get("rotations_fullness")? + self.get("rotations_reanchor")?)
    }

    /// In-place checkpoints, of any trigger.
    pub(crate) fn in_place_checkpoints(&self) -> TestResult<u64> {
        Ok(self.get("in_place_scheduled")? + self.get("in_place_on_demand")?)
    }
}

/// Asynchronous checkpoint starts, in place or rotating, from the stdout
/// census.
pub(crate) fn checkpoint_starts(stdout: &[String]) -> TestResult<u64> {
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

pub(crate) async fn rpc<T, E: std::fmt::Debug>(
    label: &str,
    future: impl Future<Output = Result<T, E>>,
) -> TestResult<T> {
    match timeout(RPC_TIMEOUT, future).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => Err(failure(format!("{label} failed: {error:?}"))),
        Err(_) => Err(failure(format!("{label} exceeded its deadline"))),
    }
}

pub(crate) async fn connect(address: SocketAddr) -> TestResult<RiffDbClient> {
    let endpoint = Endpoint::from_shared(format!("http://{address}"))?
        .connect_timeout(RPC_TIMEOUT)
        .timeout(RPC_TIMEOUT);
    rpc("gRPC connection", RiffDbClient::connect(endpoint)).await
}

pub(crate) fn bootstrap_request(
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
                    permission: Some(Permission::ReadProvenance(v1::Unit {})),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::ReadHealth(v1::Unit {})),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::ReadStatistics(v1::Unit {})),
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
        rotates_capability_id: None,
    })
}

pub(crate) fn request_id() -> TestResult<Vec<u8>> {
    Ok(generate_request_id()?.into_bytes().to_vec())
}

pub(crate) fn one_attempt() -> AttemptBudget {
    AttemptBudget::new(1).expect("one is a nonzero submission bound")
}

pub(crate) fn retries() -> AttemptBudget {
    AttemptBudget::new(3).expect("three is a nonzero submission bound")
}

pub(crate) fn write_protected_file(path: &Path, document: &[u8]) -> io::Result<()> {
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

pub(crate) fn file_length(path: &Path) -> TestResult<Option<u64>> {
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(Some(metadata.len())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn failure(message: impl Into<String>) -> Box<dyn Error + Send + Sync> {
    Box::new(io::Error::other(message.into()))
}

pub(crate) enum ReaperCommand {
    Kill,
}

/// One `riffdbd` process with retained stdout and stderr lines.
pub(crate) struct Daemon {
    pub(crate) ready: Receiver<io::Result<String>>,
    pub(crate) stdin: Option<ChildStdin>,
    pub(crate) commands: SyncSender<ReaperCommand>,
    pub(crate) exited: Receiver<io::Result<ExitStatus>>,
    pub(crate) reaper: Option<JoinHandle<()>>,
    pub(crate) readers: Vec<JoinHandle<()>>,
    pub(crate) stdout: Arc<Mutex<Vec<String>>>,
    pub(crate) stderr: Arc<Mutex<Vec<String>>>,
    pub(crate) exit: Option<io::Result<ExitStatus>>,
}

impl Daemon {
    pub(crate) fn spawn(database: &Database, environment: &[(&str, &str)]) -> TestResult<Self> {
        let root = &database.root;
        let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
        if database.configured {
            command.arg("--config").arg(root.join("riffdbd.toml"));
        }
        // A replicated node's direct-TLS listener is in its configuration.
        if database.tls.is_none() {
            command.arg("--listen").arg("127.0.0.1:0");
        }
        if database.source.is_some() {
            command.arg("--mode").arg("follower");
        }
        command
            .arg("--database")
            .arg(&database.database)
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
            .env_remove(IN_PLACE_ANCHOR_FAILPOINT)
            .env_remove(SCHEDULED_CHECKPOINT_TRANSITIONS)
            .env_remove(KILL_MARKER)
            .env(DERIVATION_EVIDENCE, root.join("derivation-evidence.log"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (variable, value) in environment {
            command.env(variable, value);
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

    pub(crate) fn address(&self) -> TestResult<SocketAddr> {
        let line = self
            .ready
            .recv_timeout(PROCESS_START_TIMEOUT)
            .map_err(|_| failure(format!("riffdbd readiness timed out: {}", self.tail())))??;
        line.strip_prefix(READY_PREFIX)
            .ok_or_else(|| failure(format!("unknown readiness line {line}")))?
            .parse()
            .map_err(Into::into)
    }

    pub(crate) fn tail(&self) -> String {
        let lines = self
            .stderr
            .lock()
            .map(|lines| lines.clone())
            .unwrap_or_default();
        lines[lines.len().saturating_sub(10)..].join(" | ")
    }

    pub(crate) fn exited(&mut self) -> bool {
        if self.exit.is_none()
            && let Ok(result) = self.exited.try_recv()
        {
            self.exit = Some(result);
        }
        self.exit.is_some()
    }

    pub(crate) fn wait_for_exit(&mut self, deadline: Duration) -> TestResult<ExitStatus> {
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
    pub(crate) fn shutdown(mut self) -> TestResult<(Vec<String>, Vec<String>)> {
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

    pub(crate) fn join_threads(&mut self) {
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

pub(crate) fn reap_child(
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

pub(crate) fn retain_lines(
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

/// The header slots before an extent's data.
pub(crate) const EXTENT_DATA_OFFSET: usize = 8 * 1024;
pub(crate) const FRAME_ALIGNMENT: usize = 4 * 1024;
/// A sealed footer's fixed bytes and per-frame entry (ADR-0263 decision 3).
const FOOTER_FIXED_BYTES: usize = 112;
const FOOTER_ENTRY_BYTES: usize = 192;
/// The standard profile's data capacity in test builds, and its largest
/// padded frame: 16 MiB of frame bytes plus its physical header and footer,
/// aligned.
pub(crate) const TEST_STANDARD_DATA_BYTES: usize = 40 * 1024 * 1024;
pub(crate) const STANDARD_MAX_PADDED_FRAME: usize = 16 * 1024 * 1024 + FRAME_ALIGNMENT;

/// The padded bytes of a sealed footer indexing `entries` frames.
pub(crate) fn footer_bytes(entries: usize) -> usize {
    (FOOTER_FIXED_BYTES + FOOTER_ENTRY_BYTES * entries).div_ceil(FRAME_ALIGNMENT) * FRAME_ALIGNMENT
}

/// The data bytes, frame count and largest frame's padded length of an
/// extent file's `bytes`, read from the physical frame headers of its
/// generation (a test reads the file; the daemon is the only writer).
pub(crate) fn frames_of(bytes: &[u8]) -> TestResult<(usize, usize, usize)> {
    let mut position = EXTENT_DATA_OFFSET;
    let (mut frames, mut largest, mut generation) = (0, 0, None);
    while let Some(header) = bytes.get(position..position + 36) {
        if &header[..8] != b"RDBJPF03" {
            break;
        }
        let frame_generation = u64::from_be_bytes(header[12..20].try_into()?);
        if *generation.get_or_insert(frame_generation) != frame_generation {
            break;
        }
        let padded = usize::try_from(u32::from_be_bytes(header[32..36].try_into()?))?;
        if padded == 0 || padded % FRAME_ALIGNMENT != 0 {
            return Err(failure(format!("frame at {position} pads to {padded}")));
        }
        frames += 1;
        largest = largest.max(padded);
        position += padded;
    }
    Ok((position - EXTENT_DATA_OFFSET, frames, largest))
}

impl Database {
    /// Checks that every sealed extent still on disk rotated at fullness
    /// (ADR-0417 decision 3 and Amendment 1): its used bytes were at or past
    /// the threshold, `data_bytes` less one maximum padded frame and the
    /// footer for one more entry. Returns how many it checked.
    pub(crate) fn sealed_extents_rotated_full(
        &self,
        data_bytes: usize,
        max_padded_frame: usize,
    ) -> TestResult<usize> {
        let directory = self
            .database
            .parent()
            .ok_or_else(|| failure("database parent"))?;
        let mut checked = 0;
        for name in self.sealed_extent_names()? {
            let bytes = match std::fs::read(directory.join(&name)) {
                Ok(bytes) => bytes,
                // Retention may retire it meanwhile.
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            let (used, frames, _) = frames_of(&bytes)?;
            if used + max_padded_frame + footer_bytes(frames + 1) < data_bytes {
                return Err(failure(format!(
                    "sealed extent {name} rotated before it was full: {used} bytes in \
                     {frames} frames of {data_bytes}"
                )));
            }
            checked += 1;
        }
        Ok(checked)
    }
}

/// Connects to one daemon: in cleartext over loopback, or over the verified
/// TLS listener of a replicated node.
#[derive(Clone)]
pub(crate) enum Connector {
    Cleartext(SocketAddr),
    Tls(riffdb_config::TlsClientConfig),
}

impl Connector {
    pub(crate) async fn connect(&self) -> TestResult<RiffDbClient> {
        match self {
            Self::Cleartext(address) => connect(*address).await,
            Self::Tls(config) => {
                rpc(
                    "verified TLS connection",
                    RiffDbClient::connect_verified_tls(config),
                )
                .await
            }
        }
    }
}

/// The fixture TLS identity every replicated node serves, and the trust
/// root its peers and clients verify it with (the replication follower
/// tests use the same files).
const TLS_PRIVATE_KEY: &[u8] =
    include_bytes!("../../crates/riffdb-server/tests/fixtures/localhost-key.pem");
const TLS_CERTIFICATE: &[u8] =
    include_bytes!("../../crates/riffdb-server/tests/fixtures/localhost-cert.pem");
const TLS_TRUST_ROOT: &[u8] =
    include_bytes!("../../crates/riffdb-server/tests/fixtures/test-ca.pem");
/// The directory beside every test's scratch directory through which the
/// daemon fixtures reserve their ports (shared with the replication follower
/// tests, so neither can take a port the other reserved).
const DAEMON_PORT_RESERVATIONS: &str = "daemon-test-port-reservations-v1";
/// The hold a follower registers first, and the hold its demoted primary
/// re-attaches under after a switchover.
const FOLLOWER_HOLD: u8 = 0x01;
const REATTACH_HOLD: u8 = 0x5e;
/// Sequences a registered hold may hold back.
const HOLD_BUDGET_SEQUENCES: u64 = 4_096;
/// Bound on a follower catching up with its primary.
const CATCH_UP_TIMEOUT: Duration = Duration::from_secs(60);

/// A loopback port reserved below the ephemeral range for the owner's
/// lifetime, so a restarted daemon finds it free again.
pub(crate) struct ReservedPort {
    pub(crate) port: u16,
    reservation: PathBuf,
}

impl Drop for ReservedPort {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.reservation);
    }
}

impl ReservedPort {
    fn reserve(scratch: &Path) -> TestResult<Self> {
        const BASE_PORT: u32 = 10_000;
        const PORT_SPAN: u32 = 22_000;
        let directory = scratch
            .parent()
            .ok_or_else(|| failure("scratch parent"))?
            .join(DAEMON_PORT_RESERVATIONS);
        std::fs::create_dir_all(&directory)?;
        let process = std::process::id().to_string();
        let random = generate_request_id()?.into_bytes();
        let start =
            u32::from_le_bytes([random[12], random[13], random[14], random[15]]) % PORT_SPAN;
        for offset in 0..PORT_SPAN {
            let port = u16::try_from(BASE_PORT + (start + offset) % PORT_SPAN)?;
            let reservation = directory.join(format!("port-{port}.pid"));
            let claim = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(&reservation);
            let mut claim = match claim {
                Ok(file) => file,
                Err(_) => {
                    // Reclaim a dead process's reservation under the one
                    // lock every reclaimer takes.
                    let Ok(lock) = OpenOptions::new()
                        .create(true)
                        .truncate(false)
                        .write(true)
                        .mode(0o600)
                        .open(directory.join("reclaim.lock"))
                    else {
                        continue;
                    };
                    if lock.lock().is_err() {
                        continue;
                    }
                    let stale = std::fs::read_to_string(&reservation)
                        .ok()
                        .and_then(|text| text.trim().parse::<u32>().ok())
                        .is_some_and(|pid| !Path::new("/proc").join(pid.to_string()).exists());
                    if stale {
                        let _ = std::fs::remove_file(&reservation);
                    }
                    match OpenOptions::new()
                        .create_new(true)
                        .write(true)
                        .mode(0o600)
                        .open(&reservation)
                    {
                        Ok(file) => file,
                        Err(_) => continue,
                    }
                }
            };
            if claim.write_all(process.as_bytes()).is_err() {
                let _ = std::fs::remove_file(&reservation);
                continue;
            }
            drop(claim);
            if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
                return Ok(Self { port, reservation });
            }
            let _ = std::fs::remove_file(&reservation);
        }
        Err(failure("no loopback port could be reserved"))
    }
}

/// A replicated node's direct-TLS application listener.
pub(crate) struct TlsListener {
    port: ReservedPort,
}

impl TlsListener {
    /// Reserves a port and writes the fixture TLS identity and trust root
    /// into `root`.
    fn reserve(root: &Path) -> TestResult<Self> {
        for (name, bytes) in [
            ("tls.key", TLS_PRIVATE_KEY),
            ("tls.crt", TLS_CERTIFICATE),
            ("ca.crt", TLS_TRUST_ROOT),
        ] {
            write_protected_file(&root.join(name), bytes)?;
        }
        Ok(Self {
            port: ReservedPort::reserve(root)?,
        })
    }

    pub(crate) fn endpoint(&self) -> String {
        format!("https://127.0.0.1:{}", self.port.port)
    }

    fn section(&self, root: &Path) -> String {
        format!(
            "[server.application_listener]\nmode = \"direct_tls\"\nlisten = \"127.0.0.1:{port}\"\n\
             public_endpoint = {endpoint:?}\ncertificate_chain = {certificate:?}\n\
             private_key = {key:?}\n",
            port = self.port.port,
            endpoint = self.endpoint(),
            certificate = root.join("tls.crt"),
            key = root.join("tls.key"),
        )
    }

    fn client(&self, root: &Path) -> TestResult<riffdb_config::TlsClientConfig> {
        use riffdb_config::{
            CanonicalHttpsEndpoint, ProtectedFilePath, TlsClientConfig, TlsServerIdentity,
        };
        Ok(TlsClientConfig::new(
            CanonicalHttpsEndpoint::parse(&self.endpoint())?,
            ProtectedFilePath::new(root.join("ca.crt"))?,
            TlsServerIdentity::parse("127.0.0.1")?,
            Duration::from_secs(5),
            Duration::from_secs(30),
            std::num::NonZeroU32::MIN,
            std::num::NonZeroU32::MIN,
        )?)
    }
}

/// A replicated primary's replication authority: the follower credential,
/// the fence operator, and its follower's first registration.
pub(crate) struct Replication {
    pub(crate) token: String,
    pub(crate) fence: CallMetadata,
    pub(crate) target: v1::ReplicationFollowerTarget,
    pub(crate) generation: u64,
}

/// The second phase of a switchover begun by [`Database::switchover_to`]:
/// the demoted primary's delta attach to the promoted node.
pub(crate) struct Switchover {
    request: v1::DemotePrimaryToFollowerRequest,
    fence: CallMetadata,
}

impl Database {
    /// How a client reaches this database's daemon serving at `address`.
    pub(crate) fn connector(&self, address: SocketAddr) -> TestResult<Connector> {
        Ok(match &self.tls {
            Some(tls) => Connector::Tls(tls.client(&self.root)?),
            None => Connector::Cleartext(address),
        })
    }

    pub(crate) async fn connect(&self, address: SocketAddr) -> TestResult<RiffDbClient> {
        self.connector(address)?.connect().await
    }

    /// A primary that serves verified TLS, so a follower can replicate it
    /// and a switchover can promote that follower.
    pub(crate) fn replicated(label: &str, profile: Profile, outbox: bool) -> TestResult<Self> {
        let mut database = Self::configured_with(label, profile, outbox, "")?;
        database.tls = Some(TlsListener::reserve(&database.root)?);
        database.write_configuration()?;
        Ok(database)
    }

    /// Creates the replication and fence capabilities on this primary,
    /// serving at `address`, and registers its follower's hold.
    pub(crate) async fn replication(&self, address: SocketAddr) -> TestResult<Replication> {
        let admin = self.authenticated()?;
        let mut client = self.connect(address).await?;
        let health = rpc(
            "authenticated health",
            client.health(
                v1::HealthRequest {
                    request_id: Some(request_id()?),
                },
                &admin,
            ),
        )
        .await?;
        let Some(v1::health_response::Result::Authenticated(health)) = health.result else {
            return Err(failure("the primary's health was not authenticated"));
        };
        let lineage = health
            .database_lineage
            .ok_or_else(|| failure("the primary reported no lineage"))?;
        let target = v1::ReplicationFollowerTarget {
            database_id: lineage.database_id,
            history_incarnation: health.history_incarnation,
            leadership_epoch: lineage.leadership_epoch,
            hold_id: vec![FOLLOWER_HOLD; 16],
        };
        let token = create_capability(
            &mut client,
            &admin,
            "journal-test-follower",
            v1::capability_permission::Permission::ReplicateChangelog(v1::Unit {}),
        )
        .await?;
        let fence = create_capability(
            &mut client,
            &admin,
            "journal-test-fence-operator",
            v1::capability_permission::Permission::FenceReplicationPrimary(v1::Unit {}),
        )
        .await?;
        let generation = register_follower(&mut client, &admin, target.clone()).await?;
        write_protected_file(&self.root.join("replication.token"), token.as_bytes())?;
        Ok(Replication {
            token,
            fence: CallMetadata::authenticated(BearerCredential::new(&fence)?),
            target,
            generation,
        })
    }

    /// A follower of `primary`, in a fresh directory with the same keys,
    /// extent profile, outbox and further configuration, replicating it
    /// under its registered hold. Its spawns run in follower mode until a
    /// switchover promotes it.
    pub(crate) fn follower_of(primary: &Self, replication: &Replication) -> TestResult<Self> {
        let source_tls = primary
            .tls
            .as_ref()
            .ok_or_else(|| failure("a follower needs a TLS primary"))?;
        let mut follower = Self::configured_with(
            "journal-follower",
            primary.profile,
            primary.outbox,
            &primary.extra,
        )?;
        let tls = TlsListener::reserve(&follower.root)?;
        write_protected_file(
            &follower.root.join("replication.token"),
            replication.token.as_bytes(),
        )?;
        let database_id = riffdb_types::DatabaseId::from_bytes(
            replication
                .target
                .database_id
                .as_slice()
                .try_into()
                .map_err(|_| failure("database identity length"))?,
        )
        .map_err(|_| failure("database identity"))?;
        follower.source = Some(format!(
            "[server.replication_source]\nendpoint = {endpoint:?}\ntrust_root = {trust:?}\n\
             server_name = \"127.0.0.1\"\ncredential_file = {credential:?}\n\
             database = \"default\"\ndatabase_id = \"{database_id}\"\n\
             history_incarnation = {incarnation}\nleadership_epoch = {epoch}\n\
             hold_id = \"{hold}\"\n",
            endpoint = source_tls.endpoint(),
            trust = follower.root.join("ca.crt"),
            credential = follower.root.join("replication.token"),
            incarnation = replication.target.history_incarnation,
            epoch = replication.target.leadership_epoch,
            hold = format!("{FOLLOWER_HOLD:02x}").repeat(16),
        ));
        follower.tls = Some(tls);
        follower.token = primary.token.clone();
        follower.active_contract = primary.active_contract.clone();
        follower.next_command = primary.next_command;
        follower.next_allocation = primary.next_allocation;
        follower.write_configuration()?;
        Ok(follower)
    }

    /// Phase 1 of a lossless switchover from this primary, serving at
    /// `address`, to `follower`, serving at `follower_address`: once the
    /// follower has caught up, demote this primary to a fenced standby,
    /// promote the follower, and register this node's re-attach hold on it.
    /// The promoted node keeps its process, environment and configuration;
    /// its later spawns run as a primary. The demoted primary attaches by
    /// delta through [`Switchover::attach`].
    pub(crate) async fn switchover_to(
        &self,
        address: SocketAddr,
        follower: &mut Self,
        follower_address: SocketAddr,
        replication: &Replication,
    ) -> TestResult<Switchover> {
        let admin = self.authenticated()?;
        self.caught_up(address, follower, follower_address).await?;
        let fence_operation_id = request_id()?;
        let prepare = v1::DemotePrimaryToFollowerRequest {
            request_id: request_id()?,
            fence_operation_id: fence_operation_id.clone(),
            target: Some(replication.target.clone()),
            registration_generation: replication.generation,
            ..Default::default()
        };
        let mut primary = self.connect(address).await?;
        let handoff = rpc(
            "switchover preparation",
            primary.demote_primary_to_follower(prepare.clone(), &replication.fence),
        )
        .await?;
        match handoff.result {
            Some(v1::demote_primary_to_follower_response::Result::Receipt(handoff))
                if !handoff.attached_as_follower => {}
            other => {
                return Err(failure(format!(
                    "the primary was not demoted to a standby: {other:?}"
                )));
            }
        }
        let mut promoted = follower.connect(follower_address).await?;
        let receipt = rpc(
            "lossless promotion",
            promoted.promote_follower(
                v1::PromoteFollowerRequest {
                    request_id: request_id()?,
                    operation_id: request_id()?,
                    fence_operation_id,
                    target: Some(replication.target.clone()),
                    registration_generation: replication.generation,
                    lossless_switchover: true,
                    accept_cutover_loss_operation_id: Vec::new(),
                },
                &admin,
            ),
        )
        .await?
        .receipt
        .ok_or_else(|| failure("the promotion returned no receipt"))?;
        register_follower(
            &mut promoted,
            &admin,
            v1::ReplicationFollowerTarget {
                leadership_epoch: receipt.leadership_epoch,
                hold_id: vec![REATTACH_HOLD; 16],
                ..replication.target.clone()
            },
        )
        .await?;
        follower.source = None;
        follower.write_configuration()?;
        follower.next_command = follower.next_command.max(self.next_command);
        follower.next_allocation = follower.next_allocation.max(self.next_allocation);
        let tls = follower
            .tls
            .as_ref()
            .ok_or_else(|| failure("a promoted follower serves TLS"))?;
        Ok(Switchover {
            request: v1::DemotePrimaryToFollowerRequest {
                request_id: request_id()?,
                new_source_endpoint: tls.endpoint(),
                new_source_server_name: "127.0.0.1".into(),
                new_follower_hold_id: vec![REATTACH_HOLD; 16],
                new_leadership_epoch: receipt.leadership_epoch,
                handoff_promotion_receipt: receipt.handoff_promotion_receipt,
                new_source_trust_root_path: self.root.join("ca.crt").display().to_string(),
                new_source_credential_path: self
                    .root
                    .join("replication.token")
                    .display()
                    .to_string(),
                ..prepare
            },
            fence: replication.fence.clone(),
        })
    }

    /// Waits until `follower` has applied every commit this primary reports.
    pub(crate) async fn caught_up(
        &self,
        address: SocketAddr,
        follower: &Self,
        follower_address: SocketAddr,
    ) -> TestResult<()> {
        let target = self.stats(address).await?.last_commit_sequence;
        let deadline = Instant::now() + CATCH_UP_TIMEOUT;
        loop {
            if follower
                .stats(follower_address)
                .await
                .is_ok_and(|stats| stats.last_commit_sequence >= target)
            {
                return Ok(());
            }
            if Instant::now() > deadline {
                return Err(failure(format!(
                    "the follower never applied the primary's commits through {target:?}"
                )));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

impl Switchover {
    /// Sends phase 2 to the demoted `primary`, serving at `address`: it
    /// re-attaches to the promoted node by delta, from its handoff point.
    pub(crate) async fn attach(self, primary: &Database, address: SocketAddr) -> TestResult<()> {
        let mut client = primary.connect(address).await?;
        let attached = rpc(
            "demoted primary attachment",
            client.demote_primary_to_follower(self.request, &self.fence),
        )
        .await?;
        match attached.result {
            Some(v1::demote_primary_to_follower_response::Result::Receipt(attached))
                if attached.attached_as_follower =>
            {
                Ok(())
            }
            other => Err(failure(format!(
                "the demoted primary did not attach: {other:?}"
            ))),
        }
    }
}

/// Creates a capability holding exactly `permission` and returns its token.
async fn create_capability(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    principal: &str,
    permission: v1::capability_permission::Permission,
) -> TestResult<String> {
    let response = rpc(
        "capability creation",
        client.create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: request_id()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: request_id()?,
                principal_id: principal.to_owned(),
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
                        permission: Some(permission),
                    }],
                    max_scan_rows: 100,
                    ..Default::default()
                }),
            },
            admin,
        ),
    )
    .await?;
    let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
        return Err(failure("capability creation was not a normal creation"));
    };
    match normal.result {
        Some(v1::normal_create_capability_result::Result::Created(created)) => Ok(created.token),
        other => Err(failure(format!("no fresh capability: {other:?}"))),
    }
}

/// Registers a follower hold for `target` and returns its generation.
async fn register_follower(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    target: v1::ReplicationFollowerTarget,
) -> TestResult<u64> {
    let response = rpc(
        "follower registration",
        client.register_follower(
            v1::RegisterFollowerRequest {
                request_id: request_id()?,
                target: Some(target),
                hold_budget_sequences: HOLD_BUDGET_SEQUENCES,
                expires_at_application_sequence: None,
            },
            admin,
        ),
    )
    .await?;
    match response.result {
        Some(v1::register_follower_response::Result::Receipt(registered)) => {
            Ok(registered.registration_generation)
        }
        other => Err(failure(format!("no follower registration: {other:?}"))),
    }
}
