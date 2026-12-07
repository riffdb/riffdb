#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof of ADR-0391 Amendment 1: an anonymous caller cannot tell
//! the serving lifecycle stages of a database apart, and a selector that
//! selects no database is answered as a failed authentication.
//!
//! One `riffdbd` child hosts two databases under production durability, with
//! gRPC on a verified direct-TLS listener and REST and hosted MCP on loopback.
//! The test brings `alpha` through `BootstrapRequired`, `DeploymentRequired`
//! and `Ready`, then restarts it with an exhausted application allocator
//! (`Exhausted`). In each stage it sends every probe with no credential and
//! with a well-formed credential that was never issued, to the known alias
//! and through each failing selector.

use std::collections::BTreeMap;
use std::error::Error;
use std::fs;
use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use riffdb_auth::bootstrap_secret::{
    BootstrapCredential as RetainedBootstrapCredential, SystemEntropy,
    generate_bootstrap_credential,
};
use riffdb_client_rust::generated::legal_spend::CONTRACT_LINEAGE;
use riffdb_client_rust::{
    BackupNameV1, BearerCredential, BootstrapCallMetadata,
    BootstrapCredential as TransportBootstrapCredential, CallMetadata, DatabaseAlias, RiffDbClient,
    generate_capability_id, generate_contract_migration_operation_id,
    generate_offline_maintenance_operation_id, generate_request_id, v1,
};
use riffdb_errors::PublicErrorKind;
use riffdb_proto::app::v1 as app_v1;
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
use tonic::client::Grpc;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use tonic::{Code, Request, Status};

const CHILD_MODE: &str = "RIFFDB_ANONYMOUS_LIFECYCLE_PROBES_CHILD";
/// The fixture switch that reports an exhausted application allocator.
const EXHAUSTED_FIXTURE: &str = "RIFFDB_TEST_APPLICATION_ALLOCATOR_EXHAUSTED";
const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const START_TIMEOUT: Duration = Duration::from_secs(30);
const STOP_TIMEOUT: Duration = Duration::from_secs(30);
const RPC_TIMEOUT: Duration = Duration::from_secs(15);
const AUDIENCE: &str = "riffdb-anonymous-lifecycle-probes";
const BOOTSTRAP_UNIX_MILLISECONDS: u64 = 1_700_000_000_000;
const CAPABILITY_KEYS: &[u8] = b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEYS: &[u8] = b"riffdb-idempotency-digest-keys-v1\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";
const BUDGET_CONTRACT: &str = include_str!("../../contracts/examples/budget.riff");
/// The fixed public message of every gRPC authentication refusal.
const UNAUTHENTICATED_MESSAGE: &str = "authentication failed";
/// The fixed message of the `riffdb.app.v1` authorization-denied envelope.
const APPLICATION_REFUSAL_MESSAGE: &str = "application operation is not authorized";
const KNOWN_ALIAS: &str = "alpha";
const OTHER_ALIAS: &str = "beta";

static NEXT_ROOT: AtomicU64 = AtomicU64::new(1);

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

fn main() -> ExitCode {
    if std::env::var_os(CHILD_MODE).is_some() {
        return riffdb_server::riffdbd_main();
    }
    let arguments = std::env::args().skip(1).collect::<Vec<_>>();
    if arguments.iter().any(|argument| argument == "--ignored") {
        return ExitCode::SUCCESS;
    }
    if arguments.iter().any(|argument| argument == "--list") {
        println!("anonymous_callers_cannot_tell_serving_lifecycle_stages_apart: test");
        return ExitCode::SUCCESS;
    }
    match anonymous_callers_cannot_tell_serving_lifecycle_stages_apart() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("anonymous lifecycle probes failed: {error}");
            ExitCode::FAILURE
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Stage {
    BootstrapRequired,
    DeploymentRequired,
    Ready,
    Exhausted,
}

impl Stage {
    /// The stages in which the database can authenticate (decision 1).
    const SERVING: [Self; 3] = [Self::DeploymentRequired, Self::Ready, Self::Exhausted];
    const ALL: [Self; 4] = [
        Self::BootstrapRequired,
        Self::DeploymentRequired,
        Self::Ready,
        Self::Exhausted,
    ];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Selector {
    Known,
    Unknown,
    Malformed,
    Duplicated,
    Absent,
}

impl Selector {
    const FAILING: [Self; 4] = [
        Self::Unknown,
        Self::Malformed,
        Self::Duplicated,
        Self::Absent,
    ];

    /// The `riffdb-database` values this selector sends.
    fn values(self) -> &'static [&'static str] {
        match self {
            Self::Known => &[KNOWN_ALIAS],
            Self::Unknown => &["unknown"],
            Self::Malformed => &["INVALID"],
            Self::Duplicated => &[KNOWN_ALIAS, OTHER_ALIAS],
            Self::Absent => &[],
        }
    }

    /// REST selects by path segment, so only a single alias is expressible.
    fn rest_path_alias(self) -> Option<&'static str> {
        match self {
            Self::Known => Some(KNOWN_ALIAS),
            Self::Unknown => Some("unknown"),
            Self::Malformed => Some("INVALID"),
            Self::Duplicated | Self::Absent => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Credential {
    Absent,
    Unissued,
}

/// One answer, kept whole so equality is byte equality.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Answer {
    Grpc {
        code: Code,
        message: String,
        details: Vec<u8>,
    },
    Http {
        status: u16,
        headers: Vec<String>,
        body: Vec<u8>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    Unary,
    ServerStreaming,
    Bidirectional,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Probe {
    Execute,
    GetEntity,
    Stats,
    CreateOfflineBackup,
    RestoreOfflineBackup,
    CheckContractMigration,
    StartApplicationExport,
    StartApplicationReimport,
    PromoteFollower,
    DemotePrimaryToFollower,
    NormalCreateCapability,
    StreamChangelog,
    SessionOpen,
    SubscribeCommits,
    WatchNamedQuery,
    ApplicationDescribeContract,
    ApplicationDescribeContractMalformed,
    ApplicationExecuteQuery,
    RestCommand,
    McpToolsList,
}

impl Probe {
    const ALL: [Self; 20] = [
        Self::Execute,
        Self::GetEntity,
        Self::Stats,
        Self::CreateOfflineBackup,
        Self::RestoreOfflineBackup,
        Self::CheckContractMigration,
        Self::StartApplicationExport,
        Self::StartApplicationReimport,
        Self::PromoteFollower,
        Self::DemotePrimaryToFollower,
        Self::NormalCreateCapability,
        Self::StreamChangelog,
        Self::SessionOpen,
        Self::SubscribeCommits,
        Self::WatchNamedQuery,
        Self::ApplicationDescribeContract,
        Self::ApplicationDescribeContractMalformed,
        Self::ApplicationExecuteQuery,
        Self::RestCommand,
        Self::McpToolsList,
    ];

    fn grpc(self) -> Option<(&'static str, Shape)> {
        use Shape::{Bidirectional, ServerStreaming, Unary};
        Some(match self {
            Self::Execute => ("/riffdb.v1.CommandService/Execute", Unary),
            Self::GetEntity => ("/riffdb.v1.QueryService/GetEntity", Unary),
            Self::Stats => ("/riffdb.v1.AdminService/Stats", Unary),
            Self::CreateOfflineBackup => ("/riffdb.v1.AdminService/CreateOfflineBackup", Unary),
            Self::RestoreOfflineBackup => ("/riffdb.v1.AdminService/RestoreOfflineBackup", Unary),
            Self::CheckContractMigration => {
                ("/riffdb.v1.AdminService/CheckContractMigration", Unary)
            }
            Self::StartApplicationExport => {
                ("/riffdb.v1.AdminService/StartApplicationExport", Unary)
            }
            Self::StartApplicationReimport => {
                ("/riffdb.v1.AdminService/StartApplicationReimport", Unary)
            }
            Self::PromoteFollower => ("/riffdb.v1.AdminService/PromoteFollower", Unary),
            Self::DemotePrimaryToFollower => {
                ("/riffdb.v1.AdminService/DemotePrimaryToFollower", Unary)
            }
            Self::NormalCreateCapability => ("/riffdb.v1.AdminService/CreateCapability", Unary),
            Self::StreamChangelog => (
                "/riffdb.v1.ReplicationService/StreamChangelog",
                Bidirectional,
            ),
            Self::SessionOpen => ("/riffdb.v1.ApplicationSessionService/Open", Bidirectional),
            Self::SubscribeCommits => {
                ("/riffdb.v1.CommitService/SubscribeCommits", ServerStreaming)
            }
            Self::WatchNamedQuery => ("/riffdb.v1.QueryService/WatchNamedQuery", ServerStreaming),
            Self::ApplicationDescribeContract | Self::ApplicationDescribeContractMalformed => (
                "/riffdb.app.v1.ApplicationQueryService/DescribeContract",
                Unary,
            ),
            Self::ApplicationExecuteQuery => {
                ("/riffdb.app.v1.ApplicationQueryService/ExecuteQuery", Unary)
            }
            Self::RestCommand | Self::McpToolsList => return None,
        })
    }

    fn is_application(self) -> bool {
        matches!(
            self,
            Self::ApplicationDescribeContract
                | Self::ApplicationDescribeContractMalformed
                | Self::ApplicationExecuteQuery
        )
    }

    /// Probes that refuse a missing credential before selecting a database,
    /// in every stage: the restore exception (ADR-0394) and `CreateCapability`,
    /// whose mode is in the body. Without a credential they answer the serving
    /// refusal even before bootstrap, which reveals nothing.
    fn refuses_a_missing_credential_first(self) -> bool {
        matches!(
            self,
            Self::RestoreOfflineBackup | Self::NormalCreateCapability
        )
    }
}

type Key = (Stage, Probe, Selector, Credential);

// ADR-0391 Amendment 1 decision 9.
// req: NET-008
fn anonymous_callers_cannot_tell_serving_lifecycle_stages_apart() -> TestResult<()> {
    let root = TestRoot::new()?;
    let ports = Ports::reserve()?;
    let config = root.write_daemon_config(&ports)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let unissued = generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS, &SystemEntropy)?;
    let unissued = std::str::from_utf8(unissued.token().expose_secret())?.to_owned();
    let mut answers = BTreeMap::new();
    let mut health = Vec::new();
    let mut failures = Vec::new();

    // First run: BootstrapRequired, DeploymentRequired and Ready.
    let mut daemon = Daemon::start(&runtime, &root, &config, &ports, false)?;
    let first = (|| -> TestResult<(Administrator, String)> {
        let probes = Probes::new(&runtime, &daemon, &ports, &unissued)?;
        probes.record(Stage::BootstrapRequired, &mut answers)?;
        health.push(probes.anonymous_health()?);
        let mut admin = runtime.block_on(Administrator::bootstrap(daemon.channel.clone()))?;
        for stage in [Stage::DeploymentRequired, Stage::Ready] {
            if stage == Stage::Ready {
                runtime.block_on(admin.deploy_budget_contract())?;
            }
            probes.record_without_writes(stage, &mut admin, &root, &mut answers, &mut failures)?;
            health.push(probes.anonymous_health()?);
        }
        let revoked = runtime.block_on(admin.revoked_credential())?;
        probes.check_revoked(Stage::Ready, &revoked, &mut failures)?;
        Ok((admin, revoked))
    })();
    daemon.stop()?;
    let (mut admin, revoked) = first?;

    // Second run: the same store with an exhausted application allocator.
    let daemon = Daemon::start(&runtime, &root, &config, &ports, true)?;
    let second = (|| -> TestResult<()> {
        admin.reconnect(daemon.channel.clone());
        if !runtime.block_on(admin.coordinator_unavailable())? {
            return Err("the exhausted-allocator fixture did not reach Exhausted".into());
        }
        let probes = Probes::new(&runtime, &daemon, &ports, &unissued)?;
        probes.record_without_writes(
            Stage::Exhausted,
            &mut admin,
            &root,
            &mut answers,
            &mut failures,
        )?;
        health.push(probes.anonymous_health()?);
        probes.check_revoked(Stage::Exhausted, &revoked, &mut failures)?;
        Ok(())
    })();
    let mut daemon = daemon;
    daemon.stop()?;
    second?;
    drop(runtime);

    check_serving_answers(&answers, &mut failures);
    check_selector_answers(&answers, &mut failures);
    check_bootstrap_answers(&answers, &mut failures);
    if health.windows(2).any(|pair| pair[0] != pair[1]) {
        failures.push(format!(
            "anonymous health changed across stages: {health:?}"
        ));
    }
    if !failures.is_empty() {
        for failure in &failures {
            eprintln!("anonymous-lifecycle-probes FAILED: {failure}");
        }
        return Err(format!("{} requirement violations", failures.len()).into());
    }
    eprintln!("anonymous-lifecycle-probes phase=complete");
    Ok(())
}

/// In every serving stage each probe to the known alias is refused
/// identically, with no credential and with an unissued one.
fn check_serving_answers(answers: &BTreeMap<Key, Answer>, failures: &mut Vec<String>) {
    for probe in Probe::ALL {
        let reference = &answers[&(Stage::Ready, probe, Selector::Known, Credential::Absent)];
        if !is_authentication_refusal(probe, reference) {
            failures.push(format!(
                "{probe:?} with no credential in Ready is not an authentication refusal: \
                 {reference:?}"
            ));
        }
        for stage in Stage::SERVING {
            for credential in [Credential::Absent, Credential::Unissued] {
                let answer = &answers[&(stage, probe, Selector::Known, credential)];
                if answer != reference {
                    failures.push(format!(
                        "{probe:?} {stage:?} {credential:?}: {answer:?} differs from \
                         Ready with no credential {reference:?}"
                    ));
                }
            }
        }
    }
}

/// Every failing selector, in every stage, gets the serving answer the known
/// alias gets with no credential.
fn check_selector_answers(answers: &BTreeMap<Key, Answer>, failures: &mut Vec<String>) {
    for probe in Probe::ALL {
        let reference = &answers[&(Stage::Ready, probe, Selector::Known, Credential::Absent)];
        for stage in Stage::ALL {
            for selector in Selector::FAILING {
                for credential in [Credential::Absent, Credential::Unissued] {
                    let Some(answer) = answers.get(&(stage, probe, selector, credential)) else {
                        continue;
                    };
                    if answer != reference {
                        failures.push(format!(
                            "{probe:?} {stage:?} {selector:?} selector {credential:?}: \
                             {answer:?} differs from the known alias {reference:?}"
                        ));
                    }
                }
            }
        }
    }
}

/// Before bootstrap the known alias cannot authenticate, so its gRPC probes
/// keep answering `StorageUnavailable` without reading the body (decision 2),
/// except where a missing credential is refused first.
fn check_bootstrap_answers(answers: &BTreeMap<Key, Answer>, failures: &mut Vec<String>) {
    for probe in Probe::ALL
        .into_iter()
        .filter(|probe| probe.grpc().is_some())
    {
        for credential in [Credential::Absent, Credential::Unissued] {
            let answer = &answers[&(Stage::BootstrapRequired, probe, Selector::Known, credential)];
            if probe.refuses_a_missing_credential_first() && credential == Credential::Absent {
                let serving = &answers[&(Stage::Ready, probe, Selector::Known, Credential::Absent)];
                if answer != serving {
                    failures.push(format!(
                        "{probe:?} BootstrapRequired with no credential: {answer:?} differs \
                         from the serving refusal {serving:?}"
                    ));
                }
                continue;
            }
            if !is_storage_unavailable(probe, answer) {
                failures.push(format!(
                    "{probe:?} BootstrapRequired {credential:?}: expected \
                     StorageUnavailable, got {answer:?}"
                ));
            }
        }
    }
}

fn is_authentication_refusal(probe: Probe, answer: &Answer) -> bool {
    match answer {
        Answer::Grpc {
            code,
            message,
            details,
        } if probe.is_application() => {
            // The existing `riffdb.app.v1` envelope for a failed
            // authentication: `AuthorizationDenied`.
            *code == Code::PermissionDenied
                && message == APPLICATION_REFUSAL_MESSAGE
                && !details.is_empty()
        }
        Answer::Grpc {
            code,
            message,
            details,
        } => {
            *code == Code::Unauthenticated
                && message == UNAUTHENTICATED_MESSAGE
                && details.is_empty()
        }
        Answer::Http { status, .. } => *status == 401,
    }
}

fn is_storage_unavailable(probe: Probe, answer: &Answer) -> bool {
    let Answer::Grpc { code, details, .. } = answer else {
        return false;
    };
    if *code != Code::Unavailable {
        return false;
    }
    probe.is_application()
        || riffdb_proto::decode_public_error(details)
            .is_ok_and(|error| error.kind() == PublicErrorKind::StorageUnavailable)
}

/// One running `riffdbd` and a verified TLS channel to it.
struct Daemon {
    process: Option<ChildProcessController>,
    address: SocketAddr,
    trust_root: Vec<u8>,
    /// The administrator's connection. Probes never share it.
    channel: Channel,
}

impl Daemon {
    fn start(
        runtime: &tokio::runtime::Runtime,
        root: &TestRoot,
        config: &Path,
        ports: &Ports,
        exhausted: bool,
    ) -> TestResult<Self> {
        let mut specification = ChildProcessSpec::new(std::env::current_exe()?)?
            .clear_environment()
            .arg("--config")?
            .arg(config.as_os_str().to_owned())?
            .env(CHILD_MODE, "1")?;
        if exhausted {
            specification = specification.env(EXHAUSTED_FIXTURE, "1")?;
        }
        let process = ChildProcessController::spawn(&specification)?;
        process.wait_for_readiness(READY_PREFIX, START_TIMEOUT)?;
        let trust_root = fs::read(root.trust_root())?;
        let channel = connect(runtime, ports.grpc, &trust_root)?;
        Ok(Self {
            process: Some(process),
            address: ports.grpc,
            trust_root,
            channel,
        })
    }

    /// A new, unauthenticated HTTP/2 connection to this daemon.
    fn connect(&self, runtime: &tokio::runtime::Runtime) -> TestResult<Channel> {
        connect(runtime, self.address, &self.trust_root)
    }
}

/// A new HTTP/2 connection over verified TLS.
fn connect(
    runtime: &tokio::runtime::Runtime,
    address: SocketAddr,
    trust_root: &[u8],
) -> TestResult<Channel> {
    Ok(runtime.block_on(
        Endpoint::from_shared(format!("https://{address}"))?
            .connect_timeout(Duration::from_secs(5))
            .timeout(RPC_TIMEOUT)
            .tls_config(
                ClientTlsConfig::new()
                    .domain_name("127.0.0.1")
                    .ca_certificate(Certificate::from_pem(trust_root)),
            )?
            .connect(),
    )?)
}

impl Daemon {
    fn stop(&mut self) -> TestResult<()> {
        let Some(mut process) = self.process.take() else {
            return Ok(());
        };
        let exit = process.shutdown_cleanly(b"shutdown\n", STOP_TIMEOUT)?;
        if !exit.status.success() {
            return Err("the daemon did not drain cleanly".into());
        }
        Ok(())
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

struct Probes<'a> {
    runtime: &'a tokio::runtime::Runtime,
    channel: Channel,
    ports: &'a Ports,
    unissued: &'a str,
}

impl<'a> Probes<'a> {
    /// Probes on their own connection, never the administrator's.
    fn new(
        runtime: &'a tokio::runtime::Runtime,
        daemon: &Daemon,
        ports: &'a Ports,
        unissued: &'a str,
    ) -> TestResult<Self> {
        Ok(Self {
            runtime,
            channel: daemon.connect(runtime)?,
            ports,
            unissued,
        })
    }

    fn record(&self, stage: Stage, answers: &mut BTreeMap<Key, Answer>) -> TestResult<()> {
        for probe in Probe::ALL {
            for selector in [Selector::Known].into_iter().chain(Selector::FAILING) {
                for credential in [Credential::Absent, Credential::Unissued] {
                    if let Some(answer) = self.probe(probe, selector, credential)? {
                        answers.insert((stage, probe, selector, credential), answer);
                    }
                }
            }
        }
        Ok(())
    }

    /// Records a serving stage and requires that the probes wrote nothing:
    /// the commit sequence and the backup root are unchanged.
    fn record_without_writes(
        &self,
        stage: Stage,
        admin: &mut Administrator,
        root: &TestRoot,
        answers: &mut BTreeMap<Key, Answer>,
        failures: &mut Vec<String>,
    ) -> TestResult<()> {
        let before = (
            self.runtime.block_on(admin.last_commit_sequence())?,
            root.backup_listing(KNOWN_ALIAS)?,
        );
        self.record(stage, answers)?;
        let after = (
            self.runtime.block_on(admin.last_commit_sequence())?,
            root.backup_listing(KNOWN_ALIAS)?,
        );
        if before != after {
            failures.push(format!(
                "anonymous probes wrote in {stage:?}: (commit sequence, backup root) \
                 {before:?} -> {after:?}"
            ));
        }
        Ok(())
    }

    fn bearer(&self, credential: Credential) -> Option<String> {
        match credential {
            Credential::Absent => None,
            Credential::Unissued => Some(format!("Bearer {}", self.unissued)),
        }
    }

    fn probe(
        &self,
        probe: Probe,
        selector: Selector,
        credential: Credential,
    ) -> TestResult<Option<Answer>> {
        if probe.grpc().is_some() {
            return self
                .grpc_answer(probe, selector, self.bearer(credential).as_deref())
                .map(Some);
        }
        let bearer = self.bearer(credential);
        match probe {
            Probe::RestCommand => {
                let Some(alias) = selector.rest_path_alias() else {
                    return Ok(None);
                };
                let mut headers = vec![("content-type", "application/json".to_owned())];
                if let Some(bearer) = bearer {
                    headers.push(("authorization", bearer));
                }
                http_exchange(
                    self.ports.http,
                    &format!("/v1/databases/{alias}/commands/create_budget"),
                    &headers,
                    b"{}",
                )
                .map(Some)
            }
            Probe::McpToolsList => {
                let mut headers = vec![
                    ("content-type", "application/json".to_owned()),
                    ("accept", "application/json, text/event-stream".to_owned()),
                ];
                for value in selector.values() {
                    headers.push((riffdb_proto::DATABASE_METADATA_KEY, (*value).to_owned()));
                }
                if let Some(bearer) = bearer {
                    headers.push(("authorization", bearer));
                }
                http_exchange(
                    self.ports.mcp,
                    "/mcp",
                    &headers,
                    br#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#,
                )
                .map(Some)
            }
            _ => Err(format!("{probe:?} has no transport").into()),
        }
    }

    fn grpc_answer(
        &self,
        probe: Probe,
        selector: Selector,
        bearer: Option<&str>,
    ) -> TestResult<Answer> {
        let (path, shape) = probe
            .grpc()
            .ok_or_else(|| format!("{probe:?} is not a gRPC probe"))?;
        let mut metadata = MetadataMap::new();
        for value in selector.values() {
            metadata.append(
                riffdb_proto::DATABASE_METADATA_KEY,
                MetadataValue::from_static(value),
            );
        }
        if let Some(bearer) = bearer {
            let mut value: MetadataValue<_> = bearer.parse()?;
            value.set_sensitive(true);
            metadata.insert("authorization", value);
        }
        let body = grpc_body(probe)?;
        let status = self
            .runtime
            .block_on(call(&self.channel, path, shape, body, metadata))
            .ok_or_else(|| format!("{probe:?} was served"))?;
        Ok(Answer::Grpc {
            code: status.code(),
            message: status.message().to_owned(),
            details: status.details().to_vec(),
        })
    }

    /// A revoked credential's answers to a valid and a malformed
    /// `DescribeContract`. They must be equal: the revoked holder cannot use
    /// the refusal to test a body (ADR-0391 decision 4).
    fn check_revoked(
        &self,
        stage: Stage,
        revoked: &str,
        failures: &mut Vec<String>,
    ) -> TestResult<()> {
        let bearer = format!("Bearer {revoked}");
        let valid = self.grpc_answer(
            Probe::ApplicationDescribeContract,
            Selector::Known,
            Some(&bearer),
        )?;
        let malformed = self.grpc_answer(
            Probe::ApplicationDescribeContractMalformed,
            Selector::Known,
            Some(&bearer),
        )?;
        let revoked_envelope = matches!(
            &valid,
            Answer::Grpc { code, details, .. }
                if *code == Code::PermissionDenied && !details.is_empty()
        );
        if !revoked_envelope {
            failures.push(format!(
                "a revoked credential in {stage:?} is not refused with the application \
                 envelope: {valid:?}"
            ));
        }
        if valid != malformed {
            failures.push(format!(
                "a revoked credential in {stage:?} tells bodies apart: valid {valid:?}, \
                 malformed {malformed:?}"
            ));
        }
        Ok(())
    }

    /// The anonymous gRPC `Health` and `GET /v1/health`, both without a
    /// credential, a request id or database metadata.
    fn anonymous_health(&self) -> TestResult<(Answer, Answer)> {
        let grpc = match self.runtime.block_on(unary(
            &self.channel,
            "/riffdb.v1.AdminService/Health",
            prost_bytes(&v1::HealthRequest { request_id: None }),
            MetadataMap::new(),
        )) {
            Ok(body) => {
                let response = <v1::HealthResponse as prost::Message>::decode(body.as_slice())?;
                let expected = v1::HealthResponse {
                    result: Some(v1::health_response::Result::PreBootstrap(
                        v1::PreBootstrapHealth {
                            lifecycle: v1::PreBootstrapLifecycle::Unspecified as i32,
                            liveness: true,
                            readiness: false,
                        },
                    )),
                    database_alias: String::new(),
                    authentication_audience: String::new(),
                };
                if response != expected {
                    return Err(
                        format!("anonymous gRPC health is not restricted: {response:?}").into(),
                    );
                }
                Answer::Http {
                    status: 200,
                    headers: Vec::new(),
                    body,
                }
            }
            Err(status) => return Err(format!("anonymous gRPC health failed: {status:?}").into()),
        };
        let rest = http_get(self.ports.http, "/v1/health")?;
        let Answer::Http { status, body, .. } = &rest else {
            return Err("GET /v1/health returned no HTTP answer".into());
        };
        let parsed: serde_json::Value = serde_json::from_slice(http_body(body))?;
        if *status != 200 || parsed != serde_json::json!({ "status": "alive" }) {
            return Err(format!("anonymous REST health is not constant: {status} {parsed}").into());
        }
        Ok((grpc, rest))
    }
}

/// Request bodies. Every probe but the malformed one carries a body that
/// decodes, so a refusal is never a body-validation answer; the probes
/// without a body-dependent route send the empty (default) message.
fn grpc_body(probe: Probe) -> TestResult<Vec<u8>> {
    let request_id = generate_request_id()?.into_bytes().to_vec();
    Ok(match probe {
        Probe::Execute => prost_bytes(&v1::ExecuteCommandRequest {
            request_id,
            command_name: "create_budget".to_owned(),
            expected_contract_version: None,
            input: None,
        }),
        Probe::GetEntity => prost_bytes(&v1::GetEntityRequest {
            request_id,
            ..v1::GetEntityRequest::default()
        }),
        Probe::Stats => prost_bytes(&v1::StatsRequest { request_id }),
        Probe::CreateOfflineBackup => prost_bytes(&v1::CreateOfflineBackupRequest {
            request_id,
            operation_id: generate_offline_maintenance_operation_id()?
                .into_bytes()
                .to_vec(),
            backup_name: BackupNameV1::new("anonymous-probe")?.as_str().to_owned(),
        }),
        Probe::RestoreOfflineBackup => prost_bytes(&v1::RestoreOfflineBackupRequest {
            request_id,
            operation_id: generate_offline_maintenance_operation_id()?
                .into_bytes()
                .to_vec(),
            backup_name: BackupNameV1::new("anonymous-probe")?.as_str().to_owned(),
            replacement_confirmation:
                v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget as i32,
        }),
        Probe::CheckContractMigration => prost_bytes(&v1::CheckContractMigrationRequest {
            request_id,
            operation_id: generate_contract_migration_operation_id()?
                .into_bytes()
                .to_vec(),
            candidate_bundle: Vec::new(),
            migration_bundle: Vec::new(),
        }),
        Probe::NormalCreateCapability => prost_bytes(&v1::CreateCapabilityRequest {
            request_id,
            mode: v1::CapabilityCreateMode::Normal as i32,
            ..v1::CreateCapabilityRequest::default()
        }),
        Probe::ApplicationDescribeContract => prost_bytes(&app_v1::DescribeContractRequest {
            contract: None,
            request_id,
        }),
        // A one-byte request id does not convert: before bootstrap the route
        // must still answer `StorageUnavailable` without reading it.
        Probe::ApplicationDescribeContractMalformed => {
            prost_bytes(&app_v1::DescribeContractRequest {
                contract: None,
                request_id: vec![1],
            })
        }
        Probe::StartApplicationExport
        | Probe::StartApplicationReimport
        | Probe::PromoteFollower
        | Probe::DemotePrimaryToFollower
        | Probe::StreamChangelog
        | Probe::SessionOpen
        | Probe::SubscribeCommits
        | Probe::WatchNamedQuery
        | Probe::ApplicationExecuteQuery => Vec::new(),
        Probe::RestCommand | Probe::McpToolsList => {
            return Err(format!("{probe:?} is not a gRPC probe").into());
        }
    })
}

/// The authenticated maintainer of `alpha`, holding the bootstrap capability.
struct Administrator {
    client: RiffDbClient,
    bearer: String,
}

impl Administrator {
    async fn bootstrap(channel: Channel) -> TestResult<Self> {
        let credential =
            generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS, &SystemEntropy)?;
        let token = std::str::from_utf8(credential.token().expose_secret())?.to_owned();
        let mut client = RiffDbClient::from_channel(channel);
        let bootstrap = BootstrapCallMetadata::new(TransportBootstrapCredential::new(&token)?)
            .with_database(DatabaseAlias::new(KNOWN_ALIAS)?);
        tokio::time::timeout(
            RPC_TIMEOUT,
            client.create_bootstrap_capability(bootstrap_request(&credential)?, &bootstrap),
        )
        .await?
        .map_err(|error| format!("bootstrap capability: {error:?}"))?;
        Ok(Self {
            client,
            bearer: token,
        })
    }

    /// Keeps the credential across a daemon restart.
    fn reconnect(&mut self, channel: Channel) {
        self.client = RiffDbClient::from_channel(channel);
    }

    /// Whether authenticated health reports the commit coordinator
    /// unavailable, which is how an exhausted allocator shows.
    async fn coordinator_unavailable(&mut self) -> TestResult<bool> {
        let health = self.authenticated_health().await?;
        Ok(health.components.iter().any(|component| {
            component.component == v1::HealthComponentKind::CommitCoordinator as i32
                && component.status == v1::HealthComponentStatus::Unavailable as i32
        }))
    }

    fn call_metadata(&self) -> TestResult<CallMetadata> {
        Ok(
            CallMetadata::authenticated(BearerCredential::new(&self.bearer)?)
                .with_database(DatabaseAlias::new(KNOWN_ALIAS)?),
        )
    }

    async fn last_commit_sequence(&mut self) -> TestResult<Option<u64>> {
        Ok(self.authenticated_health().await?.last_commit_sequence)
    }

    async fn authenticated_health(&mut self) -> TestResult<v1::AuthenticatedHealth> {
        let metadata = self.call_metadata()?;
        let health = tokio::time::timeout(
            RPC_TIMEOUT,
            self.client.health(
                v1::HealthRequest {
                    request_id: Some(generate_request_id()?.into_bytes().to_vec()),
                },
                &metadata,
            ),
        )
        .await?
        .map_err(|error| format!("authenticated health: {error:?}"))?;
        let Some(v1::health_response::Result::Authenticated(health)) = health.result else {
            return Err("authenticated health returned no authenticated result".into());
        };
        Ok(health)
    }

    /// Issues a normal capability, revokes it, and returns its token.
    async fn revoked_credential(&mut self) -> TestResult<String> {
        use v1::capability_permission::Permission;

        let metadata = self.call_metadata()?;
        let capability_id = generate_capability_id()?;
        let mut request = bootstrap_request_for(capability_id.into_bytes().to_vec())?;
        request.mode = v1::CapabilityCreateMode::Normal as i32;
        request.principal_id = "anonymous-probe-revoked".to_owned();
        if let Some(grant) = request.grant.as_mut() {
            grant.permissions = vec![v1::CapabilityPermission {
                permission: Some(Permission::ReadContract(v1::Unit {})),
            }];
        }
        let created = tokio::time::timeout(
            RPC_TIMEOUT,
            self.client.create_capability(request, &metadata),
        )
        .await?
        .map_err(|error| format!("normal capability: {error:?}"))?;
        let Some(v1::create_capability_response::Result::Normal(
            v1::NormalCreateCapabilityResult {
                result: Some(v1::normal_create_capability_result::Result::Created(created)),
            },
        )) = created.result
        else {
            return Err(format!("the normal capability was not created: {created:?}").into());
        };
        let revoked = tokio::time::timeout(
            RPC_TIMEOUT,
            self.client.revoke_capability(
                v1::RevokeCapabilityRequest {
                    request_id: generate_request_id()?.into_bytes().to_vec(),
                    capability_id: capability_id.into_bytes().to_vec(),
                    reason: v1::RevocationReason::Requested as i32,
                },
                &metadata,
            ),
        )
        .await?
        .map_err(|error| format!("revocation: {error:?}"))?;
        let Some(v1::revoke_capability_response::Result::Revoked(_)) = revoked.result else {
            return Err(format!("the capability was not revoked: {revoked:?}").into());
        };
        Ok(created.token)
    }

    async fn deploy_budget_contract(&mut self) -> TestResult<()> {
        let metadata = self.call_metadata()?;
        let deployed = tokio::time::timeout(
            RPC_TIMEOUT,
            self.client.deploy_contract(
                v1::DeployContractRequest {
                    request_id: generate_request_id()?.into_bytes().to_vec(),
                    source: BUDGET_CONTRACT.to_owned(),
                    expected_active_version: None,
                    expected_active_bundle_hash: Vec::new(),
                    expected_candidate_bundle_hash: Vec::new(),
                    retire_serving_versions_before: None,
                },
                &metadata,
            ),
        )
        .await?
        .map_err(|error| format!("contract deployment: {error:?}"))?;
        let Some(v1::deploy_contract_response::Result::Activated(_)) = deployed.result else {
            return Err("the budget contract was not activated".into());
        };
        Ok(())
    }
}

fn bootstrap_request(
    credential: &RetainedBootstrapCredential,
) -> TestResult<v1::CreateCapabilityRequest> {
    bootstrap_request_for(credential.capability_id().into_bytes().to_vec())
}

fn bootstrap_request_for(capability_id: Vec<u8>) -> TestResult<v1::CreateCapabilityRequest> {
    use v1::capability_permission::Permission;

    Ok(v1::CreateCapabilityRequest {
        request_id: generate_request_id()?.into_bytes().to_vec(),
        mode: v1::CapabilityCreateMode::Bootstrap as i32,
        capability_id,
        principal_id: "anonymous-probe-maintainer".to_owned(),
        actor_kind: v1::ActorKind::Human as i32,
        requested_lifetime_seconds: 3_600,
        audiences: vec![AUDIENCE.to_owned()],
        grant: Some(v1::CapabilityGrant {
            tenant_scope: Some(v1::TenantScope {
                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
            }),
            partition_scope: Some(v1::PartitionScope {
                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
            }),
            // Canonical order: ascending permission field number.
            permissions: vec![
                v1::CapabilityPermission {
                    permission: Some(Permission::ReadContract(v1::Unit {})),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::DeployContract(v1::Unit {})),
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
        rotates_capability_id: None,
    })
}

/// One call of any shape. Returns the refusal, or `None` when the route
/// served the call (answered a message).
async fn call(
    channel: &Channel,
    path: &'static str,
    shape: Shape,
    body: Vec<u8>,
    metadata: MetadataMap,
) -> Option<Status> {
    if shape == Shape::Unary {
        return unary(channel, path, body, metadata).await.err();
    }
    let attempt = async {
        let mut client = Grpc::new(channel.clone());
        client
            .ready()
            .await
            .map_err(|_| Status::unknown("raw client not ready"))?;
        let path = PathAndQuery::from_static(path);
        let response = if shape == Shape::ServerStreaming {
            let mut request = Request::new(body);
            *request.metadata_mut() = metadata;
            client.server_streaming(request, path, RawCodec).await?
        } else {
            let mut request = Request::new(tonic::codegen::tokio_stream::iter(vec![body]));
            *request.metadata_mut() = metadata;
            client.streaming(request, path, RawCodec).await?
        };
        let mut stream = response.into_inner();
        match stream.message().await? {
            Some(_) => Ok(()),
            None => Err(Status::unknown("stream ended without a status")),
        }
    };
    match tokio::time::timeout(RPC_TIMEOUT, attempt).await {
        Ok(Ok(())) => None,
        Ok(Err(status)) => Some(status),
        Err(_) => Some(Status::deadline_exceeded("raw call timed out")),
    }
}

async fn unary(
    channel: &Channel,
    path: &'static str,
    body: Vec<u8>,
    metadata: MetadataMap,
) -> Result<Vec<u8>, Status> {
    let mut client = Grpc::new(channel.clone());
    client
        .ready()
        .await
        .map_err(|_| Status::unknown("raw client not ready"))?;
    let mut request = Request::new(body);
    *request.metadata_mut() = metadata;
    let call = client.unary(request, PathAndQuery::from_static(path), RawCodec);
    match tokio::time::timeout(RPC_TIMEOUT, call).await {
        Ok(result) => result.map(tonic::Response::into_inner),
        Err(_) => Err(Status::deadline_exceeded("raw call timed out")),
    }
}

/// One HTTP/1.1 `POST`, read to the end. `Date` is dropped: it is the only
/// header that legitimately differs between two identical answers.
fn http_exchange(
    address: SocketAddr,
    path: &str,
    headers: &[(&str, String)],
    body: &[u8],
) -> TestResult<Answer> {
    let mut request = format!(
        "POST {path} HTTP/1.1\r\nhost: {address}\r\ncontent-length: {}\r\nconnection: close\r\n",
        body.len()
    );
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    let mut bytes = request.into_bytes();
    bytes.extend_from_slice(body);
    http_roundtrip(address, &bytes)
}

fn http_get(address: SocketAddr, path: &str) -> TestResult<Answer> {
    let request = format!("GET {path} HTTP/1.1\r\nhost: {address}\r\nconnection: close\r\n\r\n");
    http_roundtrip(address, request.as_bytes())
}

fn http_roundtrip(address: SocketAddr, request: &[u8]) -> TestResult<Answer> {
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_secs(5))?;
    stream.set_read_timeout(Some(RPC_TIMEOUT))?;
    stream.set_write_timeout(Some(RPC_TIMEOUT))?;
    stream.write_all(request)?;
    stream.flush()?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response)?;
    let split = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or("HTTP answer has no header terminator")?;
    let head = std::str::from_utf8(&response[..split])?;
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|line| line.split_ascii_whitespace().nth(1))
        .and_then(|value| value.parse::<u16>().ok())
        .ok_or("HTTP answer has no status line")?;
    let mut headers: Vec<String> = lines
        .map(str::to_ascii_lowercase)
        .filter(|line| !line.starts_with("date:"))
        .collect();
    headers.sort();
    Ok(Answer::Http {
        status,
        headers,
        body: response[split + 4..].to_vec(),
    })
}

/// The payload of a possibly chunked body.
fn http_body(body: &[u8]) -> &[u8] {
    let start = body.iter().position(|byte| *byte == b'{').unwrap_or(0);
    let end = body
        .iter()
        .rposition(|byte| *byte == b'}')
        .map_or(body.len(), |end| end + 1);
    &body[start..end]
}

fn prost_bytes(message: &impl prost::Message) -> Vec<u8> {
    message.encode_to_vec()
}

/// Sends caller-supplied bytes unmodified and returns response bytes unparsed.
struct RawCodec;

struct RawEncoder;

struct RawDecoder;

impl Codec for RawCodec {
    type Encode = Vec<u8>;
    type Decode = Vec<u8>;
    type Encoder = RawEncoder;
    type Decoder = RawDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        RawEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        RawDecoder
    }
}

impl Encoder for RawEncoder {
    type Item = Vec<u8>;
    type Error = Status;

    fn encode(&mut self, item: Self::Item, destination: &mut EncodeBuf<'_>) -> Result<(), Status> {
        use prost::bytes::BufMut as _;
        destination.put_slice(&item);
        Ok(())
    }
}

impl Decoder for RawDecoder {
    type Item = Vec<u8>;
    type Error = Status;

    fn decode(&mut self, source: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Status> {
        use prost::bytes::Buf as _;
        Ok(Some(source.copy_to_bytes(source.remaining()).to_vec()))
    }
}

struct Ports {
    grpc: SocketAddr,
    http: SocketAddr,
    mcp: SocketAddr,
}

impl Ports {
    fn reserve() -> TestResult<Self> {
        // Held together so the three reservations are distinct.
        let listeners = [
            TcpListener::bind("127.0.0.1:0")?,
            TcpListener::bind("127.0.0.1:0")?,
            TcpListener::bind("127.0.0.1:0")?,
        ];
        Ok(Self {
            grpc: listeners[0].local_addr()?,
            http: listeners[1].local_addr()?,
            mcp: listeners[2].local_addr()?,
        })
    }
}

struct TestRoot(PathBuf);

impl TestRoot {
    fn new() -> TestResult<Self> {
        let unique = NEXT_ROOT.fetch_add(1, Ordering::Relaxed);
        let root = riffdb_testkit::scratch::test_data_root(
            "anonymous-lifecycle-probes",
            std::env::current_dir()?
                .join("target")
                .join("anonymous-lifecycle-probes"),
        )
        .join(format!("{}-{unique}", std::process::id()));
        fs::create_dir_all(&root)?;
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
        Ok(Self(root))
    }

    /// The CA certificate the daemon auto-issues on first start.
    fn trust_root(&self) -> PathBuf {
        self.0.join("tls").join("ca.pem")
    }

    /// The sorted entry names of one database's backup root.
    fn backup_listing(&self, alias: &str) -> TestResult<Vec<String>> {
        let mut names = fs::read_dir(self.0.join(format!("{alias}-backups")))?
            .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
            .collect::<Result<Vec<_>, std::io::Error>>()?;
        names.sort();
        Ok(names)
    }

    fn write_protected(&self, name: &str, bytes: &[u8]) -> TestResult<PathBuf> {
        let path = self.0.join(name);
        fs::write(&path, bytes)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        Ok(path)
    }

    /// Two named databases under the default (production) commit profile.
    /// gRPC listens on direct TLS with an auto-issued certificate, so
    /// replication routes are exposed; REST and hosted MCP listen on
    /// plaintext loopback.
    fn write_daemon_config(&self, ports: &Ports) -> TestResult<PathBuf> {
        let tls = self.0.join("tls");
        fs::create_dir(&tls)?;
        fs::set_permissions(&tls, fs::Permissions::from_mode(0o700))?;
        let capability_keys = self.write_protected("capability.keys", CAPABILITY_KEYS)?;
        let idempotency_keys = self.write_protected("idempotency.keys", IDEMPOTENCY_KEYS)?;
        let mut databases = String::new();
        for alias in [KNOWN_ALIAS, OTHER_ALIAS] {
            let backups = self.0.join(format!("{alias}-backups"));
            fs::create_dir(&backups)?;
            fs::set_permissions(&backups, fs::Permissions::from_mode(0o700))?;
            databases.push_str(&format!(
                "\n[databases.{alias}]\n\
                 path = {path:?}\n\
                 backup_root = {backups:?}\n\
                 environment = \"development\"\n",
                path = self.0.join(format!("{alias}.redb")),
            ));
        }
        let config = self.0.join("riffdbd.toml");
        fs::write(
            &config,
            format!(
                "[server]\n\
                 http_listen = \"{http}\"\n\
                 mcp_listen = \"{mcp}\"\n\
                 audience = \"{AUDIENCE}\"\n\
                 capability_keys = {capability_keys:?}\n\
                 idempotency_keys = {idempotency_keys:?}\n\
                 \n\
                 [server.application_listener]\n\
                 mode = \"direct_tls\"\n\
                 listen = \"{grpc}\"\n\
                 public_endpoint = \"https://{grpc}\"\n\
                 certificate_chain = {chain:?}\n\
                 private_key = {key:?}\n\
                 auto_issue = true\n\
                 ca_certificate = {ca:?}\n\
                 ca_private_key = {ca_key:?}\n\
                 {databases}",
                grpc = ports.grpc,
                http = ports.http,
                mcp = ports.mcp,
                chain = tls.join("server-chain.pem"),
                key = tls.join("server-key.pem"),
                ca = self.trust_root(),
                ca_key = tls.join("ca-key.pem"),
            ),
        )?;
        Ok(config)
    }
}

impl Drop for TestRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
