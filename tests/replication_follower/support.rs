//! Bounded process harness and legitimate source authority fixture setup.
use riffdb_auth::*;
use riffdb_catalog::validate_catalog_history;
use riffdb_client_rust::{BearerCredential, CallMetadata, RiffDbClient, v1};
use riffdb_config::{
    CanonicalHttpsEndpoint, ProtectedFilePath, TlsClientConfig, TlsServerIdentity,
};
use riffdb_storage_api::*;
use riffdb_storage_redb::{RedbOperationalPorts, RedbStore};
use riffdb_testkit::scratch::ScratchDir;
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
use riffdb_types::*;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::net::TcpListener;
use std::num::{NonZeroU16, NonZeroU32};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const CAPABILITY_KEYS: &[u8] = b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEYS: &[u8] = b"riffdb-idempotency-digest-keys-v1\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";
const TIMEOUT: Duration = Duration::from_secs(30);
// Debug daemon startup and populated recovery have a separate bounded watchdog.
// This is a fixture budget, not a product latency guarantee.
pub(super) const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);
pub(super) const AUDIENCE: &str = "replication-process-test";
const ENVIRONMENT: &str = "replication-test";

struct ReservedPort {
    port: u16,
    reservation: PathBuf,
}

impl Drop for ReservedPort {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.reservation);
    }
}

/// A port reserved beside the fixture's daemons, released on drop.
#[allow(dead_code, reason = "used by the control-plane fixture only")]
pub(super) struct ExtraPort(ReservedPort);

#[allow(dead_code, reason = "used by the control-plane fixture only")]
impl ExtraPort {
    pub(super) const fn port(&self) -> u16 {
        self.0.port
    }
}

pub(super) struct Fixture {
    root: ScratchDir,
    primary: ReservedPort,
    follower: ReservedPort,
    /// Further follower daemons, by name, for multi-voter clusters.
    peers: Vec<(String, ReservedPort)>,
    /// Every node's store directly under the root, one data directory for
    /// all of them. A daemon owns its data directory for its lifetime, so
    /// only the shared-directory refusal uses this layout.
    shared_directory: bool,
}

impl Fixture {
    pub(super) fn new() -> Self {
        Self::with_peers(&[])
    }

    /// A fixture with the primary, the follower and one further follower
    /// daemon per name in `peers`, each on its own reserved port. Every node
    /// keeps its store in its own data directory, as real deployments do: a
    /// daemon owns its data directory, and the runtime role state
    /// (`replication-role-state-v1.json`) beside a store is that store's.
    pub(super) fn with_peers(peers: &[&str]) -> Self {
        Self::build(peers, false)
    }

    /// A two-node fixture whose stores share one data directory, a layout
    /// `riffdbd` refuses while another daemon owns that directory.
    pub(super) fn with_shared_directory() -> Self {
        Self::build(&[], true)
    }

    fn build(peers: &[&str], shared_directory: bool) -> Self {
        let root = ScratchDir::new("replication-process").unwrap();
        let reservation_root = root
            .path()
            .parent()
            .expect("scratch parent")
            .join(DAEMON_PORT_RESERVATIONS);
        // Reserve non-ephemeral user ports (< 32768) across the fixture's full
        // lifetime so concurrent outbound connections, bind(":0") calls, or
        // sibling fixtures cannot claim a port while a daemon restarts.
        let (primary_listener, primary) = reserve_non_ephemeral_listener(&reservation_root, None);
        let (follower_listener, follower) =
            reserve_non_ephemeral_listener(&reservation_root, Some(primary.port));
        drop(primary_listener);
        drop(follower_listener);
        let peers = peers
            .iter()
            .map(|name| {
                let (listener, port) =
                    reserve_non_ephemeral_listener(&reservation_root, Some(primary.port));
                drop(listener);
                ((*name).to_owned(), port)
            })
            .collect::<Vec<_>>();
        let fixture = Self {
            root,
            primary,
            follower,
            peers,
            shared_directory,
        };
        for (name, bytes) in [
            ("capability.keys", CAPABILITY_KEYS),
            ("idempotency.keys", IDEMPOTENCY_KEYS),
            (
                "tls.key",
                include_bytes!("../../crates/riffdb-server/tests/fixtures/localhost-key.pem")
                    .as_slice(),
            ),
            (
                "tls.crt",
                include_bytes!("../../crates/riffdb-server/tests/fixtures/localhost-cert.pem")
                    .as_slice(),
            ),
            (
                "ca.crt",
                include_bytes!("../../crates/riffdb-server/tests/fixtures/test-ca.pem").as_slice(),
            ),
        ] {
            protected(&fixture.root.path().join(name), bytes);
        }
        let names = ["primary", "follower"]
            .into_iter()
            .chain(fixture.peers.iter().map(|(name, _)| name.as_str()))
            .collect::<Vec<_>>();
        for name in names {
            if !shared_directory {
                fs::create_dir(fixture.root.path().join(name)).unwrap();
            }
            fs::create_dir(fixture.root.path().join(format!("{name}-backups"))).unwrap();
            fs::write(fixture.config(name), fixture.document(name)).unwrap();
        }
        fixture
    }

    /// Reserves one more loopback port for the fixture's lifetime, for a
    /// listener beside a daemon's application listener.
    #[allow(dead_code, reason = "used by the control-plane fixture only")]
    pub(super) fn reserve_port(&self) -> ExtraPort {
        let reservation_root = self
            .root
            .path()
            .parent()
            .expect("scratch parent")
            .join(DAEMON_PORT_RESERVATIONS);
        let (listener, port) =
            reserve_non_ephemeral_listener(&reservation_root, Some(self.primary.port));
        drop(listener);
        ExtraPort(port)
    }

    /// Writes `bytes` to `name` under the fixture root, readable only by the
    /// owner, and returns its path.
    #[allow(dead_code, reason = "used by the control-plane fixture only")]
    pub(super) fn write_protected(&self, name: &str, bytes: &[u8]) -> PathBuf {
        let path = self.root.path().join(name);
        protected(&path, bytes);
        path
    }

    pub(super) fn database(&self, name: &str) -> PathBuf {
        if self.shared_directory {
            return self.root.path().join(format!("{name}.redb"));
        }
        self.root.path().join(name).join(format!("{name}.redb"))
    }

    /// The data directory holding node `name`'s store and its runtime role
    /// state.
    pub(super) fn data_directory(&self, name: &str) -> PathBuf {
        self.database(name).parent().unwrap().to_path_buf()
    }

    pub(super) fn configure_document_projection(&self, name: &str) {
        let mut file = OpenOptions::new()
            .append(true)
            .open(self.config(name))
            .unwrap();
        file.write_all(b"\n[[projections]]\nname = \"document_board\"\nentity = \"Document\"\nprojected_fields = [\"title\"]\norg_scope_field = \"organization_id\"\n").unwrap();
    }

    pub(super) fn projections(&self, name: &str) -> PathBuf {
        self.root.path().join(format!("{name}-projections"))
    }
    pub(super) fn config(&self, name: &str) -> PathBuf {
        self.root.path().join(format!("{name}.toml"))
    }
    /// Runs `name` under `profile` (`"standard"` or `"hardened"`), for a
    /// test that targets one commit profile explicitly.
    #[allow(dead_code, reason = "used by the replication follower tests only")]
    pub(super) fn set_commit_profile(&self, name: &str, profile: &str) {
        let path = self.config(name);
        let document = std::fs::read_to_string(&path).unwrap();
        assert!(!document.contains("redb_commit_profile"));
        let document = document.replacen(
            "[server]\n",
            &format!("[server]\nredb_commit_profile = {profile:?}\n"),
            1,
        );
        std::fs::write(path, document).unwrap();
    }
    fn port(&self, name: &str) -> u16 {
        match name {
            "primary" => self.primary.port,
            "follower" => self.follower.port,
            _ => self
                .peers
                .iter()
                .find(|(peer, _)| peer == name)
                .map(|(_, reserved)| reserved.port)
                .expect("a node this fixture reserved a port for"),
        }
    }

    pub(super) fn endpoint(&self, name: &str) -> String {
        format!("https://127.0.0.1:{}", self.port(name))
    }
    /// Node `name`'s configuration as the fixture first wrote it: a
    /// primary with no replication source and no outbox.
    #[allow(dead_code, reason = "used by the replication follower tests only")]
    pub(super) fn base_document(&self, name: &str) -> String {
        self.document(name)
    }

    fn document(&self, name: &str) -> String {
        let root = self.root.path();
        let port = self.port(name);
        format!(
            r#"[server]
database = {database:?}
environment = {ENVIRONMENT:?}
audience = {AUDIENCE:?}
capability_keys = {capability:?}
idempotency_keys = {idempotency:?}
[server.application_listener]
mode = "direct_tls"
listen = "127.0.0.1:{port}"
public_endpoint = {endpoint:?}
certificate_chain = {certificate:?}
private_key = {key:?}
[maintenance]
backup_root = {backups:?}
projections_root = {projections:?}
"#,
            database = self.database(name),
            capability = root.join("capability.keys"),
            idempotency = root.join("idempotency.keys"),
            endpoint = self.endpoint(name),
            certificate = root.join("tls.crt"),
            key = root.join("tls.key"),
            backups = root.join(format!("{name}-backups")),
            projections = root.join(format!("{name}-projections"))
        )
    }

    pub(super) fn configure_follower(&self, lineage: ChangelogLineageV3, token: &str) {
        self.configure_follower_via(lineage, token, &self.endpoint("primary"));
    }

    pub(super) fn configure_follower_via(
        &self,
        lineage: ChangelogLineageV3,
        token: &str,
        endpoint: &str,
    ) {
        self.configure_source_on("follower", lineage, token, endpoint);
    }

    /// The scratch directory holding every node's store, siblings and keys.
    pub(super) fn root(&self) -> &Path {
        self.root.path()
    }

    /// Node `name`'s kept stderr, bounded by the process controller and
    /// appended across its restarts; its tail is printed if the test fails.
    pub(super) fn stderr_log(&self, name: &str) -> std::path::PathBuf {
        self.root.path().join(format!("{name}.stderr.log"))
    }

    /// Configures node `name` to follow `endpoint`, whatever its store holds.
    pub(super) fn configure_source_on(
        &self,
        name: &str,
        lineage: ChangelogLineageV3,
        token: &str,
        endpoint: &str,
    ) {
        self.configure_source_with_hold(
            name,
            lineage,
            token,
            endpoint,
            "01010101010101010101010101010101",
        );
    }

    /// Configures node `name` to follow `endpoint` under registered hold
    /// `hold_hex`, whatever its store holds.
    pub(super) fn configure_source_with_hold(
        &self,
        name: &str,
        lineage: ChangelogLineageV3,
        token: &str,
        endpoint: &str,
        hold_hex: &str,
    ) {
        let root = self.root.path();
        // Every follower of one cluster authenticates with the same token.
        let credential = root.join("replication.token");
        match fs::read(&credential) {
            Ok(existing) => assert_eq!(existing, token.as_bytes()),
            Err(_) => protected(&credential, token.as_bytes()),
        }
        let source = format!(
            r#"
[server.replication_source]
endpoint = {endpoint:?}
trust_root = {trust:?}
server_name = "127.0.0.1"
credential_file = {credential:?}
database = "default"
database_id = "{database}"
history_incarnation = {incarnation}
leadership_epoch = {epoch}
hold_id = {hold_hex:?}
"#,
            endpoint = endpoint,
            trust = root.join("ca.crt"),
            credential = root.join("replication.token"),
            database = lineage.database_id(),
            incarnation = lineage.history_incarnation(),
            epoch = lineage.leadership_epoch().get()
        );
        fs::write(self.config(name), self.document(name) + &source).unwrap();
    }

    /// Removes node `name`'s configured source: a control-plane member
    /// follows the designee its plane applies, never a configured endpoint
    /// (ADR-0414 Amendment 1 decision 4).
    #[allow(dead_code, reason = "used by the control-plane suite only")]
    pub(super) fn remove_source(&self, name: &str) {
        fs::write(self.config(name), self.document(name)).unwrap();
    }

    pub(super) fn start(&self, name: &str, mode: Option<&str>) -> ChildProcessController {
        self.start_with_env(name, mode, &[])
    }

    /// Starts node `name` with the given extra environment and waits for
    /// ordinary readiness.
    pub(super) fn start_with_env(
        &self,
        name: &str,
        mode: Option<&str>,
        environment: &[(&str, &str)],
    ) -> ChildProcessController {
        self.start_binary_with_env(
            Path::new(env!("CARGO_BIN_EXE_riffdbd")),
            name,
            mode,
            environment,
        )
    }

    fn start_binary_with_env(
        &self,
        binary: &Path,
        name: &str,
        mode: Option<&str>,
        environment: &[(&str, &str)],
    ) -> ChildProcessController {
        let process = self.spawn_binary(binary, name, mode, environment);
        // Debug recovery on hosted runners can exceed 30s after a populated
        // primary is killed. This bounds fixture startup, not a product SLA.
        let readiness = process
            .wait_for_readiness("riffdbd-", STARTUP_TIMEOUT)
            .unwrap();
        if readiness.starts_with("riffdbd-test-failure-v1\t") {
            panic!("daemon startup refused with closed evidence: {readiness}");
        }
        assert!(readiness.starts_with("riffdbd-ready-v1\t"));
        process
    }

    pub(super) fn start_wait_observed_follower(&self) -> ChildProcessController {
        #[cfg(feature = "test-fixtures")]
        {
            let spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd-causal-wait-fixture"))
                .unwrap()
                .clear_environment()
                .arg("--config")
                .unwrap()
                .arg(self.config("follower"))
                .unwrap()
                .arg("--mode")
                .unwrap()
                .arg("follower")
                .unwrap();
            let process = ChildProcessController::spawn(&spec).unwrap();
            process
                .wait_for_readiness("riffdbd-ready-v1\t", TIMEOUT)
                .unwrap();
            process
        }
        #[cfg(not(feature = "test-fixtures"))]
        panic!("the causal-wait test requires test-fixtures");
    }

    pub(super) fn spawn(&self, name: &str, mode: Option<&str>) -> ChildProcessController {
        self.spawn_with_env(name, mode, &[])
    }

    /// Spawns node `name` with the given extra environment, such as a
    /// test-fixtures crash edge.
    pub(super) fn spawn_with_env(
        &self,
        name: &str,
        mode: Option<&str>,
        environment: &[(&str, &str)],
    ) -> ChildProcessController {
        self.spawn_binary(
            Path::new(env!("CARGO_BIN_EXE_riffdbd")),
            name,
            mode,
            environment,
        )
    }

    fn spawn_binary(
        &self,
        binary: &Path,
        name: &str,
        mode: Option<&str>,
        environment: &[(&str, &str)],
    ) -> ChildProcessController {
        let mut spec = ChildProcessSpec::new(binary)
            .unwrap()
            .clear_environment()
            .stderr_log(self.stderr_log(name))
            .arg("--config")
            .unwrap()
            .arg(self.config(name))
            .unwrap();
        #[cfg(feature = "test-fixtures")]
        {
            spec = spec
                .env("RIFFDB_TEST_DAEMON_FAILURE_EVIDENCE", "1")
                .unwrap();
        }
        for (key, value) in environment {
            spec = spec.env(key, value).unwrap();
        }
        if let Some(mode) = mode {
            spec = spec.arg("--mode").unwrap().arg(mode).unwrap();
        }
        ChildProcessController::spawn(&spec).unwrap()
    }

    pub(super) async fn client(&self, name: &str) -> RiffDbClient {
        RiffDbClient::connect_verified_tls(&self.tls_config(name))
            .await
            .unwrap()
    }

    /// As [`Self::client`], `None` while the node does not accept a
    /// connection, as while it restarts.
    #[allow(dead_code, reason = "used by the control-plane fixture only")]
    pub(super) async fn try_client(&self, name: &str) -> Option<RiffDbClient> {
        RiffDbClient::connect_verified_tls(&self.tls_config(name))
            .await
            .ok()
    }

    pub(super) async fn application_client(&self) -> riffdb_client_rust::StableApplicationClient {
        self.application_client_for("primary").await
    }

    pub(super) async fn application_client_for(
        &self,
        name: &str,
    ) -> riffdb_client_rust::StableApplicationClient {
        riffdb_client_rust::StableApplicationClient::connect_verified_tls(&self.tls_config(name))
            .await
            .unwrap()
    }

    pub(super) fn tls_config(&self, name: &str) -> TlsClientConfig {
        TlsClientConfig::new(
            CanonicalHttpsEndpoint::parse(&self.endpoint(name)).unwrap(),
            ProtectedFilePath::new(self.root.path().join("ca.crt")).unwrap(),
            TlsServerIdentity::parse("127.0.0.1").unwrap(),
            Duration::from_secs(5),
            TIMEOUT,
            NonZeroU32::MIN,
            NonZeroU32::MIN,
        )
        .unwrap()
    }

    pub(super) async fn raw_contract_client(
        &self,
    ) -> riffdb_api_grpc::generated::contract_service_client::ContractServiceClient<
        tonic::transport::Channel,
    > {
        riffdb_api_grpc::generated::contract_service_client::ContractServiceClient::new(
            self.channel("follower").await,
        )
    }

    pub(super) async fn channel(&self, name: &str) -> tonic::transport::Channel {
        use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};
        Endpoint::from_shared(self.endpoint(name))
            .unwrap()
            .connect_timeout(Duration::from_secs(5))
            .timeout(TIMEOUT)
            .tls_config(
                ClientTlsConfig::new()
                    .domain_name("127.0.0.1")
                    .ca_certificate(Certificate::from_pem(
                        fs::read(self.root.path().join("ca.crt")).unwrap(),
                    )),
            )
            .unwrap()
            .connect()
            .await
            .unwrap()
    }
}

pub(super) fn stop(child: &mut ChildProcessController) {
    match child.shutdown_cleanly(b"shutdown\n", TIMEOUT) {
        Ok(exit) => assert!(exit.status.success()),
        Err(error) => {
            let evidence = closed_failure_evidence(child);
            panic!("daemon shutdown failed: {error:?}; closed evidence: {evidence:?}");
        }
    }
}

pub(super) fn closed_failure_evidence(
    child: &ChildProcessController,
) -> Result<String, riffdb_testkit_server::process::ChildProcessError> {
    use riffdb_testkit_server::process::ChildProcessError;
    let deadline = std::time::Instant::now() + Duration::from_millis(100);
    // Diagnostic consumption after an unsuccessful exit, never a successful
    // lifecycle protocol check. A trigger refusal can follow the census block;
    // a graph refusal can precede that entire block.
    for _ in 0..32 {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        match child.wait_for_readiness("riffdbd-test-failure-v1\t", remaining) {
            Err(ChildProcessError::UnexpectedReadiness) => {}
            result => return result,
        }
    }
    Err(ChildProcessError::UnexpectedReadiness)
}

/// The one directory, beside every test's scratch directory, through which
/// the daemon fixtures of the replication follower and online cutover
/// binaries reserve their ports for their whole lifetime. A daemon restarted
/// on its reserved port can then never lose it to a fixture of either
/// binary running alongside: both skip every port reserved here, and the
/// range is below the kernel's ephemeral ports.
const DAEMON_PORT_RESERVATIONS: &str = "daemon-test-port-reservations-v1";

fn reserve_non_ephemeral_listener(
    reservation_root: &Path,
    exclude: Option<u16>,
) -> (TcpListener, ReservedPort) {
    const BASE_PORT: u32 = 10_000;
    const PORT_SPAN: u32 = 22_000;
    fs::create_dir_all(reservation_root).unwrap();
    let pid_text = std::process::id().to_string();
    let random = riffdb_client_rust::generate_request_id()
        .unwrap()
        .into_bytes();
    let seed = [random[12], random[13], random[14], random[15]];
    let start = u32::from_le_bytes(seed) % PORT_SPAN;
    for offset in 0..PORT_SPAN {
        let candidate = u16::try_from(BASE_PORT + ((start + offset) % PORT_SPAN)).unwrap();
        if Some(candidate) == exclude {
            continue;
        }
        let reservation = reservation_root.join(format!("port-{candidate}.pid"));
        let mut claim = match OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&reservation)
        {
            Ok(file) => file,
            Err(_) => {
                // Reclaim a dead process's reservation under one exclusive
                // lock for every reclaimer, so two cannot both judge it
                // stale and one remove the other's fresh claim. A claim
                // made without the lock is atomic (`create_new`), and one
                // not yet carrying its PID never reads as stale.
                let Ok(reclaim) = OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .write(true)
                    .mode(0o600)
                    .open(reservation_root.join("reclaim.lock"))
                else {
                    continue;
                };
                if reclaim.lock().is_err() {
                    continue;
                }
                let stale = fs::read_to_string(&reservation)
                    .ok()
                    .and_then(|text| text.trim().parse::<u32>().ok())
                    .is_some_and(|pid| !Path::new("/proc").join(pid.to_string()).exists());
                if stale {
                    let _ = fs::remove_file(&reservation);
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
        if claim.write_all(pid_text.as_bytes()).is_err() {
            let _ = fs::remove_file(&reservation);
            continue;
        }
        drop(claim);
        if let Ok(listener) = TcpListener::bind(("127.0.0.1", candidate)) {
            return (
                listener,
                ReservedPort {
                    port: candidate,
                    reservation,
                },
            );
        }
        let _ = fs::remove_file(&reservation);
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    (
        listener,
        ReservedPort {
            port,
            reservation: reservation_root.join(format!("ephemeral-{port}-{}", std::process::id())),
        },
    )
}

fn protected(path: &Path, bytes: &[u8]) {
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

pub(super) fn request_id(byte: u8) -> Vec<u8> {
    RequestId::from_unix_milliseconds_and_random(1000, [byte; 10])
        .unwrap()
        .as_bytes()
        .to_vec()
}
pub(super) fn capability_id(byte: u8) -> CapabilityId {
    CapabilityId::from_unix_milliseconds_and_random(1000, [byte; 10]).unwrap()
}

pub(super) fn now() -> Timestamp {
    Timestamp::new(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64,
        0,
    )
    .unwrap()
}

pub(super) fn startup_inputs() -> StartupValidationInputs {
    let key = DigestKeyId::new(1).unwrap();
    StartupValidationInputs::new(
        now(),
        ReadableCapabilityDigestInventory::new(vec![ReadableDigestKey::v1(key)]).unwrap(),
        ReadableIdempotencyDigestInventory::new(vec![ReadableDigestKey::v1(key)]).unwrap(),
    )
}

/// Opens the closed primary store at `path`. The ports of an earlier open in
/// this process release the store's file lock only when their background
/// workers finish dropping it, so an open that finds the store still held
/// (`Unavailable`) is retried, within [`TIMEOUT`].
/// A bounded poll's pause between two observations of a condition another
/// process settles: it doubles from 1 ms to at most 64 ms, so a short wait
/// stays short and a long one does not spin.
pub(super) struct PollBackoff(std::time::Duration);

impl PollBackoff {
    pub(super) const fn new() -> Self {
        Self(std::time::Duration::from_millis(1))
    }

    /// Pauses this thread once, then lengthens the next pause.
    pub(super) fn pause(&mut self) {
        std::thread::sleep(self.0);
        self.0 = (self.0 * 2).min(std::time::Duration::from_millis(64));
    }

    /// Yields to the runtime for one pause, then lengthens the next pause:
    /// the async form of [`Self::pause`], which keeps a worker free.
    #[allow(dead_code, reason = "used by the control-plane fixture only")]
    pub(super) async fn pause_async(&mut self) {
        tokio::time::sleep(self.0).await;
        self.0 = (self.0 * 2).min(std::time::Duration::from_millis(64));
    }
}

pub(super) fn open_primary(path: &Path) -> RedbOperationalPorts {
    let deadline = std::time::Instant::now() + TIMEOUT;
    let mut backoff = PollBackoff::new();
    let store = loop {
        match RedbStore::open(path) {
            Err(error)
                if error.kind() == riffdb_storage_api::StorageErrorKind::Unavailable
                    && std::time::Instant::now() < deadline =>
            {
                backoff.pause();
            }
            opened => break opened.unwrap(),
        }
    };
    validate_primary_store(store)
}

pub(super) fn validate_primary_store(store: RedbStore) -> RedbOperationalPorts {
    let mut session = store.begin_structural_evidence(startup_inputs()).unwrap();
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let end = loop {
        match session
            .read_structural_evidence(cursor, EvidencePageLimit::new(64).unwrap())
            .unwrap()
        {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(findings.is_empty());
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_history, history_end) = validate_catalog_history(&mut session).unwrap().into_parts();
    let opened = session.finish(end, history_end).unwrap();
    opened
        .into_parts()
        .3
        .into_operational_after_catalog_validation()
        .unwrap()
}

pub(super) fn seed_primary(path: &Path) -> (ChangelogLineageV3, CallMetadata, String) {
    // Seed only the legitimate bootstrap transition on a stopped primary. All
    // replication capability creation and contract deployment use the public API.
    let mut ports = open_primary(path);
    let lineage = ports
        .published_changelog_snapshot_v3()
        .unwrap()
        .authoritative_state_v3()
        .unwrap()
        .history()
        .lineage();
    let keys = CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS).unwrap();
    let issued = issue_capability_token(&SystemEntropy, &keys).unwrap();
    let token = std::str::from_utf8(issued.text().expose_secret())
        .unwrap()
        .to_owned();
    let id = capability_id(1);
    let grant = CapabilityGrantV1::new(
        TenantScope::Global,
        PartitionScopeV1::All,
        CapabilityPermissionsV1::new(
            [
                CapabilityPermissionKindV1::AdministerCapabilities,
                CapabilityPermissionKindV1::DeployContract,
                CapabilityPermissionKindV1::ReadContract,
                CapabilityPermissionKindV1::ReadHealth,
                CapabilityPermissionKindV1::ReadStatistics,
            ]
            .into_iter()
            .map(|kind| CapabilityPermissionV1::unparameterized(kind).unwrap())
            .collect(),
        )
        .unwrap(),
        vec![],
        NonZeroU16::new(100).unwrap(),
        vec![],
    )
    .unwrap();
    let created = now();
    let intent = CapabilityBootstrapIntentV1::new(
        id,
        CapabilityRequestedRecordV1::new(
            lineage.database_id(),
            Environment::new(ENVIRONMENT).unwrap(),
            ActorId::new("replication-test-admin").unwrap(),
            ActorKind::Human,
            NonZeroU32::new(3600).unwrap(),
            vec![Audience::new(AUDIENCE).unwrap()],
            grant,
        )
        .unwrap(),
        BootstrapDigestCandidatesV1::new(vec![issued.digest()], issued.digest()).unwrap(),
        created,
        Timestamp::new(created.seconds() + 3600, 0).unwrap(),
        BootstrapServiceAuditStartV1::new(
            RequestId::from_bytes(request_id(1).try_into().unwrap()).unwrap(),
            created,
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::new([ServiceAuditTargetV1::Capability(id)]).unwrap(),
            None,
        )
        .unwrap(),
    )
    .unwrap();
    assert!(matches!(
        ports.bootstrap_capability(&intent).unwrap(),
        CapabilityBootstrapResult::BootstrapCreated { .. }
    ));
    (
        lineage,
        CallMetadata::authenticated(BearerCredential::new(&token).unwrap()),
        token,
    )
}

pub(super) async fn create_replication_capability(
    client: &mut RiffDbClient,
    metadata: &CallMetadata,
) -> String {
    create_replication_capability_numbered(client, metadata, 2).await
}

/// [`create_replication_capability`] under request and capability ids
/// derived from `byte`, for a test that creates more than one.
pub(super) async fn create_replication_capability_numbered(
    client: &mut RiffDbClient,
    metadata: &CallMetadata,
    byte: u8,
) -> String {
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: request_id(byte),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(byte).as_bytes().to_vec(),
                principal_id: "replication-test-follower".into(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.into()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: vec![v1::CapabilityPermission {
                        permission: Some(
                            v1::capability_permission::Permission::ReplicateChangelog(v1::Unit {}),
                        ),
                    }],
                    max_scan_rows: 100,
                    ..Default::default()
                }),
            },
            metadata,
        )
        .await
        .unwrap();
    let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
        panic!("normal creation expected")
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        panic!("fresh replication capability expected")
    };
    created.token
}

/// Lines of each daemon's kept log printed when a test fails, or after
/// every test when `RIFFDB_TEST_STDERR_TAIL=1`.
const FAILURE_STDERR_LINES: usize = 200;

impl Drop for Fixture {
    fn drop(&mut self) {
        if std::thread::panicking()
            || std::env::var_os("RIFFDB_TEST_STDERR_TAIL").is_some_and(|value| value == "1")
        {
            // Every daemon's stderr tail, so a failure can be diagnosed from
            // the test output alone. The log holds the daemon's redacted
            // operational records only.
            let mut logs: Vec<_> = fs::read_dir(self.root.path())
                .into_iter()
                .flatten()
                .filter_map(Result::ok)
                .map(|entry| entry.path())
                .filter(|path| {
                    path.extension().is_some_and(|extension| extension == "log")
                        && path
                            .file_name()
                            .and_then(|name| name.to_str())
                            .is_some_and(|name| name.ends_with(".stderr.log"))
                })
                .collect();
            logs.sort();
            for log in logs.iter().take(16) {
                let name = log
                    .file_name()
                    .and_then(|name| name.to_str())
                    .unwrap_or("?");
                eprintln!(
                    "---- {name}, last {FAILURE_STDERR_LINES} lines ----\n{}",
                    riffdb_testkit_server::process::stderr_log_tail(log, FAILURE_STDERR_LINES)
                );
            }
        }
        if std::thread::panicking()
            && std::env::var_os("RIFFDB_TEST_KEEP_REPLICATION_FAILURE")
                .is_some_and(|value| value == "1")
        {
            // Explicit diagnostic custody: ScratchDir excludes kept evidence
            // from its stale-owner sweep. Report no paths or stored values.
            self.root.keep();
            eprintln!("replication-native-failure-evidence-kept");
        }
    }
}

/// The current lineage's promotion control record. A catalog V3 promotion is
/// retired as its last step (ADR-0379 decision 4), so on the catalog V3 leg
/// the record must be found retired; on catalog V2 it stays unretired.
pub(super) fn current_promotion(
    owner: &riffdb_storage_redb::RedbMaintenanceStorage,
) -> Option<StoredPromotionAdministrationV1> {
    use riffdb_storage_redb::PromotionDiscoveryV1 as Found;
    let (record, retired) = match owner.discover_promotion().unwrap() {
        Found::None => return None,
        Found::Unretired(record) => (*record, false),
        Found::Retired(retired) => (retired.control().clone(), true),
    };
    assert!(
        retired,
        "a catalog V3 promotion is retired before it is ready"
    );
    Some(record)
}
