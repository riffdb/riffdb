//! The local exit gate: from one topology description, a five-node quorum
//! cluster and a two-node pair start from the candidate's release image in
//! workstation containers, survive a relayed partition and a kill under a
//! trivial recorded workload, and produce a receipt the validator classifies
//! (`shake_down`).
//!
//! Every slot is a release container; every peer and client connection goes
//! through its link's relay. Setup uses only public paths: the loopback
//! operator bootstrap of the release CLI, then capabilities, the contract,
//! its query module, and follower registrations through the Rust client.
//! The primary starts under local acknowledgement for setup (a quorum
//! primary would hold its own setup writes for followers that do not exist
//! yet) and restarts under its profile's policy before its followers start.
//!
//! The workload is one sequential recorded worker per profile: appends to
//! three per-key logs on the primary, linearizable reads at the primary,
//! and causal reads at the followers. Scheduled actions run at their
//! offsets while the workload fills the time between them, and each
//! action's witness is a product observation: a severed follower's applied
//! frontier stalls below the head, a healed or restarted follower serves a
//! causal read at the head, a killed daemon's exit is observed. The final
//! checkpoint pages every log from every node at one token.

use super::action::{ActionResult, Outcome, SkipReason, Witness, witness};
use super::attempt::{Attempt, now_ms};
use super::budget::Phase;
use super::catalog::Catalog;
use super::container::{Container, ContainerSpec, Runtime, directory_bytes, resident_bytes};
use super::fault::{LocalMechanism, local_mechanism};
use super::manifest::{
    Acknowledgement, AttemptKind, Candidate, CommitProfile, Manifest, ProfilePolicy,
};
use super::observation::{OBSERVATION_SCHEMA, Observation};
use super::receipt::{Role, Source, StopReason};
use super::relay::Relays;
use super::schedule::{Schedule, ScheduledAction};
use super::topology::{LinkPurpose, ProfileId, Topology, TopologyKind};
use super::validate::Verdict;
use super::{ACTION_RESULT_SCHEMA, Loaded, canonical_bytes, load, sha256_hex};
use crate::history::classify;
use crate::history::record::{
    Checkpoint, CheckpointNode, DatabaseProfile, Fault, FaultClass, Language, LogChunk, Profile,
    Read, ReadPolicy, Record, Recovered, ResultClass, TailEntry, Write,
};
use crate::history::recorder::{Recorder, hex, monotonic_ns};
use riffdb_client_rust::{
    ApplicationContract, ApplicationUuid, ApplicationValue, AttemptBudget, BearerCredential,
    CallMetadata, ClientError, NamedQuery, NamedQueryResult, QueryOptions, RiffDbClient,
    StableApplicationClient, app_v1, generate_capability_id, generate_request_id, v1,
};
use riffdb_config::{
    CanonicalHttpsEndpoint, ProtectedFilePath, TlsClientConfig, TlsServerIdentity,
};
use riffdb_errors::ApplicationErrorCode;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, Read as _};
use std::net::{IpAddr, SocketAddr, TcpListener};
use std::num::NonZeroU32;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub(super) const AUDIENCE: &str = "riffdb-endurance-gate";
const ENVIRONMENT: &str = "endurance-gate";
pub(super) const LINEAGE: &str = "HistoryAppend";
const CONTRACT: &str = "contract HistoryAppend version 1 {
  entity AppendLog {
    key (organization_id: uuid, log_id: uuid)
    field length: u64
  }

  entity AppendElement {
    key (organization_id: uuid, log_id: uuid, element_id: uuid)
    field position: u64
    index by_position (organization_id, log_id, position)
  }

  aggregate Logs {
    root AppendLog
    child AppendElement
    partition_by organization_id
    conflict_key (organization_id, log_id)
  }

  command Append {
    input idempotency_key: string<128>
    input organization_id: uuid
    input log_id: uuid
    input element_id: uuid
    idempotency_key idempotency_key

    init_or_mutate AppendLog(organization_id, log_id) as log initialize {
      length: 0,
    }
    create AppendElement(organization_id, log_id, element_id) as element else ElementExists {
      element_id: element_id
    }
    set element.position = log.length + 1
    set log.length = log.length + 1

    return Appended { length: log.length }
  }
}
";
pub(super) const READ_LOG: &str = "query ReadLog(
    $organization_id: AppendLog.organization_id,
    $log_id: AppendLog.log_id,
) {
    one log from AppendLog
        where organization_id == $organization_id && log_id == $log_id
        else Empty

    many tail from AppendElement
        where organization_id == $organization_id && log_id == $log_id
        order by position desc
        take 8

    return Found {
        log: log { length }
        tail: tail { element_id position }
    }
    outcomes Found | Empty
}
";
pub(super) const READ_PAGE: &str = "query ReadPage(
    $organization_id: AppendElement.organization_id,
    $log_id: AppendElement.log_id,
    $after: Cursor?,
) {
    many elements from AppendElement
        where organization_id == $organization_id && log_id == $log_id
        order by position asc
        take 256 after $after

    return Found { elements: elements { element_id position } }
    outcomes Found
}
";
const ORGANIZATION: u8 = 0x51;
const KEYS: u8 = 3;
/// The tail a read returns and records: small, so the committed history of
/// a minute of reads stays inside the evidence bound.
const WINDOW: u16 = 8;
/// The most workload operations one profile runs.
const MAX_OPERATIONS: u64 = 100_000;
/// The most pages one checkpoint reads per log.
const MAX_PAGES: usize = 4096;
const RPC_TIMEOUT: Duration = Duration::from_secs(60);
/// The most causal reads one catch-up or checkpoint page witness makes.
const CATCH_UP_ATTEMPTS: u32 = 1_200;
/// The writes a stalled follower must stay behind across.
const STALL_ROUNDS: u32 = 3;
/// The shortest interval between two workload steps: at most ten steps, or
/// twenty operations, a second, which keeps a minute's history well inside
/// the 4 MiB evidence bound.
const STEP_INTERVAL: Duration = Duration::from_millis(100);
/// How long a stopped daemon is given to answer health before it counts as
/// unresponsive.
const UNRESPONSIVE_WITHIN: Duration = Duration::from_secs(2);
/// The time the deadline rule allows for deleting one workstation machine.
const DELETION_MS: u64 = 60_000;

pub(super) fn other(detail: impl Into<String>) -> io::Error {
    io::Error::other(detail.into())
}

fn client_error(what: &str, error: &ClientError) -> io::Error {
    other(format!("{what}: {}", error_code(error)))
}

pub(super) fn request_id() -> io::Result<Vec<u8>> {
    Ok(generate_request_id()
        .map_err(|_| other("request identifier"))?
        .as_bytes()
        .to_vec())
}

/// The typed code of a client failure (SPEC 7.6), as the history records it.
pub(super) fn error_code(error: &ClientError) -> &'static str {
    match error {
        ClientError::Application(error) => error.code().as_str(),
        ClientError::Public(error) => error
            .application_code_hint()
            .unwrap_or_else(|| ApplicationErrorCode::from_public_kind(error.kind()))
            .as_str(),
        ClientError::Tls(_) | ClientError::IdentifierGeneration(_) => classify::NOT_SUBMITTED,
        ClientError::ConnectionFailure
        | ClientError::DetailsFree(_)
        | ClientError::Protocol(_)
        | ClientError::OutcomeUnknown(_) => ApplicationErrorCode::OutcomeUnknown.as_str(),
    }
}

fn uuid_text(bytes: &[u8]) -> String {
    let h = hex(bytes);
    if h.len() != 32 {
        return h;
    }
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}

fn protected(path: &Path, bytes: &[u8]) -> io::Result<()> {
    fs::write(path, bytes)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))
}

fn random_hex32() -> io::Result<String> {
    let mut bytes = [0_u8; 32];
    fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(hex(&bytes))
}

fn free_port() -> io::Result<u16> {
    Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?.port())
}

pub(super) fn free_port_public() -> io::Result<u16> {
    free_port()
}

/// What the gate needs from its caller.
#[derive(Clone, Debug)]
pub struct GateConfig {
    /// The repository root (for the Dockerfile and copy helper).
    pub repository: PathBuf,
    /// The directory holding the release `riffdb`, `riffdbd`, and
    /// `riffdb-driverd`.
    pub binaries: PathBuf,
    /// The directory of the gate's fixture documents.
    pub fixtures: PathBuf,
    /// An empty working directory.
    pub work: PathBuf,
    /// The source tree the candidate was built from.
    pub source: Source,
}

/// The candidate's binding: each binary's digest, and the artifact digest
/// over them in name order.
///
/// # Errors
///
/// Fails if a binary cannot be read or its version not reported.
pub fn candidate(binaries: &Path) -> io::Result<Candidate> {
    let mut digests = BTreeMap::new();
    for name in super::container::BINARIES {
        let bytes = fs::read(binaries.join(name))?;
        digests.insert(name.to_owned(), sha256_hex(&bytes));
    }
    let mut artifact = String::new();
    for (name, digest) in &digests {
        artifact.push_str(&format!("{digest}  {name}\n"));
    }
    let output = Command::new(binaries.join("riffdb"))
        .arg("--version")
        .stdin(Stdio::null())
        .output()?;
    let text = String::from_utf8_lossy(&output.stdout);
    let version = text
        .split_whitespace()
        .nth(1)
        .filter(|v| {
            v.len() <= 32
                && v.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
        })
        .ok_or_else(|| other("the candidate does not report its version"))?
        .to_owned();
    Ok(Candidate {
        version,
        artifact_sha256: sha256_hex(artifact.as_bytes()),
        binaries: digests,
    })
}

/// The frozen documents of a gate run, bound to the candidate.
pub struct Documents {
    /// The local topology.
    pub topology: Topology,
    /// The manifest, bound to the candidate and catalog.
    pub manifest: Manifest,
    /// The catalog.
    pub catalog: Catalog,
    /// The schedule, bound to the manifest and catalog.
    pub schedule: Schedule,
}

/// Loads the gate's fixture documents and binds them to `candidate`.
///
/// # Errors
///
/// Fails if a fixture is unreadable or the topology is not local.
pub fn documents(fixtures: &Path, candidate: Candidate) -> io::Result<Documents> {
    let topology: Topology = load(&fixtures.join("multi-node-topology-local-v1.json"))?.document;
    if topology.kind != TopologyKind::Local || !topology.structural_findings(false).is_empty() {
        return Err(other("the gate needs a well-formed local topology"));
    }
    let catalog: Loaded<Catalog> = super::parse(&canonical_bytes(
        &load::<Catalog>(&fixtures.join("exit-gate-catalog-v1.json"))?.document,
    )?)?;
    let mut manifest: Manifest = load(&fixtures.join("exit-gate-manifest-v1.json"))?.document;
    manifest.release_candidate = candidate;
    manifest.catalog_sha256 = catalog.sha256.clone();
    manifest.topology.shape_sha256 = topology.shape_sha256();
    let manifest_sha = sha256_hex(&canonical_bytes(&manifest)?);
    let mut schedule: Schedule = load(&fixtures.join("exit-gate-schedule-v1.json"))?.document;
    schedule.manifest_sha256 = manifest_sha;
    schedule.catalog_sha256 = catalog.sha256.clone();
    Ok(Documents {
        topology,
        manifest,
        catalog: catalog.document,
        schedule,
    })
}

/// Configuration for a local shake-down or CI shake-down subset run (WP-974).
#[derive(Clone, Debug)]
pub struct ShakeDownConfig {
    /// Base gate configuration (repository, binaries, fixtures directory, work dir, source).
    pub gate: GateConfig,
    /// Manifest fixture path (relative to `gate.fixtures` or absolute).
    pub manifest: PathBuf,
    /// Catalog fixture path (relative to `gate.fixtures` or absolute).
    pub catalog: PathBuf,
    /// Schedule fixture path (relative to `gate.fixtures` or absolute).
    pub schedule: PathBuf,
    /// Whether the daemon's reported `RIFFDB_GIT_REVISION` must equal `gate.source.revision`.
    pub require_build_revision: bool,
}

/// Loads custom local shake-down documents and binds them to `candidate`.
///
/// # Errors
///
/// Fails if any fixture is unreadable or the topology is not local.
pub fn documents_from(
    fixtures: &Path,
    manifest_path: &Path,
    catalog_path: &Path,
    schedule_path: &Path,
    candidate: Candidate,
) -> io::Result<Documents> {
    let resolve = |p: &Path| {
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            fixtures.join(p)
        }
    };
    let topology: Topology = load(&fixtures.join("multi-node-topology-local-v1.json"))?.document;
    if topology.kind != TopologyKind::Local || !topology.structural_findings(false).is_empty() {
        return Err(other("the shake-down needs a well-formed local topology"));
    }
    let catalog: Loaded<Catalog> = super::parse(&canonical_bytes(
        &load::<Catalog>(&resolve(catalog_path))?.document,
    )?)?;
    let mut manifest: Manifest = load(&resolve(manifest_path))?.document;
    manifest.release_candidate = candidate;
    manifest.catalog_sha256 = catalog.sha256.clone();
    manifest.topology.shape_sha256 = topology.shape_sha256();
    let manifest_sha = sha256_hex(&canonical_bytes(&manifest)?);
    let mut schedule: Schedule = load(&resolve(schedule_path))?.document;
    schedule.manifest_sha256 = manifest_sha;
    schedule.catalog_sha256 = catalog.sha256.clone();
    Ok(Documents {
        topology,
        manifest,
        catalog: catalog.document,
        schedule,
    })
}

/// One slot's daemon.
pub(super) struct Node {
    pub(super) slot: String,
    pub(super) machine: String,
    pub(super) port: u16,
    pub(super) root: PathBuf,
    pub(super) follower: bool,
    pub(super) start_as_follower: bool,
    pub(super) container: Option<Container>,
    pub(super) restarts: u32,
    pub(super) hold: [u8; 16],
}

impl Node {
    fn spec(&self, image: &str, secrets: &Path, run: &str) -> ContainerSpec {
        ContainerSpec {
            name: format!("test-{run}-{}", self.slot),
            image: image.into(),
            config: self.root.join("config"),
            secrets: secrets.to_path_buf(),
            data: self.root.join("data"),
            follower: self.start_as_follower,
            machine: Some(self.machine.clone()),
            mcp_port: None,
            cloud_paths: None,
        }
    }
}

/// The lineage a follower attaches to.
#[derive(Clone)]
pub(super) struct Lineage {
    pub(super) database_id: Vec<u8>,
    pub(super) incarnation: u64,
    pub(super) epoch: u64,
}

/// The workload's counts and exact maxima, for observations.
#[derive(Clone, Copy, Default)]
pub(super) struct Counts {
    pub(super) writes_ok: u64,
    pub(super) writes_failed: u64,
    pub(super) reads_ok: u64,
    pub(super) reads_failed: u64,
    pub(super) write_max_us: u64,
    pub(super) read_max_us: u64,
}

/// A companion single-node database container for additional Profile A
/// databases (`orders`, `wide`) declared in `manifest.databases`, ensuring
/// continuous operations, zero gaps, and a verified final checkpoint per
/// declared database while respecting ADR-0387 Decision 11 (one database per
/// control-plane daemon).
pub(super) struct CompanionDb {
    pub(super) database: String,
    pub(super) slot: String,
    pub(super) port: u16,
    pub(super) container: Option<Container>,
    pub(super) caller: CallMetadata,
    pub(super) module: [u8; 32],
    pub(super) recorder: Recorder,
    pub(super) head: u64,
    pub(super) next_element: u64,
    pub(super) writes_ok: u64,
    pub(super) reads_ok: u64,
    pub(super) client: Option<RiffDbClient>,
    pub(super) app_client: Option<StableApplicationClient>,
}

/// One profile's running cluster.
pub(super) struct Cluster {
    pub(super) profile: ProfileId,
    pub(super) policy: ProfilePolicy,
    pub(super) database: String,
    pub(super) run: String,
    pub(super) image: String,
    pub(super) secrets: PathBuf,
    pub(super) binaries: PathBuf,
    pub(super) operator_credential_file: PathBuf,
    pub(super) mcp_port: Option<u16>,
    pub(super) mcp_ports: BTreeMap<String, u16>,
    pub(super) lineage: Option<Lineage>,
    pub(super) registration_generations: BTreeMap<String, u64>,
    pub(super) contract_version: u32,
    pub(super) policy_narrowed_versions: Vec<u32>,
    pub(super) renewed_leaf_serial: Option<String>,
    pub(super) promoted: bool,
    pub(super) nodes: BTreeMap<String, Node>,
    pub(super) relays: Relays,
    pub(super) client_links: BTreeMap<String, SocketAddr>,
    pub(super) peer_links: BTreeMap<(String, String), (String, SocketAddr)>,
    pub(super) operator: CallMetadata,
    pub(super) caller: CallMetadata,
    pub(super) module: [u8; 32],
    pub(super) recorder: Recorder,
    pub(super) head: u64,
    pub(super) next_element: u64,
    pub(super) counts: Counts,
    /// Each open fault (its action's identifier), the targets it still
    /// holds, and whether every part healed so far was observed recovering.
    pub(super) open_faults: BTreeMap<String, (BTreeSet<String>, bool)>,
    pub(super) severed: BTreeSet<String>,
    /// Links carrying an injected delay.
    pub(super) delayed: BTreeSet<String>,
    /// Slots currently paused via `SIGSTOP`.
    pub(super) stopped: BTreeSet<String>,
    /// The final checkpoint's bound, from the manifest.
    pub(super) checkpoint_bound_ns: u64,
    /// Whether online retention pruning is enabled in node configs.
    pub(super) retention_enabled: bool,
    /// Target operation count for the ADR-0399 history pre-phase.
    pub(super) history_phase_ops: u64,
    /// Last successfully committed append `(idempotency_key, element_id, log_id, length)`.
    pub(super) last_committed_write: Option<(String, [u8; 16], u8, u64)>,
    /// Last migration operation id observed on this cluster.
    /// Most recent migration `(primary_slot, operation_id)` so M8 exercises
    /// pause/resume/abort against a real local receipt on the current primary.
    pub(super) last_migration_operation_id: Option<(String, Vec<u8>)>,
    /// Control-plane node ids by slot when `policy.control_plane` is true.
    pub(super) node_ids: BTreeMap<String, u64>,
    /// Stable relay-mesh peer ids by slot (`1..=N`) for `cluster_mesh`.
    pub(super) slot_mesh_ids: BTreeMap<String, u64>,
    /// Control-plane cluster listener `(daemon_port, relay_port)` per slot.
    pub(super) cluster_ports: BTreeMap<String, (u16, u16)>,
    /// Dedicated member CA and per-slot leaf certs when `policy.control_plane` is true.
    pub(super) member_certs: Option<super::control_plane::MemberCertPaths>,
    /// Directed peer relay mesh for Raft cluster listeners.
    pub(super) cluster_mesh: Option<super::relay::PeerRelayMesh>,
    /// Active mesh pairs severed per schedule link id (for clean heal after primary moves).
    active_mesh_severs: BTreeMap<String, Vec<(u64, u64)>>,
    /// Active mesh delays `(from_id, to_id, follower_slot)` per schedule link id.
    active_mesh_delays: BTreeMap<String, (u64, u64, String)>,
    /// Monotonic generation counter for replacement member leaves in P3/P4.
    pub(super) rejoin_counter: u32,
    /// Cached gRPC clients per slot to avoid per-op TLS handshakes.
    cached_clients: BTreeMap<String, RiffDbClient>,
    /// Cached application query clients per slot.
    cached_app_clients: BTreeMap<String, StableApplicationClient>,
    /// Companion single-node databases (`orders`, `wide`) for Profile A.
    pub(super) companions: Vec<CompanionDb>,
    /// Maximum write operations per database (`MAX_OPERATIONS` on shake-down, `u64::MAX` on campaign).
    pub(super) max_operations: u64,
    /// Number of reads performed per workload step write (`1` on shake-down, `4` on campaign).
    pub(super) reads_per_write: u32,
    /// Whether this cluster runs on separate cloud VMs over SSH.
    pub(super) cloud_mode: bool,
    /// IP address the load host's relays bind on (`127.0.0.1` locally, `m5_ip` on cloud).
    pub(super) relay_bind_ip: IpAddr,
    /// Remote root directory for cloud VMs (`/var/lib/riffdb-data/<profile>`).
    pub(super) cloud_profile_root: Option<PathBuf>,
    /// Private VPC IP address by machine identifier (`m1`..`m5`).
    pub(super) machine_ips: BTreeMap<String, IpAddr>,
}

fn tls_config(secrets: &Path, address: SocketAddr) -> io::Result<TlsClientConfig> {
    TlsClientConfig::new(
        CanonicalHttpsEndpoint::parse(&format!("https://{address}"))
            .map_err(|_| other("endpoint"))?,
        ProtectedFilePath::new(secrets.join("client-ca.pem")).map_err(|_| other("trust root"))?,
        TlsServerIdentity::parse(&address.ip().to_string())
            .map_err(|_| other("server identity"))?,
        Duration::from_secs(5),
        RPC_TIMEOUT,
        NonZeroU32::MIN,
        NonZeroU32::MIN,
    )
    .map_err(|_| other("client configuration"))
}

impl Cluster {
    pub(super) fn node(&self, slot: &str) -> io::Result<&Node> {
        self.nodes.get(slot).ok_or_else(|| other("an unknown slot"))
    }

    pub(super) fn client_address(&self, slot: &str) -> io::Result<SocketAddr> {
        self.client_links
            .get(slot)
            .copied()
            .ok_or_else(|| other("a slot without a client link"))
    }

    pub(super) fn active_mcp_port(&self) -> Option<u16> {
        self.mcp_ports
            .get(&self.policy.primary)
            .copied()
            .or(self.mcp_port)
    }

    pub(super) fn remote_secrets_dir(&self, runtime: &Runtime) -> io::Result<PathBuf> {
        if let Some(root) = &self.cloud_profile_root {
            return Ok(root.join("secrets"));
        }
        let _ = runtime;
        Ok(self.secrets.clone())
    }

    pub(super) fn slot_remote_data_dir(
        &self,
        runtime: &Runtime,
        slot: &str,
    ) -> io::Result<PathBuf> {
        if let Some(root) = &self.cloud_profile_root {
            return Ok(root.join(slot).join("data"));
        }
        let _ = runtime;
        Ok(self.node(slot)?.root.join("data"))
    }

    fn slot_spec(&self, node: &Node) -> ContainerSpec {
        let mut spec = node.spec(&self.image, &self.secrets, &self.run);
        spec.mcp_port = self
            .mcp_ports
            .get(&node.slot)
            .copied()
            .or_else(|| (!node.follower).then_some(self.mcp_port).flatten());
        if let Some(root) = &self.cloud_profile_root {
            spec.cloud_paths = Some((
                root.join(&node.slot).join("config"),
                root.join("secrets"),
                root.join(&node.slot).join("data"),
            ));
        }
        spec
    }

    pub(super) fn invalidate_clients(&mut self, slot: &str) {
        self.cached_clients.remove(slot);
        self.cached_app_clients.remove(slot);
    }

    pub(super) fn invalidate_all_clients(&mut self) {
        self.cached_clients.clear();
        self.cached_app_clients.clear();
    }

    pub(super) async fn client(&self, slot: &str) -> io::Result<RiffDbClient> {
        let addr = self.client_address(slot)?;
        let config = tls_config(&self.secrets, addr)?;
        let live = self.nodes.get(slot).is_some_and(|n| n.container.is_some())
            && !self.stopped.contains(slot);
        let deadline = if live {
            Instant::now() + Duration::from_secs(15)
        } else {
            Instant::now()
        };
        loop {
            let attempt = tokio::time::timeout(
                Duration::from_secs(5),
                RiffDbClient::connect_verified_tls(&config),
            )
            .await;
            match attempt {
                Ok(Ok(client)) => return Ok(client),
                Ok(Err(e)) if live && Instant::now() < deadline => {
                    let _ = e;
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                Err(_) if live && Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                Ok(Err(e)) => return Err(client_error(&format!("connect({slot})"), &e)),
                Err(_) => return Err(other(format!("connect({slot}) timed out"))),
            }
        }
    }

    pub(super) async fn application_client(
        &self,
        slot: &str,
    ) -> io::Result<StableApplicationClient> {
        let addr = self.client_address(slot)?;
        let config = tls_config(&self.secrets, addr)?;
        let live = self.nodes.get(slot).is_some_and(|n| n.container.is_some())
            && !self.stopped.contains(slot);
        let deadline = if live {
            Instant::now() + Duration::from_secs(15)
        } else {
            Instant::now()
        };
        loop {
            let attempt = tokio::time::timeout(
                Duration::from_secs(5),
                StableApplicationClient::connect_verified_tls(&config),
            )
            .await;
            match attempt {
                Ok(Ok(client)) => return Ok(client),
                Ok(Err(e)) if live && Instant::now() < deadline => {
                    let _ = e;
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                Err(_) if live && Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                Ok(Err(e)) => return Err(client_error(&format!("connect({slot})"), &e)),
                Err(_) => return Err(other(format!("connect({slot}) timed out"))),
            }
        }
    }

    async fn cached_client(&mut self, slot: &str) -> io::Result<RiffDbClient> {
        if let Some(client) = self.cached_clients.remove(slot) {
            return Ok(client);
        }
        self.client(slot).await
    }

    async fn cached_app_client(&mut self, slot: &str) -> io::Result<StableApplicationClient> {
        if let Some(client) = self.cached_app_clients.remove(slot) {
            return Ok(client);
        }
        self.application_client(slot).await
    }

    fn config_document(
        &self,
        node: &Node,
        lineage: Option<&Lineage>,
        setup: bool,
    ) -> io::Result<String> {
        let (data_dir, secrets_dir, config_dir) = if let Some(root) = &self.cloud_profile_root {
            (
                root.join(&node.slot)
                    .join("data")
                    .to_string_lossy()
                    .into_owned(),
                root.join("secrets").to_string_lossy().into_owned(),
                root.join(&node.slot)
                    .join("config")
                    .to_string_lossy()
                    .into_owned(),
            )
        } else {
            (
                "/var/lib/riffdb/data".to_owned(),
                "/run/secrets".to_owned(),
                "/etc/riffdb".to_owned(),
            )
        };
        let listen_ip = if self.cloud_mode {
            "0.0.0.0"
        } else {
            "127.0.0.1"
        };
        let public_ip = if self.cloud_mode {
            self.machine_ips
                .get(&node.machine)
                .map_or_else(|| "127.0.0.1".to_owned(), ToString::to_string)
        } else {
            "127.0.0.1".to_owned()
        };
        let mut doc = format!(
            r#"[server]
database = "{data_dir}/riffdb.redb"
environment = "{ENVIRONMENT}"
audience = "{AUDIENCE}"
capability_keys = "{secrets_dir}/capability.keys"
idempotency_keys = "{secrets_dir}/idempotency.keys"
"#
        );
        if self.policy.commit_profile == CommitProfile::Hardened {
            doc.push_str("redb_commit_profile = \"hardened\"\n");
        }
        doc.push_str(&format!(
            r#"
[server.application_listener]
mode = "direct_tls"
listen = "{listen_ip}:{port}"
public_endpoint = "https://{public_ip}:{port}"
certificate_chain = "{secrets_dir}/tls/server.pem"
private_key = "{secrets_dir}/tls/server.key"

[maintenance]
backup_root = "{data_dir}/backups"
projections_root = "{data_dir}/projections"
"#,
            port = node.port
        ));
        if self.retention_enabled {
            doc.push_str(
                r#"
[maintenance.retention]
retained_sequences = 8
sequences_per_epoch = 256
"#,
            );
        }
        if let Some(mcp_port) = self
            .mcp_ports
            .get(&node.slot)
            .copied()
            .or_else(|| (!node.follower).then_some(self.mcp_port).flatten())
        {
            doc.push_str(&format!(
                r#"
[server.mcp_listener]
mode = "loopback_cleartext"
listen = "127.0.0.1:{mcp_port}"
"#
            ));
        }
        if self.policy.control_plane && !setup {
            if let (Some(certs), Some(&(listen_port, relay_port))) = (
                self.member_certs.as_ref(),
                self.cluster_ports.get(&node.slot),
            ) && let Some((tls_identity, _, _)) = certs.slots.get(&node.slot)
            {
                let relay_ip = self.relay_bind_ip;
                doc.push_str(&format!(
                    r#"
[server.replication.control_plane]
listen = "{listen_ip}:{listen_port}"
endpoint = "https://{relay_ip}:{relay_port}"
tls_identity = "{tls_identity}"
member_ca = "{secrets_dir}/member/ca.pem"
certificate_chain = "{secrets_dir}/member/{slot}.pem"
private_key = "{secrets_dir}/member/{slot}.key"
credential_file = "{secrets_dir}/replication.token"
lease_duration_ms = 2000
"#,
                    slot = node.slot
                ));
                if node.follower && node.root.join("config/join.json").exists() {
                    doc.push_str(&format!("join_file = \"{config_dir}/join.json\"\n"));
                }
            }
        } else if !self.policy.control_plane {
            if !node.follower
                && !setup
                && self.policy.commit_acknowledgement == Acknowledgement::Quorum
            {
                doc.push_str(&format!(
                    r#"
[server.replication]
commit_acknowledgement = "quorum"
quorum_ack_followers = {}
quorum_ack_timeout_ms = 5000
"#,
                    self.policy.quorum_ack_followers
                ));
            }
            if node.follower {
                let lineage =
                    lineage.ok_or_else(|| other("a follower needs its source lineage"))?;
                let (_, relay) = self
                    .peer_links
                    .get(&(node.slot.clone(), self.policy.primary.clone()))
                    .ok_or_else(|| other("a follower without a peer link to its primary"))?;
                doc.push_str(&format!(
                    r#"
[server.replication_source]
endpoint = "https://{relay}"
trust_root = "{secrets_dir}/tls/ca.pem"
server_name = "{server_name}"
credential_file = "{secrets_dir}/replication.token"
database = "default"
database_id = "{id}"
history_incarnation = {incarnation}
leadership_epoch = {epoch}
hold_id = "{hold}"
"#,
                    server_name = relay.ip(),
                    id = uuid_text(&lineage.database_id),
                    incarnation = lineage.incarnation,
                    epoch = lineage.epoch,
                    hold = hex(&node.hold),
                ));
            }
        }
        Ok(doc)
    }

    fn write_config(&self, slot: &str, lineage: Option<&Lineage>, setup: bool) -> io::Result<()> {
        let node = self.node(slot)?;
        let doc = self.config_document(node, lineage, setup)?;
        fs::write(node.root.join("config/riffdbd.toml"), doc)
    }

    pub(super) fn rewrite_config(&self, slot: &str, setup: bool) -> io::Result<()> {
        self.write_config(slot, self.lineage.as_ref(), setup)
    }

    pub(super) fn start(
        &mut self,
        slot: &str,
        runtime: &Runtime,
        attempt: &mut Attempt,
    ) -> io::Result<()> {
        let node = self
            .nodes
            .get(slot)
            .ok_or_else(|| other("an unknown slot"))?;
        attempt.machine_created(&node.machine)?;
        let spec = self.slot_spec(node);
        let container_name = spec.name.clone();
        let node_machine = node.machine.clone();
        let container = Container::start(runtime, spec)?;
        if let (Some(mesh), Some(&mesh_id)) =
            (self.cluster_mesh.as_ref(), self.slot_mesh_ids.get(slot))
        {
            if runtime.is_cloud() {
                mesh.register_ip(mesh_id, runtime.machine_ip(&node_machine));
            } else if let Ok(pid) = runtime.pid(&container_name) {
                mesh.register_pid(mesh_id, pid);
            }
        }
        let node = self
            .nodes
            .get_mut(slot)
            .ok_or_else(|| other("an unknown slot"))?;
        if node.container.is_some() {
            return Err(other("the slot is already running"));
        }
        node.container = Some(container);
        let role = if !node.follower {
            Role::Primary
        } else if self.policy.control_plane {
            if self.policy.voters.iter().any(|v| v == slot) {
                Role::Voter
            } else {
                Role::Learner
            }
        } else {
            Role::Follower
        };
        attempt.role(slot, role);
        Ok(())
    }

    /// Async counterpart to [`Self::start`] that runs [`Container::start`] on
    /// a blocking worker thread while keeping live `desk` traffic flowing when
    /// starting a non-primary slot (preventing artificial `WorkloadSparse` gaps
    /// while a wiped replacement learner completes a multi-GB bootstrap before
    /// emitting its readiness line).
    pub(super) async fn start_async(
        &mut self,
        slot: &str,
        runtime: &Runtime,
        attempt: &mut Attempt,
    ) -> io::Result<()> {
        let (node_machine, spec) = {
            let node = self
                .nodes
                .get(slot)
                .ok_or_else(|| other("an unknown slot"))?;
            (node.machine.clone(), self.slot_spec(node))
        };
        attempt.machine_created(&node_machine)?;
        let container_name = spec.name.clone();
        let rt = runtime.clone();
        let handle = tokio::task::spawn_blocking(move || Container::start(&rt, spec));
        let mut last_tick = Instant::now();
        let container = loop {
            if handle.is_finished() {
                break handle
                    .await
                    .map_err(|_| other("container start task panicked"))??;
            }
            if slot != self.policy.primary {
                let _ = self.tick_desk_if_due(&mut last_tick).await;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        if let (Some(mesh), Some(&mesh_id)) =
            (self.cluster_mesh.as_ref(), self.slot_mesh_ids.get(slot))
        {
            if runtime.is_cloud() {
                mesh.register_ip(mesh_id, runtime.machine_ip(&node_machine));
            } else if let Ok(pid) = runtime.pid(&container_name) {
                mesh.register_pid(mesh_id, pid);
            }
        }
        let node = self
            .nodes
            .get_mut(slot)
            .ok_or_else(|| other("an unknown slot"))?;
        if node.container.is_some() {
            return Err(other("the slot is already running"));
        }
        node.container = Some(container);
        let role = if !node.follower {
            Role::Primary
        } else if self.policy.control_plane {
            if self.policy.voters.iter().any(|v| v == slot) {
                Role::Voter
            } else {
                Role::Learner
            }
        } else {
            Role::Follower
        };
        attempt.role(slot, role);
        Ok(())
    }

    pub(super) fn stop(
        &mut self,
        slot: &str,
        runtime: &Runtime,
        attempt: &mut Attempt,
    ) -> io::Result<()> {
        let node = self
            .nodes
            .get_mut(slot)
            .ok_or_else(|| other("an unknown slot"))?;
        if let Some(container) = node.container.take() {
            container.stop(runtime)?;
            attempt.role(slot, Role::Down);
        }
        self.invalidate_clients(slot);
        Ok(())
    }

    pub(super) async fn health(&self, slot: &str) -> io::Result<v1::AuthenticatedHealth> {
        let mut client = self.client(slot).await?;
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            client.health(
                v1::HealthRequest {
                    request_id: Some(request_id()?),
                },
                &self.operator,
            ),
        )
        .await
        .map_err(|_| other("health timed out"))?
        .map_err(|e| client_error("health", &e))?;
        match response.result {
            Some(v1::health_response::Result::Authenticated(health)) => Ok(health),
            _ => Err(other("health answered without authentication")),
        }
    }

    /// The slot's applied application frontier.
    /// Whether `slot` fails to answer health within the client's bound.
    async fn unresponsive(&self, slot: &str) -> bool {
        !matches!(
            tokio::time::timeout(UNRESPONSIVE_WITHIN, self.health(slot)).await,
            Ok(Ok(_))
        )
    }

    pub(super) async fn applied(&self, slot: &str) -> io::Result<u64> {
        let health = self.health(slot).await?;
        let replication = health
            .components
            .iter()
            .find_map(|c| c.replication.as_ref())
            .ok_or_else(|| other("health has no replication component"))?;
        let position = replication
            .applied_frontier
            .as_ref()
            .and_then(|f| f.application.as_ref())
            .and_then(|p| p.position.as_ref());
        Ok(match position {
            Some(v1::frontier_position::Position::AppliedThrough(sequence)) => *sequence,
            _ => 0,
        })
    }

    pub(super) fn append_request(
        &self,
        element: [u8; 16],
        log: u8,
        key: &str,
    ) -> io::Result<v1::ExecuteCommandRequest> {
        let mut fields = [
            ("element_id", v1::value::Kind::UuidValue(element.to_vec())),
            ("idempotency_key", v1::value::Kind::StringValue(key.into())),
            ("log_id", v1::value::Kind::UuidValue(vec![log; 16])),
            (
                "organization_id",
                v1::value::Kind::UuidValue(vec![ORGANIZATION; 16]),
            ),
        ]
        .into_iter()
        .map(|(name, kind)| v1::ValueField {
            name: name.into(),
            field_id: None,
            value: Some(v1::Value { kind: Some(kind) }),
        })
        .collect::<Vec<_>>();
        fields.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(v1::ExecuteCommandRequest {
            request_id: request_id()?,
            command_name: "Append".into(),
            expected_contract_version: Some(u64::from(self.contract_version)),
            input: Some(v1::Value {
                kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord { fields })),
            }),
        })
    }

    /// One recorded append at the primary.
    pub(super) async fn write(&mut self) -> io::Result<()> {
        if self.next_element >= self.max_operations {
            return Ok(());
        }
        let index = self.next_element;
        self.next_element += 1;
        let log = u8::try_from(index % u64::from(KEYS)).unwrap_or(0);
        let mut element = [0xe0_u8; 16];
        element[0] = if self.profile == ProfileId::A {
            0xa0
        } else {
            0xb0
        };
        element[8..16].copy_from_slice(&index.to_be_bytes());
        let key = format!("gate_{}_{index}", self.database);
        let input_digest = sha256_hex(format!("{log}|{}|{key}", hex(&element)).as_bytes());
        let request = self.append_request(element, log, &key)?;
        let primary = self.policy.primary.clone();
        let started = Instant::now();
        let invoke = monotonic_ns();
        let result = match self.cached_client(&primary).await {
            Ok(mut client) => {
                let res =
                    tokio::time::timeout(RPC_TIMEOUT, client.execute(request, &self.caller)).await;
                match res {
                    Ok(Ok(response)) => {
                        self.cached_clients.insert(primary.clone(), client);
                        Ok(response)
                    }
                    Ok(Err(e)) => Err(error_code(&e)),
                    Err(_) => Err(ApplicationErrorCode::OutcomeUnknown.as_str()),
                }
            }
            Err(_) => Err(classify::NOT_SUBMITTED),
        };
        let elapsed = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        let database = self.database.clone();
        self.recorder.finish(|returned| {
            let mut write = Write {
                op: format!("w{index}"),
                attempt: 0,
                invoke_ns: invoke,
                return_ns: returned,
                node: primary.clone(),
                database,
                key: format!("log-{log:02x}"),
                element: hex(&element),
                idempotency_key: key.clone(),
                input_digest,
                result: ResultClass::Ok,
                error: None,
                commit_sequence: None,
                incarnation: None,
                contract_version: None,
                replayed: false,
                outcome_digest: None,
                position: None,
            };
            match &result {
                Ok(response) => {
                    write.commit_sequence = Some(response.commit_sequence);
                    write.incarnation = Some(response.history_incarnation);
                    write.contract_version = Some(response.contract_version);
                    write.replayed = response.status
                        == v1::execute_command_response::CompletionStatus::Replayed as i32;
                    write.outcome_digest = Some(sha256_hex(
                        format!("{}|{:?}", response.outcome_type, response.outcome).as_bytes(),
                    ));
                    write.position = appended_length(response);
                }
                Err(code) => {
                    write.result = classify::class_of(code).unwrap_or(ResultClass::Unknown);
                    write.error = Some((*code).into());
                }
            }
            Record::Write(write)
        })?;
        self.counts.write_max_us = self.counts.write_max_us.max(elapsed);
        match result {
            Ok(response) => {
                self.counts.writes_ok += 1;
                self.head = self.head.max(response.commit_sequence);
                let len = appended_length(&response).unwrap_or(self.counts.writes_ok);
                self.last_committed_write = Some((key, element, log, len));
            }
            Err(_) => self.counts.writes_failed += 1,
        }
        Ok(())
    }

    /// One recorded linearizable read at the primary.
    pub(super) async fn read_primary(&mut self) -> io::Result<bool> {
        let primary = self.policy.primary.clone();
        let log = u8::try_from(self.next_element % u64::from(KEYS)).unwrap_or(0);
        self.read(&primary, ReadPolicy::Primary, log).await
    }

    /// One recorded read of `log` at `slot` under `policy`; returns whether
    /// it succeeded.
    async fn read(&mut self, slot: &str, policy: ReadPolicy, log: u8) -> io::Result<bool> {
        let token = (policy == ReadPolicy::Causal).then_some(self.head);
        let options = match policy {
            ReadPolicy::Primary => QueryOptions::new().at_least_admission_head(),
            ReadPolicy::Causal => QueryOptions::new().read_after_commit(self.head),
            ReadPolicy::Available | ReadPolicy::Bounded => QueryOptions::new(),
        };
        let query = log_query(log, options, self.module, "ReadLog")?;
        let started = Instant::now();
        let invoke = monotonic_ns();
        let result = match self.cached_app_client(slot).await {
            Ok(mut client) => {
                let res = tokio::time::timeout(
                    RPC_TIMEOUT,
                    client.execute_named_query(query, &self.caller),
                )
                .await;
                match res {
                    Ok(Ok(response)) => {
                        self.cached_app_clients.insert(slot.to_owned(), client);
                        Ok(response)
                    }
                    Ok(Err(error)) => Err(error
                        .semantic_error()
                        .map_or(ApplicationErrorCode::OutcomeUnknown, |e| e.code())
                        .as_str()),
                    Err(_) => Err(ApplicationErrorCode::OutcomeUnknown.as_str()),
                }
            }
            Err(_) => Err(classify::NOT_SUBMITTED),
        };
        let elapsed = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        let op = format!("r{}", self.counts.reads_ok + self.counts.reads_failed);
        let database = self.database.clone();
        let shape = result.as_ref().ok().map(read_shape).transpose()?;
        self.recorder.finish(|returned| {
            let mut read = Read {
                op,
                attempt: 0,
                invoke_ns: invoke,
                return_ns: returned,
                node: slot.into(),
                database,
                key: format!("log-{log:02x}"),
                policy,
                token_sequence: token,
                result: ResultClass::Ok,
                error: None,
                snapshot: None,
                contract_version: None,
                length: None,
                window: WINDOW,
                tail: Vec::new(),
            };
            match (&result, shape) {
                (Ok(result), Some((length, tail))) => {
                    read.snapshot = Some(result.application_head);
                    read.contract_version = Some(result.identity.contract_version);
                    read.length = Some(length);
                    read.tail = tail;
                }
                (Err(code), _) => {
                    read.result = ResultClass::Failed;
                    read.error = Some((*code).into());
                }
                (Ok(_), None) => {
                    read.result = ResultClass::Failed;
                    read.error = Some(ApplicationErrorCode::OutcomeUnknown.as_str().into());
                }
            }
            Record::Read(read)
        })?;
        self.counts.read_max_us = self.counts.read_max_us.max(elapsed);
        if result.is_ok() {
            self.counts.reads_ok += 1;
        } else {
            self.counts.reads_failed += 1;
        }
        Ok(result.is_ok())
    }

    /// Whether `slot` currently has its replication link to the active primary
    /// severed (checking both dynamic mesh severs and static peer links).
    pub(super) fn is_follower_severed_from_primary(&self, slot: &str) -> bool {
        if slot == self.policy.primary {
            return false;
        }
        if let (Some(&slot_id), Some(&primary_id)) = (
            self.slot_mesh_ids.get(slot),
            self.slot_mesh_ids.get(&self.policy.primary),
        ) && self.active_mesh_severs.values().any(|pairs| {
            pairs.iter().any(|&(a, b)| {
                (a == slot_id && b == primary_id) || (a == primary_id && b == slot_id)
            })
        }) {
            return true;
        }
        if self
            .peer_links
            .get(&(slot.to_owned(), self.policy.primary.clone()))
            .is_some_and(|(link, _)| self.severed.contains(link))
        {
            return true;
        }
        false
    }

    /// Running followers whose link to the primary is currently severed.
    pub(super) fn severed_followers(&self) -> Vec<String> {
        self.nodes
            .values()
            .filter(|n| n.follower && n.container.is_some() && !self.stopped.contains(&n.slot))
            .filter(|n| self.is_follower_severed_from_primary(&n.slot))
            .map(|n| n.slot.clone())
            .collect()
    }

    /// Running followers whose link to the primary is not severed.
    pub(super) fn reachable_followers(&self) -> Vec<String> {
        self.nodes
            .values()
            .filter(|n| n.follower && n.container.is_some() && !self.stopped.contains(&n.slot))
            .filter(|n| !self.is_follower_severed_from_primary(&n.slot))
            .map(|n| n.slot.clone())
            .collect()
    }

    /// One workload step on the primary cluster database (`desk` / `gate_*`).
    pub(super) async fn step_desk(&mut self) -> io::Result<()> {
        let primary_up = self
            .nodes
            .get(&self.policy.primary)
            .is_some_and(|n| n.container.is_some());
        if primary_up {
            self.write().await?;
            let base = self.next_element;
            let followers = self.reachable_followers();
            for offset in 0..u64::from(self.reads_per_write) {
                let idx = base.wrapping_add(offset);
                let log = u8::try_from(idx % u64::from(KEYS)).unwrap_or(0);
                if idx.is_multiple_of(2) || followers.is_empty() || self.head == 0 {
                    let primary = self.policy.primary.clone();
                    self.read(&primary, ReadPolicy::Primary, log).await?;
                } else {
                    let slot =
                        followers[usize::try_from(idx).unwrap_or(0) % followers.len()].clone();
                    self.read(&slot, ReadPolicy::Causal, log).await?;
                }
            }
        }
        Ok(())
    }

    /// Issues one live write + primary read on the main database if at least
    /// 2 seconds have elapsed since `last_tick`, preventing artificial
    /// `WorkloadSparse` gaps during long online operator actions (`P3`, `P4`,
    /// `P1` reattach, `M1..M8`, `B1..B5`, `R3`).
    pub(super) async fn tick_desk_if_due(&mut self, last_tick: &mut Instant) -> io::Result<()> {
        if last_tick.elapsed() < Duration::from_secs(2) || self.head == 0 {
            return Ok(());
        }
        *last_tick = Instant::now();
        let primary_up = self
            .nodes
            .get(&self.policy.primary)
            .is_some_and(|n| n.container.is_some());
        if primary_up {
            let _ = self.write().await;
            let primary = self.policy.primary.clone();
            let _ = self.read(&primary, ReadPolicy::Primary, 0).await;
        }
        Ok(())
    }

    /// One workload step: an append, then `reads_per_write` linearizable/causal
    /// reads, plus one step on every companion database declared for this profile.
    pub(super) async fn step(&mut self) -> io::Result<()> {
        self.step_desk().await?;
        self.step_companions().await?;
        Ok(())
    }

    async fn step_companions(&mut self) -> io::Result<()> {
        let secrets = self.secrets.clone();
        let max_ops = self.max_operations;
        let reads_per_write = self.reads_per_write;
        for comp in &mut self.companions {
            step_one_companion(comp, &secrets, max_ops, reads_per_write).await?;
        }
        Ok(())
    }

    /// Injects the fault of action `id` on `targets`: one history fault per
    /// action, open until every target is healed.
    pub(super) fn fault(
        &mut self,
        id: &str,
        targets: &[&str],
        class: FaultClass,
    ) -> io::Result<()> {
        self.open_faults.insert(
            id.into(),
            (targets.iter().map(|t| (*t).to_owned()).collect(), true),
        );
        self.recorder.record(&Record::Fault(Fault {
            id: id.into(),
            class,
            injected_ns: monotonic_ns(),
        }))
    }

    /// Closes `target`'s part of the open fault holding it, as the healing
    /// action that ran: the fault closes once no target remains, and its
    /// recovery is recorded, inside this action, only if every part's
    /// recovery was observed. An unobserved one records nothing, so the
    /// fault's excusal window ends at its injection and the validator
    /// classes its scenario unwitnessed (ADR-0385 decision 9); a later heal
    /// of the same target never closes it.
    pub(super) fn recovered(&mut self, target: &str, observed: bool) -> io::Result<()> {
        let mut closed = Vec::new();
        for (id, (targets, all_observed)) in &mut self.open_faults {
            if targets.remove(target) {
                *all_observed &= observed;
                if targets.is_empty() {
                    closed.push((id.clone(), *all_observed));
                }
            }
        }
        for (id, observed) in closed {
            self.open_faults.remove(&id);
            if observed {
                self.recorder.finish(|now| {
                    Record::Recovered(Recovered {
                        id,
                        recovered_ns: now,
                    })
                })?;
            }
        }
        Ok(())
    }

    /// The follower whose link to the primary `link` is, if any.
    fn follower_of_link(&self, link: &str) -> Option<String> {
        self.peer_links.iter().find_map(|((from, to), (id, _))| {
            if id != link || from == to {
                return None;
            }
            if *to == self.policy.primary {
                Some(from.clone())
            } else if self.policy.control_plane && *from == self.policy.primary {
                Some(to.clone())
            } else {
                None
            }
        })
    }

    fn link_endpoints(&self, link: &str) -> Option<(String, String)> {
        self.peer_links
            .iter()
            .find(|(_, (id, _))| id == link)
            .map(|((from, to), _)| (from.clone(), to.clone()))
    }

    fn mesh_sever_links(&mut self, links: &[String]) -> (bool, Vec<String>) {
        let Some(mesh) = self.cluster_mesh.as_ref() else {
            return (false, Vec::new());
        };
        let primary = self.policy.primary.clone();
        // Multi-link partition targeting `a1` isolates the current primary from
        // all other voters so automatic failover is always exercised even after
        // prior switchovers or voter replacements.
        let targets_a1_multi = links.len() >= 2
            && links
                .iter()
                .all(|l| self.link_endpoints(l).is_some_and(|(_, to)| to == "a1"));
        if targets_a1_multi && self.policy.control_plane && self.policy.auto_failover {
            let mut pairs = Vec::new();
            if let Some(&primary_mesh) = self.slot_mesh_ids.get(&primary) {
                for other_slot in self.nodes.keys() {
                    if other_slot != &primary
                        && let Some(&other_mesh) = self.slot_mesh_ids.get(other_slot)
                    {
                        let _ = mesh.sever_pair(primary_mesh, other_mesh);
                        pairs.push((primary_mesh, other_mesh));
                    }
                }
            }
            if let Some(first) = links.first() {
                self.active_mesh_severs.insert(first.clone(), pairs);
            }
            return (true, Vec::new());
        }
        let mut isolated_followers = Vec::new();
        for link in links {
            if let Some((mut from, mut to)) = self.link_endpoints(link) {
                if self.policy.control_plane && to == "a1" && primary != "a1" {
                    if from == primary {
                        // Avoid self-link: isolate `a1` (now a follower) from `primary`.
                        from = "a1".into();
                    }
                    to = primary.clone();
                }
                if let (Some(&from_id), Some(&to_id)) =
                    (self.slot_mesh_ids.get(&from), self.slot_mesh_ids.get(&to))
                {
                    let _ = mesh.sever_pair(from_id, to_id);
                    self.active_mesh_severs
                        .entry(link.clone())
                        .or_default()
                        .push((from_id, to_id));
                    if to == primary && from != primary {
                        isolated_followers.push(from);
                    } else if from == primary && to != primary {
                        isolated_followers.push(to);
                    }
                }
            }
        }
        (false, isolated_followers)
    }

    fn mesh_heal_link(&mut self, link: &str) -> Option<String> {
        let mesh = self.cluster_mesh.as_ref()?;
        let primary = self.policy.primary.clone();
        if let Some(pairs) = self.active_mesh_severs.remove(link) {
            let mut healed_follower = None;
            for (a, b) in pairs {
                mesh.heal_pair(a, b);
                for (slot, &id) in &self.slot_mesh_ids {
                    if (id == a || id == b) && slot != &primary {
                        healed_follower = Some(slot.clone());
                    }
                }
            }
            return healed_follower;
        }
        if let Some((from, to)) = self.link_endpoints(link)
            && let (Some(&from_id), Some(&to_id)) =
                (self.slot_mesh_ids.get(&from), self.slot_mesh_ids.get(&to))
        {
            mesh.heal_pair(from_id, to_id);
            if from != primary {
                return Some(from);
            }
            if to != primary {
                return Some(to);
            }
        }
        None
    }

    fn mesh_delay_link(&mut self, link: &str, millis: u64) -> io::Result<Option<String>> {
        let Some(mesh) = self.cluster_mesh.as_ref() else {
            return Ok(None);
        };
        if millis == 0 {
            if let Some((from_id, to_id, follower)) = self.active_mesh_delays.remove(link) {
                mesh.delay_directed(from_id, to_id, 0)?;
                mesh.delay_directed(to_id, from_id, 0)?;
                return Ok(Some(follower));
            }
            if let Some((from, to)) = self.link_endpoints(link)
                && let (Some(&from_id), Some(&to_id)) =
                    (self.slot_mesh_ids.get(&from), self.slot_mesh_ids.get(&to))
            {
                mesh.delay_directed(from_id, to_id, 0)?;
                mesh.delay_directed(to_id, from_id, 0)?;
            }
            return Ok(None);
        }
        let primary = self.policy.primary.clone();
        if let Some((mut from, mut to)) = self.link_endpoints(link) {
            if self.policy.control_plane && to == "a1" && primary != "a1" {
                if from == primary {
                    from = "a1".into();
                }
                to = primary.clone();
            }
            if let (Some(&from_id), Some(&to_id)) =
                (self.slot_mesh_ids.get(&from), self.slot_mesh_ids.get(&to))
            {
                mesh.delay_directed(from_id, to_id, millis)?;
                mesh.delay_directed(to_id, from_id, millis)?;
                let follower = if to == primary && from != primary {
                    from
                } else {
                    to
                };
                self.active_mesh_delays
                    .insert(link.to_owned(), (from_id, to_id, follower.clone()));
                return Ok(Some(follower));
            }
        }
        Ok(None)
    }

    fn mesh_heal_all(&mut self) {
        self.active_mesh_severs.clear();
        self.active_mesh_delays.clear();
        if let Some(mesh) = self.cluster_mesh.as_ref() {
            mesh.heal_all();
        }
    }

    /// Waits for a control-plane automatic failover to designate a new primary
    /// among running members (excluding `exclude`), updating local primary state,
    /// `attempt.role(...)`, and `lineage`.
    pub(super) async fn adopt_new_designee(
        &mut self,
        exclude: Option<&str>,
        attempt: &mut Attempt,
    ) -> io::Result<Option<String>> {
        if !self.policy.control_plane || !self.policy.auto_failover {
            return Ok(None);
        }
        let candidates: Vec<String> = self
            .nodes
            .values()
            .filter(|n| n.container.is_some() && exclude != Some(n.slot.as_str()))
            .map(|n| n.slot.clone())
            .collect();
        if candidates.is_empty() {
            return Ok(None);
        }
        let secrets = self.secrets.clone();
        let client_links = self.client_links.clone();
        let admin = self.operator.clone();
        let Ok((new_primary, _status)) = super::control_plane::wait_for_designee(
            &candidates,
            move |slot| {
                let secrets = secrets.clone();
                let addr = client_links.get(slot).copied();
                async move {
                    let addr = addr.ok_or_else(|| other("missing client link"))?;
                    let config = tls_config(&secrets, addr)?;
                    tokio::time::timeout(
                        Duration::from_secs(5),
                        RiffDbClient::connect_verified_tls(&config),
                    )
                    .await
                    .map_err(|_| other("connect timed out"))?
                    .map_err(|e| client_error("connect", &e))
                }
            },
            &admin,
            Duration::from_secs(420),
        )
        .await
        else {
            return Ok(None);
        };
        if new_primary != self.policy.primary {
            let old_primary = self.policy.primary.clone();
            self.policy.primary = new_primary.clone();
            for (slot, node) in &mut self.nodes {
                node.follower = slot != &new_primary;
                if slot == &new_primary {
                    node.start_as_follower = false;
                }
            }
            attempt.role(&new_primary, Role::Primary);
            if let Some(old_node) = self.nodes.get(&old_primary)
                && old_node.container.is_some()
            {
                let old_role = if self.policy.voters.iter().any(|v| v == &old_primary) {
                    Role::Voter
                } else {
                    Role::Learner
                };
                attempt.role(&old_primary, old_role);
            }
            if let Ok(health) = self.health(&new_primary).await {
                self.lineage = Some(Lineage {
                    database_id: health
                        .database_lineage
                        .as_ref()
                        .map(|l| l.database_id.clone())
                        .unwrap_or_default(),
                    incarnation: health.history_incarnation,
                    epoch: health
                        .database_lineage
                        .as_ref()
                        .map_or(1, |l| l.leadership_epoch),
                });
            }
        }
        Ok(Some(new_primary))
    }

    /// Whether the severed `follower` stays behind across [`STALL_ROUNDS`]
    /// writes: after each, the head has advanced past the head at the cut
    /// and the follower's applied frontier has not passed it (nothing
    /// written after the cut reaches it), and at the end every other
    /// reachable follower catches up to the advanced head while the severed
    /// one still has not passed the cut.
    async fn stalled(&mut self, follower: &str) -> io::Result<bool> {
        // Refresh the baseline cut frontier from the actual primary and
        // follower applied frontiers so any prior uncertain write that
        // committed before the cut does not make `self.head` appear stale.
        let primary = self.policy.primary.clone();
        let primary_applied = self.applied(&primary).await.unwrap_or(0);
        let follower_applied = self.applied(follower).await.unwrap_or(0);
        let cut = self.head.max(primary_applied).max(follower_applied);
        self.head = cut;
        for _ in 0..STALL_ROUNDS {
            self.write().await?;
            let applied = self.applied(follower).await?;
            if self.head <= cut || applied > cut {
                return Ok(false);
            }
        }
        let peers = self
            .reachable_followers()
            .into_iter()
            .filter(|p| p != follower)
            .collect::<Vec<_>>();
        for peer in peers {
            if self.caught_up(&peer).await?.is_none() {
                return Ok(false);
            }
        }
        Ok(self.applied(follower).await? <= cut)
    }

    /// Whether the delayed `follower` trails the head after a write.
    async fn trailed(&mut self, follower: &str) -> io::Result<bool> {
        for _ in 0..3 {
            self.write().await?;
            if self.applied(follower).await? < self.head {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) async fn wait_applied_health(&mut self, slot: &str, target: u64) -> bool {
        let deadline = Instant::now() + Duration::from_secs(300);
        let mut last_tick = Instant::now();
        while Instant::now() < deadline {
            if let Ok(applied) = self.applied(slot).await
                && applied >= target
            {
                return true;
            }
            if slot != self.policy.primary {
                let _ = self.tick_desk_if_due(&mut last_tick).await;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        false
    }

    pub(super) async fn caught_up(&mut self, follower: &str) -> io::Result<Option<String>> {
        if self.head == 0 {
            self.write().await?;
        }
        // Wait via operator health for a reconnecting or demoting follower to
        // apply through `self.head` before recording its causal read witness,
        // avoiding transient StorageUnavailable noise outside fault windows.
        let _ = self.wait_applied_health(follower, self.head).await;
        let deadline = Instant::now() + Duration::from_secs(300);
        let mut last_tick = Instant::now();
        for _ in 0..CATCH_UP_ATTEMPTS {
            if self.read(follower, ReadPolicy::Causal, 0).await? {
                return Ok(Some(witness::FOLLOWER_CAUGHT_UP.to_owned()));
            }
            if Instant::now() >= deadline {
                break;
            }
            if follower != self.policy.primary {
                let _ = self.tick_desk_if_due(&mut last_tick).await;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        Ok(None)
    }

    /// Runs one scheduled action and returns its result.
    #[allow(clippy::too_many_lines, reason = "one arm per closed action kind")]
    pub(super) async fn execute(
        &mut self,
        scheduled: &ScheduledAction,
        catalog: &Catalog,
        closed_packages: &BTreeSet<String>,
        runtime: &Runtime,
        attempt: &mut Attempt,
    ) -> io::Result<ActionResult> {
        let started_ms = now_ms();
        let before = Some(self.head);
        if let Some(scenario_id) = scheduled.scenario.as_deref()
            && let Some(scenario) = catalog.scenario(scenario_id)
            && scenario
                .prerequisites
                .iter()
                .any(|p| !closed_packages.contains(p))
        {
            let finished_ms = now_ms().max(started_ms);
            return Ok(ActionResult {
                schema: ACTION_RESULT_SCHEMA.into(),
                action: scheduled.id.clone(),
                scenario: scheduled.scenario.clone(),
                kind: scheduled.action.kind().into(),
                slot: scheduled.action.slot().map(str::to_owned),
                links: scheduled
                    .action
                    .links()
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
                started_ms,
                finished_ms,
                outcome: Outcome::Skipped,
                skipped: Some(SkipReason::PrerequisiteOpen),
                evidence_sha256: sha256_hex(
                    format!("{}|prerequisite_open", scheduled.id).as_bytes(),
                ),
                before,
                after: Some(self.head),
                witness: None,
            });
        }
        let mut outcome = Outcome::Ok;
        let mut skipped = None;
        let mut witness = None;
        let mut evidence = String::new();
        match local_mechanism(&scheduled.action) {
            LocalMechanism::Sever(links) => {
                self.invalidate_all_clients();
                let ids = links.iter().map(String::as_str).collect::<Vec<_>>();
                let cut = self.relays.partition(&ids)?;
                let (isolated_primary, mesh_followers) = self.mesh_sever_links(&links);
                evidence.push_str(&format!("cut {cut}"));
                for link in &links {
                    self.severed.insert(link.clone());
                }
                let old_primary = self.policy.primary.clone();
                let other_voters_severed = isolated_primary
                    || (self.policy.control_plane
                        && self.policy.auto_failover
                        && self
                            .policy
                            .voters
                            .iter()
                            .filter(|v| *v != &old_primary)
                            .all(|v| {
                                self.peer_links
                                    .get(&(v.clone(), old_primary.clone()))
                                    .is_some_and(|(l, _)| self.severed.contains(l))
                            }));
                let class = if other_voters_severed {
                    FaultClass::Failover
                } else {
                    FaultClass::Other
                };
                self.fault(&scheduled.id, &ids, class)?;
                if other_voters_severed {
                    let Some(new_primary) =
                        Box::pin(self.adopt_new_designee(Some(&old_primary), attempt)).await?
                    else {
                        return Err(other(format!(
                            "control-plane automatic failover did not elect a new designee after severing primary {old_primary} from all other voters"
                        )));
                    };
                    let before_w = self.counts.writes_ok;
                    let write_deadline = Instant::now() + Duration::from_secs(300);
                    while Instant::now() < write_deadline {
                        let _ = self.write().await;
                        if self.counts.writes_ok > before_w {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                    evidence.push_str(&format!(" failover={new_primary}"));
                    witness = (self.counts.writes_ok > before_w)
                        .then(|| witness::SEVER_STALLED.to_owned());
                } else {
                    let followers = if !mesh_followers.is_empty() {
                        mesh_followers
                    } else {
                        links
                            .iter()
                            .filter_map(|l| self.follower_of_link(l))
                            .collect::<Vec<_>>()
                    };
                    if !followers.is_empty() {
                        let mut all = true;
                        for follower in followers {
                            all &= self.stalled(&follower).await?;
                        }
                        witness = all.then(|| witness::SEVER_STALLED.to_owned());
                    } else {
                        let client_targets: Vec<String> = links
                            .iter()
                            .filter_map(|l| l.strip_prefix("load-").map(str::to_owned))
                            .collect();
                        let mut all = !client_targets.is_empty();
                        for target in client_targets {
                            all &= self.unresponsive(&target).await;
                        }
                        witness = all.then(|| witness::SEVER_STALLED.to_owned());
                    }
                }
            }
            LocalMechanism::Heal(link) => {
                self.invalidate_all_clients();
                self.relays.link(&link)?.heal();
                let mesh_follower = self.mesh_heal_link(&link);
                self.severed.remove(&link);
                if let Some(follower) = mesh_follower.or_else(|| self.follower_of_link(&link)) {
                    witness = self.caught_up(&follower).await?;
                } else {
                    let before_w = self.counts.writes_ok;
                    let _ = self.write().await;
                    witness = (self.counts.writes_ok > before_w)
                        .then(|| witness::PRIMARY_WRITES.to_owned());
                }
                // The heal closes the fault; its recovery is recorded only if observed.
                self.recovered(&link, witness.is_some())?;
            }
            LocalMechanism::HealAll => {
                self.invalidate_all_clients();
                self.relays.heal_all();
                self.mesh_heal_all();
                let mut links = std::mem::take(&mut self.severed);
                links.append(&mut self.delayed);
                let mut all = true;
                for follower in self.reachable_followers() {
                    all &= self.caught_up(&follower).await?.is_some();
                }
                for link in &links {
                    self.recovered(link, all)?;
                }
                witness = all.then(|| witness::ALL_CAUGHT_UP.to_owned());
            }
            LocalMechanism::Delay(link, 0) => {
                // A zero delay removes the link's delay: it heals.
                self.relays.link(&link)?.delay(0)?;
                let mesh_follower = self.mesh_delay_link(&link, 0)?;
                self.delayed.remove(&link);
                if self.promoted {
                    let before_writes = self.counts.writes_ok;
                    self.write().await?;
                    witness = (self.counts.writes_ok > before_writes)
                        .then(|| witness::PRIMARY_WRITES.to_owned());
                } else if let Some(follower) =
                    mesh_follower.or_else(|| self.follower_of_link(&link))
                {
                    witness = self.caught_up(&follower).await?;
                }
                self.recovered(&link, witness.is_some())?;
            }
            LocalMechanism::Delay(link, millis) => {
                self.relays.link(&link)?.delay(millis)?;
                let mesh_follower = self.mesh_delay_link(&link, millis)?;
                self.delayed.insert(link.clone());
                self.fault(&scheduled.id, &[link.as_str()], FaultClass::Other)?;
                if let Some(follower) = mesh_follower.or_else(|| self.follower_of_link(&link)) {
                    witness = self
                        .trailed(&follower)
                        .await?
                        .then(|| witness::DELAY_TRAILED.to_owned());
                }
            }
            LocalMechanism::Signal(slot, signal) => {
                let primary = slot == self.policy.primary;
                match signal {
                    "KILL" => {
                        let node = self
                            .nodes
                            .get_mut(&slot)
                            .ok_or_else(|| other("an unknown slot"))?;
                        let container = node
                            .container
                            .take()
                            .ok_or_else(|| other("the slot is not running"))?;
                        let class =
                            if primary && self.policy.control_plane && self.policy.auto_failover {
                                FaultClass::Failover
                            } else if primary {
                                FaultClass::Restart
                            } else {
                                FaultClass::Other
                            };
                        self.fault(&scheduled.id, &[slot.as_str()], class)?;
                        let exit = container.kill(runtime)?;
                        attempt.role(&slot, Role::Down);
                        evidence.push_str(&format!("exit {}", exit.status));
                        if primary && self.policy.control_plane && self.policy.auto_failover {
                            match Box::pin(self.adopt_new_designee(Some(&slot), attempt)).await? {
                                Some(new_primary) => {
                                    let before_w = self.counts.writes_ok;
                                    let write_deadline = Instant::now() + Duration::from_secs(300);
                                    while Instant::now() < write_deadline {
                                        let _ = self.write().await;
                                        if self.counts.writes_ok > before_w {
                                            break;
                                        }
                                        tokio::time::sleep(Duration::from_millis(200)).await;
                                    }
                                    evidence.push_str(&format!(" failover={new_primary}"));
                                }
                                None => {
                                    return Err(other(format!(
                                        "control-plane automatic failover did not elect a new designee after killing primary {slot}"
                                    )));
                                }
                            }
                        }
                        witness = killed(exit.status).then(|| witness::KILLED.to_owned());
                    }
                    "STOP" => {
                        runtime.signal(
                            &self
                                .node(&slot)?
                                .spec(&self.image, &self.secrets, &self.run)
                                .name,
                            "STOP",
                        )?;
                        self.stopped.insert(slot.clone());
                        self.invalidate_clients(&slot);
                        let class =
                            if primary && self.policy.control_plane && self.policy.auto_failover {
                                FaultClass::Failover
                            } else {
                                FaultClass::Other
                            };
                        self.fault(&scheduled.id, &[slot.as_str()], class)?;
                        let stopped = self.unresponsive(&slot).await;
                        if primary && self.policy.control_plane && self.policy.auto_failover {
                            match Box::pin(self.adopt_new_designee(Some(&slot), attempt)).await? {
                                Some(new_primary) => {
                                    let before_w = self.counts.writes_ok;
                                    let write_deadline = Instant::now() + Duration::from_secs(300);
                                    while Instant::now() < write_deadline {
                                        let _ = self.write().await;
                                        if self.counts.writes_ok > before_w {
                                            break;
                                        }
                                        tokio::time::sleep(Duration::from_millis(200)).await;
                                    }
                                    evidence.push_str(&format!(" failover={new_primary}"));
                                }
                                None => {
                                    return Err(other(format!(
                                        "control-plane automatic failover did not elect a new designee after stopping primary {slot}"
                                    )));
                                }
                            }
                        }
                        witness = stopped.then(|| witness::STOPPED.to_owned());
                    }
                    _ => {
                        runtime.signal(
                            &self
                                .node(&slot)?
                                .spec(&self.image, &self.secrets, &self.run)
                                .name,
                            "CONT",
                        )?;
                        self.stopped.remove(&slot);
                        self.invalidate_clients(&slot);
                        let health_deadline = Instant::now() + Duration::from_secs(180);
                        while Instant::now() < health_deadline {
                            if self.health(&slot).await.is_ok() {
                                witness = Some(witness::RESUMED.to_owned());
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(150)).await;
                        }
                        self.recovered(&slot, witness.is_some())?;
                    }
                }
            }
            LocalMechanism::StallAsStop(slot, seconds) => {
                let was_primary = slot == self.policy.primary;
                let class = if was_primary && self.policy.control_plane && self.policy.auto_failover
                {
                    FaultClass::Failover
                } else {
                    FaultClass::Other
                };
                if runtime.is_cloud() {
                    let machine = self.node(&slot)?.machine.clone();
                    self.fault(&scheduled.id, &[slot.as_str()], class)?;
                    let rt = runtime.clone();
                    let m_clone = machine.clone();
                    tokio::task::spawn_blocking(move || rt.cloud_storage_stall(&m_clone, seconds))
                        .await
                        .map_err(|_| other("cloud storage stall task panicked"))??;
                    if was_primary
                        && self.policy.control_plane
                        && self.policy.auto_failover
                        && let Some(new_primary) =
                            Box::pin(self.adopt_new_designee(None, attempt)).await?
                    {
                        evidence.push_str(&format!(" failover={new_primary}"));
                    }
                    let health_deadline = Instant::now() + Duration::from_secs(180);
                    while Instant::now() < health_deadline {
                        if self.health(&slot).await.is_ok() {
                            witness = Some(witness::STALL_RESUMED.to_owned());
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(150)).await;
                    }
                    self.recovered(&slot, witness.is_some())?;
                } else {
                    let name = self
                        .node(&slot)?
                        .spec(&self.image, &self.secrets, &self.run)
                        .name;
                    runtime.signal(&name, "STOP")?;
                    self.fault(&scheduled.id, &[slot.as_str()], class)?;
                    // The stall's length is the fault itself.
                    tokio::time::sleep(Duration::from_secs(u64::from(seconds))).await;
                    runtime.signal(&name, "CONT")?;
                    if was_primary
                        && self.policy.control_plane
                        && self.policy.auto_failover
                        && let Some(new_primary) =
                            Box::pin(self.adopt_new_designee(None, attempt)).await?
                    {
                        evidence.push_str(&format!(" failover={new_primary}"));
                    }
                    let health_deadline = Instant::now() + Duration::from_secs(180);
                    while Instant::now() < health_deadline {
                        if self.health(&slot).await.is_ok() {
                            witness = Some(witness::STALL_RESUMED.to_owned());
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(150)).await;
                    }
                    self.recovered(&slot, witness.is_some())?;
                }
            }
            LocalMechanism::Restart(slot) => {
                let node = self
                    .nodes
                    .get_mut(&slot)
                    .ok_or_else(|| other("an unknown slot"))?;
                node.restarts += 1;
                let follower = node.follower;
                self.start_async(&slot, runtime, attempt).await?;
                witness = if follower {
                    self.caught_up(&slot).await?
                } else {
                    let deadline = Instant::now() + Duration::from_secs(180);
                    let mut wrote = false;
                    while Instant::now() < deadline {
                        if self.health(&slot).await.is_ok() {
                            let before = self.counts.writes_ok;
                            if self.write().await.is_ok() && self.counts.writes_ok > before {
                                wrote = true;
                                break;
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(150)).await;
                    }
                    wrote.then(|| witness::PRIMARY_WRITES.to_owned())
                };
                self.recovered(&slot, witness.is_some())?;
            }
            LocalMechanism::Operator { slot, database, op } => {
                let (obs, detail) = Box::pin(super::gate_scenarios::execute_operator(
                    self,
                    &scheduled.id,
                    &slot,
                    &database,
                    op,
                    runtime,
                    attempt,
                ))
                .await?;
                witness = obs;
                evidence.push_str(&detail);
            }
            LocalMechanism::QuiescentCheckpoint { .. } => {
                let mut ok = true;
                for follower in self.reachable_followers() {
                    ok &= self.caught_up(&follower).await?.is_some();
                }
                witness = ok.then(|| witness::QUIESCENT_CHECKPOINT_MATCHED.to_owned());
                evidence.push_str(&format!("quiescent head={}", self.head));
            }
            LocalMechanism::Skip(reason) => {
                if runtime.is_cloud()
                    && let super::schedule::Action::ClockStep { slot, seconds } = &scheduled.action
                {
                    let slot = slot.clone();
                    let seconds = *seconds;
                    let machine = self.node(&slot)?.machine.clone();
                    self.fault(&scheduled.id, &[slot.as_str()], FaultClass::Other)?;
                    let rt = runtime.clone();
                    let m_clone = machine.clone();
                    tokio::task::spawn_blocking(move || rt.cloud_clock_step(&m_clone, seconds, 5))
                        .await
                        .map_err(|_| other("cloud clock step task panicked"))??;
                    let ok = if slot == self.policy.primary {
                        let before_w = self.counts.writes_ok;
                        let _ = self.write().await;
                        self.counts.writes_ok > before_w
                    } else {
                        self.caught_up(&slot).await?.is_some()
                    };
                    if ok {
                        witness = Some(witness::CLOCK_STEPPED.to_owned());
                    }
                    self.recovered(&slot, ok)?;
                } else {
                    outcome = Outcome::Skipped;
                    skipped = Some(reason);
                }
            }
        }
        if witness.is_none() && outcome == Outcome::Ok {
            evidence.push_str(" unwitnessed");
        }
        let finished_ms = now_ms().max(started_ms);
        Ok(ActionResult {
            schema: ACTION_RESULT_SCHEMA.into(),
            action: scheduled.id.clone(),
            scenario: scheduled.scenario.clone(),
            kind: scheduled.action.kind().into(),
            slot: scheduled.action.slot().map(str::to_owned),
            links: scheduled
                .action
                .links()
                .into_iter()
                .map(str::to_owned)
                .collect(),
            started_ms,
            finished_ms,
            outcome,
            skipped: skipped
                .filter(|_| outcome == Outcome::Skipped)
                .or((outcome == Outcome::Skipped).then_some(SkipReason::Other)),
            evidence_sha256: sha256_hex(format!("{}|{evidence}", scheduled.id).as_bytes()),
            before,
            after: Some(self.head),
            witness: witness.map(|observation| Witness {
                observation,
                observed_ms: finished_ms,
            }),
        })
    }

    pub(super) async fn observe(&self, runtime: &Runtime, attempt: &mut Attempt) -> io::Result<()> {
        for node in self.nodes.values() {
            let running = node.container.is_some();
            let name = node.spec(&self.image, &self.secrets, &self.run).name;
            let (rss_bytes, data_bytes, backup_bytes) = if runtime.is_cloud() {
                let remote_data = self.slot_remote_data_dir(runtime, &node.slot)?;
                let (rss, db, bk) = runtime.observe_cloud_slot(&node.machine, &name, &remote_data);
                (if running { rss } else { None }, db, bk)
            } else {
                let rss = if running {
                    runtime.pid(&name).ok().and_then(resident_bytes)
                } else {
                    None
                };
                let data = node.root.join("data");
                (
                    rss,
                    directory_bytes(&data, 100_000),
                    directory_bytes(&data.join("backups"), 100_000),
                )
            };
            let applied_sequence = if running && !self.stopped.contains(&node.slot) {
                tokio::time::timeout(Duration::from_secs(3), self.applied(&node.slot))
                    .await
                    .ok()
                    .and_then(Result::ok)
            } else {
                None
            };
            attempt.observe(&Observation {
                schema: OBSERVATION_SCHEMA.into(),
                slot: node.slot.clone(),
                at_ms: now_ms(),
                running,
                rss_bytes,
                data_bytes,
                backup_bytes,
                applied_sequence,
                restarts: node.restarts,
                writes_ok: self.counts.writes_ok,
                writes_failed: self.counts.writes_failed,
                reads_ok: self.counts.reads_ok,
                reads_failed: self.counts.reads_failed,
                write_max_us: self.counts.write_max_us,
                read_max_us: self.counts.read_max_us,
            })?;
        }
        Ok(())
    }

    /// The final quiescent checkpoint: every log paged from every running
    /// node at the head, with all nodes paged in parallel so large 24h
    /// checkpoints stay well inside `checkpoint_bound_seconds`.
    pub(super) async fn checkpoint(&mut self) -> io::Result<()> {
        let followers = self.reachable_followers();
        for f in &followers {
            let _ = self.caught_up(f).await;
        }
        let started = monotonic_ns();
        let slots = self
            .nodes
            .values()
            .filter(|n| n.container.is_some())
            .map(|n| n.slot.clone())
            .collect::<Vec<_>>();
        let mut join_set = tokio::task::JoinSet::new();
        for slot in slots {
            let addr = self.client_address(&slot)?;
            let secrets = self.secrets.clone();
            let caller = self.caller.clone();
            let module = self.module;
            let token = self.head;
            join_set.spawn(async move {
                let cfg = tls_config(&secrets, addr)?;
                let mut client = StableApplicationClient::connect_verified_tls(&cfg)
                    .await
                    .map_err(|e| client_error("checkpoint connect", &e))?;
                let mut digest = String::new();
                let mut applied = token;
                let mut slot_logs = Vec::new();
                for log in 0..KEYS {
                    let (head, elements) = full_log(&mut client, &caller, module, log, token)
                        .await
                        .map_err(|e| other(format!("{slot}: {e}")))?;
                    applied = head;
                    digest.push_str(&format!("{log}:{}\n", elements.join(",")));
                    slot_logs.push((log, elements));
                }
                let node_rec = CheckpointNode {
                    node: slot.clone(),
                    applied_sequence: applied,
                    content_digest: sha256_hex(digest.as_bytes()),
                    projections: Vec::new(),
                };
                Ok::<_, io::Error>((slot, node_rec, slot_logs))
            });
        }
        let mut per_slot = BTreeMap::new();
        while let Some(res) = join_set.join_next().await {
            let (slot, node_rec, slot_logs) =
                res.map_err(|_| other("checkpoint worker panicked"))??;
            per_slot.insert(slot, (node_rec, slot_logs));
        }
        let mut logs = Vec::new();
        let mut nodes = Vec::new();
        for (slot, (node_rec, slot_logs)) in per_slot {
            nodes.push(node_rec);
            for (log, elements) in slot_logs {
                logs.push((slot.clone(), log, elements));
            }
        }
        let database = self.database.clone();
        self.recorder.finish(|reached| {
            Record::Checkpoint(Checkpoint {
                id: format!("final-{}", self.database),
                database,
                started_ns: started,
                reached_ns: reached,
                bound_ns: self.checkpoint_bound_ns,
                final_checkpoint: true,
                nodes,
            })
        })?;
        for (slot, log, elements) in logs {
            let total = elements.len() as u64;
            if elements.is_empty() {
                self.recorder.record(&Record::Log(LogChunk {
                    checkpoint: format!("final-{}", self.database),
                    node: slot,
                    database: self.database.clone(),
                    key: format!("log-{log:02x}"),
                    offset: 0,
                    length: 0,
                    elements: Vec::new(),
                }))?;
            } else {
                for (chunk_idx, chunk) in elements.chunks(2048).enumerate() {
                    self.recorder.record(&Record::Log(LogChunk {
                        checkpoint: format!("final-{}", self.database),
                        node: slot.clone(),
                        database: self.database.clone(),
                        key: format!("log-{log:02x}"),
                        offset: (chunk_idx * 2048) as u64,
                        length: total,
                        elements: chunk.to_vec(),
                    }))?;
                }
            }
        }
        self.recorder.flush()?;
        let secrets = self.secrets.clone();
        let bound_ns = self.checkpoint_bound_ns;
        for comp in &mut self.companions {
            if comp.container.is_none() {
                continue;
            }
            let started = monotonic_ns();
            let addr = SocketAddr::from(([127, 0, 0, 1], comp.port));
            let cfg = tls_config(&secrets, addr)?;
            let mut client = StableApplicationClient::connect_verified_tls(&cfg)
                .await
                .map_err(|e| client_error("companion checkpoint connect", &e))?;
            let mut digest = String::new();
            let mut applied = comp.head;
            let mut comp_logs = Vec::new();
            for log in 0..KEYS {
                let (head, elements) =
                    full_log(&mut client, &comp.caller, comp.module, log, comp.head)
                        .await
                        .map_err(|e| other(format!("{}: {e}", comp.database)))?;
                applied = head;
                digest.push_str(&format!("{log}:{}\n", elements.join(",")));
                comp_logs.push((log, elements));
            }
            let db_name = comp.database.clone();
            let slot_name = comp.slot.clone();
            comp.recorder.finish(|reached| {
                Record::Checkpoint(Checkpoint {
                    id: format!("final-{db_name}"),
                    database: db_name.clone(),
                    started_ns: started,
                    reached_ns: reached,
                    bound_ns,
                    final_checkpoint: true,
                    nodes: vec![CheckpointNode {
                        node: slot_name.clone(),
                        applied_sequence: applied,
                        content_digest: sha256_hex(digest.as_bytes()),
                        projections: Vec::new(),
                    }],
                })
            })?;
            for (log, elements) in comp_logs {
                let total = elements.len() as u64;
                if elements.is_empty() {
                    comp.recorder.record(&Record::Log(LogChunk {
                        checkpoint: format!("final-{}", comp.database),
                        node: comp.slot.clone(),
                        database: comp.database.clone(),
                        key: format!("log-{log:02x}"),
                        offset: 0,
                        length: 0,
                        elements: Vec::new(),
                    }))?;
                } else {
                    for (chunk_idx, chunk) in elements.chunks(2048).enumerate() {
                        comp.recorder.record(&Record::Log(LogChunk {
                            checkpoint: format!("final-{}", comp.database),
                            node: comp.slot.clone(),
                            database: comp.database.clone(),
                            key: format!("log-{log:02x}"),
                            offset: (chunk_idx * 2048) as u64,
                            length: total,
                            elements: chunk.to_vec(),
                        }))?;
                    }
                }
            }
            comp.recorder.flush()?;
        }
        Ok(())
    }
}

fn appended_length(response: &v1::ExecuteCommandResponse) -> Option<u64> {
    let Some(v1::value::Kind::RecordValue(record)) = response.outcome.as_ref()?.kind.as_ref()
    else {
        return None;
    };
    record
        .fields
        .iter()
        .find(|f| f.name == "length")
        .and_then(|f| match f.value.as_ref()?.kind.as_ref()? {
            v1::value::Kind::U64Value(length) => Some(*length),
            _ => None,
        })
}

pub(super) fn log_query(
    log: u8,
    options: QueryOptions,
    module: [u8; 32],
    name: &str,
) -> io::Result<NamedQuery> {
    NamedQuery::new(
        ApplicationContract::Active,
        name,
        Some(module),
        BTreeMap::from([
            (
                "organization_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes([ORGANIZATION; 16])),
            ),
            (
                "log_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes([log; 16])),
            ),
        ]),
        None,
    )
    .map_err(|_| other("query"))?
    // One submission: an SDK retry must not hide an attempt from the history.
    .with_options(
        options.with_maximum_attempts(AttemptBudget::new(1).ok_or_else(|| other("budget"))?),
    )
    .map_err(|_| other("query options"))
}

fn element_of(record: &riffdb_client_rust::ApplicationRecord) -> io::Result<(u64, String)> {
    let (Some(ApplicationValue::Uuid(element)), Some(ApplicationValue::U64(position))) = (
        record.fields.get("element_id"),
        record.fields.get("position"),
    ) else {
        return Err(other("an element record has an unexpected shape"));
    };
    Ok((*position, hex(element.as_bytes())))
}

fn read_shape(result: &NamedQueryResult) -> io::Result<(u64, Vec<TailEntry>)> {
    if result.outcome == "Empty" {
        return Ok((0, Vec::new()));
    }
    let length = match result
        .fields
        .get("log")
        .and_then(|f| f.records.first())
        .and_then(|r| r.fields.get("length"))
    {
        Some(ApplicationValue::U64(length)) => *length,
        _ => return Err(other("a log read has an unexpected shape")),
    };
    let mut tail = Vec::new();
    for record in result
        .fields
        .get("tail")
        .map_or(&[][..], |f| &f.records[..])
    {
        let (position, element) = element_of(record)?;
        tail.push(TailEntry { position, element });
    }
    tail.reverse();
    Ok((length, tail))
}

/// One checkpoint page at `token`. A node still applying up to the token
/// refuses with a freshness error after the server's own bounded wait; the
/// page is asked again, a bounded number of times. Any other error ends the
/// checkpoint with its typed code.
async fn checkpoint_page(
    client: &mut StableApplicationClient,
    caller: &CallMetadata,
    module: [u8; 32],
    log: u8,
    token: u64,
    cursor: Option<String>,
) -> io::Result<NamedQueryResult> {
    let mut code = ApplicationErrorCode::OutcomeUnknown;
    for _ in 0..CATCH_UP_ATTEMPTS {
        let mut options = QueryOptions::new().read_after_commit(token);
        if let Some(cursor) = cursor.clone() {
            options = options.after(cursor);
        }
        match client
            .execute_named_query(log_query(log, options, module, "ReadPage")?, caller)
            .await
        {
            Ok(page) => return Ok(page),
            Err(error) => {
                code = error
                    .semantic_error()
                    .map_or(ApplicationErrorCode::OutcomeUnknown, |e| e.code());
                if code == ApplicationErrorCode::StorageUnavailable {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    continue;
                }
                if code != ApplicationErrorCode::FreshnessUnsatisfied {
                    break;
                }
            }
        }
    }
    Err(other(format!(
        "a checkpoint page read failed: {}",
        code.as_str()
    )))
}

async fn full_log(
    client: &mut StableApplicationClient,
    caller: &CallMetadata,
    module: [u8; 32],
    log: u8,
    token: u64,
) -> io::Result<(u64, Vec<String>)> {
    let mut elements = Vec::new();
    let mut cursor: Option<String> = None;
    let mut head;
    for _ in 0..MAX_PAGES {
        let page = checkpoint_page(client, caller, module, log, token, cursor.take()).await?;
        head = page.application_head;
        for record in page
            .fields
            .get("elements")
            .map_or(&[][..], |f| &f.records[..])
        {
            elements.push(element_of(record)?.1);
        }
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => return Ok((head, elements)),
        }
    }
    Err(other("a checkpoint log exceeds its page bound"))
}

/// Runs one CLI subcommand of the release `riffdb` and returns stdout.
pub(super) fn cli(binaries: &Path, args: &[&str]) -> io::Result<String> {
    let output = Command::new(binaries.join("riffdb"))
        .args(args)
        .stdin(Stdio::null())
        .output()?;
    if !output.status.success() {
        return Err(other(format!(
            "riffdb {} failed",
            args.first().copied().unwrap_or("")
        )));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Writes the profile's shared secrets: digest keys and TLS material.
fn secrets(binaries: &Path, dir: &Path, extra_ips: &[IpAddr]) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    protected(
        &dir.join("capability.keys"),
        format!("riffdb-capability-digest-keys-v1\n1:{}\n", random_hex32()?).as_bytes(),
    )?;
    protected(
        &dir.join("idempotency.keys"),
        format!("riffdb-idempotency-digest-keys-v1\n1:{}\n", random_hex32()?).as_bytes(),
    )?;
    let tls = dir.join("tls");
    let tls_text = tls.to_string_lossy().into_owned();
    let ip_strings: Vec<String> = extra_ips.iter().map(ToString::to_string).collect();
    let mut args: Vec<&str> = vec![
        "tls",
        "issue",
        "--out-dir",
        &tls_text,
        "--san-ip",
        "127.0.0.1",
        "--san-dns",
        "localhost",
    ];
    for ip in &ip_strings {
        args.push("--san-ip");
        args.push(ip.as_str());
    }
    cli(binaries, &args)?;
    fs::set_permissions(&tls, fs::Permissions::from_mode(0o755))?;
    fs::set_permissions(tls.join("ca.pem"), fs::Permissions::from_mode(0o644))?;
    fs::set_permissions(tls.join("server.pem"), fs::Permissions::from_mode(0o644))?;
    fs::set_permissions(tls.join("server.key"), fs::Permissions::from_mode(0o600))?;
    protected(&dir.join("client-ca.pem"), &fs::read(tls.join("ca.pem"))?)
}

pub(super) fn metadata(token: &str) -> io::Result<CallMetadata> {
    Ok(CallMetadata::authenticated(
        BearerCredential::new(token.trim()).map_err(|_| other("bearer credential"))?,
    ))
}

pub(super) async fn create_capability(
    client: &mut RiffDbClient,
    operator: &CallMetadata,
    principal: &str,
    grant: v1::CapabilityGrant,
) -> io::Result<String> {
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: request_id()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()
                    .map_err(|_| other("capability identifier"))?
                    .as_bytes()
                    .to_vec(),
                principal_id: principal.into(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 259_200,
                audiences: vec![AUDIENCE.into()],
                grant: Some(grant),
                rotates_capability_id: None,
            },
            operator,
        )
        .await
        .map_err(|e| client_error("create capability", &e))?;
    let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
        return Err(other("capability creation was not normal"));
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        return Err(other("the capability was not created"));
    };
    Ok(created.token)
}

pub(super) fn global_grant(
    permissions: Vec<v1::capability_permission::Permission>,
    field_visibility: Vec<v1::EntityFieldVisibility>,
) -> v1::CapabilityGrant {
    v1::CapabilityGrant {
        tenant_scope: Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        }),
        partition_scope: Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        }),
        permissions: permissions
            .into_iter()
            .map(|permission| v1::CapabilityPermission {
                permission: Some(permission),
            })
            .collect(),
        field_visibility,
        max_scan_rows: 1000,
        ..Default::default()
    }
}

async fn deploy(
    client: &mut RiffDbClient,
    operator: &CallMetadata,
    contract_source: &str,
) -> io::Result<[u8; 32]> {
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id()?,
                source: contract_source.into(),
                ..Default::default()
            },
            operator,
        )
        .await
        .map_err(|e| client_error("deploy contract", &e))?;
    let Some(v1::deploy_contract_response::Result::Activated(contract)) = deployed.result else {
        return Err(other("the contract was not activated"));
    };
    let module = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: request_id()?,
                contract: Some(app_v1::ContractSelector {
                    lineage: LINEAGE.into(),
                    version: 1,
                    bundle_hash: contract.bundle_hash,
                }),
                module_name: "logs".into(),
                module_version: 1,
                queries: ["ReadLog", "ReadPage"]
                    .into_iter()
                    .zip([READ_LOG, READ_PAGE])
                    .map(|(name, source)| app_v1::NamedQuerySource {
                        name: name.into(),
                        source: source.into(),
                    })
                    .collect(),
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                ),
            },
            operator,
        )
        .await
        .map_err(|e| client_error("deploy query module", &e))?;
    if module.outcome != app_v1::QueryModuleDeploymentOutcome::Activated as i32 {
        return Err(other("the query module was not activated"));
    }
    module
        .module
        .and_then(|m| m.module_hash.try_into().ok())
        .ok_or_else(|| other("the query module has no hash"))
}

pub(super) async fn application_caller(
    client: &mut RiffDbClient,
    operator: &CallMetadata,
    module: [u8; 32],
    contract_source: &str,
) -> io::Result<CallMetadata> {
    use v1::capability_permission::Permission as P;
    let bundle = riffdb_contract_compiler::compile_contract_source(contract_source)
        .map_err(|_| other("the gate contract does not compile"))?;
    let mut permissions = vec![P::InvokeCommand(v1::LineageScopedStableId {
        contract_lineage: LINEAGE.into(),
        stable_id: bundle.commands()[0].command_id().get(),
    })];
    let mut field_visibility = Vec::new();
    for entity in bundle.schema().entities() {
        permissions.push(P::ReadEntity(v1::LineageScopedStableId {
            contract_lineage: LINEAGE.into(),
            stable_id: entity.id().get(),
        }));
        field_visibility.push(v1::EntityFieldVisibility {
            contract_lineage: LINEAGE.into(),
            entity_type_id: entity.id().get(),
            field_ids: entity
                .record()
                .fields()
                .iter()
                .map(|f| f.id().get())
                .collect(),
            secret_field_ids: vec![],
        });
    }
    for query in ["ReadLog", "ReadPage"] {
        permissions.push(P::ExecuteNamedQuery(v1::NamedQueryPermission {
            contract_lineage: LINEAGE.into(),
            query_module_hash: module.to_vec(),
            query_name: query.into(),
        }));
    }
    permissions.push(P::ApplicationRoleIdentity(vec![0x67; 32]));
    let token = create_capability(
        client,
        operator,
        "endurance-worker",
        global_grant(permissions, field_visibility),
    )
    .await?;
    metadata(&token)
}

/// Builds, sets up, and starts one profile's cluster.
#[allow(clippy::too_many_arguments, reason = "one profile's whole context")]
pub(super) async fn bring_up(
    profile: ProfileId,
    database: &str,
    documents: &Documents,
    config: &GateConfig,
    require_build_revision: bool,
    runtime: &Runtime,
    image: &str,
    run: &str,
    attempt: &mut Attempt,
) -> io::Result<Cluster> {
    let policy = documents
        .manifest
        .profile(profile)
        .ok_or_else(|| other("the manifest lacks the profile"))?
        .clone();
    let profile_dir_name = format!(
        "profile-{}",
        if profile == ProfileId::A { "a" } else { "b" }
    );
    let root = config.work.join(&profile_dir_name);
    let secrets_dir = root.join("secrets");
    let cloud_ips = runtime.cloud_ips();
    secrets(&config.binaries, &secrets_dir, &cloud_ips)?;
    let relay_bind_ip = runtime.relay_bind_ip();
    let cloud_profile_root = runtime
        .cloud_remote_root()
        .map(|r| r.join(&profile_dir_name));
    let mut machine_ips = BTreeMap::new();
    for m in &documents.topology.machines {
        machine_ips.insert(m.machine.clone(), runtime.machine_ip(&m.machine));
    }
    let mut nodes = BTreeMap::new();
    for (index, slot) in documents
        .topology
        .profile_slots(profile)
        .into_iter()
        .enumerate()
    {
        let node_root = root.join(&slot.slot);
        for sub in ["config", "data"] {
            fs::create_dir_all(node_root.join(sub))?;
        }
        let mut hold = [0x70_u8; 16];
        hold[15] = u8::try_from(index + 1).unwrap_or(0xff);
        let port = if runtime.is_cloud() {
            let base: u16 = if profile == ProfileId::A {
                17440
            } else {
                18440
            };
            base + u16::try_from(index).unwrap_or(0) * 10
        } else {
            free_port()?
        };
        nodes.insert(
            slot.slot.clone(),
            Node {
                slot: slot.slot.clone(),
                machine: slot.machine.clone(),
                port,
                root: node_root,
                follower: slot.slot != policy.primary,
                start_as_follower: slot.slot != policy.primary,
                container: None,
                restarts: 0,
                hold,
            },
        );
    }
    let mut relays = Relays::default();
    let mut client_links = BTreeMap::new();
    let mut peer_links = BTreeMap::new();
    for link in &documents.topology.links {
        let Some(target) = nodes.get(&link.to) else {
            continue;
        };
        let target_ip = runtime.machine_ip(&target.machine);
        let address = relays.add_on(
            &link.link,
            relay_bind_ip,
            SocketAddr::new(target_ip, target.port),
        )?;
        match link.purpose {
            LinkPurpose::Client => {
                client_links.insert(link.to.clone(), address);
            }
            LinkPurpose::Peer => {
                peer_links.insert(
                    (link.from.clone(), link.to.clone()),
                    (link.link.clone(), address),
                );
            }
        }
    }
    let history = attempt
        .history_dir()
        .join(format!("gate-{}.jsonl", database.replace('_', "-")));
    let recorder = Recorder::create(&history, &format!("gate-{database}"), Language::Rust)?;
    recorder.record(&Record::Profile(DatabaseProfile {
        database: database.into(),
        profile: if profile == ProfileId::A {
            Profile::A
        } else {
            Profile::B
        },
    }))?;
    let needs_mcp = profile == ProfileId::A
        && documents.schedule.actions.iter().any(|a| {
            matches!(
                a.action,
                super::schedule::Action::Operator {
                    op: super::schedule::OperatorOp::McpRateLimit
                        | super::schedule::OperatorOp::McpWrongCredentials
                        | super::schedule::OperatorOp::McpSessionLifecycles
                        | super::schedule::OperatorOp::McpFailoverReestablish,
                    ..
                }
            )
        });
    let mcp_port = if needs_mcp { Some(free_port()?) } else { None };
    let mut mcp_ports = BTreeMap::new();
    if needs_mcp {
        if policy.control_plane {
            for slot in nodes.keys() {
                mcp_ports.insert(slot.clone(), free_port()?);
            }
        } else if let Some(port) = mcp_port {
            mcp_ports.insert(policy.primary.clone(), port);
        }
    }
    let needs_tight_hold = profile == ProfileId::A
        && documents.schedule.actions.iter().any(|a| {
            matches!(
                a.action,
                super::schedule::Action::Operator {
                    op: super::schedule::OperatorOp::HoldBudgetDegrade,
                    ..
                }
            )
        });
    let needs_retention = profile == ProfileId::A
        && documents.schedule.actions.iter().any(|a| {
            matches!(
                a.action,
                super::schedule::Action::Operator {
                    op: super::schedule::OperatorOp::OnlinePrune,
                    ..
                }
            )
        });
    let credential = root.join("operator.credential");
    let mut cluster = Cluster {
        profile,
        policy: policy.clone(),
        database: database.into(),
        run: run.into(),
        image: image.into(),
        secrets: secrets_dir.clone(),
        binaries: config.binaries.clone(),
        operator_credential_file: credential.clone(),
        mcp_port,
        mcp_ports,
        lineage: None,
        registration_generations: BTreeMap::new(),
        contract_version: 1,
        policy_narrowed_versions: Vec::new(),
        renewed_leaf_serial: None,
        promoted: false,
        nodes,
        relays,
        client_links,
        peer_links,
        operator: CallMetadata::default(),
        caller: CallMetadata::default(),
        module: [0; 32],
        recorder,
        head: 0,
        next_element: 0,
        counts: Counts::default(),
        open_faults: BTreeMap::new(),
        severed: BTreeSet::new(),
        delayed: BTreeSet::new(),
        stopped: BTreeSet::new(),
        checkpoint_bound_ns: u64::from(documents.manifest.checkpoint_bound_seconds) * 1_000_000_000,
        retention_enabled: needs_retention,
        history_phase_ops: documents
            .manifest
            .history_phase
            .as_ref()
            .map_or(12, |h| h.operation_count),
        last_committed_write: None,
        last_migration_operation_id: None,
        node_ids: BTreeMap::new(),
        slot_mesh_ids: BTreeMap::new(),
        cluster_ports: BTreeMap::new(),
        member_certs: None,
        cluster_mesh: None,
        active_mesh_severs: BTreeMap::new(),
        active_mesh_delays: BTreeMap::new(),
        rejoin_counter: 0,
        cached_clients: BTreeMap::new(),
        cached_app_clients: BTreeMap::new(),
        companions: Vec::new(),
        max_operations: if documents.manifest.kind == AttemptKind::ShakeDown {
            MAX_OPERATIONS
        } else {
            u64::MAX
        },
        reads_per_write: if documents.manifest.kind == AttemptKind::ShakeDown {
            1
        } else {
            policy
                .min_reads_per_hour
                .div_ceil(policy.min_commands_per_hour.max(1))
                .max(1)
        },
        cloud_mode: runtime.is_cloud(),
        relay_bind_ip,
        cloud_profile_root,
        machine_ips,
    };
    if policy.control_plane {
        let slot_names: Vec<String> = cluster.nodes.keys().cloned().collect();
        let certs = super::control_plane::issue_member_certificates(
            &secrets_dir.join("member"),
            &slot_names,
        )?;
        let mut mesh = super::relay::PeerRelayMesh::default();
        for (idx, slot) in slot_names.iter().enumerate() {
            let node_machine = cluster.node(slot)?.machine.clone();
            let node_ip = runtime.machine_ip(&node_machine);
            let listen_port = if runtime.is_cloud() {
                let base: u16 = if profile == ProfileId::A {
                    17540
                } else {
                    18540
                };
                base + u16::try_from(idx).unwrap_or(0) * 10
            } else {
                free_port()?
            };
            let mesh_id = u64::try_from(idx + 1).unwrap_or(1);
            let relay_addr = mesh.add_node(
                mesh_id,
                SocketAddr::new(relay_bind_ip, 0),
                SocketAddr::new(node_ip, listen_port),
            )?;
            if runtime.is_cloud() {
                mesh.register_ip(mesh_id, node_ip);
            }
            cluster.slot_mesh_ids.insert(slot.clone(), mesh_id);
            cluster
                .cluster_ports
                .insert(slot.clone(), (listen_port, relay_addr.port()));
        }
        cluster.member_certs = Some(certs);
        cluster.cluster_mesh = Some(mesh);
    }
    // Setup on the primary under local acknowledgement.
    let primary = policy.primary.clone();
    cluster.write_config(&primary, None, true)?;
    cluster.start(&primary, runtime, attempt)?;
    let port = cluster.node(&primary)?.port;
    let output = if runtime.is_cloud() {
        let primary_machine = cluster.node(&primary)?.machine.clone();
        let remote_ca = cluster.remote_secrets_dir(runtime)?.join("client-ca.pem");
        runtime.bootstrap_loopback(
            &primary_machine,
            port,
            &remote_ca,
            AUDIENCE,
            "259200",
            &credential,
        )?
    } else {
        cli(
            &config.binaries,
            &[
                "--output",
                "json",
                "--endpoint",
                &format!("https://127.0.0.1:{port}"),
                "--tls-trust-root",
                &secrets_dir.join("client-ca.pem").to_string_lossy(),
                "capability",
                "bootstrap",
                "--operator",
                "--audience",
                AUDIENCE,
                "--lifetime-seconds",
                "259200",
                "--bearer-output",
                &credential.to_string_lossy(),
            ],
        )?
    };
    if !output.contains("\"created\"") {
        return Err(other("the operator bootstrap did not create a credential"));
    }
    cluster.operator = metadata(&fs::read_to_string(&credential)?)?;
    let mut client = cluster.client(&primary).await?;
    let replication = create_capability(
        &mut client,
        &cluster.operator,
        "endurance-replicator",
        global_grant(
            vec![v1::capability_permission::Permission::ReplicateChangelog(
                v1::Unit {},
            )],
            Vec::new(),
        ),
    )
    .await?;
    protected(
        &secrets_dir.join("replication.token"),
        replication.as_bytes(),
    )?;
    let needs_m6 = profile == ProfileId::A
        && documents.schedule.actions.iter().any(|a| {
            matches!(
                a.action,
                super::schedule::Action::Operator {
                    op: super::schedule::OperatorOp::MigrateWithPolicyAck,
                    ..
                }
            )
        });
    let initial_contract = if needs_m6 {
        super::gate_scenarios::CONTRACT_V1_FOR_M6
    } else {
        CONTRACT
    };
    cluster.module = deploy(&mut client, &cluster.operator, initial_contract).await?;
    cluster.caller = application_caller(
        &mut client,
        &cluster.operator,
        cluster.module,
        initial_contract,
    )
    .await?;
    let health = cluster.health(&primary).await?;
    // The daemon reports the revision it was built from; the receipt's
    // source must be that revision when attestation is required.
    if require_build_revision
        && health.build.as_ref().map(|b| b.git_revision.as_str())
            != Some(config.source.revision.as_str())
    {
        return Err(other(
            "the daemon was not built from the receipt's source revision",
        ));
    }
    let lineage = Lineage {
        database_id: health
            .database_lineage
            .as_ref()
            .map(|l| l.database_id.clone())
            .ok_or_else(|| other("health names no database lineage"))?,
        incarnation: health.history_incarnation,
        epoch: health
            .database_lineage
            .as_ref()
            .map_or(1, |l| l.leadership_epoch),
    };
    cluster.lineage = Some(lineage.clone());
    let followers = cluster
        .nodes
        .values()
        .filter(|n| n.follower)
        .map(|n| (n.slot.clone(), n.hold))
        .collect::<Vec<_>>();
    if policy.control_plane {
        drop(client);
        // Restart primary with [server.replication.control_plane] awaiting `cluster init`.
        cluster.stop(&primary, runtime, attempt)?;
        cluster.write_config(&primary, None, false)?;
        cluster.start(&primary, runtime, attempt)?;
        let primary_addr = cluster.client_address(&primary)?;
        let primary_endpoint = format!("https://{primary_addr}");
        let primary_server_name = primary_addr.ip().to_string();
        let init_result = super::control_plane::run_riffdb_cli(
            &config.binaries.join("riffdb"),
            &primary_endpoint,
            &secrets_dir.join("client-ca.pem"),
            &primary_server_name,
            &credential,
            "default",
            &["cluster", "init"],
        )?;
        let primary_node_id = init_result["node_id"]
            .as_u64()
            .ok_or_else(|| other("cluster init returned no node_id"))?;
        cluster.node_ids.insert(primary.clone(), primary_node_id);
        // Restart primary so its Raft control plane activates and designates it.
        cluster.stop(&primary, runtime, attempt)?;
        cluster.start(&primary, runtime, attempt)?;
        let init_deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if let Ok(mut c) = cluster.client(&primary).await
                && let Ok(status) =
                    super::control_plane::get_cluster_status(&mut c, &cluster.operator).await
                && status.designated_node_id == primary_node_id
            {
                break;
            }
            if Instant::now() >= init_deadline {
                return Err(other("primary control plane did not designate itself"));
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        // Add each follower as a learner via `riffdb cluster member add --join-file`,
        // start it, wait for catch-up, and promote configured voters.
        let certs = cluster
            .member_certs
            .clone()
            .ok_or_else(|| other("missing member certificates"))?;
        for (slot, _) in &followers {
            let (_, relay_port) = cluster
                .cluster_ports
                .get(slot)
                .copied()
                .ok_or_else(|| other("missing cluster relay port"))?;
            let (tls_identity, _, _) = certs
                .slots
                .get(slot)
                .ok_or_else(|| other("missing member identity"))?;
            let join_path = cluster.node(slot)?.root.join("config/join.json");
            let join_text = join_path.to_string_lossy().into_owned();
            let member_endpoint = format!("https://{relay_bind_ip}:{relay_port}");
            let add_deadline = Instant::now() + Duration::from_secs(45);
            let added = loop {
                match super::control_plane::run_riffdb_cli(
                    &config.binaries.join("riffdb"),
                    &primary_endpoint,
                    &secrets_dir.join("client-ca.pem"),
                    &primary_server_name,
                    &credential,
                    "default",
                    &[
                        "cluster",
                        "member",
                        "add",
                        "--member-endpoint",
                        &member_endpoint,
                        "--tls-identity",
                        tls_identity,
                        "--join-file",
                        &join_text,
                    ],
                ) {
                    Ok(res) => break res,
                    Err(_) if Instant::now() < add_deadline => {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                    Err(err) => return Err(err),
                }
            };
            let member_node_id = added["members"]
                .as_array()
                .and_then(|arr| {
                    arr.iter().find_map(|m| {
                        (m["tls_identity"].as_str() == Some(tls_identity.as_str()))
                            .then(|| m["node_id"].as_u64())
                            .flatten()
                    })
                })
                .ok_or_else(|| other("member add did not return learner node_id"))?;
            cluster.node_ids.insert(slot.clone(), member_node_id);
            cluster.write_config(slot, Some(&lineage), false)?;
            cluster.start(slot, runtime, attempt)?;
            if cluster.caught_up(slot).await?.is_none() {
                return Err(other("a control-plane learner did not catch up"));
            }
            if policy.voters.iter().any(|v| v == slot) {
                let mut admin_client = cluster.client(&primary).await?;
                let _ = super::control_plane::change_cluster_settled(
                    &mut admin_client,
                    &cluster.operator,
                    v1::change_cluster_request::Change::PromoteLearner(member_node_id),
                    Duration::from_secs(60),
                )
                .await?;
            }
        }
        if policy.commit_acknowledgement == Acknowledgement::Quorum {
            let mut admin_client = cluster.client(&primary).await?;
            let _ = super::control_plane::change_cluster_settled(
                &mut admin_client,
                &cluster.operator,
                v1::change_cluster_request::Change::SetPolicy(v1::ClusterPolicy {
                    mode: v1::ClusterAcknowledgementMode::Quorum as i32,
                    acknowledgement_count: policy.quorum_ack_followers,
                    auto_failover: policy.auto_failover,
                }),
                Duration::from_secs(60),
            )
            .await?;
            // Per ADR-0387 annex 4.8, automatic failover only forks epochs that
            // were designated under quorum + auto_failover. Because `cluster init`
            // designated epoch 2 under Local policy, perform one lossless
            // switchover round-trip onto a second voter and back to `primary`
            // so the active designation epoch carries the quorum+auto_failover
            // policy before measurement begins.
            if policy.auto_failover
                && let Some((second_voter, second_id)) = policy
                    .voters
                    .iter()
                    .find(|v| *v != &primary)
                    .and_then(|v| cluster.node_ids.get(v).copied().map(|id| (v.clone(), id)))
            {
                for (source_slot, target_slot, target_id) in [
                    (primary.as_str(), second_voter.as_str(), second_id),
                    (second_voter.as_str(), primary.as_str(), primary_node_id),
                ] {
                    let deadline = Instant::now() + Duration::from_secs(60);
                    let mut last_attempt = Instant::now() - Duration::from_secs(10);
                    let mut switched = false;
                    while Instant::now() < deadline {
                        if let Ok(mut tc) = cluster.client(target_slot).await
                            && let Ok(st) =
                                super::control_plane::get_cluster_status(&mut tc, &cluster.operator)
                                    .await
                            && st.designated_node_id == target_id
                        {
                            switched = true;
                            break;
                        }
                        if last_attempt.elapsed() >= Duration::from_millis(500) {
                            last_attempt = Instant::now();
                            if let Ok(mut sc) = cluster.client(source_slot).await {
                                let _ = super::control_plane::change_cluster(
                                    &mut sc,
                                    &cluster.operator,
                                    v1::change_cluster_request::Change::SwitchoverTo(target_id),
                                )
                                .await;
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(80)).await;
                    }
                    if !switched {
                        return Err(other(format!(
                            "setup switchover from {source_slot} to {target_slot} timed out"
                        )));
                    }
                    let _ = super::control_plane::wait_for_designee(
                        std::slice::from_ref(&target_slot.to_owned()),
                        |slot| {
                            let secrets = cluster.secrets.clone();
                            let addr = cluster.client_links.get(slot).copied();
                            async move {
                                let addr = addr.ok_or_else(|| other("missing client link"))?;
                                let config = tls_config(&secrets, addr)?;
                                RiffDbClient::connect_verified_tls(&config)
                                    .await
                                    .map_err(|e| client_error("connect", &e))
                            }
                        },
                        &cluster.operator,
                        Duration::from_secs(45),
                    )
                    .await?;
                }
                // Commit one write in the quorum+auto_failover epoch and let
                // voters catch up so every voter's frontier is in that epoch.
                cluster.write().await?;
                for voter in &policy.voters {
                    if voter != &primary {
                        let _ = cluster.caught_up(voter).await?;
                    }
                }
            }
        }
        // Refresh lineage after control-plane designation (which advances leadership_epoch).
        let cp_health = cluster.health(&primary).await?;
        cluster.lineage = Some(Lineage {
            database_id: cp_health
                .database_lineage
                .as_ref()
                .map(|l| l.database_id.clone())
                .unwrap_or_else(|| lineage.database_id.clone()),
            incarnation: cp_health.history_incarnation,
            epoch: cp_health
                .database_lineage
                .as_ref()
                .map_or(lineage.epoch, |l| l.leadership_epoch),
        });
    } else {
        for (slot, hold) in &followers {
            let hold_budget = if needs_tight_hold && slot == "a4" {
                5
            } else {
                1_000_000
            };
            let response = client
                .register_follower(
                    v1::RegisterFollowerRequest {
                        request_id: request_id()?,
                        target: Some(v1::ReplicationFollowerTarget {
                            database_id: lineage.database_id.clone(),
                            history_incarnation: lineage.incarnation,
                            leadership_epoch: lineage.epoch,
                            hold_id: hold.to_vec(),
                        }),
                        hold_budget_sequences: hold_budget,
                        expires_at_application_sequence: None,
                    },
                    &cluster.operator,
                )
                .await
                .map_err(|e| client_error("register follower", &e))?;
            let Some(v1::register_follower_response::Result::Receipt(receipt)) = response.result
            else {
                return Err(other("the follower registration was refused"));
            };
            cluster
                .registration_generations
                .insert(slot.clone(), receipt.registration_generation);
        }
        drop(client);
        // The primary restarts under its profile's policy, then its followers
        // start from it.
        cluster.stop(&primary, runtime, attempt)?;
        cluster.write_config(&primary, None, false)?;
        cluster.start(&primary, runtime, attempt)?;
        for (slot, _) in &followers {
            cluster.write_config(slot, Some(&lineage), false)?;
            cluster.start(slot, runtime, attempt)?;
        }
    }
    // Every follower has attached: each serves a causal read at the head.
    cluster.write().await?;
    for (slot, _) in &followers {
        if cluster.caught_up(slot).await?.is_none() {
            return Err(other("a follower did not attach to its primary"));
        }
    }
    // Bring up companion single-node databases declared for this profile
    // (e.g. `orders` and `wide` in Profile A) so every manifest database
    // runs continuous operations and emits a verified final checkpoint.
    let extra_dbs: Vec<String> = documents
        .manifest
        .databases
        .iter()
        .filter(|b| b.profile == profile && b.database != database)
        .map(|b| b.database.clone())
        .collect();
    for extra in extra_dbs {
        let comp_root = root.join(format!("companion-{extra}"));
        for sub in ["config", "data"] {
            fs::create_dir_all(comp_root.join(sub))?;
        }
        let comp_port = free_port()?;
        let (comp_data_dir, comp_secrets_dir) = if runtime.is_cloud() {
            (
                comp_root.join("data").to_string_lossy().into_owned(),
                secrets_dir.to_string_lossy().into_owned(),
            )
        } else {
            ("/var/lib/riffdb/data".to_owned(), "/run/secrets".to_owned())
        };
        let mut comp_doc = format!(
            r#"[server]
database = "{comp_data_dir}/riffdb.redb"
environment = "{ENVIRONMENT}"
audience = "{AUDIENCE}"
capability_keys = "{comp_secrets_dir}/capability.keys"
idempotency_keys = "{comp_secrets_dir}/idempotency.keys"
"#
        );
        if policy.commit_profile == CommitProfile::Hardened {
            comp_doc.push_str("redb_commit_profile = \"hardened\"\n");
        }
        comp_doc.push_str(&format!(
            r#"
[server.application_listener]
mode = "direct_tls"
listen = "127.0.0.1:{comp_port}"
public_endpoint = "https://127.0.0.1:{comp_port}"
certificate_chain = "{comp_secrets_dir}/tls/server.pem"
private_key = "{comp_secrets_dir}/tls/server.key"

[maintenance]
backup_root = "{comp_data_dir}/backups"
projections_root = "{comp_data_dir}/projections"
"#
        ));
        fs::write(comp_root.join("config/riffdbd.toml"), comp_doc)?;
        let comp_spec = ContainerSpec {
            name: format!("test-{run}-{extra}"),
            image: image.into(),
            config: comp_root.join("config"),
            secrets: secrets_dir.clone(),
            data: comp_root.join("data"),
            follower: false,
            machine: None,
            mcp_port: None,
            cloud_paths: None,
        };
        let container = Container::start(runtime, comp_spec)?;
        let comp_cred = comp_root.join("operator.credential");
        let out = cli(
            &config.binaries,
            &[
                "--output",
                "json",
                "--endpoint",
                &format!("https://127.0.0.1:{comp_port}"),
                "--tls-trust-root",
                &secrets_dir.join("client-ca.pem").to_string_lossy(),
                "capability",
                "bootstrap",
                "--operator",
                "--audience",
                AUDIENCE,
                "--lifetime-seconds",
                "259200",
                "--bearer-output",
                &comp_cred.to_string_lossy(),
            ],
        )?;
        if !out.contains("\"created\"") {
            return Err(other("companion operator bootstrap failed"));
        }
        let comp_op = metadata(&fs::read_to_string(&comp_cred)?)?;
        let comp_addr = SocketAddr::from(([127, 0, 0, 1], comp_port));
        let comp_cfg = tls_config(&secrets_dir, comp_addr)?;
        let mut comp_client = RiffDbClient::connect_verified_tls(&comp_cfg)
            .await
            .map_err(|e| client_error("companion connect", &e))?;
        let comp_module = deploy(&mut comp_client, &comp_op, CONTRACT).await?;
        let comp_caller =
            application_caller(&mut comp_client, &comp_op, comp_module, CONTRACT).await?;
        let comp_history = attempt
            .history_dir()
            .join(format!("gate-{}.jsonl", extra.replace('_', "-")));
        let comp_recorder =
            Recorder::create(&comp_history, &format!("gate-{extra}"), Language::Rust)?;
        comp_recorder.record(&Record::Profile(DatabaseProfile {
            database: extra.clone(),
            profile: if profile == ProfileId::A {
                Profile::A
            } else {
                Profile::B
            },
        }))?;
        cluster.companions.push(CompanionDb {
            database: extra,
            slot: primary.clone(),
            port: comp_port,
            container: Some(container),
            caller: comp_caller,
            module: comp_module,
            recorder: comp_recorder,
            head: 0,
            next_element: 0,
            writes_ok: 0,
            reads_ok: 0,
            client: Some(comp_client),
            app_client: None,
        });
    }
    Ok(cluster)
}

/// Runs one profile: bring-up, the workload with its scheduled actions,
/// the measured minimum, the final checkpoint, and teardown.
#[allow(clippy::too_many_arguments, reason = "one profile's whole context")]
async fn run_profile(
    profile: ProfileId,
    phase: Phase,
    database: &str,
    documents: &Documents,
    closed_packages: &BTreeSet<String>,
    config: &GateConfig,
    require_build_revision: bool,
    runtime: &Runtime,
    image: &str,
    run: &str,
    attempt: &mut Attempt,
    release: &[String],
) -> io::Result<()> {
    attempt.phase_started(phase);
    let result = Box::pin(drive(
        profile,
        phase,
        database,
        documents,
        closed_packages,
        config,
        require_build_revision,
        runtime,
        image,
        run,
        attempt,
    ))
    .await;
    let (cluster, outcome) = match result {
        Ok(cluster) => (Some(cluster), Ok(())),
        Err((cluster, error)) => (cluster, Err(error)),
    };
    if let Some(mut cluster) = cluster {
        for comp in &mut cluster.companions {
            if let Some(container) = comp.container.take() {
                let _ = container.stop(runtime);
            }
        }
        let slots = cluster.nodes.keys().cloned().collect::<Vec<_>>();
        for slot in slots {
            let _ = cluster.stop(&slot, runtime, attempt);
        }
    }
    for machine in release {
        attempt.machine_deleted(machine);
    }
    attempt.phase_ended(phase);
    outcome
}

type Driven = Result<Box<Cluster>, (Option<Box<Cluster>>, io::Error)>;

#[allow(clippy::too_many_arguments, reason = "one profile's whole context")]
async fn drive(
    profile: ProfileId,
    phase: Phase,
    database: &str,
    documents: &Documents,
    closed_packages: &BTreeSet<String>,
    config: &GateConfig,
    require_build_revision: bool,
    runtime: &Runtime,
    image: &str,
    run: &str,
    attempt: &mut Attempt,
) -> Driven {
    let mut cluster = match Box::pin(bring_up(
        profile,
        database,
        documents,
        config,
        require_build_revision,
        runtime,
        image,
        run,
        attempt,
    ))
    .await
    {
        Ok(cluster) => cluster,
        Err(error) => return Err((None, error)),
    };
    match Box::pin(workload(
        &mut cluster,
        phase,
        documents,
        closed_packages,
        runtime,
        attempt,
    ))
    .await
    {
        Ok(()) => Ok(Box::new(cluster)),
        Err(error) => Err((Some(Box::new(cluster)), error)),
    }
}

pub(super) async fn workload(
    cluster: &mut Cluster,
    phase: Phase,
    documents: &Documents,
    closed_packages: &BTreeSet<String>,
    runtime: &Runtime,
    attempt: &mut Attempt,
) -> io::Result<()> {
    cluster.observe(runtime, attempt).await?;
    // The measured window is the history's own span from its first
    // operation; that operation precedes the clock the minimum runs on.
    cluster.step().await?;
    let started = Instant::now();
    let measured_minimum = Duration::from_secs(cluster.policy.required_measured_seconds());
    let actions = documents
        .schedule
        .actions
        .iter()
        .filter(|a| a.phase == phase)
        .cloned()
        .collect::<Vec<_>>();
    // The workload is paced: at most one step per tick, so each profile's
    // history stays inside its evidence bound while comfortably clearing
    // campaign hourly command and read floors.
    let step_interval = if documents.manifest.kind == AttemptKind::ShakeDown {
        STEP_INTERVAL
    } else if cluster.profile == ProfileId::A {
        Duration::from_millis(65)
    } else {
        Duration::from_millis(180)
    };
    let mut pace = tokio::time::interval(step_interval);
    pace.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let companions = CompanionDrivers::spawn(cluster, step_interval);
    let loop_res: io::Result<bool> = async {
        for action in &actions {
            let due = Duration::from_secs(u64::from(action.at_second));
            while started.elapsed() < due {
                if attempt.must_tear_down(DELETION_MS) {
                    attempt.stop(StopReason::Deadline, phase);
                    return Ok(true);
                }
                pace.tick().await;
                cluster.step_desk().await?;
            }
            let result = Box::pin(cluster.execute(
                action,
                &documents.catalog,
                closed_packages,
                runtime,
                attempt,
            ))
            .await?;
            attempt.action(&result)?;
            cluster.observe(runtime, attempt).await?;
        }
        while started.elapsed() < measured_minimum {
            if attempt.must_tear_down(DELETION_MS) {
                attempt.stop(StopReason::Deadline, phase);
                return Ok(true);
            }
            pace.tick().await;
            cluster.step_desk().await?;
        }
        Ok(false)
    }
    .await;
    let join_res = companions.join(cluster).await;
    let stopped_early = loop_res?;
    join_res?;
    if stopped_early {
        return Ok(());
    }
    // Ensure every database (including companion databases) records an
    // operation at or past `measured_minimum` even if the final scheduled
    // action ran past the deadline.
    cluster.step().await?;
    cluster.checkpoint().await?;
    cluster.observe(runtime, attempt).await
}

/// Runs one workload step (1 append + `reads_per_write` linearizable reads) on
/// one standalone companion database (`orders`, `wide`).
async fn step_one_companion(
    comp: &mut CompanionDb,
    secrets: &Path,
    max_ops: u64,
    reads_per_write: u32,
) -> io::Result<()> {
    if comp.container.is_none() || comp.next_element >= max_ops {
        return Ok(());
    }
    let index = comp.next_element;
    comp.next_element += 1;
    let log = u8::try_from(index % u64::from(KEYS)).unwrap_or(0);
    let mut element = [0xc0_u8; 16];
    element[8..16].copy_from_slice(&index.to_be_bytes());
    let key = format!("gate_{}_{index}", comp.database);
    let input_digest = sha256_hex(format!("{log}|{}|{key}", hex(&element)).as_bytes());
    let mut fields = [
        ("element_id", v1::value::Kind::UuidValue(element.to_vec())),
        ("idempotency_key", v1::value::Kind::StringValue(key.clone())),
        ("log_id", v1::value::Kind::UuidValue(vec![log; 16])),
        (
            "organization_id",
            v1::value::Kind::UuidValue(vec![ORGANIZATION; 16]),
        ),
    ]
    .into_iter()
    .map(|(name, kind)| v1::ValueField {
        name: name.into(),
        field_id: None,
        value: Some(v1::Value { kind: Some(kind) }),
    })
    .collect::<Vec<_>>();
    fields.sort_by(|a, b| a.name.cmp(&b.name));
    let request = v1::ExecuteCommandRequest {
        request_id: request_id()?,
        command_name: "Append".into(),
        expected_contract_version: Some(1),
        input: Some(v1::Value {
            kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord { fields })),
        }),
    };
    let addr = SocketAddr::from(([127, 0, 0, 1], comp.port));
    let mut client = match comp.client.take() {
        Some(c) => c,
        None => {
            let cfg = tls_config(secrets, addr)?;
            RiffDbClient::connect_verified_tls(&cfg)
                .await
                .map_err(|e| client_error("companion connect", &e))?
        }
    };
    let invoke = monotonic_ns();
    let result = client.execute(request, &comp.caller).await;
    if result.is_ok() {
        comp.client = Some(client);
    }
    let db_name = comp.database.clone();
    let slot_name = comp.slot.clone();
    comp.recorder.finish(|returned| {
        let mut write = Write {
            op: format!("w{index}"),
            attempt: 0,
            invoke_ns: invoke,
            return_ns: returned,
            node: slot_name.clone(),
            database: db_name,
            key: format!("log-{log:02x}"),
            element: hex(&element),
            idempotency_key: key.clone(),
            input_digest,
            result: ResultClass::Ok,
            error: None,
            commit_sequence: None,
            incarnation: None,
            contract_version: None,
            replayed: false,
            outcome_digest: None,
            position: None,
        };
        match &result {
            Ok(response) => {
                write.commit_sequence = Some(response.commit_sequence);
                write.incarnation = Some(response.history_incarnation);
                write.contract_version = Some(response.contract_version);
                write.replayed = response.status
                    == v1::execute_command_response::CompletionStatus::Replayed as i32;
                write.outcome_digest = Some(sha256_hex(
                    format!("{}|{:?}", response.outcome_type, response.outcome).as_bytes(),
                ));
                write.position = appended_length(response);
            }
            Err(error) => {
                let code = error_code(error);
                write.result = classify::class_of(code).unwrap_or(ResultClass::Unknown);
                write.error = Some(code.into());
            }
        }
        Record::Write(write)
    })?;
    if let Ok(response) = result {
        comp.writes_ok += 1;
        comp.head = comp.head.max(response.commit_sequence);
    }

    // Companion linearizable reads (matches the profile's read:write ratio).
    for r_offset in 0..u64::from(reads_per_write) {
        let r_log = u8::try_from(index.wrapping_add(r_offset) % u64::from(KEYS)).unwrap_or(0);
        let query = log_query(
            r_log,
            QueryOptions::new().at_least_admission_head(),
            comp.module,
            "ReadLog",
        )?;
        let mut app_client = match comp.app_client.take() {
            Some(c) => c,
            None => {
                let cfg = tls_config(secrets, addr)?;
                StableApplicationClient::connect_verified_tls(&cfg)
                    .await
                    .map_err(|e| client_error("companion app connect", &e))?
            }
        };
        let r_invoke = monotonic_ns();
        let r_res = app_client.execute_named_query(query, &comp.caller).await;
        if r_res.is_ok() {
            comp.app_client = Some(app_client);
        }
        let shape = r_res.as_ref().ok().map(read_shape).transpose()?;
        let r_db = comp.database.clone();
        let r_slot = comp.slot.clone();
        let r_op = format!("r{}", comp.reads_ok);
        comp.recorder.finish(|returned| {
            let mut read = Read {
                op: r_op,
                attempt: 0,
                invoke_ns: r_invoke,
                return_ns: returned,
                node: r_slot,
                database: r_db,
                key: format!("log-{r_log:02x}"),
                policy: ReadPolicy::Primary,
                token_sequence: None,
                result: ResultClass::Ok,
                error: None,
                snapshot: None,
                contract_version: None,
                length: None,
                window: WINDOW,
                tail: Vec::new(),
            };
            match (&r_res, shape) {
                (Ok(res), Some((length, tail))) => {
                    read.snapshot = Some(res.application_head);
                    read.contract_version = Some(res.identity.contract_version);
                    read.length = Some(length);
                    read.tail = tail;
                }
                (Err(error), _) => {
                    read.result = ResultClass::Failed;
                    read.error = Some(
                        error
                            .semantic_error()
                            .map_or(ApplicationErrorCode::OutcomeUnknown, |e| e.code())
                            .as_str()
                            .into(),
                    );
                }
                (Ok(_), None) => {
                    read.result = ResultClass::Failed;
                    read.error = Some(ApplicationErrorCode::OutcomeUnknown.as_str().into());
                }
            }
            Record::Read(read)
        })?;
        if r_res.is_ok() {
            comp.reads_ok += 1;
        }
    }
    Ok(())
}

/// Drives each standalone companion database (`orders`, `wide`) on its own
/// paced tokio task so long `desk` actions never pause independent companion
/// workloads or cause artificial `WorkloadSparse` gaps.
pub(super) struct CompanionDrivers {
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    handles: Vec<tokio::task::JoinHandle<(CompanionDb, io::Result<()>)>>,
}

impl CompanionDrivers {
    pub(super) fn spawn(cluster: &mut Cluster, step_interval: Duration) -> Self {
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let companions = std::mem::take(&mut cluster.companions);
        let secrets = cluster.secrets.clone();
        let max_ops = cluster.max_operations;
        let reads_per_write = cluster.reads_per_write;
        let mut handles = Vec::with_capacity(companions.len());
        for mut comp in companions {
            let stop_flag = std::sync::Arc::clone(&stop);
            let secrets = secrets.clone();
            handles.push(tokio::spawn(async move {
                let mut pace = tokio::time::interval(step_interval);
                pace.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                let mut result = Ok(());
                while !stop_flag.load(std::sync::atomic::Ordering::Acquire) {
                    pace.tick().await;
                    if stop_flag.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    if let Err(err) =
                        step_one_companion(&mut comp, &secrets, max_ops, reads_per_write).await
                    {
                        result = Err(err);
                        break;
                    }
                }
                (comp, result)
            }));
        }
        Self { stop, handles }
    }

    pub(super) async fn join(self, cluster: &mut Cluster) -> io::Result<()> {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
        let mut first_err: Option<io::Error> = None;
        for handle in self.handles {
            match handle.await {
                Ok((comp, res)) => {
                    cluster.companions.push(comp);
                    if let Err(err) = res
                        && first_err.is_none()
                    {
                        first_err = Some(err);
                    }
                }
                Err(_) => {
                    if first_err.is_none() {
                        first_err = Some(other("companion workload task panicked"));
                    }
                }
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

/// Runs the local exit gate and returns the validator's verdict on its
/// receipt.
///
/// # Errors
///
/// Fails if the gate cannot be set up, or the validator rejects its receipt.
pub fn run(config: &GateConfig) -> io::Result<Verdict> {
    let shake = ShakeDownConfig {
        gate: config.clone(),
        manifest: PathBuf::from("exit-gate-manifest-v1.json"),
        catalog: PathBuf::from("exit-gate-catalog-v1.json"),
        schedule: PathBuf::from("exit-gate-schedule-v1.json"),
        require_build_revision: true,
    };
    run_shake_down(&shake)
}

/// Runs a local shake-down or seeded CI shake-down subset over real local
/// containers and per-link relays and returns the validator's verdict (WP-974).
///
/// # Errors
///
/// Fails if containers cannot be set up or the validator rejects the receipt.
pub fn run_shake_down(config: &ShakeDownConfig) -> io::Result<Verdict> {
    let owned = config.clone();
    std::thread::Builder::new()
        .name("endurance-shakedown".into())
        .stack_size(16 * 1024 * 1024)
        .spawn(move || run_shake_down_inner(&owned))?
        .join()
        .map_err(|_| other("shake-down thread panicked"))?
}

fn run_shake_down_inner(config: &ShakeDownConfig) -> io::Result<Verdict> {
    let gate = &config.gate;
    if !gate.source.clean || !super::attempt::is_revision(&gate.source.revision) {
        return Err(other(
            "the gate runs only from a clean tree at a full revision",
        ));
    }
    let runtime = Runtime::detect()?;
    let documents = documents_from(
        &gate.fixtures,
        &config.manifest,
        &config.catalog,
        &config.schedule,
        candidate(&gate.binaries)?,
    )?;
    let closed_packages =
        super::attempt::closed_packages_at(&gate.repository, &gate.source.revision)?;
    fs::create_dir_all(&gate.work)?;
    let ledger = gate.work.join("ledger.json");
    let mut attempt = Attempt::begin(
        &gate.work.join("attempt"),
        &ledger,
        &documents.manifest,
        &documents.catalog,
        &documents.schedule,
        &documents.topology,
        None,
    )?;
    attempt.preflight(super::host::observe_local()?);
    let run = documents.manifest.release_candidate.artifact_sha256[..8].to_owned();
    let image = format!("localhost/endurance-gate:{run}");
    runtime.build_image(
        &gate.repository,
        &gate.binaries,
        &gate.work.join("image"),
        &image,
    )?;
    let tokio = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(16 * 1024 * 1024)
        .enable_all()
        .build()?;
    let load = documents
        .topology
        .machines
        .iter()
        .find(|m| m.role == super::topology::MachineRole::Load)
        .map(|m| m.machine.clone())
        .ok_or_else(|| other("the topology has no load machine"))?;
    attempt.machine_created(&load)?;

    // Machines whose last slot is in profile A are released after it.
    let machines_of = |profile: ProfileId| {
        documents
            .topology
            .profile_slots(profile)
            .into_iter()
            .map(|s| s.machine.clone())
            .collect::<BTreeSet<_>>()
    };
    let (a_machines, b_machines) = (machines_of(ProfileId::A), machines_of(ProfileId::B));
    let release_a = a_machines
        .difference(&b_machines)
        .filter(|m| **m != load)
        .cloned()
        .collect::<Vec<_>>();
    let mut release_b = b_machines.into_iter().collect::<Vec<_>>();
    release_b.extend(a_machines.into_iter().filter(|m| *m != load));
    release_b.push(load.clone());
    // Select the first declared database per profile (e.g. `desk` for profile A,
    // `desk_b` for profile B) rather than letting later bindings overwrite it.
    let mut databases = BTreeMap::new();
    for binding in &documents.manifest.databases {
        databases
            .entry(binding.profile)
            .or_insert_with(|| binding.database.clone());
    }

    let mut pre_built_a: Option<Box<Cluster>> = None;
    let mut failure = None;

    // Run PreMeasurement phase actions (U1..U3) on the live Profile A cluster
    // when their prerequisites are closed (ADR-0399 decision 11, WP-975),
    // carrying the historied store directly into Profile A.
    if documents.manifest.phase(Phase::PreMeasurement).is_some() {
        attempt.phase_started(Phase::PreMeasurement);
        let pre_actions: Vec<ScheduledAction> = documents
            .schedule
            .actions
            .iter()
            .filter(|a| a.phase == Phase::PreMeasurement)
            .cloned()
            .collect();
        let any_runnable = pre_actions.iter().any(|action| {
            !action
                .scenario
                .as_deref()
                .and_then(|id| documents.catalog.scenario(id))
                .is_some_and(|s| s.prerequisites.iter().any(|p| !closed_packages.contains(p)))
        });
        if any_runnable {
            if let Some(database_a) = databases.get(&ProfileId::A) {
                match tokio.block_on(Box::pin(bring_up(
                    ProfileId::A,
                    database_a,
                    &documents,
                    gate,
                    config.require_build_revision,
                    &runtime,
                    &image,
                    &run,
                    &mut attempt,
                ))) {
                    Ok(mut cluster) => {
                        for action in &pre_actions {
                            match tokio.block_on(Box::pin(cluster.execute(
                                action,
                                &documents.catalog,
                                &closed_packages,
                                &runtime,
                                &mut attempt,
                            ))) {
                                Ok(result) => {
                                    if let Err(err) = attempt.action(&result) {
                                        failure = Some(err);
                                        break;
                                    }
                                }
                                Err(err) => {
                                    attempt.stop(StopReason::Infrastructure, Phase::PreMeasurement);
                                    failure = Some(err);
                                    break;
                                }
                            }
                        }
                        pre_built_a = Some(Box::new(cluster));
                    }
                    Err(err) => {
                        attempt.stop(StopReason::Infrastructure, Phase::PreMeasurement);
                        failure = Some(err);
                    }
                }
            }
        } else {
            for action in &pre_actions {
                let now = now_ms();
                if let Err(err) = attempt.action(&ActionResult {
                    schema: ACTION_RESULT_SCHEMA.into(),
                    action: action.id.clone(),
                    scenario: action.scenario.clone(),
                    kind: action.action.kind().into(),
                    slot: action.action.slot().map(str::to_owned),
                    links: action
                        .action
                        .links()
                        .into_iter()
                        .map(str::to_owned)
                        .collect(),
                    started_ms: now,
                    finished_ms: now,
                    outcome: Outcome::Skipped,
                    skipped: Some(SkipReason::PrerequisiteOpen),
                    evidence_sha256: sha256_hex(
                        format!("{}|prerequisite_open", action.id).as_bytes(),
                    ),
                    before: None,
                    after: None,
                    witness: None,
                }) {
                    failure = Some(err);
                    break;
                }
            }
        }
        attempt.phase_ended(Phase::PreMeasurement);
    }

    for (profile, phase, release) in [
        (ProfileId::A, Phase::ProfileA, release_a),
        (ProfileId::B, Phase::ProfileB, release_b),
    ] {
        if attempt.stopped().is_some() || failure.is_some() {
            if profile == ProfileId::A
                && let Some(mut cluster) = pre_built_a.take()
            {
                for comp in &mut cluster.companions {
                    if let Some(container) = comp.container.take() {
                        let _ = container.stop(&runtime);
                    }
                }
                let slots = cluster.nodes.keys().cloned().collect::<Vec<_>>();
                for slot in slots {
                    let _ = cluster.stop(&slot, &runtime, &mut attempt);
                }
            }
            break;
        }
        let Some(database) = databases.get(&profile) else {
            failure = Some(other("the manifest binds no database to a profile"));
            break;
        };
        let outcome = if profile == ProfileId::A
            && let Some(mut cluster) = pre_built_a.take()
        {
            attempt.phase_started(phase);
            let res = tokio.block_on(Box::pin(workload(
                &mut cluster,
                phase,
                &documents,
                &closed_packages,
                &runtime,
                &mut attempt,
            )));
            if res.is_err() && attempt.stopped().is_none() {
                attempt.stop(StopReason::Infrastructure, phase);
            }
            for comp in &mut cluster.companions {
                if let Some(container) = comp.container.take() {
                    let _ = container.stop(&runtime);
                }
            }
            let slots = cluster.nodes.keys().cloned().collect::<Vec<_>>();
            for slot in slots {
                let _ = cluster.stop(&slot, &runtime, &mut attempt);
            }
            for machine in &release {
                attempt.machine_deleted(machine);
            }
            attempt.phase_ended(phase);
            res
        } else {
            tokio.block_on(Box::pin(run_profile(
                profile,
                phase,
                database,
                &documents,
                &closed_packages,
                gate,
                config.require_build_revision,
                &runtime,
                &image,
                &run,
                &mut attempt,
                &release,
            )))
        };
        if let Err(error) = outcome {
            attempt.stop(StopReason::Infrastructure, phase);
            failure = Some(error);
            break;
        }
    }
    for machine in attempt.live_machines() {
        attempt.machine_deleted(&machine);
    }
    runtime.remove_image(&image);
    let postflight = super::host::observe_local().ok();
    let verdict = attempt.seal(gate.source.clone(), postflight, &gate.repository);
    match (failure, verdict) {
        (Some(error), Ok(verdict)) => Err(other(format!(
            "the gate stopped early ({error}); the receipt is classified {:?}",
            verdict.class
        ))),
        (Some(error), Err(seal_error)) => Err(other(format!(
            "the gate stopped early ({error}); seal also reported: {seal_error}"
        ))),
        (None, verdict) => verdict,
    }
}

/// Whether a container's exit is `SIGKILL`'s: killed by signal 9, or the
/// runtime's conventional status 128 + 9.
fn killed(status: std::process::ExitStatus) -> bool {
    use std::os::unix::process::ExitStatusExt as _;
    status.signal() == Some(9) || status.code() == Some(137)
}
