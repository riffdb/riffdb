//! The control plane of ADR-0387 hosted by the daemon: its peer transport over
//! verified TLS, its endpoint on the dedicated cluster listener, and the
//! frontier its reports read (decisions 2, 6b and 8; ADR-0393).
//!
//! A node runs a control plane only when one is configured for it, by
//! `[server.replication.control_plane]` (or, in the test-fixture daemon, by
//! its environment); every other daemon opens no control store, binds no
//! cluster listener, and serves no control RPC on any listener.
//!
//! The cluster listener is direct TLS that always requires a client
//! certificate verified against the member CA, the node's configured trust
//! root; it serves the control-plane service and nothing else, and the
//! application listener never serves it. Inbound, the endpoint authorises the
//! caller's administrative replication permission (never an application
//! role), bounds concurrent requests, decodes each request strictly within
//! its method's bound, and hands it to the plane with the caller's verified
//! leaf: the plane hears the request only when that leaf names exactly the
//! TLS identity recorded for the member it claims to come from. Every refusal
//! after authentication is a typed in-band outcome. Outbound, each member is
//! reached at its recorded `https` endpoint over TLS verified against the
//! member CA, accepting only a server leaf that names exactly the member's
//! recorded identity, presenting the node's own leaf and its replication
//! credential, within the RPC's deadline. A wildcard never names a member. A
//! joining node stores the initial membership it is started with, the
//! `member add` output, and hears only that membership's voters' appends and
//! snapshot installs until it applies a membership that records it (ADR-0393
//! decision 5).

use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use riffdb_api_grpc::{
    ControlPlaneRpcHandler, ControlPlaneWireClient, ControlPlaneWireError, DesigneeStanding,
    MemberStreamBinding, MemberStreamGuard, VerifiedPeerCertificate,
};
use riffdb_auth::AuthenticatedPrincipal;
use riffdb_commit::{
    AdmissionAuthorityCell, BoottimeLeaseClock, ControlVoteCell, LeaseClockUnavailable,
    SuspendingClockSource,
};
use riffdb_policy::ReplicationDecision;
use riffdb_replication::rpc::{
    ControlFrontierPosition, ControlFrontierSource, ControlPeerIdentity, ControlPeerTransport,
    ControlRpcFuture, ControlRpcMethod as ControlRpcMethodV1, ControlRpcRefusal, ControlRpcRequest,
    ControlTransportError,
};
use riffdb_replication::{ControlPlane, ControlPlaneCells, ControlPlaneConfig, wire};
use riffdb_service::CurrentPolicyPort;
use riffdb_storage_api::ChangelogHistoryStateV3;
use riffdb_storage_api::control_store::{
    ControlClusterIdV1, ControlClusterInitV1, ControlInitialMembershipV1, ControlMemberV1,
    ControlMembershipV1, ControlNodeEntropyV1, ControlNodeIdV1, ControlStoreGenesisV1,
    ControlStoreIdentityV1, ControlStorePort, MAX_CONTROL_MEMBERS_V1,
};
use tokio::sync::Semaphore;
use tonic::transport::Endpoint;

use crate::lifecycle::ProductionLifecycleRoute;

#[path = "control_plane_graph.rs"]
mod graph;
mod join;

pub(crate) mod coalescer;
mod material;
mod member_tls;
pub(crate) mod multi;
pub(crate) mod registrations;
mod state;

pub(crate) use multi::{ClusterListenerMaterial, SharedTransportPool, configure_online_added};
pub(crate) use registrations::{Registrar, registered};
pub(crate) use state::HostState;

fn host() -> Arc<crate::seam_node_state::DatabaseSeamState> {
    crate::seam_node_state::current_database()
}

/// Concurrent inbound control RPCs one endpoint decodes at once.
const MAX_INBOUND_CONTROL_RPCS: usize = 4 * MAX_CONTROL_MEMBERS_V1;
/// Bytes of the configured trust root.
const MAX_TRUST_ROOT_BYTES: u64 = 256 * 1024;
/// Time to establish one peer connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// One node's control-plane configuration.
pub(crate) struct ControlPlaneSettings {
    /// The node id the store is created with, when it does not exist yet;
    /// `None` samples one from the operating system (ADR-0018), which
    /// `member add` then takes from the joiner's store.
    pub(crate) node_entropy: Option<ControlNodeEntropyV1>,
    /// The cluster the store is created for, when it does not exist yet;
    /// `None` on a node that awaits `cluster init`, which samples one.
    pub(crate) cluster_id: Option<ControlClusterIdV1>,
    /// Seeds a created store as a one-voter cluster of this node.
    pub(crate) seed: Option<(ControlClusterInitV1, ControlMemberV1)>,
    /// On a joining node, the initial membership it is started with: the
    /// `member add` output. Stored at each start until the node has applied
    /// a membership that records it.
    pub(crate) initial: Option<ControlInitialMembershipV1>,
    /// The member CA: the only trust root of member client and server
    /// leaves.
    pub(crate) trust_root: PathBuf,
    /// The member CA's optional certificate revocation list (ADR-0393
    /// decision 10), checked for a member leaf at every handshake, inbound
    /// and outbound, and reloaded when it changes.
    pub(crate) revocation_list: Option<PathBuf>,
    /// The cluster listener's bind address.
    pub(crate) listen: SocketAddr,
    /// The node's own member record: its cluster listener's endpoint and
    /// its recorded TLS identity, which its leaf names.
    pub(crate) own: ControlMemberV1,
    /// The node's administrative replication credential.
    pub(crate) credential_file: PathBuf,
    /// The node's own certificate chain and key, presented to its peers; the
    /// certificate is valid for the node's recorded TLS identity.
    pub(crate) certificate_chain: PathBuf,
    pub(crate) private_key: PathBuf,
    /// The database alias peers serve the control plane under.
    pub(crate) database: String,
    /// Timing.
    pub(crate) config: ControlPlaneConfig,
    /// What the fixture daemon does with its running plane; `None` for a
    /// plane configured by the public configuration.
    #[cfg(feature = "test-fixtures")]
    pub(crate) driver: Option<fixture::Driver>,
    /// The node joins from a configured `join_file` (ADR-0414 decision 3).
    pub(crate) joins_from_file: bool,
    /// Why that join file could not be read for this node, if it could
    /// not; refused at start unless the store already governs.
    pub(crate) join_refusal: Option<crate::config::ControlPlaneJoinRefusal>,
    /// What the join file names for an empty directory's first bootstrap:
    /// the designee and the database lineage (ADR-0414 Amendments 1 and 2).
    pub(crate) first_bootstrap: Option<FirstBootstrap>,
}

/// An empty directory's first bootstrap, as its join file names it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct FirstBootstrap {
    /// The member designated when the file was written.
    pub(crate) designee: ControlNodeIdV1,
    /// The writer's database id.
    pub(crate) database_id: [u8; 16],
    /// The writer's history incarnation.
    pub(crate) history_incarnation: u64,
}

/// The settings of a control plane this node runs: configured, with its
/// store opened at startup.
fn active() -> Option<Arc<ControlPlaneSettings>> {
    let state = host();
    state.control_plane.active.get()?;
    state.control_plane.settings.get().cloned()
}

/// The cluster listener of the configured control plane: direct TLS on the
/// configured address, presenting the node's member leaf and requiring a
/// client certificate verified against the member CA (ADR-0393 decision 1).
/// `None` without a configured control plane; `Some(Err)` when the settings
/// do not form a listener, which refuses to start the daemon.
pub(crate) fn cluster_listener()
-> Option<Result<riffdb_config::DirectTlsListenerConfig, riffdb_config::RemoteConfigError>> {
    let node = crate::seam_node_state::current();
    if let Some(material) = node
        .cluster_listener
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
    {
        return Some(material.direct_tls_listener());
    }
    let settings = host().control_plane.settings.get().cloned()?;
    Some(ClusterListenerMaterial::from_settings(&settings).direct_tls_listener())
}

/// The member CA's revocation list the cluster listener checks client
/// leaves against, when the configured control plane names one (ADR-0393
/// decision 10).
pub(crate) fn cluster_revocation_list() -> Option<PathBuf> {
    let node = crate::seam_node_state::current();
    if let Some(material) = node
        .cluster_listener
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
    {
        return material.revocation_list.clone();
    }
    host().control_plane.settings.get()?.revocation_list.clone()
}

/// Why a configured control plane refuses to start.
#[derive(Debug)]
pub(crate) enum ControlPlaneStartError {
    /// No suspension-counting clock (`CLOCK_BOOTTIME`) on this platform. The
    /// lease is never credited on a clock that stops while suspended
    /// (ADR-0387 decision 7, annex 4.3).
    LeaseClock(LeaseClockUnavailable),
    /// The control store could not be opened or seeded.
    Store(riffdb_storage_api::StorageError),
    /// The configuration disagrees with the control plane: its acknowledgement
    /// mode or count with the replicated policy (annex 4.8).
    Config(crate::config::ServerConfigError),
    /// The operating system entropy source failed, so no node id could be
    /// sampled for a new control store.
    Entropy,
}

impl std::fmt::Display for ControlPlaneStartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::LeaseClock(error) => error.fmt(f),
            Self::Store(error) => f.write_str(error.kind().safe_message()),
            Self::Config(error) => error.fmt(f),
            Self::Entropy => f.write_str("the operating system entropy source is unavailable"),
        }
    }
}

impl std::error::Error for ControlPlaneStartError {}

impl From<riffdb_storage_api::StorageError> for ControlPlaneStartError {
    fn from(error: riffdb_storage_api::StorageError) -> Self {
        Self::Store(error)
    }
}

/// Most draws `sample_node_entropy` takes; all-zero draws are the only ones
/// that name no node id, so a source that keeps returning them is broken.
const MAX_NODE_ENTROPY_DRAWS: usize = 8;

/// Samples the entropy a new control store mints its node id from, through
/// riffdb-server's ADR-0018 getrandom ownership, drawing again (bounded) on
/// the one value that names no node id.
fn sample_node_entropy<E>(
    fill: impl Fn(&mut [u8; 8]) -> Result<(), E>,
) -> Result<ControlNodeEntropyV1, ControlPlaneStartError> {
    for _ in 0..MAX_NODE_ENTROPY_DRAWS {
        let mut bytes = [0; 8];
        fill(&mut bytes).map_err(|_| ControlPlaneStartError::Entropy)?;
        let entropy = ControlNodeEntropyV1::from_bytes(bytes);
        if entropy.node_id().is_some() {
            return Ok(entropy);
        }
    }
    Err(ControlPlaneStartError::Entropy)
}

/// Creates this node's control store for `cluster_id`, with `entropy` when
/// configured and otherwise a sampled node id, holding from its first
/// transaction the genesis `genesis` builds for its identity (ADR-0414
/// decisions 4(c) and 5).
fn create_control_store(
    owner: &riffdb_storage_redb::RedbMaintenanceStorage,
    entropy: Option<ControlNodeEntropyV1>,
    cluster_id: ControlClusterIdV1,
    genesis: impl FnOnce(
        ControlStoreIdentityV1,
    ) -> Result<ControlStoreGenesisV1, riffdb_replication::ControlPlaneError>,
) -> Result<riffdb_storage_redb::RedbControlStore, ControlPlaneStartError> {
    use riffdb_storage_api::{StorageError, StorageErrorKind};
    let entropy = match entropy {
        Some(entropy) => entropy,
        None => sample_node_entropy(|bytes| crate::seam_ports_prod::fill_entropy(bytes))?,
    };
    let node_id = entropy.node_id().ok_or(ControlPlaneStartError::Entropy)?;
    let genesis = genesis(ControlStoreIdentityV1 {
        node_id,
        cluster_id,
    })
    .map_err(|_| StorageError::new(StorageErrorKind::InvariantViolation, None))?;
    Ok(owner.create_control_store_with_genesis(entropy, cluster_id, &genesis)?)
}

/// Most draws `sample_cluster_id` takes; an all-zero draw names no cluster.
const MAX_CLUSTER_ID_DRAWS: usize = 8;

/// Samples a new cluster id for `cluster init` (ADR-0387 decision 11)
/// through riffdb-server's ADR-0018 getrandom ownership, drawing again
/// (bounded) on the one value that names no cluster.
fn sample_cluster_id<E>(
    fill: impl Fn(&mut [u8; 16]) -> Result<(), E>,
) -> Result<ControlClusterIdV1, ControlPlaneStartError> {
    for _ in 0..MAX_CLUSTER_ID_DRAWS {
        let mut bytes = [0; 16];
        fill(&mut bytes).map_err(|_| ControlPlaneStartError::Entropy)?;
        if let Some(cluster_id) = ControlClusterIdV1::new(bytes) {
            return Ok(cluster_id);
        }
    }
    Err(ControlPlaneStartError::Entropy)
}

/// Why `cluster init` was refused; nothing was created.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum InitRefusal {
    /// No control plane is configured for this process.
    NotConfigured,
    /// This node already holds a control store, seeds or joins a cluster,
    /// or was initialised since it started.
    AlreadyInitialised,
    /// The policy is malformed: a quorum count of 0, or a local policy
    /// naming a count or automatic failover.
    InvalidPolicy,
    /// The count is out of range for one voter: every quorum count is.
    AcknowledgementOutOfRange,
}

/// What `cluster init` created: the one-voter cluster of this node.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Initialised {
    pub(crate) cluster_id: ControlClusterIdV1,
    pub(crate) node_id: ControlNodeIdV1,
    pub(crate) member: ControlMemberV1,
    pub(crate) policy: riffdb_storage_api::control_store::ControlReplicationPolicyV1,
}

pub(crate) fn initialise(
    owner: &riffdb_storage_redb::RedbMaintenanceStorage,
    history: ChangelogHistoryStateV3,
    policy: riffdb_storage_api::control_store::ControlReplicationPolicyV1,
) -> Result<Result<Initialised, InitRefusal>, ControlPlaneStartError> {
    let state = host();
    let Some(settings) = state.control_plane.settings.get().cloned() else {
        return Ok(Err(InitRefusal::NotConfigured));
    };
    if !riffdb_replication::policy_well_formed(&policy) {
        return Ok(Err(InitRefusal::InvalidPolicy));
    }
    if !riffdb_replication::acknowledgement_in_range(&policy, 1) {
        return Ok(Err(InitRefusal::AcknowledgementOutOfRange));
    }
    let mut initialised = state
        .control_plane
        .initialised
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if *initialised
        || state.control_plane.active.get().is_some()
        || settings.seed.is_some()
        || settings.initial.is_some()
    {
        return Ok(Err(InitRefusal::AlreadyInitialised));
    }
    // The plane this init prepares never runs without a suspension-counting
    // clock, so a platform without one is refused before anything exists.
    lease_clock(boottime_source())?;
    let cluster_id = sample_cluster_id(|bytes| crate::seam_ports_prod::fill_entropy(bytes))?;
    // The node's own record carries the registration hold a later primary
    // registers it under (ADR-0410 decision 4).
    let member = ControlMemberV1 {
        registration_hold: Some(sample_registration_hold().ok_or(ControlPlaneStartError::Entropy)?),
        ..settings.own.clone()
    };
    let lineage = history.lineage();
    let init = ControlClusterInitV1 {
        database_id: lineage.database_id(),
        cluster_id,
        epoch_base: lineage.leadership_epoch().get(),
        policy,
    };
    // The identity, membership and `ClusterInit` are written in the store's
    // first transaction, so no unseeded store can exist (ADR-0414 decision
    // 5).
    let store = match create_control_store(owner, settings.node_entropy, cluster_id, |identity| {
        ControlPlane::seed_genesis(identity, init, member.clone())
    }) {
        Ok(store) => store,
        Err(ControlPlaneStartError::Store(error))
            if error.kind() == riffdb_storage_api::StorageErrorKind::RequestConflict =>
        {
            return Ok(Err(InitRefusal::AlreadyInitialised));
        }
        Err(error) => return Err(error),
    };
    owner.write_control_join_marker(store.identity())?;
    *initialised = true;
    Ok(Ok(Initialised {
        cluster_id,
        node_id: store.identity().node_id,
        member,
        policy,
    }))
}

/// The production lease clock over `source`, refusing a platform without a
/// suspension-counting clock.
fn lease_clock(
    source: SuspendingClockSource,
) -> Result<BoottimeLeaseClock, ControlPlaneStartError> {
    BoottimeLeaseClock::new(source).map_err(ControlPlaneStartError::LeaseClock)
}

/// `CLOCK_BOOTTIME`, the only source the host builds its lease clock over.
#[cfg(not(feature = "test-fixtures"))]
fn boottime_source() -> SuspendingClockSource {
    Arc::new(|| riffdb_storage_redb::boottime::read_boottime_nanos().ok())
}

/// `CLOCK_BOOTTIME`, with a `test-fixtures` freeze seam driven by
/// `RIFFDB_TEST_LEASE_CLOCK_FREEZE_FILE` so fault tests can model a suspended
/// VM whose lease clock did not advance across a pause (ADR-0387 decision 7,
/// CPC-009). Never compiled into release binaries (`#[cfg(feature = "test-fixtures")]`).
#[cfg(feature = "test-fixtures")]
fn boottime_source() -> SuspendingClockSource {
    let freeze_file = std::env::var_os("RIFFDB_TEST_LEASE_CLOCK_FREEZE_FILE")
        .filter(|path| !path.is_empty())
        .map(std::path::PathBuf::from);
    boottime_source_with_freeze(freeze_file)
}

#[cfg(feature = "test-fixtures")]
fn boottime_source_with_freeze(freeze_file: Option<std::path::PathBuf>) -> SuspendingClockSource {
    let Some(freeze_file) = freeze_file else {
        return Arc::new(|| riffdb_storage_redb::boottime::read_boottime_nanos().ok());
    };
    let last_reading = Arc::new(Mutex::new(None::<u64>));
    Arc::new(move || {
        let mut last = last_reading.lock().unwrap_or_else(PoisonError::into_inner);
        if freeze_file.exists() {
            if let Some(latched) = *last {
                return Some(latched);
            }
            let now = riffdb_storage_redb::boottime::read_boottime_nanos().ok()?;
            *last = Some(now);
            return Some(now);
        }
        let now = riffdb_storage_redb::boottime::read_boottime_nanos().ok()?;
        let monotonic = last.map_or(now, |previous| now.max(previous));
        *last = Some(monotonic);
        Some(monotonic)
    })
}

/// Fresh cells over `clock`.
fn cells_over(clock: Arc<dyn riffdb_commit::ControlLeaseClock>) -> ControlPlaneCells {
    ControlPlaneCells {
        authority: Arc::new(AdmissionAuthorityCell::closed()),
        vote: Arc::new(ControlVoteCell::new()),
        clock,
    }
}

/// The cells `open_store` built over the boot-time lease clock, or `None`
/// when it built none: the plane never starts on any other clock.
fn plane_cells() -> Option<ControlPlaneCells> {
    host()
        .control_plane
        .cells
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

/// The vote cell of the configured control plane, which fences this node's
/// received frames and acknowledgements (ADR-0387 decision 6a); `None`
/// without one.
pub(crate) fn vote_cell() -> Option<Arc<ControlVoteCell>> {
    plane_cells().map(|cells| cells.vote)
}

/// Admission and release of this process's authoritative work bound to the
/// configured control plane, for a store whose writes carry `data_epoch`
/// (ADR-0387 decision 5). `None` without a configured control plane: a
/// deployment without one performs no lease check (decision 13).
pub(crate) fn admission(
    data_epoch: Option<riffdb_types::LeadershipEpochV1>,
) -> Option<Arc<riffdb_commit::ControlAdmission>> {
    let cells = plane_cells()?;
    // Nothing is admitted at an epoch until every member and learner is
    // registered at it (ADR-0410 decision 4, CPC-012).
    let admission = Arc::new(
        riffdb_commit::ControlAdmission::new(cells.authority, cells.vote, cells.clock, data_epoch)
            .with_registration(Arc::new(registrations::PlaneRegistrations::for_current())),
    );
    *host()
        .control_plane
        .admission
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(Arc::downgrade(&admission));
    Some(admission)
}

/// The latest graph's control admission, while that graph runs.
pub(crate) fn current_admission() -> Option<Arc<riffdb_commit::ControlAdmission>> {
    host()
        .control_plane
        .admission
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .and_then(std::sync::Weak::upgrade)
}

/// Records the database's cutover hold route.
pub(crate) fn hold_cutover_route(route: &Arc<crate::cutover_hold_gate::CutoverHoldRoute>) {
    *host()
        .control_plane
        .cutover
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(Arc::downgrade(route));
}

/// RAII guard for the `CutoverHoldGate` hold taken by `cluster switchover`
/// (`ADR-0387` Amendment 2 item 4). While this hold is active, application
/// writes and reads drain and park behind the cutover gate, while inbound Raft
/// control-plane RPCs (`Vote`, `ReportFrontier`, `Append`) bypass the gate so
/// leadership transfer and lossless hand-off cannot self-deadlock.
pub(crate) struct SwitchoverCutoverHoldGuard {
    state: Arc<crate::seam_node_state::DatabaseSeamState>,
    route: Option<Arc<crate::cutover_hold_gate::CutoverHoldRoute>>,
}

impl SwitchoverCutoverHoldGuard {
    /// Closes the database's `CutoverHoldRoute` for a switchover and drains
    /// in-flight application requests while keeping inbound control-plane RPCs
    /// unparked.
    pub(crate) async fn acquire() -> Self {
        let state = host();
        let route = state
            .control_plane
            .cutover
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(std::sync::Weak::upgrade);
        state
            .control_plane
            .switchover_hold_active
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let guard = Self { state, route };
        if let Some(route) = &guard.route {
            route.gate().begin_hold();
            route.gate().wait_for_in_flight_drain().await;
        }
        guard
    }
}

impl Drop for SwitchoverCutoverHoldGuard {
    fn drop(&mut self) {
        if let Some(route) = self.route.take() {
            route.gate().release_hold();
        }
        self.state
            .control_plane
            .switchover_hold_active
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Live primary progress handles published by each primary generation so a
/// membership barrier waiting across an in-place cutover swap observes the
/// successor generation's acknowledgements (`ADR-0380` decision 13).
pub(crate) struct PrimaryReleaseProgress {
    pub(crate) storage: crate::storage::SharedRedbOperationalPorts,
    pub(crate) points: Arc<crate::replication_source::AcknowledgedPoints>,
    pub(crate) acknowledgements: tokio::sync::watch::Receiver<u64>,
}

/// RAII guard that releases this primary generation's `primary_progress` entry
/// when the graph shuts down, so no `SharedRedbOperationalPorts` handle leaks
/// across deposition, hibernation, or offline maintenance.
pub(crate) struct PrimaryProgressGuard {
    id: u64,
    state: Arc<crate::seam_node_state::DatabaseSeamState>,
}

impl Drop for PrimaryProgressGuard {
    fn drop(&mut self) {
        let mut slot = self
            .state
            .control_plane
            .primary_progress
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if slot.as_ref().is_some_and(|(id, _)| *id == self.id) {
            *slot = None;
        }
    }
}

/// Records the active primary generation's release progress handles and
/// returns a guard that withdraws them on graph shutdown.
pub(crate) fn publish_primary_progress(progress: PrimaryReleaseProgress) -> PrimaryProgressGuard {
    let state = host();
    let id = state
        .control_plane
        .primary_progress_next_id
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    *state
        .control_plane
        .primary_progress
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some((id, Arc::new(progress)));
    PrimaryProgressGuard { id, state }
}

/// The latest active primary generation's release progress handles.
pub(crate) fn current_primary_progress() -> Option<Arc<PrimaryReleaseProgress>> {
    host()
        .control_plane
        .primary_progress
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .map(|(_, progress)| Arc::clone(progress))
}

/// Most draws `sample_registration_hold` takes; an all-zero draw names no
/// hold.
const MAX_HOLD_DRAWS: usize = 8;

/// Samples a new member's registration hold (ADR-0387 decision 3, ADR-0410
/// decision 4) through riffdb-server's ADR-0018 entropy ownership.
pub(crate) fn sample_registration_hold() -> Option<[u8; 16]> {
    sample_hold_avoiding(&ControlMembershipV1::default())
}

fn sample_hold_avoiding(membership: &ControlMembershipV1) -> Option<[u8; 16]> {
    for _ in 0..MAX_HOLD_DRAWS {
        let mut bytes = [0; 16];
        crate::seam_ports_prod::fill_entropy(&mut bytes).ok()?;
        if riffdb_storage_api::ReplicationSourceHoldIdV1::new(bytes).is_some()
            && !membership
                .members()
                .values()
                .any(|member| member.registration_hold == Some(bytes))
        {
            return Some(bytes);
        }
    }
    None
}

/// Mints a member `member add` records (ADR-0414 decision 1): its node id
/// and registration hold, drawn on the designated primary through the
/// entropy port, drawn again (bounded) on zero or on a value a member of
/// `membership` records. `None` when the source fails or keeps colliding.
pub(crate) fn mint_member(membership: &ControlMembershipV1) -> Option<(ControlNodeIdV1, [u8; 16])> {
    let node = (0..MAX_NODE_ENTROPY_DRAWS).find_map(|_| {
        let mut bytes = [0; 8];
        crate::seam_ports_prod::fill_entropy(&mut bytes).ok()?;
        ControlNodeEntropyV1::from_bytes(bytes)
            .node_id()
            .filter(|id| !membership.members().contains_key(id))
    })?;
    Some((node, sample_hold_avoiding(membership)?))
}

/// The running plane's read-index confirmation: a node with no running plane
/// confirms nothing.
pub(super) struct PlaneRound(pub(super) Option<riffdb_types::DatabaseAlias>);

impl riffdb_commit::ControlConfirmationRound for PlaneRound {
    fn confirm(&self) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        let alias = self.0.clone();
        Box::pin(async move {
            #[cfg(feature = "test-fixtures")]
            fixture::hold_round().await;
            let plane = match alias {
                Some(alias) => {
                    let _scope = crate::seam_node_state::enter_database(alias);
                    running()
                }
                None => running(),
            };
            match plane {
                Some(plane) => plane.confirm_read_index().await,
                None => false,
            }
        })
    }
}

/// The release gate of this node's control plane, handed out only with
/// its `admission` so that nothing without a control plane waits on a
/// confirmation round (decision 13).
pub(crate) fn release_gate() -> Arc<riffdb_commit::ControlReleaseGate> {
    Arc::clone(&host().control_plane.gate)
}

/// Reads the registration holds of the voter population: the voters, over
/// every configuration, of the control plane's applied membership.
pub(crate) type VoterPopulation =
    Arc<dyn Fn() -> Vec<riffdb_storage_api::ReplicationSourceHoldIdV1> + Send + Sync>;

/// The voter population replication health and quorum acknowledgement count
/// over (ADR-0387 decision 8): `None` without a configured control plane,
/// when every registration counts. With one, the registration holds its
/// applied membership records for its voters; none until the plane runs, so
/// a release that needs voter acknowledgements fails closed meanwhile. A
/// voter whose record carries no hold, the primary itself, acknowledges
/// nothing.
pub(crate) fn voter_population() -> Option<VoterPopulation> {
    active()?;
    let state = host();
    Some(Arc::new(move || {
        let plane = state
            .control_plane
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(std::sync::Weak::upgrade);
        plane.map_or_else(Vec::new, |plane| {
            voter_holds(&plane.applied().membership, plane.node_id())
        })
    }))
}

/// One voter configuration a release counts over (ADR-0408 decision 4):
/// the registration holds its voters' membership records carry, and whether
/// this node, the primary, is one of its voters.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct VoterConfiguration {
    pub(crate) holds: Vec<riffdb_storage_api::ReplicationSourceHoldIdV1>,
    pub(crate) primary_is_voter: bool,
}

impl VoterConfiguration {
    /// The follower acknowledgements this configuration needs for K + 1
    /// holders among its voters: the primary counts only as one of them.
    pub(crate) fn required_acknowledgements(
        &self,
        k: std::num::NonZeroU32,
    ) -> std::num::NonZeroU32 {
        k.saturating_add(u32::from(!self.primary_is_voter))
    }
}

/// Reads every voter configuration of the applied membership, each counted
/// on its own; empty until the plane runs, so a release fails closed.
pub(crate) type QuorumConfigurations = Arc<dyn Fn() -> Vec<VoterConfiguration> + Send + Sync>;

/// The configurations a quorum release counts over (ADR-0387 decision 8,
/// ADR-0408 decision 4): `None` without a configured control plane, when
/// every registration counts toward one population that includes the
/// primary.
pub(crate) fn quorum_configurations() -> Option<QuorumConfigurations> {
    active()?;
    let state = host();
    Some(Arc::new(move || {
        let Some(plane) = state
            .control_plane
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
        else {
            return Vec::new();
        };
        let membership = plane.applied().membership;
        let mut configurations = voter_configurations(&membership, plane.node_id());
        // Annex 4.4: from the start of a voter-drop barrier, the proposed
        // configuration counts too, last.
        if let Some(proposed) = state
            .control_plane
            .barrier
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            configurations.push(VoterConfiguration {
                holds: proposed
                    .iter()
                    .filter(|voter| **voter != plane.node_id())
                    .filter_map(|voter| membership.members().get(voter)?.registration_hold)
                    .filter_map(riffdb_storage_api::ReplicationSourceHoldIdV1::new)
                    .collect(),
                primary_is_voter: proposed.contains(&plane.node_id()),
            });
        }
        configurations
    }))
}

/// Starts counting `proposed` in every quorum release.
pub(crate) fn begin_barrier(proposed: std::collections::BTreeSet<ControlNodeIdV1>) {
    *host()
        .control_plane
        .barrier
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(proposed);
}

/// Stops counting the barrier's configuration.
pub(crate) fn end_barrier() {
    *host()
        .control_plane
        .barrier
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = None;
}

/// RAII guard marking a voter-membership change in flight.
#[must_use = "the membership-change guard ends when dropped"]
pub(crate) struct MembershipVoterChangeGuard(Arc<crate::seam_node_state::DatabaseSeamState>);

impl Drop for MembershipVoterChangeGuard {
    fn drop(&mut self) {
        self.0
            .control_plane
            .membership_voter_changes_in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// Marks a voter-membership change in flight until the guard drops.
pub(crate) fn enter_membership_voter_change() -> MembershipVoterChangeGuard {
    let state = host();
    state
        .control_plane
        .membership_voter_changes_in_flight
        .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    MembershipVoterChangeGuard(state)
}

pub(crate) fn note_cutover_swap_completed() {
    *host()
        .control_plane
        .last_cutover_swap_at
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(riffdb_commit::seam_ports::now());
}

pub(crate) fn last_cutover_swap_at() -> Option<riffdb_commit::seam_ports::SeamInstant> {
    *host()
        .control_plane
        .last_cutover_swap_at
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

/// Whether a voter-membership change, barrier, or joint configuration is in
/// flight on the control plane (`ADR-0380` decisions 2 and 13). Fails closed
/// (`true`) when the control plane is configured but not running.
pub(crate) fn membership_change_in_flight() -> bool {
    if !hosted() {
        return false;
    }
    let state = host();
    if state
        .control_plane
        .membership_voter_changes_in_flight
        .load(std::sync::atomic::Ordering::Acquire)
        > 0
    {
        return true;
    }
    if state
        .control_plane
        .barrier
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .is_some()
    {
        return true;
    }
    let Some(plane) = running() else {
        return true;
    };
    plane.applied().membership.configurations().len() != 1
}

/// One voter configuration's cutover counting set under a control plane
/// (`ADR-0380` decision 1): `size` is the total number of voters in the
/// configuration excluding the primary (even if one has not recorded a hold
/// yet), and `members` are their registered holds. Learners never count.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CutoverCountingSetSpec {
    pub(crate) size: usize,
    pub(crate) members: std::collections::BTreeSet<[u8; 16]>,
}

/// The cutover counting sets in effect at the primary's epoch under a control
/// plane (`ADR-0380` decision 1). `None` when the plane is not running or has
/// no voter configuration yet (fail closed).
pub(crate) fn cutover_counting_sets() -> Option<Vec<CutoverCountingSetSpec>> {
    let plane = running()?;
    let membership = plane.applied().membership;
    let me = plane.node_id();
    let to_spec = |voters: &std::collections::BTreeSet<ControlNodeIdV1>| {
        let size = voters.iter().filter(|voter| **voter != me).count();
        let members = voters
            .iter()
            .filter(|voter| **voter != me)
            .filter_map(|voter| membership.members().get(voter)?.registration_hold)
            .collect();
        CutoverCountingSetSpec { size, members }
    };
    let mut sets: Vec<CutoverCountingSetSpec> =
        membership.configurations().iter().map(to_spec).collect();
    if let Some(proposed) = host()
        .control_plane
        .barrier
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
    {
        sets.push(to_spec(proposed));
    }
    (!sets.is_empty()).then_some(sets)
}

/// The running control plane of this node, once started.
pub(crate) fn running() -> Option<Arc<ControlPlane>> {
    host()
        .control_plane
        .running
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .and_then(std::sync::Weak::upgrade)
}

/// Suppresses voluntary `hand_over_unserved` leadership transfer while this
/// node deliberately takes its database generation offline for maintenance
/// (offline contract migration, restore cutover, etc.). Drops automatically on
/// completion or failure (before quarantine).
pub(crate) fn begin_offline_maintenance() -> Option<riffdb_replication::OfflineMaintenanceGuard> {
    running().map(|plane| plane.begin_offline_maintenance())
}

/// Reads the replicated policy of this node's own applied designation at an
/// epoch: the mode and K every release under that epoch counts by (ADR-0387
/// decision 9, annex 4.8, ADR-0408 decision 4). `None` when the applied
/// latest designation is not this node's at that epoch, so a release fails
/// closed.
pub(crate) type DesignationPolicy = Arc<
    dyn Fn(
            riffdb_types::LeadershipEpochV1,
        ) -> Option<riffdb_storage_api::control_store::ControlReplicationPolicyV1>
        + Send
        + Sync,
>;

/// The policy releases count by: `None` without a configured control plane,
/// when the server configuration's mode and K govern. With one, the policy
/// the applied designation of the primary's epoch carries, never the
/// configuration's; none until the plane runs.
pub(crate) fn designation_policy() -> Option<DesignationPolicy> {
    active()?;
    let state = host();
    Some(Arc::new(move |epoch| {
        let plane = state
            .control_plane
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(std::sync::Weak::upgrade)?;
        plane
            .applied()
            .designation
            .filter(|designation| {
                designation.node_id == plane.node_id() && designation.epoch == epoch
            })
            .map(|designation| designation.policy)
    }))
}

/// Refuses, before any control store is opened, created or seeded, a
/// configuration the control plane cannot govern (`ADR-0387` decision 11,
/// `ADR-0444` decisions 1 and 4): every configured control plane must name a
/// database present in `databases`, and any database without a control plane
/// must have no `<alias>.control.redb` beside it. A store whose presence
/// cannot be read is refused as present.
pub(crate) fn check_startup(
    databases: &[crate::config::DatabaseConfig],
) -> Result<(), crate::config::ServerConfigError> {
    use crate::config::ServerConfigError;
    let node = crate::seam_node_state::current();
    let configured = node.all_databases();
    let mut configured_aliases = std::collections::BTreeSet::new();
    for (alias, db_state) in configured {
        if let Some(settings) = db_state.control_plane.settings.get() {
            if !databases
                .iter()
                .any(|database| database.alias().as_str() == settings.database)
            {
                return Err(ServerConfigError::ControlPlaneDatabase);
            }
            configured_aliases.insert(alias);
        }
    }
    for database in databases {
        if configured_aliases.contains(database.alias()) {
            continue;
        }
        let path = riffdb_storage_redb::control_store_path(database.database_path());
        if !matches!(
            std::fs::symlink_metadata(&path),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound
        ) {
            return Err(ServerConfigError::ControlStoreWithoutControlPlane {
                alias: database.alias().clone(),
            });
        }
    }
    Ok(())
}

/// Whether at least one control plane is configured on this node, running or
/// awaiting `cluster init`: the cluster listener and operator surface are served.
pub(crate) fn hosted() -> bool {
    let node = crate::seam_node_state::current();
    node.all_databases()
        .iter()
        .any(|(_, db_state)| db_state.control_plane.settings.get().is_some())
}

/// Whether a control plane is configured specifically for `alias`.
pub(crate) fn hosted_for(alias: &riffdb_types::DatabaseAlias) -> bool {
    crate::seam_node_state::get_database(alias)
        .is_some_and(|db_state| db_state.control_plane.settings.get().is_some())
}

/// Why no epoch can be designated for a promotion of this node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PromotionEpochRefusal {
    /// A control plane is configured but not running, or its applied latest
    /// designation does not name this node.
    NotDesignated,
    /// The designated (or next) epoch is not above the source's.
    NotAbove,
}

/// The epoch a promotion of this node publishes (ADR-0403 decision 8).
/// Under a control plane it is the epoch of the applied latest designation,
/// which must name this node: a committed designation is the only authority
/// for a new primary's epoch. Without one, an operator's promotion is the
/// designation, and it publishes the source's next epoch. Either way the
/// epoch must be above the source's.
pub(crate) fn promotion_epoch(
    source: riffdb_types::LeadershipEpochV1,
) -> Result<riffdb_types::LeadershipEpochV1, PromotionEpochRefusal> {
    // Any configured plane, running or not, makes the designation the only
    // authority: a node awaiting init or not yet opened fails closed.
    let target = if hosted() {
        let plane = running().ok_or(PromotionEpochRefusal::NotDesignated)?;
        let designation = plane
            .applied()
            .designation
            .filter(|designation| designation.node_id == plane.node_id())
            .ok_or(PromotionEpochRefusal::NotDesignated)?;
        designation.epoch
    } else {
        source
            .checked_next()
            .ok_or(PromotionEpochRefusal::NotAbove)?
    };
    if target <= source {
        return Err(PromotionEpochRefusal::NotAbove);
    }
    Ok(target)
}

/// The durable history of the graph the plane is bound to: the head this
/// node reports, and so the anchor its designation recorded.
pub(crate) fn bound_history() -> Option<ChangelogHistoryStateV3> {
    active()?;
    host().control_plane.graph.history()
}

/// Why a designation promotion was refused before its cutover.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DesignationRefusal {
    /// No control plane runs, or its applied state does not hold this
    /// node's latest `Fork` exactly as the evidence states it.
    NotDesignated,
    /// The persisted vote no longer maps to the designation's epoch.
    VoteMoved,
}

/// ADR-0405 decision 3: the evidence against this node's applied control
/// state. The latest applied designation must name this node, be a `Fork`
/// (or a switchover's `Continue`, ADR-0387 Amendment 2 item 3) at the
/// evidence's epoch, accepting no loss unless `cluster promote
/// --accept-loss` appended it (ADR-0387 Amendment 3 item 5: the entry records
/// it), with the evidence's anchor and
/// reports digest; `ClusterInit` must name `database_id` and the cluster id
/// must be the control store's. Current leadership is not required: the
/// committed entry is the fence.
pub(crate) fn verify_designation(
    evidence: &riffdb_storage_api::DesignationFenceEvidenceV1,
    database_id: riffdb_types::DatabaseId,
) -> Result<(), DesignationRefusal> {
    let state = host();
    let cluster_id = *state
        .control_plane
        .active
        .get()
        .ok_or(DesignationRefusal::NotDesignated)?;
    let plane = running().ok_or(DesignationRefusal::NotDesignated)?;
    let applied = plane.applied();
    let designated = applied.designation.is_some_and(|designation| {
        designation.node_id == plane.node_id()
            && designation.node_id == evidence.designee()
            // A `Fork`, or the `Continue` a switchover hands a follower
            // (ADR-0387 Amendment 2 item 3), whose promotion keeps the
            // incarnation.
            && designation.epoch == evidence.epoch()
            && designation.anchor == evidence.anchor()
            && designation.reports_digest == evidence.reports_digest()
    });
    let initialised = applied
        .cluster_init
        .is_some_and(|init| init.database_id == database_id && init.cluster_id == cluster_id);
    let continued = applied.designation.is_some_and(|designation| {
        continue_rule_holds(&designation, &applied.designation_chain, evidence.reports())
    });
    if designated && continued && initialised && evidence.cluster_id() == cluster_id {
        Ok(())
    } else {
        Err(DesignationRefusal::NotDesignated)
    }
}

/// The rules a promotion checks for a `Continue` designation, which the
/// control state machine cannot check because the entry carries only the
/// reports' digest (WP-984 review I2 and N7): a `Continue` accepts no loss,
/// and a `Continue` of another node than the previous link's designee is
/// backed by that designee's report in the evidence, stating its hand-off
/// at exactly the anchor (ADR-0387 Amendment 2 items 2 and 3). A `Fork`
/// passes; the evidence's digest already binds every report.
fn continue_rule_holds(
    designation: &riffdb_storage_api::control_store::ControlDesignatePrimaryV1,
    chain: &[riffdb_storage_api::control_store::ControlDesignationLinkV1],
    reports: &BTreeMap<
        ControlNodeIdV1,
        riffdb_storage_api::control_store::ControlReportDigestInputV1,
    >,
) -> bool {
    use riffdb_storage_api::control_store::ControlDesignationKindV1 as Kind;
    if designation.kind != Kind::Continue {
        return true;
    }
    if designation.accepted_loss {
        return false;
    }
    let previous = match chain {
        [.., previous, latest]
            if latest.epoch == designation.epoch && latest.node_id == designation.node_id =>
        {
            previous
        }
        _ => return false,
    };
    if previous.node_id == designation.node_id {
        return true;
    }
    let anchor = designation.anchor;
    reports.get(&previous.node_id).is_some_and(|report| {
        report.handed_off
            && report.leadership_epoch == anchor.leadership_epoch
            && report.transaction_sequence == anchor.transaction_sequence
            && report.history_incarnation == anchor.history_incarnation
            && report.history_hash == anchor.history_hash
    })
}

/// Holds this node's frontier reports frozen from a designation
/// promotion's second check (ADR-0405 decision 4). Dropping it serves
/// reports again; a promotion that reaches `CutoverPending` and then fails
/// keeps them frozen with [`FrozenReports::keep`], since restart completes
/// or reconciles that cutover before the plane serves a report (decision 6).
pub(crate) struct FrozenReports(Option<Arc<graph::GraphCell>>);

impl FrozenReports {
    /// Leaves reports frozen for the life of the process.
    pub(crate) fn keep(mut self) {
        self.0 = None;
    }
}

impl Drop for FrozenReports {
    fn drop(&mut self) {
        if let Some(graph) = self.0.take() {
            graph.set_reports_frozen(false);
        }
    }
}

/// Under the report lock, freezes the reports `graph` serves when the
/// persisted vote maps to exactly `epoch` (ADR-0405 decision 4). The state
/// lives on that graph cell, so it is scoped to the plane it serves.
fn freeze_reports(
    vote: &ControlVoteCell,
    graph: &Arc<graph::GraphCell>,
    epoch: riffdb_types::LeadershipEpochV1,
) -> Result<FrozenReports, DesignationRefusal> {
    vote.under_report_lock(|voted| {
        if voted != Some(epoch) {
            return Err(DesignationRefusal::VoteMoved);
        }
        graph.set_reports_frozen(true);
        Ok(FrozenReports(Some(Arc::clone(graph))))
    })
}

/// ADR-0405 decisions 3 and 4: the second check, run after the receiver
/// is closed and before `Selected`. It rechecks the evidence against the
/// applied control state, then, under the report lock, requires the
/// persisted vote to map to exactly the designation's epoch and freezes
/// reports. The lock is held only to read the cell and set that state.
pub(crate) fn freeze_for_designation(
    evidence: &riffdb_storage_api::DesignationFenceEvidenceV1,
    database_id: riffdb_types::DatabaseId,
) -> Result<FrozenReports, DesignationRefusal> {
    let checked = verify_designation(evidence, database_id).and_then(|()| {
        let vote = vote_cell().ok_or(DesignationRefusal::NotDesignated)?;
        freeze_reports(&vote, &host().control_plane.graph, evidence.epoch())
    });
    #[cfg(feature = "test-fixtures")]
    if let Err(refusal) = &checked {
        fixture::observe(&format!("second-check-refused\t{refusal:?}"));
    }
    checked
}

/// The registration holds `membership` records for its voters other than
/// `me`, whose own hold is registered only on another primary's store, in
/// node-id order; bounded by the membership's member limit.
fn voter_holds(
    membership: &riffdb_storage_api::control_store::ControlMembershipV1,
    me: ControlNodeIdV1,
) -> Vec<riffdb_storage_api::ReplicationSourceHoldIdV1> {
    let voters = membership
        .configurations()
        .iter()
        .flatten()
        .copied()
        .collect::<std::collections::BTreeSet<_>>();
    voters
        .iter()
        .filter(|voter| **voter != me)
        .filter_map(|voter| membership.members().get(voter)?.registration_hold)
        .filter_map(riffdb_storage_api::ReplicationSourceHoldIdV1::new)
        .collect()
}

/// Each configuration of `membership`, in order, with its voters' holds
/// other than `me`'s in node-id order and whether `me` is one of its voters; bounded by the
/// membership's configuration and member limits.
fn voter_configurations(
    membership: &riffdb_storage_api::control_store::ControlMembershipV1,
    me: riffdb_storage_api::control_store::ControlNodeIdV1,
) -> Vec<VoterConfiguration> {
    membership
        .configurations()
        .iter()
        .map(|voters| VoterConfiguration {
            holds: voters
                .iter()
                .filter(|voter| **voter != me)
                .filter_map(|voter| membership.members().get(voter)?.registration_hold)
                .filter_map(riffdb_storage_api::ReplicationSourceHoldIdV1::new)
                .collect(),
            primary_is_voter: voters.contains(&me),
        })
        .collect()
}

/// The application listeners' client CA bundles and server chains, which the
/// member CA must stand apart from (ADR-0393 decision 1).
fn application_tls(config: &crate::config::ServerConfig) -> material::ApplicationTls {
    use crate::config::{HttpListenerConfig, McpListenerConfig};
    let mut listeners = Vec::new();
    if let riffdb_config::ApplicationListenerConfig::DirectTls(listener) =
        config.application_listener()
    {
        listeners.push(listener);
    }
    if let Some(McpListenerConfig::DirectTls(listener)) = config.mcp_listener() {
        listeners.push(listener);
    }
    if let Some(HttpListenerConfig::DirectTls(listener)) = config.http_listener() {
        listeners.push(listener);
    }
    let mut application = material::ApplicationTls::default();
    for listener in listeners {
        let tls = listener.tls();
        application
            .server_chains
            .push(tls.certificate_chain().as_path().to_path_buf());
        if let Some(client_ca) = tls.client_ca_certificate() {
            application
                .client_cas
                .push(client_ca.as_path().to_path_buf());
        }
    }
    application
}

/// Configures this process's control plane from the public configuration,
/// `[server.replication.control_plane]` (ADR-0393 decision 12), before any
/// listener opens or store is created: the cluster listener must not share
/// an address with another listener, and the certificate material must
/// satisfy ADR-0393 decisions 1 and 2 as the files are now. A node so
/// configured holds no cluster id until `cluster init` samples one, and its
/// node id is sampled when its control store is created.
///
/// # Errors
///
/// A typed refusal with its remedy; nothing is configured.
pub(crate) fn configure(
    config: &crate::config::ServerConfig,
) -> Result<(), crate::config::ServerConfigError> {
    multi::configure_all(config)
}

/// Why a control-plane node's follower source could not be bound at start.
#[derive(Debug)]
pub(crate) enum MemberSourceError {
    /// The configuration cannot name a source, with its typed remedy.
    Config(crate::config::ServerConfigError),
    /// The local store or control store could not be read.
    Store(riffdb_storage_api::StorageError),
}

/// The member source of a primary store that the applied latest designation,
/// a `Fork` of another node, deposed (ADR-0410 Amendment 9 decisions 1 and
/// 6): its lineage from the store's history roots after recovery of
/// committed transactions only, under the maintenance owner and with no
/// primary open (Amendment 10 decision 1); its hold from the control store's
/// record of this member. The store is fenced at the designation's epoch.
/// `None` for an attached follower, a missing store or any other designation.
fn deposed_at_start(
    settings: &ControlPlaneSettings,
    database: &crate::config::DatabaseConfig,
) -> Result<Option<crate::config::FollowerSourceConfig>, MemberSourceError> {
    let store_path = database.database_path();
    match std::fs::symlink_metadata(store_path) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => {
            return Err(MemberSourceError::Store(
                riffdb_storage_api::StorageError::new(
                    riffdb_storage_api::StorageErrorKind::Unavailable,
                    None,
                ),
            ));
        }
    }
    let owner = riffdb_storage_redb::RedbMaintenanceStorage::acquire_for_startup_recovery(
        store_path,
        database.backup_root(),
    )
    .map_err(MemberSourceError::Store)?;
    let store = match owner.open_control_store() {
        Ok(store) => store,
        // No control store yet: nothing has deposed it.
        Err(error) if error.kind() == riffdb_storage_api::StorageErrorKind::InvariantViolation => {
            return Ok(None);
        }
        Err(error) => return Err(MemberSourceError::Store(error)),
    };
    let me = store.identity().node_id;
    let state = store
        .read_state_machine()
        .map_err(MemberSourceError::Store)?;
    let Some(designation) = deposing_designation(&state, me) else {
        return Ok(None);
    };
    let initial = store
        .read_initial_membership()
        .map_err(MemberSourceError::Store)?;
    let hold = state
        .membership
        .members()
        .get(&me)
        .or_else(|| initial.as_ref()?.membership.members().get(&me))
        .and_then(|record| record.registration_hold)
        .or(settings.own.registration_hold)
        .and_then(riffdb_storage_api::ReplicationSourceHoldIdV1::new);
    drop(store);
    // An attached follower is not a primary store.
    let Some(history) = owner
        .recover_primary_history_state()
        .map_err(MemberSourceError::Store)?
    else {
        return Ok(None);
    };
    let invalid = || {
        MemberSourceError::Config(crate::config::ServerConfigError::InvalidFollowerConfiguration)
    };
    let hold = hold.ok_or_else(invalid)?;
    depose(designation.epoch);
    #[cfg(feature = "test-fixtures")]
    fixture::observe(&format!(
        "deposed-at-start\t{}",
        history.tail().sequence().get()
    ));
    Ok(Some(crate::config::FollowerSourceConfig {
        tls: None,
        credential: riffdb_config::ProtectedFilePath::new(settings.credential_file.clone())
            .map_err(|_| invalid())?,
        database: database.alias().clone(),
        lineage: history.lineage(),
        hold,
    }))
}

/// Whether `database`'s store exists and is an attached follower, read under
/// the maintenance owner after recovery of committed transactions only.
fn holds_attached_follower(
    database: &crate::config::DatabaseConfig,
) -> Result<bool, MemberSourceError> {
    let store_path = database.database_path();
    match std::fs::symlink_metadata(store_path) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(_) => {
            return Err(MemberSourceError::Store(
                riffdb_storage_api::StorageError::new(
                    riffdb_storage_api::StorageErrorKind::Unavailable,
                    None,
                ),
            ));
        }
    }
    let owner = riffdb_storage_redb::RedbMaintenanceStorage::acquire_for_startup_recovery(
        store_path,
        database.backup_root(),
    )
    .map_err(MemberSourceError::Store)?;
    Ok(owner
        .read_attached_follower_history_state()
        .map_err(MemberSourceError::Store)?
        .is_some())
}

/// Binds the follower source of a node whose control plane the public
/// configuration names, before any role starts (ADR-0414 decision 4(f) and
/// Amendments 1 and 2). Such a node configures no source: it streams under
/// its own registration hold, with the plane's credential, from the member
/// the plane designates, resolved at each stream (`designee_endpoint`). A
/// node that holds a store names its store's lineage; an empty directory
/// names the lineage its join file carries, at epoch 1, and adopts the
/// manifest fence's lineage (ADR-0403 decision 6). A primary, and a node
/// whose plane the fixture environment configured, are left as they are.
pub(crate) fn bind_member_source(
    config: &mut crate::config::ServerConfig,
) -> Result<(), MemberSourceError> {
    let node = crate::seam_node_state::current();
    let databases = node.all_databases();
    let is_single_database = config.databases().len() == 1;
    for (alias, db_state) in databases {
        let Some(settings) = db_state.control_plane.settings.get().cloned() else {
            continue;
        };
        let _scope = crate::seam_node_state::enter_database(alias);
        bind_member_source_for_database(config, &settings, is_single_database)?;
    }
    Ok(())
}

fn bind_member_source_for_database(
    config: &mut crate::config::ServerConfig,
    settings: &ControlPlaneSettings,
    is_single_database: bool,
) -> Result<(), MemberSourceError> {
    use crate::config::{ControlPlaneJoinRefusal as Refusal, ServerConfigError, ServerMode};
    let follower_mode = config.mode() == ServerMode::Follower;
    // The plane's settings name its database, whether its configuration
    // came from the document or, in a fixture, from the environment.
    let Some(database) = config
        .databases_mut()
        .iter_mut()
        .find(|database| database.alias().as_str() == settings.database)
    else {
        return Ok(());
    };
    // An attached-follower role state (a demotion) already names the store's
    // lineage and hold; otherwise only a follower start (or a per-database
    // join_file in multi-database mode) binds a source.
    let bound = database
        .follower()
        .map(|source| (source.lineage, source.hold));
    if bound.is_none() && !follower_mode && (is_single_database || !settings.joins_from_file) {
        // A primary store a `Fork` of another node deposed starts no
        // primary: its follower start probes that designee over the closed
        // store (ADR-0410 Amendment 9 decision 1, Amendment 10 decision 1).
        if let Some(source) = deposed_at_start(settings, database)? {
            database.set_follower_override(Some(source));
            if is_single_database {
                config.set_mode_override(ServerMode::Follower);
            }
            return Ok(());
        }
        // The store a deposed primary was converted or rebuilt into is an
        // attached follower: restarted, it starts as the member it became,
        // its source bound below as any member's, never as the primary its
        // configuration names (Amendment 9 decisions 3, 4 and 6). Any other
        // store starts as its configuration says.
        if !holds_attached_follower(database)? {
            return Ok(());
        }
    }
    // A join file that could not be read for this node is the reason no
    // source can be named; its refusal carries the remedy.
    let invalid = || {
        MemberSourceError::Config(settings.join_refusal.map_or(
            ServerConfigError::InvalidFollowerConfiguration,
            ServerConfigError::ControlPlaneJoin,
        ))
    };
    let store_path = database.database_path().to_path_buf();
    let exists = match std::fs::symlink_metadata(&store_path) {
        Ok(_) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(_) => return Err(invalid()),
    };
    // What the local stores say: the follower store's lineage, and the
    // control store's record of this node's hold.
    let mut local_lineage = None;
    let mut designated_primary = None;
    let mut own_hold = settings.own.registration_hold;
    let mut designated_lineage = None;
    if exists || bound.is_none() {
        let mut owner = riffdb_storage_redb::RedbMaintenanceStorage::acquire_for_startup_recovery(
            &store_path,
            database.backup_root(),
        )
        .map_err(MemberSourceError::Store)?;
        if exists {
            match owner
                .read_attached_follower_history_state()
                .map_err(MemberSourceError::Store)?
            {
                Some(history) => {
                    // An attached follower holding a committed promotion's
                    // receipt was a deposed primary converted or rebuilt
                    // (ADR-0410 Amendment 9 decisions 3 and 4) by a process
                    // killed before it retired the primary's sidecars and
                    // receipts; they are retired now, idempotently.
                    let converted = owner.promotion_receipts().is_ok_and(|receipts| {
                        receipts.receipts().iter().any(|receipt| {
                            matches!(
                                receipt.phase(),
                                riffdb_storage_api::ReplicationPromotionPhaseV1::CutoverCommitted
                                    | riffdb_storage_api::ReplicationPromotionPhaseV1::Validated
                                    | riffdb_storage_api::ReplicationPromotionPhaseV1::Succeeded
                            )
                        })
                    });
                    // A conversion killed before that retirement left its
                    // marker (Amendment 9 decision 3), whatever receipts the
                    // primary held.
                    let marker = crate::replication_role_state::conversion_marker_path(
                        &store_path,
                        database.alias(),
                    );
                    if converted || marker.exists() {
                        owner
                            .finalize_demoted_follower_post_commit_cleanup()
                            .map_err(MemberSourceError::Store)?;
                        crate::replication_role_state::remove_conversion_marker(
                            &store_path,
                            database.alias(),
                        )
                        .map_err(|_| {
                            MemberSourceError::Store(riffdb_storage_api::StorageError::new(
                                riffdb_storage_api::StorageErrorKind::Unavailable,
                                None,
                            ))
                        })?;
                    }
                    local_lineage = Some(history.lineage());
                }
                // A primary store: one its designation promoted (ADR-0405
                // decision 6) is this member's own; any other may hold
                // writes outside the cluster.
                None => {
                    let receipts = owner
                        .promotion_receipts()
                        .map_err(MemberSourceError::Store)?;
                    designated_primary = Some(
                        receipts
                            .receipts()
                            .iter()
                            .any(|receipt| receipt.request().is_designation()),
                    );
                }
            }
        }
        match owner.open_control_store() {
            Ok(store) => {
                let me = store.identity().node_id;
                let state = store
                    .read_state_machine()
                    .map_err(MemberSourceError::Store)?;
                let initial = store
                    .read_initial_membership()
                    .map_err(MemberSourceError::Store)?;
                let record = state
                    .membership
                    .members()
                    .get(&me)
                    .or_else(|| initial.as_ref()?.membership.members().get(&me));
                if let Some(record) = record {
                    own_hold = own_hold.or(record.registration_hold);
                }
                // A member whose store is missing bootstraps naming its
                // applied designation's anchor incarnation: for a `Fork` the
                // predecessor the source's minting fact names (ADR-0410
                // Amendments 3 and 4 decision 3). The source decides whether
                // it may.
                if let (Some(init), Some(designation)) = (state.cluster_init, state.designation) {
                    designated_lineage =
                        Some((init.database_id, designation.anchor.history_incarnation));
                }
            }
            // No control store yet: the join file names everything.
            Err(error)
                if error.kind() == riffdb_storage_api::StorageErrorKind::InvariantViolation => {}
            Err(error) => return Err(MemberSourceError::Store(error)),
        }
    }
    // A designation's primary store starts as the primary it promoted, its
    // recovery completing that promotion with no source (ADR-0405 decision
    // 6), so it binds none.
    match designated_primary {
        Some(true) if bound.is_none() => return Ok(()),
        Some(false) if bound.is_none() => {
            return Err(MemberSourceError::Config(
                ServerConfigError::ControlPlaneJoin(Refusal::JoinWithPrimaryStore),
            ));
        }
        _ => {}
    }
    let (lineage, hold) = match bound {
        Some(bound) => bound,
        None => {
            let lineage = match local_lineage {
                Some(lineage) => lineage,
                None => {
                    // The applied designation's, when the control store
                    // holds one; otherwise the join file's (Amendment 4
                    // decision 3).
                    let (database_id, history_incarnation) =
                        match (designated_lineage, settings.first_bootstrap) {
                            (Some(designated), _) => designated,
                            (None, Some(first)) => (
                                riffdb_types::DatabaseId::from_bytes(first.database_id)
                                    .map_err(|_| invalid())?,
                                first.history_incarnation,
                            ),
                            (None, None) => return Err(invalid()),
                        };
                    riffdb_storage_api::ChangelogLineageV3::new_with_catalog(
                        database_id,
                        history_incarnation,
                        riffdb_types::LeadershipEpochV1::new(1).ok_or_else(invalid)?,
                        riffdb_storage_redb::replication_catalog_digest(),
                    )
                    .map_err(|_| invalid())?
                }
            };
            let hold = own_hold
                .and_then(riffdb_storage_api::ReplicationSourceHoldIdV1::new)
                .ok_or_else(invalid)?;
            (lineage, hold)
        }
    };
    // No configured transport: each stream opens to the member the plane
    // designates (`daemon_follower::DesigneePeer`).
    let source = crate::config::FollowerSourceConfig {
        tls: None,
        credential: riffdb_config::ProtectedFilePath::new(settings.credential_file.clone())
            .map_err(|_| invalid())?,
        database: database.alias().clone(),
        lineage,
        hold,
    };
    database.set_follower_override(Some(source));
    if is_single_database {
        config.set_mode_override(ServerMode::Follower);
    }
    Ok(())
}

/// The follower's answer from a `Fork` designee (ADR-0410 decisions 2 and 3,
/// Amendment 5 decision 3): a crossing, requested by its receiver when the
/// designee sent its anchor alone, or a rebuild, requested when the designee
/// answered `BEHIND_FORK_ANCHOR`. Either is taken by the next start of its
/// follower generation before it reopens the store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ForkCrossing {
    Idle,
    /// The designee sent its anchor alone: the next start crosses it in
    /// place.
    Requested,
    /// The designee answered `BEHIND_FORK_ANCHOR`: each start rebuilds the
    /// store from the designee until the rebuilt store is swapped in.
    Rebuild,
    /// The designee answered `TRUNCATE_SUFFIX` after committing a durable
    /// `DiscardSuffix` receipt (ADR-0410 Amendment 8 decision 5): each start
    /// persists a sibling suffix intent and rebuilds the store under that
    /// receipt until the rebuilt store is swapped in.
    TruncateSuffix,
    /// The designee refused the crossing as foreign, or the rebuild found the
    /// store holding a frame past its fork point, which only suffix
    /// truncation may remove (CPC-029): nothing more is requested, and the
    /// store is kept.
    Refused,
}

/// Requests a `Fork` crossing at the next start of the follower generation.
/// False, and nothing is requested, once a crossing or rebuild was refused;
/// a pending rebuild stays one.
pub(crate) fn request_fork_crossing() -> bool {
    let host = host();
    let mut state = host
        .control_plane
        .fork_crossing
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    match *state {
        ForkCrossing::Refused => false,
        ForkCrossing::Rebuild | ForkCrossing::TruncateSuffix => true,
        ForkCrossing::Idle | ForkCrossing::Requested => {
            *state = ForkCrossing::Requested;
            true
        }
    }
}

/// Requests a rebuild from the designee at the next start of the follower
/// generation (ADR-0410 Amendment 5 decision 3), unless one was refused.
pub(crate) fn request_rebuild() {
    let host = host();
    let mut state = host
        .control_plane
        .fork_crossing
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if *state != ForkCrossing::Refused {
        *state = ForkCrossing::Rebuild;
    }
}

/// Requests a suffix-truncation sibling rebuild from the designee at the next
/// start of the follower generation (ADR-0410 Amendment 8 decision 5), unless
/// a crossing or rebuild was refused.
pub(crate) fn request_suffix_truncation() {
    let host = host();
    let mut state = host
        .control_plane
        .fork_crossing
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if *state != ForkCrossing::Refused {
        *state = ForkCrossing::TruncateSuffix;
    }
}

/// Whether a follower generation's receiver ended to cross a `Fork` or to
/// rebuild its store.
pub(crate) fn fork_crossing_requested() -> bool {
    matches!(
        *host()
            .control_plane
            .fork_crossing
            .lock()
            .unwrap_or_else(PoisonError::into_inner),
        ForkCrossing::Requested | ForkCrossing::Rebuild | ForkCrossing::TruncateSuffix
    )
}

/// Takes a requested crossing for the start that will attempt it.
pub(crate) fn take_fork_crossing() -> bool {
    let host = host();
    let mut state = host
        .control_plane
        .fork_crossing
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let requested = *state == ForkCrossing::Requested;
    if requested {
        *state = ForkCrossing::Idle;
    }
    requested
}

/// The designee's answer to a taken crossing (ADR-0410 Amendment 5 decision
/// 3).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CrossingOutcome {
    /// The anchor was installed.
    Crossed,
    /// `BEHIND_FORK_ANCHOR`: this and every later start rebuilds the store
    /// until it is swapped in.
    Behind,
    /// `FOREIGN_LINEAGE`, or an anchor this store cannot cross: terminal,
    /// with the store kept.
    Foreign,
    /// `UNAVAILABLE`, a typed refusal or the transport's: nothing is decided,
    /// and the next anchor sent alone requests the crossing again.
    Unavailable,
}

/// Records a taken crossing's outcome.
pub(crate) fn fork_crossing_done(outcome: CrossingOutcome) {
    *host()
        .control_plane
        .fork_crossing
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = match outcome {
        CrossingOutcome::Behind => ForkCrossing::Rebuild,
        CrossingOutcome::Foreign => ForkCrossing::Refused,
        CrossingOutcome::Crossed | CrossingOutcome::Unavailable => ForkCrossing::Idle,
    };
}

/// Whether this start rebuilds its store from the designee (ADR-0410
/// decision 3) instead of reopening it.
pub(crate) fn rebuild_pending() -> bool {
    matches!(
        *host()
            .control_plane
            .fork_crossing
            .lock()
            .unwrap_or_else(PoisonError::into_inner),
        ForkCrossing::Rebuild | ForkCrossing::TruncateSuffix
    )
}

/// Whether the pending rebuild is a suffix-truncation rebuild authorized by
/// a designee's `TRUNCATE_SUFFIX` refusal (ADR-0410 Amendment 8 decision 5).
pub(crate) fn suffix_truncation_pending() -> bool {
    *host()
        .control_plane
        .fork_crossing
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        == ForkCrossing::TruncateSuffix
}

/// Records a rebuild's outcome: swapped in (`Some(true)`), refused because
/// the store is not a prefix of the designee's history (`Some(false)`),
/// which is terminal, or not completed (`None`), which the next start
/// resumes.
pub(crate) fn rebuild_done(rebuilt: Option<bool>) {
    let host = host();
    let mut state = host
        .control_plane
        .fork_crossing
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    *state = match rebuilt {
        Some(true) => ForkCrossing::Idle,
        Some(false) => ForkCrossing::Refused,
        None if *state == ForkCrossing::TruncateSuffix => ForkCrossing::TruncateSuffix,
        None => ForkCrossing::Rebuild,
    };
}

/// Fences this node's primary store at `epoch`, the designation of
/// another node that deposed it: the store's receipt owner then refuses
/// every receipt of its own below that epoch, as a vote that maps there does
/// (ADR-0408 decision 7, ADR-0410 Amendment 10 decision 1).
pub(crate) fn depose(epoch: riffdb_types::LeadershipEpochV1) {
    host()
        .control_plane
        .deposed_epoch
        .fetch_max(epoch.get(), std::sync::atomic::Ordering::SeqCst);
}

/// Records that a deposed primary's graph is closing for its follower start.
pub(crate) fn deposed_closed() {
    host()
        .control_plane
        .deposed
        .store(true, std::sync::atomic::Ordering::SeqCst);
}

/// Whether a deposed primary's graph closed to start its follower runtime.
pub(crate) fn deposed_restart_pending() -> bool {
    host()
        .control_plane
        .deposed
        .load(std::sync::atomic::Ordering::SeqCst)
}

/// Whether this node's primary store has been deposed (either closing for
/// follower restart or permanently fenced at a successor epoch).
pub(crate) fn is_deposed() -> bool {
    let state = host();
    state
        .control_plane
        .deposed
        .load(std::sync::atomic::Ordering::SeqCst)
        || state
            .control_plane
            .deposed_epoch
            .load(std::sync::atomic::Ordering::SeqCst)
            != 0
}

/// Takes the deposed primary's pending follower start.
pub(crate) fn take_deposed_restart() -> bool {
    host()
        .control_plane
        .deposed
        .swap(false, std::sync::atomic::Ordering::SeqCst)
}

/// What deposed this node: the latest applied designation names another
/// node, whose current run of designations in the chain began at an anchor
/// (`registrations::tenure_anchor`): its own `Fork`, or its switchover
/// `Continue` after another node's designation (ADR-0387 Amendment 2 item
/// 6, ADR-0410 Amendment 9 decision 1). `epoch` is the latest designation's;
/// `anchor` is the first designation of that run: a `Fork`'s fork point T,
/// or a switchover's `S_handoff`. A designee that restarts and continues
/// keeps deposing this node at the same anchor. `None` when this node is
/// designated, or no such run is in the bounded chain.
#[derive(Clone, Copy)]
struct Deposing {
    epoch: riffdb_types::LeadershipEpochV1,
    anchor: riffdb_storage_api::control_store::ControlDesignationAnchorV1,
    kind: riffdb_storage_api::control_store::ControlDesignationKindV1,
}

fn deposing_designation(
    state: &riffdb_storage_api::control_store::ControlStateMachineV1,
    me: ControlNodeIdV1,
) -> Option<Deposing> {
    let latest = state
        .designation
        .filter(|designation| designation.node_id != me)?;
    let start = registrations::tenure_anchor(&state.designation_chain, latest.node_id)?;
    Some(Deposing {
        epoch: latest.epoch,
        anchor: start.anchor,
        kind: start.kind,
    })
}

/// Test fixtures only: holds a primary store's start before its primary
/// open (`RIFFDB_TEST_HOLD_PRIMARY_OPEN_UNTIL_DEPOSED`) until this node's
/// control plane has durably applied a `Fork` of another node, then exits.
/// Restarted, the node is deposed at start and runs no primary open, so its
/// tail stays where it stopped (ADR-0410 Amendment 9 decision 1, Amendment
/// 10 decision 1). Without the variable nothing changes.
#[cfg(feature = "test-fixtures")]
pub(crate) async fn hold_primary_open_until_deposed() {
    if std::env::var_os("RIFFDB_TEST_HOLD_PRIMARY_OPEN_UNTIL_DEPOSED").is_none() || !hosted() {
        return;
    }
    start_held();
    loop {
        let deposed = running().is_some_and(|plane| {
            let me = plane.node_id();
            let store = host()
                .control_plane
                .store
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            store
                .and_then(|store| store.read_state_machine().ok())
                .and_then(|state| deposing_designation(&state, me))
                .is_some()
        });
        if deposed {
            fixture::observe("primary-open-held\tdeposed");
            std::process::exit(0);
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// The applied `Fork` designation's anchor incarnation, fork point sequence,
/// and fork point history hash together with this node's id, or `None` until
/// the plane runs with a `Fork` designation naming another node (ADR-0410
/// Amendment 8 decision 5).
pub(crate) fn applied_fork_anchor() -> Option<(
    std::num::NonZeroU64,
    u64,
    riffdb_storage_api::ChangelogTransactionSequence,
    [u8; 32],
)> {
    let plane = running()?;
    let me = plane.node_id();
    let applied = plane.applied();
    let designation = deposing_designation(&applied, me);
    #[cfg(feature = "test-fixtures")]
    if designation.is_none() {
        fixture::observe(&format!(
            "deposed-fork-point-chain\t{:?}\t{:?}",
            applied.designation.map(|latest| (
                latest.node_id.get(),
                latest.kind,
                latest.epoch.get()
            )),
            applied
                .designation_chain
                .iter()
                .map(|link| (link.node_id.get(), link.kind, link.epoch.get()))
                .collect::<Vec<_>>()
        ));
    }
    // A switchover discards nothing: only a `Fork` has a fork point.
    let designation = designation.filter(|designation| {
        designation.kind == riffdb_storage_api::control_store::ControlDesignationKindV1::Fork
    })?;
    Some((
        std::num::NonZeroU64::new(me.get())?,
        designation.anchor.history_incarnation,
        riffdb_storage_api::ChangelogTransactionSequence::new(
            designation.anchor.transaction_sequence,
        )?,
        designation.anchor.history_hash,
    ))
}

/// The receipt key's inputs this node computes from its own state on
/// `TRUNCATE_SUFFIX` (ADR-0410 Amendment 8 decision 5): its node id, and the
/// fork point T, sequence and history hash, from its applied `Fork`
/// designation's anchor. `None` until the plane runs with such a
/// designation.
pub(crate) fn deposed_fork_point() -> Option<(
    std::num::NonZeroU64,
    riffdb_storage_api::ChangelogTransactionSequence,
    [u8; 32],
)> {
    let (node, _incarnation, sequence, hash) = applied_fork_anchor()?;
    Some((node, sequence, hash))
}

/// When this node serves a primary graph and its applied latest designation
/// is a `Fork` of another node, the member source its follower start probes
/// that designee with (ADR-0410 Amendment 9 decisions 1 and 6): the hold
/// comes from the control store's record of this member, never from
/// configuration; the lineage, which the start reads again from the closed
/// store's history roots, from the graph's. It fences the store at the
/// designation's epoch first, so the graph writes no history frame from here
/// to its close, which records no clean close (Amendment 10 decision 1).
/// `None` otherwise; a designation of this node ends it.
pub(crate) fn deposed_source(
    alias: &riffdb_types::DatabaseAlias,
) -> Option<(
    crate::config::FollowerSourceConfig,
    riffdb_types::LeadershipEpochV1,
)> {
    let settings = host().control_plane.settings.get().cloned()?;
    if settings.database != alias.as_str() || deposed_restart_pending() {
        return None;
    }
    let plane = running()?;
    let applied = plane.applied();
    let me = plane.node_id();
    let designation = deposing_designation(&applied, me)?;
    // Only a primary graph steps; a follower's has no stepper.
    host().control_plane.graph.stepper()?;
    depose(designation.epoch);
    let history = host().control_plane.graph.history()?;
    let hold = applied
        .membership
        .members()
        .get(&me)
        .and_then(|record| record.registration_hold)
        .or(settings.own.registration_hold)
        .and_then(riffdb_storage_api::ReplicationSourceHoldIdV1::new)?;
    Some((
        crate::config::FollowerSourceConfig {
            tls: None,
            credential: riffdb_config::ProtectedFilePath::new(settings.credential_file.clone())
                .ok()?,
            database: alias.clone(),
            lineage: history.lineage(),
            hold,
        },
        designation.epoch,
    ))
}

/// Whether this node starts from its join file into an empty directory:
/// its first bootstrap names the file's designee and lineage, so a refusal
/// of that lineage or that source means the file is stale (ADR-0414
/// Amendments 1 to 3).
pub(crate) fn first_bootstrap_from_join_file() -> bool {
    host()
        .control_plane
        .settings
        .get()
        .is_some_and(|settings| settings.first_bootstrap.is_some())
}

/// The endpoints an empty joiner opens to in one round before its first
/// bootstrap (ADR-0410 Amendment 4 decision 4): the member the previous
/// round's agreeing hints named when its join file records it (Amendment 7
/// decision 4), else the designee [`designee_endpoint`] names, then every
/// other member its join file records, in node id order, never itself; at
/// most `MAX_CONTROL_MEMBERS_V1 - 1` opens.
pub(crate) fn bootstrap_round(hinted: Option<std::num::NonZeroU64>) -> Vec<String> {
    let Some(settings) = host().control_plane.settings.get().cloned() else {
        return Vec::new();
    };
    let first = hinted
        .and_then(|hinted| {
            let initial = settings.initial.as_ref()?;
            initial
                .membership
                .members()
                .iter()
                .find(|(id, _)| id.get() == hinted.get())
                .map(|(_, member)| member)
                .filter(|member| {
                    member.tls_identity != settings.own.tls_identity
                        && member.endpoint != settings.own.endpoint
                })
                .map(|member| member.endpoint.clone())
        })
        .or_else(designee_endpoint);
    let mut round: Vec<String> = first.into_iter().collect();
    if let Some(initial) = settings.initial.as_ref() {
        // Node id order: the membership map's own order.
        for member in initial.membership.members().values() {
            if member.tls_identity == settings.own.tls_identity
                || member.endpoint == settings.own.endpoint
                || round.contains(&member.endpoint)
            {
                continue;
            }
            round.push(member.endpoint.clone());
        }
    }
    round
}

/// Whether this node may answer member streams (ADR-0410 Amendment 5
/// decision 1). A `Fork` designee, one whose latest applied designation
/// names it in a run of its own designations begun by a `Fork`, is ready at
/// its designated epoch E once its promotion has succeeded and it has
/// registered every member and learner at E: `Ok(Some(E))`, and the caller
/// also requires its published lineage to be at E. Before that it is not
/// ready (`Err`), and answers every member stream `UNAVAILABLE`. Any other
/// node, or one whose plane does not run, is not gated (`Ok(None)`).
/// Whether this node's join file records a member with node id `node`
/// (ADR-0410 Amendment 7 decision 4).
pub(crate) fn join_file_records(node: std::num::NonZeroU64) -> bool {
    host()
        .control_plane
        .settings
        .get()
        .and_then(|settings| settings.initial.as_ref())
        .is_some_and(|initial| {
            initial
                .membership
                .members()
                .keys()
                .any(|id| id.get() == node.get())
        })
}

/// Whether the applied membership of the running plane records `hold` as
/// the registration hold of a member or learner other than this node: a
/// stream naming it is a member's stream, served only once the source holds
/// its registration (ADR-0410 Amendment 3 decision 6, CPC-024). `false`
/// without a running plane.
pub(crate) fn records_member_hold(hold: riffdb_storage_api::ReplicationSourceHoldIdV1) -> bool {
    let Some(plane) = running() else {
        return false;
    };
    registrations::member_holds(&plane.applied().membership, plane.node_id()).contains(&hold)
}

pub(crate) fn fork_designee_readiness() -> Result<Option<riffdb_types::LeadershipEpochV1>, ()> {
    let Some(plane) = running() else {
        return Ok(None);
    };
    let applied = plane.applied();
    let me = plane.node_id();
    let Some(designation) = applied
        .designation
        .filter(|designation| designation.node_id == me)
    else {
        return Ok(None);
    };
    // ADR-0414 Amendment 4 decision 2: a designee that does not know its
    // term's leader, or has not applied that term's designation, serves no
    // member stream.
    if !plane.designation_view_current() {
        return Err(());
    }
    if registrations::tenure_anchor(&applied.designation_chain, me).is_none() {
        return Ok(None);
    }
    if registrations::registered_at(designation.epoch) {
        Ok(Some(designation.epoch))
    } else {
        Err(())
    }
}

/// The member whose registration hold a follower open past the fork point
/// names, and whether its suffix may be truncated automatically (ADR-0410
/// Amendment 8 decision 2): the applied membership records `hold` for a
/// member other than this node, so the transport bound the stream to that
/// member on the cluster listener (ADR-0393 decision 8), and the second value
/// is whether every designation governing an epoch from `fork_epoch` through
/// `open_epoch` is retained in the applied chain (`MAX_DESIGNATION_CHAIN_V1`)
/// and carries quorum mode (annex 4.8). When it is not, only an outstanding
/// accepted-loss permission covers the member (decision 10.3), which the
/// receipt's transaction consults and consumes; without one the answer is
/// `HISTORY_DIVERGED`. `None` is `HISTORY_DIVERGED` outright. One bounded
/// walk of the chain.
pub(crate) fn suffix_member(
    hold: riffdb_storage_api::ReplicationSourceHoldIdV1,
    fork_epoch: riffdb_types::LeadershipEpochV1,
    open_epoch: riffdb_types::LeadershipEpochV1,
) -> Option<(ControlNodeIdV1, bool)> {
    use riffdb_storage_api::control_store::ControlAcknowledgementModeV1 as Mode;
    let plane = running()?;
    let applied = plane.applied();
    let me = plane.node_id();
    let (node, _) =
        applied.membership.members().iter().find(|(id, record)| {
            **id != me && record.registration_hold == Some(*hold.as_bytes())
        })?;
    let chain = &applied.designation_chain;
    let last = open_epoch.max(fork_epoch);
    // The designation governing T's epoch must be retained: the latest link
    // at or below it.
    let quorum = chain
        .iter()
        .rev()
        .find(|link| link.epoch <= fork_epoch)
        .is_some_and(|governing| {
            std::iter::once(governing)
                .chain(
                    chain
                        .iter()
                        .filter(|link| link.epoch > fork_epoch && link.epoch <= last),
                )
                .all(|link| link.policy.mode == Mode::Quorum)
        });
    Some((*node, quorum))
}

/// The currently applied control-plane designee `(node_id, epoch)`, or `None`
/// without a running control plane or before any designation is applied.
/// Follower streams compare this against the designee they opened to so a
/// half-open TCP stream to a paused or silently partitioned former primary is
/// dropped and re-targeted promptly when a new primary is designated.
pub(crate) fn designee_identity() -> Option<(
    riffdb_storage_api::control_store::ControlNodeIdV1,
    riffdb_types::LeadershipEpochV1,
)> {
    let plane = running()?;
    let applied = plane.applied();
    applied
        .designation
        .map(|designation| (designation.node_id, designation.epoch))
}

/// The cluster listener endpoint of the member this node streams from: the
/// latest designation applied by the running plane or, before it runs, by
/// the opened control store (ADR-0387 decision 10, ADR-0414 decision 4(f));
/// before any designation is applied, the designee the join file names
/// (Amendment 1). `None` when none is known or this node is the designee, so
/// the stream is unavailable for now and retried.
pub(crate) fn designee_endpoint() -> Option<String> {
    let settings = host().control_plane.settings.get().cloned()?;
    let (me, designated, membership) = match running() {
        Some(plane) => {
            let applied = plane.applied();
            (
                Some(plane.node_id()),
                applied.designation.map(|designation| designation.node_id),
                Some(applied.membership),
            )
        }
        None => match host()
            .control_plane
            .store
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            Some(store) => {
                let state = store.read_state_machine().ok()?;
                (
                    Some(store.identity().node_id),
                    state.designation.map(|designation| designation.node_id),
                    (state.membership_log_id.is_some()).then_some(state.membership),
                )
            }
            None => (None, None, None),
        },
    };
    let designee = designated.or_else(|| settings.first_bootstrap.map(|first| first.designee))?;
    if Some(designee) == me {
        return None;
    }
    membership
        .as_ref()
        .and_then(|membership| membership.members().get(&designee))
        .or_else(|| {
            settings
                .initial
                .as_ref()?
                .membership
                .members()
                .get(&designee)
        })
        .map(|member| member.endpoint.clone())
}

/// The joiner's and every member's start checks (ADR-0414 decisions 4 and
/// 5, annex 4.5), before anything is created: a join marker without a
/// store, or of another identity than the store; a store holding no seed,
/// initial or applied membership; and, for a node joining from its
/// `join_file` that has not yet applied a membership recording it, a file
/// that could not be read for it, a store of another identity than the
/// file, and a first start that is not a follower's.
fn check_join(
    owner: &riffdb_storage_redb::RedbMaintenanceStorage,
    settings: &ControlPlaneSettings,
    existing: Option<&riffdb_storage_redb::RedbControlStore>,
    follower: bool,
    opened_tail: Option<(u64, u64)>,
) -> Result<(), ControlPlaneStartError> {
    use crate::config::{ControlPlaneJoinRefusal as Refusal, ServerConfigError};
    let refuse = |refusal| {
        Err(ControlPlaneStartError::Config(
            ServerConfigError::ControlPlaneJoin(refusal),
        ))
    };
    // ADR-0387 Amendment 10 item 1: durable rollback quarantine refuses start
    // immediately even offline.
    if owner.read_control_rollback_quarantine()?.is_some() {
        return refuse(Refusal::ControlRollbackDetected);
    }
    let rollback_marker = owner.read_control_rollback_marker()?;
    let marker = owner.read_control_join_marker()?;
    let Some(store) = existing else {
        if marker.is_some() {
            return refuse(Refusal::JoinMarkerWithoutStore);
        }
        if rollback_marker.is_some() {
            return refuse(Refusal::ControlRollbackDetected);
        }
        if settings.joins_from_file {
            if let Some(refusal) = settings.join_refusal {
                return refuse(refusal);
            }
            // Decision 4(b): a primary store may hold writes outside the
            // cluster; a joiner starts as a follower.
            if !follower {
                return refuse(Refusal::JoinWithPrimaryStore);
            }
        }
        return Ok(());
    };
    let identity = store.identity();
    if marker.is_some_and(|marker| marker != identity) {
        return refuse(Refusal::JoinOfAnotherIdentity);
    }
    let store_counter = store.read_rollback_counter()?;
    if let Some(rollback) = rollback_marker {
        if rollback.identity != identity || rollback.counter > store_counter {
            return refuse(Refusal::ControlRollbackDetected);
        }
        if rollback.max_acked_epoch > 0 {
            let local_tail = read_local_durable_tail(owner, opened_tail);
            if (rollback.max_acked_epoch, rollback.max_acked_sequence) > local_tail {
                return refuse(Refusal::ControlRollbackDetected);
            }
        }
    }
    let state = store.read_state_machine()?;
    let initial = store.read_initial_membership()?;
    if store.log_state()?.last.is_none() && state.membership_log_id.is_none() && initial.is_none() {
        return refuse(Refusal::ControlStoreWithoutMembership);
    }
    let governs = state.membership_log_id.is_some()
        && state.membership.members().contains_key(&identity.node_id);
    if settings.joins_from_file && !governs {
        if let Some(refusal) = settings.join_refusal {
            return refuse(refusal);
        }
        let from_file = settings
            .initial
            .as_ref()
            .map(|initial| initial.cluster_id)
            .zip(
                settings
                    .node_entropy
                    .and_then(ControlNodeEntropyV1::node_id),
            );
        if from_file != Some((identity.cluster_id, identity.node_id)) {
            return refuse(Refusal::JoinOfAnotherIdentity);
        }
    }
    Ok(())
}

/// Configures this node's control plane; only the first call for that database takes effect.
#[cfg(feature = "test-fixtures")]
pub(crate) fn install(settings: ControlPlaneSettings) -> bool {
    let listener = ClusterListenerMaterial::from_settings(&settings);
    let node = crate::seam_node_state::current();
    {
        let mut slot = node
            .cluster_listener
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if slot.is_none() {
            *slot = Some(Arc::new(listener));
        }
    }
    let db_state = match riffdb_types::DatabaseAlias::new(settings.database.clone()) {
        Ok(alias) => node.for_database(&alias),
        Err(_) => host(),
    };
    db_state
        .control_plane
        .settings
        .set(Arc::new(settings))
        .is_ok()
}

fn advance_external_acked_tail_for(
    state: &crate::seam_node_state::DatabaseSeamState,
    epoch: u64,
    sequence: u64,
) {
    let writer = state
        .control_plane
        .rollback_writer
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    if let Some((identity, writer)) = writer {
        let _ = writer.advance_acked_tail(identity, epoch, sequence);
    }
}

fn write_external_quarantine_for(
    state: &crate::seam_node_state::DatabaseSeamState,
    quarantine: riffdb_storage_api::control_store::ControlRollbackQuarantineV1,
) {
    let writer = state
        .control_plane
        .rollback_writer
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    if let Some((_, writer)) = writer {
        let _ = writer.write_quarantine(quarantine);
    }
}

/// Opens, or on first start creates and seeds, the node's control store
/// through the exclusive maintenance owner, when a control plane is
/// configured. The store lives as long as the owner. A configured control
/// plane governs exactly one database, so a second database is refused.
pub(crate) fn open_store(
    owner: &riffdb_storage_redb::RedbMaintenanceStorage,
    replication: &crate::config::ReplicationQuorumConfig,
    follower: bool,
    opened_tail: Option<(u64, u64)>,
) -> Result<(), ControlPlaneStartError> {
    use riffdb_storage_api::{StorageError, StorageErrorKind};
    let Some(settings) = host().control_plane.settings.get().cloned() else {
        return Ok(());
    };
    // Annex 4.8: a configured acknowledgement mode or count that disagrees
    // with the replicated policy refuses start, before anything is created.
    // The policy is the store's applied one or, before the plane first
    // applies, the one this node seeds the cluster with; a joiner that has
    // applied nothing has none yet, and its releases read the designation's.
    let applied_policy = |store: Option<&dyn ControlStorePort>| {
        let applied = match store {
            Some(store) => store.read_state_machine()?.policy,
            None => None,
        };
        Ok::<_, StorageError>(applied.or(settings.seed.as_ref().map(|(init, _)| init.policy)))
    };
    let check = |policy: Option<riffdb_storage_api::control_store::ControlReplicationPolicyV1>| {
        if policy.is_some_and(|policy| replication.disagrees_with(&policy)) {
            Err(ControlPlaneStartError::Config(
                crate::config::ServerConfigError::ControlPlanePolicyDisagrees,
            ))
        } else {
            Ok(())
        }
    };
    let state = host();
    if state.control_plane.opened.set(()).is_err() {
        return Err(StorageError::new(StorageErrorKind::InvariantViolation, None).into());
    }
    let existing = match owner.open_control_store() {
        Ok(store) => Some(store),
        // No store yet: this node's first start.
        Err(error) if error.kind() == StorageErrorKind::InvariantViolation => None,
        Err(error) => return Err(error.into()),
    };
    check_join(owner, &settings, existing.as_ref(), follower, opened_tail)?;
    // A node with no store that neither seeds a cluster nor joins one awaits
    // `cluster init`: it builds no cells, so it admits as the standalone
    // primary it was and runs no plane until it restarts after the init.
    if existing.is_none() && settings.seed.is_none() && settings.initial.is_none() {
        return Ok(());
    }
    // Off Linux there is no CLOCK_BOOTTIME: the configured control plane
    // refuses to start, and never falls back to CLOCK_MONOTONIC.
    #[cfg(feature = "test-fixtures")]
    let clock: Arc<dyn riffdb_commit::ControlLeaseClock> =
        if let Some(sim_clock) = riffdb_commit::seam_ports::try_sim_lease_clock() {
            sim_clock
        } else {
            Arc::new(lease_clock(boottime_source())?)
        };
    #[cfg(not(feature = "test-fixtures"))]
    let clock: Arc<dyn riffdb_commit::ControlLeaseClock> =
        Arc::new(lease_clock(boottime_source())?);
    let cells = cells_over(clock);
    let vote = Arc::clone(&cells.vote);
    *state
        .control_plane
        .cells
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(cells);
    let store = match existing {
        Some(store) => {
            check(applied_policy(Some(&store as &dyn ControlStorePort))?)?;
            store
        }
        None => {
            check(applied_policy(None)?)?;
            let cluster_id = settings
                .cluster_id
                .or_else(|| settings.initial.as_ref().map(|initial| initial.cluster_id))
                .ok_or_else(|| StorageError::new(StorageErrorKind::InvariantViolation, None))?;
            create_control_store(owner, settings.node_entropy, cluster_id, |identity| match (
                &settings.seed,
                &settings.initial,
            ) {
                (Some((init, member)), _) => {
                    ControlPlane::seed_genesis(identity, *init, member.clone())
                }
                (None, Some(initial)) => {
                    ControlPlane::initial_genesis(identity, initial.clone(), &settings.own)
                }
                (None, None) => Err(riffdb_replication::ControlPlaneError::InvalidConfig),
            })?
        }
    };
    // ADR-0414 decision 4(d): the marker follows the durable store; a store
    // without one gains it from its identity.
    owner.write_control_join_marker(store.identity())?;
    // ADR-0387 Amendment 10 item 1: forward-repair the external same-disk
    // rollback counter if a prior crash landed after committing the control
    // store and before updating `control-rollback.v1` (before any reply was
    // sent).
    let store_counter = store.read_rollback_counter()?;
    if store_counter > 0 {
        owner.advance_control_rollback_marker(store.identity(), store_counter, 0, 0)?;
    }
    *state
        .control_plane
        .rollback_writer
        .lock()
        .unwrap_or_else(PoisonError::into_inner) =
        Some((store.identity(), owner.control_rollback_writer()));
    let _ = state.control_plane.active.set(store.identity().cluster_id);
    // The persisted vote fences this member's received frames from now on,
    // before any follower receiver starts and whether or not the plane ever
    // starts (decision 6a, CPC-006); the plane publishes later votes.
    ControlPlane::publish_persisted_vote(&store, &vote)
        .map_err(|_| StorageError::new(StorageErrorKind::InvariantViolation, None))?;
    // From here the store writes no receipt of its own below the vote's
    // epoch, whatever its kind, so a restart after the vote moved writes
    // nothing at the old epoch before its step (ADR-0408 decision 7).
    // A primary store a `Fork` of another node deposed is fenced the same
    // way at that designation's epoch (ADR-0410 Amendment 10 decision 1).
    let fence_vote = Arc::clone(&vote);
    let fence_state = Arc::clone(&state);
    let fence_source: Arc<dyn Fn() -> Option<riffdb_types::LeadershipEpochV1> + Send + Sync> =
        Arc::new(move || {
            let deposed = riffdb_types::LeadershipEpochV1::new(
                fence_state
                    .control_plane
                    .deposed_epoch
                    .load(std::sync::atomic::Ordering::Acquire),
            );
            fence_vote.epoch().max(deposed)
        });
    let fence_database_id = store
        .read_state_machine()
        .ok()
        .and_then(|sm| sm.cluster_init.map(|init| init.database_id))
        .or_else(|| settings.seed.as_ref().map(|(init, _)| init.database_id))
        .or_else(|| {
            settings
                .first_bootstrap
                .and_then(|fb| riffdb_types::DatabaseId::from_bytes(fb.database_id).ok())
        });
    if let Some(database_id) = fence_database_id {
        riffdb_storage_redb::install_vote_epoch_source_for_database(database_id, fence_source);
    } else {
        riffdb_storage_redb::install_vote_epoch_source(fence_source);
    }
    // The join step: checked against this node's configuration, replacing
    // any stored one, and a no-op once a membership recording the node is
    // applied.
    if let Some(initial) = &settings.initial {
        ControlPlane::store_initial_membership(&store, initial.clone(), &settings.own)
            .map_err(|_| StorageError::new(StorageErrorKind::InvariantViolation, None))?;
    }
    let store: Arc<dyn ControlStorePort> = Arc::new(store);
    *state
        .control_plane
        .store
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(store);
    Ok(())
}

/// Reads the durable history a frontier report describes.
pub(crate) type HistoryReader = Arc<dyn Fn() -> Option<ChangelogHistoryStateV3> + Send + Sync>;

/// Reads a primary store's durable switchover hand-off point: `Some` only
/// while its admission row is handed off (ADR-0387 Amendment 2 item 1).
pub(crate) type HandoffReader =
    Arc<dyn Fn() -> Option<riffdb_storage_api::ChangelogHistoryPointV3> + Send + Sync>;

/// Reads the prepared-cutover rank (`ADR-0380` decision 9) for the bound store
/// at its reported history tail: from a follower's `RDBOMPV1` prepared marker
/// or a proposing primary's `RDBOMXV1` sidecar while `Proposed`/`Activating`.
pub(crate) type PreparedCutoverReader = Arc<
    dyn Fn(&ChangelogHistoryStateV3) -> Option<riffdb_replication::ControlPreparedCutoverRank>
        + Send
        + Sync,
>;

/// Drains a prepared cutover before designation (`ADR-0380` decision 14,
/// `ADR-0387` annex 4.2 / U11): commits `C` from the marker or sidecar,
/// renames, reopens, and returns the resulting frontier at `C`.
pub(crate) type PreparedCutoverDrainer = Arc<
    dyn Fn() -> Pin<Box<dyn Future<Output = Option<ControlFrontierPosition>> + Send>> + Send + Sync,
>;

/// Writes one epoch step through the coordinator, with admission closed, and
/// returns the store's lineage epoch when it reached the requested one
/// (ADR-0403 decision 3). A primary's only; a follower has none.
pub(crate) type EpochStepper = Arc<
    dyn Fn(
            riffdb_storage_api::EpochStepRequestV1,
        ) -> Pin<Box<dyn Future<Output = Option<riffdb_types::LeadershipEpochV1>> + Send>>
        + Send
        + Sync,
>;

/// The process-held control endpoint (ADR-0393 Amendment 1 decision 1) and
/// the gRPC route registry serving it, whichever arrives first: a plane can
/// start before the daemon builds its routes, and a single-database daemon
/// builds a new registry for each generation it starts. The endpoint is
/// created once, when the plane starts, and every registry the daemon
/// serves from then on selects it. The registry is held weakly: it owns the
/// generation's lifecycle and through it the store, which a stopping
/// generation must release so the store closes cleanly.
/// Reads `(leadership_epoch, transaction_sequence)` of this node's durable
/// data store (follower or primary), or `(0, 0)` when no data store exists yet.
fn read_local_durable_tail(
    owner: &riffdb_storage_redb::RedbMaintenanceStorage,
    opened_tail: Option<(u64, u64)>,
) -> (u64, u64) {
    if let Some(tail) = opened_tail {
        return tail;
    }
    if let Ok(Some(history)) = owner.read_attached_follower_history_state() {
        return (
            history.lineage().leadership_epoch().get(),
            history.tail().sequence().get(),
        );
    }
    if let Ok(Some(history)) = owner.recover_primary_history_state() {
        return (
            history.lineage().leadership_epoch().get(),
            history.tail().sequence().get(),
        );
    }
    (0, 0)
}

/// Whether this process's opened control store holds an applied multi-voter
/// membership and therefore must complete the Layer 2 pre-participation peer
/// rollback check before voting, acknowledging, or serving (ADR-0387 Amendment
/// 10 item 2).
pub(crate) fn needs_peer_rollback_check() -> bool {
    let Some(store) = host()
        .control_plane
        .store
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
    else {
        return false;
    };
    let Ok(state) = store.read_state_machine() else {
        return false;
    };
    if state.membership_log_id.is_none() {
        return false;
    }
    let me = store.identity().node_id;
    state
        .membership
        .configurations()
        .iter()
        .flat_map(|voters| voters.iter().copied())
        .any(|voter| voter != me)
}

/// Runs the Layer 2 pre-participation peer rollback check (`RollbackCheck`
/// RPCs against peer voters) BEFORE OpenRaft starts, BEFORE follower
/// replication opens, and BEFORE application serving opens (ADR-0387 Amendment
/// 10 item 2). While waiting, installs a `RollbackCheck`-only pre-participation
/// endpoint on the cluster listener so simultaneously-restarting peers can
/// verify each other without deadlocking and without casting any vote,
/// acknowledging any frame, or serving any traffic.
pub(crate) async fn verify_peers_before_start(
    owner: &riffdb_storage_redb::RedbMaintenanceStorage,
    opened_tail: Option<(u64, u64)>,
) -> Result<(), ControlPlaneStartError> {
    use crate::config::{ControlPlaneJoinRefusal as Refusal, ServerConfigError};
    let Some(settings) = active() else {
        return Ok(());
    };
    if !needs_peer_rollback_check() {
        return Ok(());
    }
    let Some(store) = host()
        .control_plane
        .store
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
    else {
        return Ok(());
    };
    let Some(transport) = GrpcControlTransport::load(Arc::clone(&settings)).await else {
        return Ok(());
    };
    let tls = Arc::clone(&transport.tls);
    let alias = riffdb_types::DatabaseAlias::new(settings.database.as_str()).map_err(|_| {
        ControlPlaneStartError::Store(riffdb_storage_api::StorageError::new(
            riffdb_storage_api::StorageErrorKind::InvariantViolation,
            None,
        ))
    })?;
    let proxy = install_endpoint_proxy(
        alias,
        ControlEndpointPhase::PreParticipation {
            store: Arc::clone(&store),
            tls,
            capacity: Arc::new(Semaphore::new(MAX_INBOUND_CONTROL_RPCS)),
        },
    );
    let local_tail = read_local_durable_tail(owner, opened_tail);
    let outcome = ControlPlane::check_peers_before_start(
        store.as_ref(),
        local_tail,
        settings.config.lease_duration,
        &transport,
    )
    .await;
    match outcome {
        Ok(riffdb_replication::ControlRollbackCheckOutcome::Clean) => Ok(()),
        Ok(riffdb_replication::ControlRollbackCheckOutcome::Detected(quarantine)) => {
            proxy.set_phase(ControlEndpointPhase::Stopped);
            owner.write_control_rollback_quarantine(quarantine)?;
            Err(ControlPlaneStartError::Config(
                ServerConfigError::ControlPlaneJoin(Refusal::ControlRollbackDetected),
            ))
        }
        Err(_) => {
            proxy.set_phase(ControlEndpointPhase::Stopped);
            Err(ControlPlaneStartError::Store(
                riffdb_storage_api::StorageError::new(
                    riffdb_storage_api::StorageErrorKind::Unavailable,
                    None,
                ),
            ))
        }
    }
}

/// Opens the control store, binds the cluster listener when needed, runs the
/// Layer 2 pre-participation peer rollback check before Raft or replication
/// opens, and starts a held follower plane (ADR-0387 Amendment 10).
pub(crate) async fn prepare_multi_control_plane(
    owner: &riffdb_storage_redb::RedbMaintenanceStorage,
    replication: &crate::config::ReplicationQuorumConfig,
    follower: bool,
    opened_tail: Option<(u64, u64)>,
    bind: impl FnOnce() -> Result<(), crate::daemon::DaemonError>,
) -> Result<(), crate::daemon::DaemonError> {
    open_store(owner, replication, follower, opened_tail).map_err(start_error_to_daemon)?;
    let needs_check = if follower {
        hosted()
    } else {
        needs_peer_rollback_check()
    };
    if needs_check {
        bind()?;
        verify_peers_before_start(owner, opened_tail)
            .await
            .map_err(start_error_to_daemon)?;
        if follower {
            start_held();
        }
    }
    Ok(())
}

/// Maps a control-plane startup refusal into its `DaemonError`.
pub(crate) fn start_error_to_daemon(error: ControlPlaneStartError) -> crate::daemon::DaemonError {
    match error {
        ControlPlaneStartError::Config(config) => crate::daemon::DaemonError::Config(config),
        _ => crate::daemon::DaemonError::MaintenanceDriver,
    }
}

/// Records a follower changelog acknowledgement `(epoch, seq)` for the member
/// owning `hold` in the running control plane's in-memory peer high-water map
/// (zero hot-path fsyncs; ADR-0387 Amendment 10 item 2).
pub(crate) fn record_hold_ack(
    hold: riffdb_storage_api::ReplicationSourceHoldIdV1,
    epoch: u64,
    seq: u64,
) {
    let Some(plane) = running() else {
        return;
    };
    let hold_bytes = *hold.as_bytes();
    let membership = plane.applied().membership;
    if let Some((&node_id, _)) = membership
        .members()
        .iter()
        .find(|(_, member)| member.registration_hold == Some(hold_bytes))
    {
        plane.record_member_ack(node_id, epoch, seq);
    }
}

/// Holds the process-wide `ControlEndpointProxy` so the cluster listener route
/// transitions atomically from `PreParticipation` (`RollbackCheck`-only) to
/// `Running` (full control plane) without re-registering the alias.
enum ControlEndpointPhase {
    PreParticipation {
        store: Arc<dyn ControlStorePort>,
        tls: Arc<MemberTlsSource>,
        capacity: Arc<Semaphore>,
    },
    Running(Arc<ControlPlaneEndpoint>),
    Stopped,
}

struct ControlEndpointProxy {
    alias: riffdb_types::DatabaseAlias,
    phase: std::sync::RwLock<ControlEndpointPhase>,
}

impl ControlEndpointProxy {
    fn new(alias: riffdb_types::DatabaseAlias, phase: ControlEndpointPhase) -> Self {
        Self {
            alias,
            phase: std::sync::RwLock::new(phase),
        }
    }

    fn set_phase(&self, phase: ControlEndpointPhase) {
        *self.phase.write().unwrap_or_else(PoisonError::into_inner) = phase;
    }
}

impl ControlPlaneRpcHandler for ControlEndpointProxy {
    fn peer_valid_now(&self, peer: &VerifiedPeerCertificate) -> bool {
        let _scope = crate::seam_node_state::enter_database(self.alias.clone());
        let guard = self.phase.read().unwrap_or_else(PoisonError::into_inner);
        match &*guard {
            ControlEndpointPhase::PreParticipation { tls, .. } => {
                tls.current().client_leaf_valid_now(peer.der())
            }
            ControlEndpointPhase::Running(endpoint) => endpoint.peer_valid_now(peer),
            ControlEndpointPhase::Stopped => false,
        }
    }

    fn bind_member_stream(
        &self,
        principal: &AuthenticatedPrincipal,
        hold: Option<[u8; 16]>,
        peer: Option<&VerifiedPeerCertificate>,
    ) -> MemberStreamBinding {
        let _scope = crate::seam_node_state::enter_database(self.alias.clone());
        let guard = self.phase.read().unwrap_or_else(PoisonError::into_inner);
        match &*guard {
            ControlEndpointPhase::Running(endpoint) => {
                endpoint.bind_member_stream(principal, hold, peer)
            }
            ControlEndpointPhase::PreParticipation { .. } | ControlEndpointPhase::Stopped => {
                MemberStreamBinding::Unavailable
            }
        }
    }

    fn designee_standing(&self) -> DesigneeStanding {
        let _scope = crate::seam_node_state::enter_database(self.alias.clone());
        let guard = self.phase.read().unwrap_or_else(PoisonError::into_inner);
        match &*guard {
            ControlEndpointPhase::Running(endpoint) => endpoint.designee_standing(),
            ControlEndpointPhase::PreParticipation { .. } | ControlEndpointPhase::Stopped => {
                DesigneeStanding::Unsettled
            }
        }
    }

    fn handle_control_rpc(
        &self,
        peer: VerifiedPeerCertificate,
        method: ControlRpcMethodV1,
        request: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Vec<u8>> + Send + '_>> {
        enum Dispatch {
            Running(Arc<ControlPlaneEndpoint>),
            PreParticipation {
                store: Arc<dyn ControlStorePort>,
                capacity: Arc<Semaphore>,
            },
            Stopped,
        }
        let dispatch = {
            let guard = self.phase.read().unwrap_or_else(PoisonError::into_inner);
            match &*guard {
                ControlEndpointPhase::Running(endpoint) => Dispatch::Running(Arc::clone(endpoint)),
                ControlEndpointPhase::PreParticipation {
                    store, capacity, ..
                } => Dispatch::PreParticipation {
                    store: Arc::clone(store),
                    capacity: Arc::clone(capacity),
                },
                ControlEndpointPhase::Stopped => Dispatch::Stopped,
            }
        };
        let alias = self.alias.clone();
        Box::pin(crate::seam_node_state::scope_database(alias, async move {
            let refuse = |refusal| wire::encode_reply(method, &Err(refusal));
            match dispatch {
                Dispatch::Running(endpoint) => {
                    endpoint.handle_control_rpc(peer, method, request).await
                }
                Dispatch::PreParticipation { store, capacity } => {
                    let Ok(_permit) = capacity.try_acquire_owned() else {
                        return refuse(ControlRpcRefusal::Overloaded);
                    };
                    let decoded = match wire::decode_request(method, &request) {
                        Ok(req) => req,
                        Err(refusal) => return refuse(refusal),
                    };
                    let peer = PeerCertificate(peer);
                    let reply = ControlPlane::handle_pre_participation_rollback_check(
                        store.as_ref(),
                        decoded,
                        &peer,
                    );
                    wire::encode_reply(method, &reply)
                }
                Dispatch::Stopped => refuse(ControlRpcRefusal::Unavailable),
            }
        }))
    }
}

fn install_endpoint_proxy(
    alias: riffdb_types::DatabaseAlias,
    phase: ControlEndpointPhase,
) -> Arc<ControlEndpointProxy> {
    let state = host();
    let mut slot = state
        .control_plane
        .endpoint_proxy
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if let Some(existing) = slot.as_ref() {
        existing.set_phase(phase);
        let mut hold = state
            .control_plane
            .endpoint_hold
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if hold.routes.is_none() {
            hold.routes = crate::seam_node_state::current()
                .routes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
        }
        hold.register();
        return Arc::clone(existing);
    }
    let proxy = Arc::new(ControlEndpointProxy::new(alias.clone(), phase));
    *slot = Some(Arc::clone(&proxy));
    drop(slot);
    let mut hold = state
        .control_plane
        .endpoint_hold
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if hold.routes.is_none() {
        hold.routes = crate::seam_node_state::current()
            .routes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
    }
    hold.endpoint = Some((
        alias,
        Arc::clone(&proxy) as Arc<dyn riffdb_api_grpc::ControlPlaneRpcHandler>,
    ));
    hold.register();
    proxy
}

pub(super) struct EndpointHold {
    pub(super) routes: Option<std::sync::Weak<riffdb_api_grpc::GrpcDatabaseRoutes>>,
    pub(super) endpoint: Option<(
        riffdb_types::DatabaseAlias,
        Arc<dyn riffdb_api_grpc::ControlPlaneRpcHandler>,
    )>,
}

impl EndpointHold {
    /// Registers the endpoint with the current registry once both exist. A
    /// registration the registry refuses (an alias it does not serve, or
    /// one it already holds) leaves it as it was: a registry without the
    /// endpoint refuses every control RPC as not ready.
    fn register(&self) {
        if let (Some(routes), Some((alias, endpoint))) = (
            self.routes.as_ref().and_then(std::sync::Weak::upgrade),
            &self.endpoint,
        ) {
            let _ = routes.hold_control_endpoint(alias.clone(), Arc::clone(endpoint));
        }
    }
}

/// The database's current lifecycle route in the served gRPC registry, when
/// one is registered (`ADR-0380` Amendment 4 item 1).
fn current_lifecycle_route() -> Option<Arc<dyn riffdb_api_grpc::GrpcLifecycleRoute>> {
    let state = host();
    let hold = state
        .control_plane
        .endpoint_hold
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let routes = hold.routes.as_ref()?.upgrade()?;
    let (alias, _) = hold.endpoint.as_ref()?;
    routes.route(alias)
}

/// Hands the route registry the daemon now serves to the control-plane
/// host: the plane's endpoint is registered there, now if the plane already
/// started, else when it starts.
pub(crate) fn serve_on(routes: &Arc<riffdb_api_grpc::GrpcDatabaseRoutes>) {
    let node = crate::seam_node_state::current();
    *node.routes.lock().unwrap_or_else(PoisonError::into_inner) = Some(Arc::downgrade(routes));
    for (_, db_state) in node.all_databases() {
        let mut hold = db_state
            .control_plane
            .endpoint_hold
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        hold.routes = Some(Arc::downgrade(routes));
        hold.register();
    }
}

/// The latest graph's lifecycle and policy, and, once the plane runs, what
/// its endpoint is built from. One lock orders an attach against the start,
/// so every graph's lifecycle receives the endpoint exactly once.
pub(super) struct EndpointInstaller {
    pub(super) lifecycle: Option<(Arc<ProductionLifecycleRoute>, Arc<dyn CurrentPolicyPort>)>,
    pub(super) running: Option<(
        std::sync::Weak<ControlPlane>,
        ControlClusterIdV1,
        Arc<MemberTlsSource>,
    )>,
}

impl EndpointInstaller {
    /// Installs the running plane's endpoint into the latest lifecycle.
    fn install(&self) -> Option<()> {
        let (lifecycle, policy) = self.lifecycle.as_ref()?;
        let (plane, cluster_id, tls) = self.running.as_ref()?;
        let plane = plane.upgrade()?;
        let alias = crate::seam_node_state::active_database_alias();
        lifecycle
            .install_control_plane(Arc::new(ControlPlaneEndpoint {
                alias,
                plane,
                cluster_id: *cluster_id,
                tls: Arc::clone(tls),
                policy: Some(Arc::clone(policy)),
                capacity: Arc::new(Semaphore::new(MAX_INBOUND_CONTROL_RPCS)),
                #[cfg(test)]
                route_override: None,
            }))
            .ok()
    }
}

/// Binds the control plane to the graph now serving the database, starting
/// the configured plane over the opened store on the first call. Every
/// graph change calls it, so a role change rebinds reports, stepping and
/// the endpoint to the new graph. Without a configured plane this does
/// nothing, and the endpoint keeps refusing as not ready.
#[must_use = "dropping the binding releases the graph from the control plane"]
#[expect(
    clippy::too_many_arguments,
    reason = "attaching a generation binds its lifecycle, policy, history, stepper, promoter, registrar, handoff, prepared-cutover reader and drainer"
)]
pub(crate) fn attach(
    lifecycle: &Arc<ProductionLifecycleRoute>,
    policy: Arc<dyn CurrentPolicyPort>,
    history: HistoryReader,
    stepper: Option<EpochStepper>,
    promoter: Option<Arc<crate::promotion_admission::PromotionController>>,
    registrar: Option<Registrar>,
    handoff: Option<HandoffReader>,
    prepared_cutover: Option<PreparedCutoverReader>,
    prepared_drainer: Option<PreparedCutoverDrainer>,
) -> Option<ControlGraphBinding> {
    active()?;
    let state = host();
    // A primary graph registers every member and learner before it admits
    // anything (ADR-0410 decision 4); its registrar stops with the graph.
    let registrations = registrar.and_then(|registrar| {
        crate::seam_node_state::try_spawn_inheriting_database(registrations::run(registrar))
    });
    let binding = ControlGraphBinding {
        binding: state.control_plane.graph.bind(
            history,
            stepper,
            promoter,
            handoff,
            prepared_cutover,
            prepared_drainer,
        ),
        lifecycle: Arc::downgrade(lifecycle),
        registrations,
        state: Arc::clone(&state),
    };
    {
        let mut installer = state
            .control_plane
            .installer
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        installer.lifecycle = Some((Arc::clone(lifecycle), policy));
        if installer.running.is_some() {
            let _ = installer.install();
            return Some(binding);
        }
    }
    start_held();
    Some(binding)
}

/// Starts the configured plane over the store [`open_store`] opened, once
/// per node, whether or not a graph has bound yet: the first graph's
/// [`attach`] starts it, and so does a member that must take part in the
/// control plane before it has one, such as a member rebuilding its lost
/// store from the designee. Without a serving generation the plane still
/// grants votes and acknowledges appends and never campaigns (ADR-0393
/// Amendment 1 decisions 1 and 6(c)). Without an opened store, or outside a
/// runtime, this does nothing.
pub(crate) fn start_held() {
    let Some(settings) = active() else {
        return;
    };
    let state = host();
    // The opened store stays readable here while the plane starts, for the
    // checks that read it until the plane runs.
    let Some(store) = state
        .control_plane
        .store
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
    else {
        return;
    };
    if state.control_plane.started.set(()).is_err() {
        return;
    }
    let alias = riffdb_types::DatabaseAlias::new(settings.database.clone()).ok();
    let fut = async move {
        let started = start(Arc::clone(&settings), store).await;
        #[cfg(feature = "test-fixtures")]
        if let Some(driver) = &settings.driver {
            fixture::drive(driver, started).await;
            return;
        }
        drop(started);
    };
    let _ = match alias {
        Some(alias) => crate::seam_node_state::try_spawn_in_database(alias, fut),
        None => riffdb_commit::seam_ports::try_spawn(fut),
    };
}

/// One graph's binding to the control plane, held by that graph. Dropping
/// it, as the graph stops, releases every handle the plane kept on the
/// graph (its history reader, stepper, promotion owner, lifecycle and
/// policy), so a stopped graph's store is closed and offline maintenance,
/// a restore among them, can replace its files. A later graph's binding is
/// left in place.
pub(crate) struct ControlGraphBinding {
    binding: u64,
    lifecycle: std::sync::Weak<ProductionLifecycleRoute>,
    /// The primary graph's registrar task.
    registrations: Option<riffdb_commit::seam_ports::SeamJoinHandle<()>>,
    state: Arc<crate::seam_node_state::DatabaseSeamState>,
}

impl Drop for ControlGraphBinding {
    fn drop(&mut self) {
        if let Some((history, _, _)) = self
            .state
            .control_plane
            .graph
            .history_handoff_and_prepared()
        {
            advance_external_acked_tail_for(
                &self.state,
                history.lineage().leadership_epoch().get(),
                history.tail().sequence().get(),
            );
        }
        if let Some(registrations) = self.registrations.take() {
            registrations.abort();
        }
        self.state.control_plane.graph.unbind(self.binding);
        let mut installer = self
            .state
            .control_plane
            .installer
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let own = installer.lifecycle.as_ref().is_some_and(|(lifecycle, _)| {
            std::ptr::eq(Arc::as_ptr(lifecycle), self.lifecycle.as_ptr())
        });
        if own {
            installer.lifecycle = None;
        }
    }
}

impl std::fmt::Debug for ControlGraphBinding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ControlGraphBinding")
            .field("binding", &self.binding)
            .finish_non_exhaustive()
    }
}

async fn start(
    settings: Arc<ControlPlaneSettings>,
    store: Arc<dyn ControlStorePort>,
) -> Option<Arc<ControlPlane>> {
    let state = host();
    let transport = GrpcControlTransport::load(Arc::clone(&settings)).await?;
    let tls = Arc::clone(&transport.tls);
    // The node's own leaf must be valid for its identity and for no other
    // member's that it binds against: its initial membership while joining,
    // else its applied one (ADR-0393 decision 3, CPC-023).
    let recorded = match store.read_initial_membership().ok()? {
        Some(initial) => initial.membership,
        None => store.read_state_machine().ok()?.membership,
    };
    let identity = store.identity();
    let me = identity.node_id;
    let cluster_id = identity.cluster_id;
    let others = recorded
        .members()
        .iter()
        .filter(|(id, _)| **id != me)
        .map(|(_, record)| record.tls_identity.clone())
        .collect::<Vec<_>>();
    if !tls
        .current()
        .own_leaf_valid(&settings.own.tls_identity, &others)
    {
        return None;
    }
    let cells = plane_cells()?;
    let vote = Arc::clone(&cells.vote);
    let plane = Arc::new(
        ControlPlane::start_with_peers(store, settings.config, cells, Arc::new(transport))
            .await
            .ok()?,
    );
    let graph = Arc::clone(&state.control_plane.graph);
    let frontier = Arc::new(HistoryFrontier {
        graph: Arc::clone(&graph),
        vote,
        state: Arc::clone(&state),
    });
    plane.attach_frontier_source(frontier.clone());
    // Elections follow the graph's binding from now on (ADR-0393 Amendment
    // 1 decision 6(a)).
    graph.serve_plane(&plane);
    plane.start_designation(Arc::new(StoreDesignee { frontier, graph }));
    // The process-held endpoint: one, for the life of the process, beside
    // the lifecycle routes (Amendment 1 decision 1).
    let alias = riffdb_types::DatabaseAlias::new(settings.database.as_str()).ok()?;
    install_endpoint_proxy(
        alias.clone(),
        ControlEndpointPhase::Running(Arc::new(ControlPlaneEndpoint {
            alias: Some(alias.clone()),
            plane: Arc::clone(&plane),
            cluster_id,
            tls: Arc::clone(&tls),
            policy: None,
            capacity: Arc::new(Semaphore::new(MAX_INBOUND_CONTROL_RPCS)),
            #[cfg(test)]
            route_override: None,
        })),
    );
    *state
        .control_plane
        .running
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(Arc::downgrade(&plane));
    let mut installer = state
        .control_plane
        .installer
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    installer.running = Some((Arc::downgrade(&plane), cluster_id, tls));
    // A plane started before any graph bound has no lifecycle yet; the first
    // graph's attach installs the endpoint into its own.
    let _ = installer.install();
    drop(installer);
    // ADR-0387 Amendment 10 item 2: if a peer detects our rollback at runtime,
    // quarantine durably, stop serving control RPCs, and halt OpenRaft.
    let mut rollback_rx = plane.rollback_watch();
    let quarantine_plane = Arc::clone(&plane);
    let quarantine_state = Arc::clone(&state);
    crate::seam_node_state::spawn_in_database(alias, async move {
        loop {
            let detected = *rollback_rx.borrow_and_update();
            if let Some(quarantine) = detected {
                if let Some(proxy) = quarantine_state
                    .control_plane
                    .endpoint_proxy
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone()
                {
                    proxy.set_phase(ControlEndpointPhase::Stopped);
                }
                write_external_quarantine_for(&quarantine_state, quarantine);
                quarantine_plane.halt_for_quarantine().await;
                break;
            }
            if rollback_rx.changed().await.is_err() {
                break;
            }
        }
    });
    Some(plane)
}

/// The durable history's head as a frontier position, read under the report
/// lock that orders it against every acknowledgement this node sends
/// (ADR-0387 annex 4.1). No report carries the annex 4.2 prepared-cutover
/// rank yet: the marker is ADR-0380's (WP-953), and reading it from a
/// follower's store into this report is WP-959's ("promotion from a
/// prepared marker"), so every report says `None` until then.
struct HistoryFrontier {
    graph: Arc<graph::GraphCell>,
    vote: Arc<ControlVoteCell>,
    state: Arc<crate::seam_node_state::DatabaseSeamState>,
}

impl ControlFrontierSource for HistoryFrontier {
    fn frontier(&self) -> Option<ControlFrontierPosition> {
        let (history, handoff, prepared_cutover) = self.vote.under_report_lock(|_| {
            if self.graph.reports_frozen() {
                return None;
            }
            self.graph.history_handoff_and_prepared()
        })?;
        let lineage = history.lineage();
        let tail = history.tail();
        advance_external_acked_tail_for(
            &self.state,
            lineage.leadership_epoch().get(),
            tail.sequence().get(),
        );
        #[cfg(feature = "test-fixtures")]
        fixture::observe_frontier_report(
            tail.frontier().application().map_or(0, |head| head.get()),
        );
        Some(ControlFrontierPosition {
            leadership_epoch: lineage.leadership_epoch().get(),
            transaction_sequence: tail.sequence().get(),
            history_incarnation: lineage.history_incarnation(),
            history_hash: tail.history_hash(),
            prepared_cutover,
            // ADR-0387 Amendment 2 item 2: exactly when the store holds its
            // hand-off at its own epoch whose point is the reported head.
            handed_off: handoff == Some(tail),
        })
    }
}

/// The data plane the designation driver acts on (ADR-0387 decision 6,
/// ADR-0403 decision 3).
struct StoreDesignee {
    frontier: Arc<HistoryFrontier>,
    graph: Arc<graph::GraphCell>,
}

impl riffdb_replication::ControlDesignee for StoreDesignee {
    /// The store's durable head. When the node ranked prepared for a contract
    /// cutover `C` at `P` (`ADR-0380` decisions 9 and 14, `ADR-0387` annex
    /// 4.2 / U11), drains by committing `C` from the durable prepared marker
    /// or proposal sidecar, renaming, and returning the frontier at `C`
    /// before the designation entry is appended.
    fn drain(&self) -> Pin<Box<dyn Future<Output = Option<ControlFrontierPosition>> + Send + '_>> {
        Box::pin(async move {
            let current = self.frontier.frontier()?;
            if current.prepared_cutover.is_none() {
                return Some(current);
            }
            let drainer = self.graph.prepared_drainer()?;
            drainer().await
        })
    }

    fn step(
        &self,
        cluster_id: ControlClusterIdV1,
        designation: riffdb_storage_api::control_store::ControlDesignatePrimaryV1,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async move {
            let Some(stepper) = self.graph.stepper() else {
                return false;
            };
            let anchor = designation.anchor;
            let Some(anchor_sequence) =
                riffdb_storage_api::ChangelogTransactionSequence::new(anchor.transaction_sequence)
            else {
                return false;
            };
            let request = riffdb_storage_api::EpochStepRequestV1 {
                to_epoch: designation.epoch,
                history_incarnation: anchor.history_incarnation,
                anchor_sequence,
                anchor_hash: anchor.history_hash,
                designation_digest: riffdb_storage_api::epoch_step_designation_digest_v1(
                    cluster_id,
                    designation.epoch,
                    &anchor,
                    &designation.reports_digest,
                ),
            };
            // A crash point between the applied designation and its step
            // (ADR-0403 decision 5); a no-op outside test fixtures.
            crate::daemon::promotion_retry::edge("epoch-step-before");
            stepper(request).await == Some(designation.epoch)
        })
    }

    /// A follower graph is bound: its own `Continue` promotes losslessly.
    fn hosts_follower(&self) -> bool {
        self.graph.promoter().is_some()
    }

    /// Submits the designation to the bound follower graph's exclusive
    /// promotion owner and waits for its outcome (ADR-0405 decision 5). A
    /// graph without one (a primary), or an owner already busy, gives the
    /// term up.
    fn promote(
        &self,
        cluster_id: ControlClusterIdV1,
        designation: riffdb_storage_api::control_store::ControlDesignatePrimaryV1,
        reports: BTreeMap<
            riffdb_storage_api::control_store::ControlNodeIdV1,
            riffdb_storage_api::control_store::ControlReportDigestInputV1,
        >,
        initiator: riffdb_replication::ControlPromotionInitiator,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async move {
            let Some(promoter) = self.graph.promoter() else {
                return false;
            };
            #[cfg(feature = "test-fixtures")]
            fixture::observe(&format!(
                "promotion-submitted\t{}",
                designation.node_id.get()
            ));
            let Ok(outcome) =
                promoter.submit_designation(crate::promotion_admission::DesignatedPromotion {
                    cluster_id,
                    designation,
                    reports,
                    initiator,
                })
            else {
                return false;
            };
            outcome.await.unwrap_or(false)
        })
    }
}

/// The control-plane endpoint of one database on this node. The process
/// holds one, registered beside the lifecycle routes, for control RPCs
/// (ADR-0393 Amendment 1 decision 1); each graph's lifecycle holds one with
/// its policy, for the member streams that graph serves, which keep their
/// credential checks.
struct ControlPlaneEndpoint {
    alias: Option<riffdb_types::DatabaseAlias>,
    plane: Arc<ControlPlane>,
    cluster_id: ControlClusterIdV1,
    tls: Arc<MemberTlsSource>,
    /// The serving graph's policy; `None` on the process-held endpoint,
    /// which binds no stream.
    policy: Option<Arc<dyn CurrentPolicyPort>>,
    capacity: Arc<Semaphore>,
    #[cfg(test)]
    route_override: Option<Arc<dyn riffdb_api_grpc::GrpcLifecycleRoute>>,
}

/// A caller's verified client certificate, checked against the TLS identity
/// recorded for the member its request claims to come from, by exact name.
/// The listener's handshake already verified the chain against the
/// configured client CA.
struct PeerCertificate(VerifiedPeerCertificate);

impl ControlPeerIdentity for PeerCertificate {
    fn is_valid_for(&self, tls_identity: &str) -> bool {
        member_tls::names_exactly(self.0.der(), tls_identity)
    }

    fn subject_name_accepts(&self, tls_identity: &str) -> bool {
        member_tls::subject_name_accepts(self.0.der(), tls_identity)
    }
}

impl ControlPlaneRpcHandler for ControlPlaneEndpoint {
    fn peer_valid_now(&self, peer: &VerifiedPeerCertificate) -> bool {
        self.tls.current().client_leaf_valid_now(peer.der())
    }

    fn bind_member_stream(
        &self,
        principal: &AuthenticatedPrincipal,
        hold: Option<[u8; 16]>,
        peer: Option<&VerifiedPeerCertificate>,
    ) -> MemberStreamBinding {
        let Some(policy) = &self.policy else {
            return MemberStreamBinding::Unavailable;
        };
        match policy.authorize_replication(principal) {
            Ok(ReplicationDecision::Allow(_)) => {}
            Ok(ReplicationDecision::Deny(_)) => return MemberStreamBinding::AuthorizationDenied,
            Err(_) => return MemberStreamBinding::Unavailable,
        }
        let membership = self.plane.applied().membership;
        // A named hold selects its member; a tail, the member its leaf names.
        let Some(node) = membership
            .members()
            .iter()
            .find(|(_, member)| match (hold, peer) {
                (Some(hold), _) => member.registration_hold == Some(hold),
                (None, Some(peer)) => member_tls::names_exactly(peer.der(), &member.tls_identity),
                (None, None) => false,
            })
            .map(|(id, _)| *id)
        else {
            return MemberStreamBinding::NoMember;
        };
        let Some(peer) = peer else {
            return MemberStreamBinding::NotMember;
        };
        #[cfg(feature = "test-fixtures")]
        if fixture::member_streams_refused(node.get()) {
            return MemberStreamBinding::Unavailable;
        }
        let stream = MemberStream {
            alias: self.alias.clone(),
            plane: Arc::clone(&self.plane),
            tls: Arc::clone(&self.tls),
            node,
            hold,
            peer: peer.clone(),
            registered: Mutex::new(None),
        };
        if stream.still_bound() {
            MemberStreamBinding::Bound(Arc::new(stream))
        } else {
            MemberStreamBinding::NotMember
        }
    }

    fn designee_standing(&self) -> DesigneeStanding {
        match self.plane.applied().designation {
            None => DesigneeStanding::NoDesignation,
            // The Raft known-leader rule: only a member that knows its
            // term's leader and applied that term's designation says who the
            // designee is.
            Some(_) if !self.plane.designation_view_current() => DesigneeStanding::Unsettled,
            Some(designation) if designation.node_id == self.plane.node_id() => {
                DesigneeStanding::Designee
            }
            // ADR-0410 Amendment 7 decision 1: the designee this same view
            // names, the hint a joiner orders its opens by.
            Some(designation) => DesigneeStanding::NotDesignee(fixture_hint(
                std::num::NonZeroU64::new(designation.node_id.get())
                    .unwrap_or(std::num::NonZeroU64::MIN),
            )),
        }
    }

    fn handle_control_rpc(
        &self,
        peer: VerifiedPeerCertificate,
        method: ControlRpcMethodV1,
        request: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Vec<u8>> + Send + '_>> {
        Box::pin(async move {
            let refuse = |refusal| wire::encode_reply(method, &Err(refusal));
            #[cfg(feature = "test-fixtures")]
            if fixture::control_cut_for(method) {
                return refuse(ControlRpcRefusal::Unavailable);
            }
            // ADR-0393 Amendment 1 decision 2: the member leaf and the
            // membership alone authorise a control RPC; no credential or
            // capability is read.
            let Ok(_permit) = Arc::clone(&self.capacity).try_acquire_owned() else {
                return refuse(ControlRpcRefusal::Overloaded);
            };
            let request = match wire::decode_request(method, &request) {
                Ok(request) => request,
                Err(refusal) => return refuse(refusal),
            };
            let peer = PeerCertificate(peer);
            // ADR-0380 Amendment 4 item 1: only a request whose leaf binds to
            // a recorded member takes a cutover gate permit or parks; a
            // non-member reaches `handle` directly for its refusal.
            // During a `cluster switchover` hold (`ADR-0387` Amendment 2 item
            // 4), application writes and reads park behind the gate while
            // inbound Raft control RPCs (`Vote`, `ReportFrontier`, `Append`)
            // bypass the gate so leadership transfer and lossless hand-off
            // cannot self-deadlock.
            let _cutover = if self.binds_to_member(&request, &peer)
                && !self.switchover_hold_active()
            {
                match self.lifecycle_route().and_then(|route| {
                    route.try_acquire_cutover_permit(riffdb_types::CutoverHoldClassV1::Write)
                }) {
                    None => None,
                    Some(riffdb_api_grpc::CutoverPermitAttempt::Immediate(guard)) => Some(guard),
                    Some(riffdb_api_grpc::CutoverPermitAttempt::Rejected(_)) => {
                        return refuse(ControlRpcRefusal::Unavailable);
                    }
                    Some(riffdb_api_grpc::CutoverPermitAttempt::Parked(parked)) => {
                        match parked.await {
                            Ok(guard) => Some(guard),
                            Err(_) => return refuse(ControlRpcRefusal::Unavailable),
                        }
                    }
                }
            } else {
                None
            };
            let reply = self.plane.handle(request, &peer).await;
            // ADR-0393 Amendment 1: a member-binding refusal is counted by
            // method alone, with no identity, leaf or name.
            if matches!(reply, Err(ControlRpcRefusal::NotMember)) {
                riffdb_observability::record_control_rpc_refusal(
                    riffdb_observability::ControlRpcRefusalKind::NotMember,
                    riffdb_api_grpc::control_rpc_method_label(method),
                );
            }
            wire::encode_reply(method, &reply)
        })
    }
}

impl ControlPlaneEndpoint {
    fn switchover_hold_active(&self) -> bool {
        let state = match &self.alias {
            Some(alias) => crate::seam_node_state::get_database(alias).unwrap_or_else(host),
            None => host(),
        };
        state
            .control_plane
            .switchover_hold_active
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    fn lifecycle_route(&self) -> Option<Arc<dyn riffdb_api_grpc::GrpcLifecycleRoute>> {
        #[cfg(test)]
        if let Some(route) = &self.route_override {
            return Some(Arc::clone(route));
        }
        current_lifecycle_route()
    }

    /// Whether `request` names this cluster and target and `peer` binds to
    /// its recorded sender under the membership `handle` checks.
    fn binds_to_member(
        &self,
        request: &riffdb_replication::rpc::ControlRpcRequest,
        peer: &PeerCertificate,
    ) -> bool {
        let Some(membership) = self.plane.binding_membership() else {
            return false;
        };
        let sender = request.header.sender;
        if request.header.cluster_id != self.cluster_id
            || request.header.target != self.plane.node_id()
            || sender == self.plane.node_id()
        {
            return false;
        }
        let Some(member) = membership.members().get(&sender) else {
            return false;
        };
        if !peer.is_valid_for(&member.tls_identity)
            || membership
                .members()
                .iter()
                .any(|(id, other)| *id != sender && peer.subject_name_accepts(&other.tls_identity))
        {
            return false;
        }
        !self.plane.is_joining()
            || (matches!(
                request.body,
                riffdb_replication::rpc::ControlRpc::Append(_)
                    | riffdb_replication::rpc::ControlRpc::InstallSnapshot(_)
            ) && membership
                .configurations()
                .iter()
                .any(|voters| voters.contains(&sender)))
    }
}

/// A replication stream bound to the member whose registration hold it names,
/// or, for a tail, whose identity its leaf names (ADR-0393 decision 8,
/// CPC-024), rechecked at each acknowledgement against the plane's applied
/// membership as it then stands.
struct MemberStream {
    alias: Option<riffdb_types::DatabaseAlias>,
    plane: Arc<ControlPlane>,
    tls: Arc<MemberTlsSource>,
    node: ControlNodeIdV1,
    hold: Option<[u8; 16]>,
    peer: VerifiedPeerCertificate,
    /// Its place among the primary's member streams once established
    /// (ADR-0387 Amendment 8 items 2 and 4).
    registered: Mutex<Option<crate::member_streams::Registered>>,
}

impl MemberStream {
    fn registered(&self) -> std::sync::MutexGuard<'_, Option<crate::member_streams::Registered>> {
        self.registered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl MemberStreamGuard for MemberStream {
    fn still_bound(&self) -> bool {
        let membership = self.plane.applied().membership;
        let Some(member) = membership.members().get(&self.node) else {
            return false;
        };
        let leaf = self.peer.der();
        // ADR-0393 decision 3: valid now, for this member's identity, and
        // for no other member's (a wildcard counts).
        self.hold
            .is_none_or(|hold| member.registration_hold == Some(hold))
            && self.tls.current().client_leaf_valid_now(leaf)
            && member_tls::names_exactly(leaf, &member.tls_identity)
            && !membership.members().iter().any(|(id, other)| {
                *id != self.node && member_tls::subject_name_accepts(leaf, &other.tls_identity)
            })
    }

    fn member(&self) -> Option<std::num::NonZeroU64> {
        std::num::NonZeroU64::new(self.node.get())
    }

    fn established(&self, phase: riffdb_api_grpc::MemberStreamPhase) {
        let _scope = self
            .alias
            .clone()
            .map(crate::seam_node_state::enter_database);
        *self.registered() = crate::member_streams::established(self.node.get(), phase);
        #[cfg(feature = "test-fixtures")]
        fixture::observe(&format!("member-stream-established\t{}", self.node.get()));
    }

    fn ended(&self, end: riffdb_api_grpc::MemberStreamEnd) {
        let _scope = self
            .alias
            .clone()
            .map(crate::seam_node_state::enter_database);
        if let Some(registered) = self.registered().take() {
            crate::member_streams::ended(registered, end);
            #[cfg(feature = "test-fixtures")]
            fixture::observe(&format!(
                "member-stream-ended\t{}\t{}",
                self.node.get(),
                crate::member_streams::end_name(end)
            ));
        }
    }

    fn source_closed(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        #[cfg(feature = "test-fixtures")]
        {
            let Some(close) = self
                .registered()
                .as_ref()
                .map(crate::member_streams::Registered::close_signal)
            else {
                return Box::pin(std::future::pending());
            };
            let node = self.node.get();
            Box::pin(async move {
                tokio::select! {
                    biased;
                    () = close.notified() => {}
                    () = fixture::until_member_streams_refused(node) => {}
                }
            })
        }
        #[cfg(not(feature = "test-fixtures"))]
        {
            Box::pin(std::future::pending())
        }
    }
}

impl Drop for MemberStream {
    fn drop(&mut self) {
        let _scope = self
            .alias
            .clone()
            .map(crate::seam_node_state::enter_database);
        if let Some(registered) = self.registered().take() {
            crate::member_streams::ended(registered, riffdb_api_grpc::MemberStreamEnd::Transport);
        }
    }
}

/// Reaches members over verified TLS under the node's member leaf alone: no
/// credential is sent (ADR-0393 Amendment 1 decision 2).
struct GrpcControlTransport {
    tls: Arc<MemberTlsSource>,
    database: Arc<str>,
    /// One lazily connected client per (endpoint, TLS identity, identities
    /// of the other recorded members), under the member TLS snapshot they
    /// were connected with; a reloaded snapshot drops them, so every new
    /// connection uses it (NET-007).
    clients: Arc<Mutex<ConnectedClients>>,
    /// Shared per-peer `AppendBatch` coalescer active when `>= 2` Raft
    /// databases share this node (`ADR-0444` Decision 3).
    coalescer: Arc<coalescer::AppendBatchCoalescer>,
}

/// The member TLS snapshot the clients were connected under, a monotonic
/// generation counter, and the cached clients.
type ConnectedClients = (
    Option<Arc<member_tls::MemberTls>>,
    u64,
    BTreeMap<ClientKey, (u64, ControlPlaneWireClient)>,
);

type ClientKey = (String, String, Vec<String>);

/// This node's member TLS material: the member CA, its own leaf and key
/// (ADR-0393 decisions 1, 2 and 6) and the member CRL (decision 10), read
/// outside the async runtime.
async fn load_member_tls(settings: Arc<ControlPlaneSettings>) -> Option<member_tls::MemberTls> {
    riffdb_commit::seam_ports::spawn_blocking(move || {
        read_member_tls(&settings).map(|(tls, _)| tls)
    })
    .await
    .ok()?
}

/// The identities of the files one member TLS snapshot was read from: the
/// member CA, the leaf, the key and the CRL.
type MemberTlsFiles = [Option<crate::daemon::TransportFileIdentity>; 4];

/// The files' identities as they stand now; `None` when one cannot be read.
fn member_tls_files(settings: &ControlPlaneSettings) -> Option<MemberTlsFiles> {
    let identity = |path: &std::path::Path, private| {
        crate::daemon::transport_file_identity(path, private).ok()
    };
    Some([
        Some(identity(&settings.trust_root, false)?),
        Some(identity(&settings.certificate_chain, false)?),
        Some(identity(&settings.private_key, true)?),
        match &settings.revocation_list {
            Some(path) => Some(identity(path, false)?),
            None => None,
        },
    ])
}

/// Reads one complete member TLS snapshot and the files it came from.
fn read_member_tls(
    settings: &ControlPlaneSettings,
) -> Option<(member_tls::MemberTls, MemberTlsFiles)> {
    use rustls_pki_types::{CertificateDer, pem::PemObject};
    let (roots, ca) =
        crate::daemon::read_transport_file(&settings.trust_root, MAX_TRUST_ROOT_BYTES, false)
            .ok()?;
    let mut count = 0_usize;
    for certificate in CertificateDer::pem_slice_iter(&roots).take(65) {
        certificate.ok()?;
        count += 1;
    }
    if !(1..=64).contains(&count) {
        return None;
    }
    let (certificate, leaf) = crate::daemon::read_transport_file(
        &settings.certificate_chain,
        MAX_TRUST_ROOT_BYTES,
        false,
    )
    .ok()?;
    let (key, key_file) =
        crate::daemon::read_transport_file(&settings.private_key, MAX_TRUST_ROOT_BYTES, true)
            .ok()?;
    let (crls, crl) = match &settings.revocation_list {
        Some(path) => {
            let (lists, identity) = crate::daemon::load_revocation_lists(path).ok()?;
            (lists, Some(identity))
        }
        None => (Vec::new(), None),
    };
    let tls = member_tls::MemberTls::from_pem(&roots, &certificate, &key, crls)?;
    Some((tls, [Some(ca), Some(leaf), Some(key_file), crl]))
}

/// How often the outbound member TLS snapshot looks for changed files.
const MEMBER_TLS_RELOAD_INTERVAL: Duration = Duration::from_secs(1);

/// This node's member TLS material for the life of its plane, reloaded
/// under NET-007 (ADR-0393 decisions 9 and 10): at most once per
/// [`MEMBER_TLS_RELOAD_INTERVAL`] it compares the files' identities, and on
/// a change reads a complete new snapshot, which new connections and
/// in-request leaf checks then use. A snapshot that cannot be read, or whose
/// member CA does not verify this node's own leaf for its identity, is
/// rejected and the last one kept; the same files are not read again.
pub(super) struct MemberTlsSource {
    settings: Arc<ControlPlaneSettings>,
    state: Mutex<MemberTlsState>,
}

struct MemberTlsState {
    current: Arc<member_tls::MemberTls>,
    files: Option<MemberTlsFiles>,
    rejected: Option<MemberTlsFiles>,
    checked: riffdb_commit::seam_ports::SeamInstant,
}

impl MemberTlsSource {
    async fn load(settings: Arc<ControlPlaneSettings>) -> Option<Self> {
        let reader = Arc::clone(&settings);
        let (tls, files) =
            riffdb_commit::seam_ports::spawn_blocking(move || read_member_tls(&reader))
                .await
                .ok()??;
        Some(Self {
            settings,
            state: Mutex::new(MemberTlsState {
                current: Arc::new(tls),
                files: Some(files),
                rejected: None,
                checked: riffdb_commit::seam_ports::now(),
            }),
        })
    }

    /// The current snapshot, after a due check for changed files.
    fn current(&self) -> Arc<member_tls::MemberTls> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.checked.elapsed() >= MEMBER_TLS_RELOAD_INTERVAL {
            self.reload(&mut state);
        }
        Arc::clone(&state.current)
    }

    fn reload(&self, state: &mut MemberTlsState) {
        state.checked = riffdb_commit::seam_ports::now();
        let observed = member_tls_files(&self.settings);
        if observed.is_none() || observed == state.files || observed == state.rejected {
            return;
        }
        match read_member_tls(&self.settings) {
            Some((tls, files)) if tls.own_leaf_valid(&self.settings.own.tls_identity, &[]) => {
                state.current = Arc::new(tls);
                state.files = Some(files);
                state.rejected = None;
            }
            _ => {
                crate::operational_logging::emit(
                    crate::operational_logging::OperationalEvent::TransportReloadRejected {
                        material: false,
                    },
                );
                state.rejected = observed;
            }
        }
    }
}

/// A lazily connected channel to the recorded member whose cluster listener
/// is `endpoint`, presenting this node's member leaf and accepting only a
/// server leaf valid for that member's recorded identity and for no other
/// member's (ADR-0393 decisions 3, 6 and 8, CPC-024): a member follower's
/// replication source. `None` without a configured control plane, when no
/// recorded member's endpoint is `endpoint`, or when the member material or
/// the recorded membership cannot be read.
pub(crate) async fn member_source_channel(endpoint: &str) -> Option<tonic::transport::Channel> {
    let settings = host().control_plane.settings.get().cloned()?;
    let wanted = riffdb_config::CanonicalHttpsEndpoint::parse(endpoint).ok()?;
    let members = recorded_members()?
        .into_iter()
        .map(|(_, member)| member)
        .collect::<Vec<_>>();
    let source = members.iter().find(|member| {
        riffdb_config::CanonicalHttpsEndpoint::parse(&member.endpoint)
            .is_ok_and(|recorded| recorded == wanted)
    })?;
    let others = members
        .iter()
        .filter(|member| member.tls_identity != source.tls_identity)
        .map(|member| member.tls_identity.clone())
        .collect::<Vec<_>>();
    let tls = load_member_tls(settings).await?;
    let connector = tls.connector(&source.tls_identity, others, CONNECT_TIMEOUT)?;
    Some(https_endpoint(&source.endpoint)?.connect_with_connector_lazy(connector))
}

/// Whether this node's own member leaf may be presented on a member stream:
/// valid now, for its `tls_identity` and for no other recorded member's, as
/// its plane requires before it starts (ADR-0393 decisions 2 and 8). A node
/// without one never streams as a member, so it refuses to follow rather
/// than wait on a source that refuses it.
pub(crate) async fn own_member_leaf_usable() -> bool {
    let state = host();
    let Some(settings) = state.control_plane.settings.get().cloned() else {
        return false;
    };
    let Some(tls) = load_member_tls(Arc::clone(&settings)).await else {
        return false;
    };
    // The running plane holds the store once it starts; before then the
    // opened store names this node.
    let me = match running() {
        Some(plane) => Some(plane.node_id()),
        None => state
            .control_plane
            .store
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|store| store.identity().node_id),
    };
    let Some(me) = me else {
        return false;
    };
    let others = recorded_members()
        .unwrap_or_default()
        .into_iter()
        .filter(|(id, _)| *id != me)
        .map(|(_, member)| member.tls_identity)
        .collect::<Vec<_>>();
    tls.own_leaf_valid(&settings.own.tls_identity, &others)
}

/// Every member record this node holds: the running plane's applied
/// membership, else the opened store's applied or initial one. `None` when
/// none can be read.
fn recorded_members() -> Option<Vec<(ControlNodeIdV1, ControlMemberV1)>> {
    let state = host();
    let membership = match running() {
        // A plane started before its node's first graph (`start_held`) has
        // applied no membership recording it while it joins: like the
        // opened store, it reads its initial membership until then.
        Some(plane) => {
            let applied = plane.applied();
            let recorded = applied.membership_log_id.is_some()
                && applied.membership.members().contains_key(&plane.node_id());
            match state
                .control_plane
                .settings
                .get()
                .and_then(|settings| settings.initial.as_ref())
            {
                Some(initial) if !recorded => initial.membership.clone(),
                _ => applied.membership,
            }
        }
        None => {
            let store = state
                .control_plane
                .store
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()?;
            match store.read_initial_membership().ok()? {
                Some(initial) => initial.membership,
                None => store.read_state_machine().ok()?.membership,
            }
        }
    };
    Some(
        membership
            .members()
            .iter()
            .map(|(id, member)| (*id, member.clone()))
            .collect(),
    )
}

impl GrpcControlTransport {
    async fn load(settings: Arc<ControlPlaneSettings>) -> Option<Self> {
        let database = Arc::from(settings.database.as_str());
        let pool = SharedTransportPool::get_or_load(settings).await?;
        Some(Self {
            tls: Arc::clone(&pool.tls),
            database,
            clients: Arc::clone(&pool.clients),
            coalescer: Arc::clone(&pool.coalescer),
        })
    }

    fn client(
        &self,
        member: &ControlMemberV1,
        others: &[String],
    ) -> Option<(ClientKey, u64, ControlPlaneWireClient)> {
        let key = (
            member.endpoint.clone(),
            member.tls_identity.clone(),
            others.to_vec(),
        );
        let tls = self.tls.current();
        let mut guard = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        let (snapshot, next_gen, clients) = &mut *guard;
        if !snapshot
            .as_ref()
            .is_some_and(|held| Arc::ptr_eq(held, &tls))
        {
            clients.clear();
            *snapshot = Some(Arc::clone(&tls));
        }
        if let Some((generation, client)) = clients.get(&key) {
            return Some((key, *generation, client.clone()));
        }
        // The connector performs the TLS: it verifies the member's chain and
        // that its leaf names the member exactly and no other recorded
        // member, and presents this node's certificate.
        let connector = tls.connector(
            member.tls_identity.as_str(),
            others.to_vec(),
            CONNECT_TIMEOUT,
        )?;
        let channel = https_endpoint(&member.endpoint)?.connect_with_connector_lazy(connector);
        let client = ControlPlaneWireClient::new(channel);
        // Records change; keep at most a bounded set of clients.
        if clients.len() >= 2 * MAX_CONTROL_MEMBERS_V1 {
            clients.clear();
        }
        *next_gen = next_gen.wrapping_add(1);
        let generation = *next_gen;
        clients.insert(key.clone(), (generation, client.clone()));
        Some((key, generation, client))
    }
}

/// The channel endpoint of a member recorded with an `https` endpoint; no
/// other scheme is accepted. The member connector always performs TLS, so
/// the channel is handed the same authority under `http`: tonic would
/// otherwise layer its own TLS, without the exact-name check, over it.
fn https_endpoint(endpoint: &str) -> Option<Endpoint> {
    let recorded = Endpoint::from_shared(endpoint.to_owned()).ok()?;
    let uri = recorded.uri();
    if uri.scheme_str() != Some("https") || uri.host().is_none() {
        return None;
    }
    Endpoint::from_shared(format!("http://{}", uri.authority()?))
        .ok()
        .map(|ep| {
            ep.http2_keep_alive_interval(Duration::from_secs(2))
                .keep_alive_timeout(Duration::from_secs(2))
                .keep_alive_while_idle(true)
        })
}

impl ControlPeerTransport for GrpcControlTransport {
    fn call(
        &self,
        member: &ControlMemberV1,
        others: &[String],
        request: ControlRpcRequest,
        timeout: Duration,
    ) -> ControlRpcFuture {
        let client = self.client(member, others);
        let clients = Arc::clone(&self.clients);
        let coalescer = Arc::clone(&self.coalescer);
        let encoded = wire::encode_request(&request);
        let database = Arc::clone(&self.database);
        let multi_db_active = crate::seam_node_state::current().database_count() >= 2;
        Box::pin(async move {
            let (method, mut bytes) = encoded?;
            #[cfg(feature = "test-fixtures")]
            if fixture::control_cut_for(method) {
                return Err(ControlTransportError::Unreachable);
            }
            let (key, generation, client) = client.ok_or(ControlTransportError::Unreachable)?;
            let map_wire_error = |error: ControlPlaneWireError| match error {
                ControlPlaneWireError::Unreachable => ControlTransportError::Unreachable,
                ControlPlaneWireError::Timeout => ControlTransportError::Timeout,
                ControlPlaneWireError::Unauthenticated => ControlTransportError::Unauthenticated,
                ControlPlaneWireError::Refused | ControlPlaneWireError::Unimplemented => {
                    ControlTransportError::Refused(ControlRpcRefusal::Unavailable)
                }
            };
            // ADR-0444 Decision 3: single-database nodes bypass coalescing and
            // send unary Append directly; multi-database nodes (>= 2 Raft DBs)
            // coalesce Append RPCs per peer with automatic UNIMPLEMENTED fallback.
            if multi_db_active
                && method == ControlRpcMethodV1::Append
                && let Ok(alias) = riffdb_types::DatabaseAlias::new(&*database)
            {
                match coalescer
                    .submit(
                        key.clone(),
                        generation,
                        client.clone(),
                        Some(Arc::clone(&clients)),
                        alias,
                        bytes,
                        timeout,
                    )
                    .await
                {
                    coalescer::CoalescedOutcome::Completed(result) => {
                        let response = result.map_err(map_wire_error)?;
                        return wire::decode_reply(method, &response);
                    }
                    coalescer::CoalescedOutcome::FallbackUnary(original_bytes) => {
                        bytes = original_bytes;
                    }
                }
            }
            // Evict the cached channel on timeout, transport failure, OR outer
            // future cancellation (e.g. `PeerClient::send`'s outer timeout
            // dropping this future before `tonic` resolves), so a peer resuming
            // from a storage stall or transient network freeze is redialed
            // cleanly instead of pinning RPCs on a stalled HTTP/2 connection.
            struct EvictOnDrop {
                clients: Arc<Mutex<ConnectedClients>>,
                key: Option<(ClientKey, u64)>,
            }
            impl Drop for EvictOnDrop {
                fn drop(&mut self) {
                    if let Some((key, generation)) = self.key.take() {
                        let mut guard = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
                        if guard
                            .2
                            .get(&key)
                            .is_some_and(|(cached_gen, _)| *cached_gen == generation)
                        {
                            guard.2.remove(&key);
                        }
                    }
                }
            }
            let mut evict = EvictOnDrop {
                clients,
                key: Some((key, generation)),
            };
            let response = client
                .call(method, bytes, &database, timeout)
                .await
                .map_err(|error| {
                    if matches!(
                        error,
                        ControlPlaneWireError::Unauthenticated
                            | ControlPlaneWireError::Refused
                            | ControlPlaneWireError::Unimplemented
                    ) {
                        evict.key = None;
                    }
                    map_wire_error(error)
                })?;
            evict.key = None;
            wire::decode_reply(method, &response)
        })
    }
}

/// The designee hint this member gives in a `NOT_DESIGNEE` answer: the node
/// its applied latest designation names (ADR-0410 Amendment 7 decision 1),
/// which a test fixture may replace.
fn fixture_hint(designee: std::num::NonZeroU64) -> std::num::NonZeroU64 {
    #[cfg(feature = "test-fixtures")]
    if let Some(hint) = std::num::NonZeroU64::new(fixture::designee_hint(designee.get())) {
        return hint;
    }
    designee
}

#[cfg(feature = "test-fixtures")]
pub(crate) mod fixture {
    //! The test-fixture daemon's control plane, configured from its
    //! environment: the seed node walks the learner, joint and final phases
    //! to its configured members and collects frontier reports; each node
    //! reports when it starts leading.

    use std::collections::{BTreeMap, BTreeSet};
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use riffdb_replication::{ControlPlane, ControlPlaneConfig, ControlPlaneError};
    use riffdb_storage_api::control_store::{
        ControlAcknowledgementModeV1, ControlClusterIdV1, ControlClusterInitV1,
        ControlInitialMembershipV1, ControlMemberV1, ControlMembershipV1, ControlNodeEntropyV1,
        ControlNodeIdV1, ControlReplicationPolicyV1,
    };
    use riffdb_types::DatabaseId;

    use super::ControlPlaneSettings;

    /// Observation lines start with this.
    const PREFIX: &str = "riffdb-control-plane-fixture-v1";

    /// What the fixture daemon does with its plane.
    pub(crate) struct Driver {
        /// Members the seed node forms the group with; empty on other nodes.
        members: Vec<(ControlNodeIdV1, ControlMemberV1)>,
        /// Those of `members` the seed keeps as learners: recorded from the
        /// first phase on, never voters.
        learners: BTreeSet<ControlNodeIdV1>,
        /// Receives one observation line at a time.
        observe: fn(&str),
    }

    fn hex<const N: usize>(text: &str) -> Option<[u8; N]> {
        if text.len() != 2 * N {
            return None;
        }
        let mut bytes = [0_u8; N];
        for (index, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(text.get(2 * index..2 * index + 2)?, 16).ok()?;
        }
        Some(bytes)
    }

    /// Member `id`, whose certificate is valid for `node-<id>.example.com`,
    /// recorded with the primary's registration hold for it, if any.
    fn member(id: ControlNodeIdV1, endpoint: &str, hold: Option<[u8; 16]>) -> ControlMemberV1 {
        ControlMemberV1 {
            endpoint: endpoint.to_owned(),
            tls_identity: format!("node-{}.example.com", id.get()),
            registration_hold: hold,
        }
    }

    /// Parses one `id@endpoint` record, optionally followed by `#` and the
    /// member's registration hold in 32 hex digits.
    fn record(entry: &str) -> Option<(ControlNodeIdV1, ControlMemberV1)> {
        let (id, rest) = entry.split_once('@')?;
        let id = ControlNodeIdV1::new(id.parse().ok()?)?;
        let (endpoint, hold) = match rest.split_once('#') {
            Some((endpoint, hold)) => (endpoint, Some(hex(hold)?)),
            None => (rest, None),
        };
        Some((id, member(id, endpoint, hold)))
    }

    /// Reads the fixture's control-plane settings from the environment:
    ///
    /// - `RIFFDB_TEST_CONTROL_NODE`: this node's id;
    /// - `RIFFDB_TEST_CONTROL_CLUSTER`: 32 hex digits; required on a seed
    ///   node, and absent on a node that awaits `cluster init`, which neither
    ///   seeds nor joins;
    /// - `RIFFDB_TEST_CONTROL_TRUST_ROOT`: the member CA;
    /// - optionally, `RIFFDB_TEST_CONTROL_CRL`: the member CA's revocation
    ///   list;
    /// - `RIFFDB_TEST_CONTROL_CREDENTIAL`: the replication credential;
    /// - `RIFFDB_TEST_CONTROL_CERTIFICATE`, `RIFFDB_TEST_CONTROL_KEY`: the
    ///   node's member leaf, valid for `node-<id>.example.com`;
    /// - `RIFFDB_TEST_CONTROL_LISTEN`: the cluster listener's address;
    /// - optionally, `RIFFDB_TEST_CONTROL_HOLD`: the primary's registration
    ///   hold for this node in 32 hex digits, recorded in its member record;
    /// - on the seed node only, `RIFFDB_TEST_CONTROL_SEED`: the database id
    ///   in 32 hex digits, and `RIFFDB_TEST_CONTROL_MEMBERS`: comma-separated
    ///   `id@endpoint[#hold]`, its own first; optionally
    ///   `RIFFDB_TEST_CONTROL_LEARNERS`, comma-separated ids of those members
    ///   it keeps as learners; optionally
    ///   `RIFFDB_TEST_CONTROL_POLICY`, the replicated policy (`local`, the
    ///   default, `quorum:<count>` or `quorum:<count>:auto`);
    /// - on any other node, `RIFFDB_TEST_CONTROL_INITIAL`: the `member add`
    ///   output it is started with, as `<cluster hex>;` followed by
    ///   comma-separated `voter:id@endpoint[#hold]` or
    ///   `learner:id@endpoint[#hold]`.
    ///
    /// Returns `None` when a value is missing or malformed.
    fn settings(observe: fn(&str)) -> Option<ControlPlaneSettings> {
        let var = |name: &str| std::env::var(name).ok();
        let node = var("RIFFDB_TEST_CONTROL_NODE")?.parse::<u64>().ok()?;
        let node_entropy = ControlNodeEntropyV1::from_bytes(node.to_le_bytes());
        let me = node_entropy.node_id()?;
        let cluster_id = match var("RIFFDB_TEST_CONTROL_CLUSTER") {
            Some(text) => Some(ControlClusterIdV1::new(hex(&text)?)?),
            None => None,
        };
        let mut members = Vec::new();
        let mut learners = BTreeSet::new();
        let mut seed = None;
        if let Some(database) = var("RIFFDB_TEST_CONTROL_SEED") {
            for id in var("RIFFDB_TEST_CONTROL_LEARNERS")
                .unwrap_or_default()
                .split(',')
                .filter(|id| !id.is_empty())
                .take(16)
            {
                learners.insert(ControlNodeIdV1::new(id.parse().ok()?)?);
            }
            for entry in var("RIFFDB_TEST_CONTROL_MEMBERS")?.split(',').take(16) {
                members.push(record(entry)?);
            }
            let (first, own) = members.first()?.clone();
            if first != me {
                return None;
            }
            let init = ControlClusterInitV1 {
                database_id: DatabaseId::from_bytes(hex(&database)?).ok()?,
                cluster_id: cluster_id?,
                epoch_base: 1,
                policy: match var("RIFFDB_TEST_CONTROL_POLICY") {
                    Some(text) => policy(&text)?,
                    None => policy("local")?,
                },
            };
            seed = Some((init, own));
        }
        let initial = match var("RIFFDB_TEST_CONTROL_INITIAL") {
            Some(output) => Some(initial_membership(&output)?),
            None => None,
        };
        // A node that neither seeds nor joins awaits `cluster init`.
        if seed.is_some() && initial.is_some() {
            return None;
        }
        let listen: std::net::SocketAddr = var("RIFFDB_TEST_CONTROL_LISTEN")?.parse().ok()?;
        let advertise =
            var("RIFFDB_TEST_CONTROL_ADVERTISE").unwrap_or_else(|| format!("https://{listen}"));
        let hold = match var("RIFFDB_TEST_CONTROL_HOLD") {
            Some(text) => Some(hex(&text)?),
            None => None,
        };
        Some(ControlPlaneSettings {
            node_entropy: Some(node_entropy),
            cluster_id,
            seed,
            initial,
            listen,
            own: member(me, &advertise, hold),
            trust_root: PathBuf::from(var("RIFFDB_TEST_CONTROL_TRUST_ROOT")?),
            revocation_list: var("RIFFDB_TEST_CONTROL_CRL").map(PathBuf::from),
            credential_file: PathBuf::from(var("RIFFDB_TEST_CONTROL_CREDENTIAL")?),
            certificate_chain: PathBuf::from(var("RIFFDB_TEST_CONTROL_CERTIFICATE")?),
            private_key: PathBuf::from(var("RIFFDB_TEST_CONTROL_KEY")?),
            // The alias the plane governs; a test names another to see a
            // configuration that does not hold it refused.
            database: var("RIFFDB_TEST_CONTROL_DATABASE").unwrap_or_else(|| "default".to_owned()),
            config: ControlPlaneConfig {
                lease_duration: Duration::from_millis(1_500),
                election_timeout_min: Duration::from_millis(750),
                heartbeat_interval: Duration::from_millis(150),
                max_clock_rate_error_ppm: 50_000,
                snapshot_after_entries: 512,
                entries_kept_after_snapshot: 64,
            },
            driver: Some(Driver {
                members,
                learners,
                observe,
            }),
            joins_from_file: false,
            join_refusal: None,
            first_bootstrap: match var("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP") {
                Some(text) => Some(first_bootstrap(&text)?),
                None => None,
            },
        })
    }

    /// Parses `<designee node>:<database hex>:<incarnation>`: what a join
    /// file names for an empty directory's first bootstrap (ADR-0414
    /// Amendments 1 and 2), in place of a configured source.
    fn first_bootstrap(text: &str) -> Option<super::FirstBootstrap> {
        let mut parts = text.split(':');
        let designee = parts.next()?.parse::<u64>().ok()?;
        let database_id = hex(parts.next()?)?;
        let history_incarnation = parts.next()?.parse::<u64>().ok()?;
        if parts.next().is_some() {
            return None;
        }
        Some(super::FirstBootstrap {
            designee: ControlNodeEntropyV1::from_bytes(designee.to_le_bytes()).node_id()?,
            database_id,
            history_incarnation,
        })
    }

    /// Parses a seed's replicated policy: `local`, `quorum:<count>`, or
    /// `quorum:<count>:auto` for automatic failover.
    fn policy(text: &str) -> Option<ControlReplicationPolicyV1> {
        let mut parts = text.split(':');
        let policy = match (parts.next()?, parts.next(), parts.next()) {
            ("local", None, None) => ControlReplicationPolicyV1 {
                mode: ControlAcknowledgementModeV1::Local,
                acknowledgement_count: 0,
                auto_failover: false,
            },
            ("quorum", Some(count), auto) => ControlReplicationPolicyV1 {
                mode: ControlAcknowledgementModeV1::Quorum,
                acknowledgement_count: count.parse().ok().filter(|count| *count > 0)?,
                auto_failover: match auto {
                    None => false,
                    Some("auto") => true,
                    Some(_) => return None,
                },
            },
            _ => return None,
        };
        parts.next().is_none().then_some(policy)
    }

    /// Parses `<cluster hex>;voter:id@endpoint[#hold],learner:...,...`.
    fn initial_membership(output: &str) -> Option<ControlInitialMembershipV1> {
        let (cluster, entries) = output.split_once(';')?;
        let mut voters = BTreeSet::new();
        let mut members = BTreeMap::new();
        for entry in entries.split(',').take(16) {
            let (role, entry) = entry.split_once(':')?;
            let (id, record) = record(entry)?;
            match role {
                "voter" => {
                    voters.insert(id);
                }
                "learner" => {}
                _ => return None,
            }
            members.insert(id, record);
        }
        Some(ControlInitialMembershipV1 {
            cluster_id: ControlClusterIdV1::new(hex(cluster)?)?,
            membership: ControlMembershipV1::new(vec![voters], members).ok()?,
        })
    }

    /// Configures this fixture process's control plane from its environment.
    /// Returns false when one is configured but malformed.
    pub(crate) fn install_from_environment(observe: fn(&str)) -> bool {
        if std::env::var_os("RIFFDB_TEST_CONTROL_NODE").is_none() {
            return true;
        }
        let _ = OBSERVE.set(observe);
        settings(observe).is_some_and(super::install)
    }

    /// Whether this fixture process's environment-installed control plane
    /// hosts database `alias`.
    pub(crate) fn hosts(alias: &str) -> bool {
        let Ok(parsed) = riffdb_types::DatabaseAlias::new(alias) else {
            return false;
        };
        crate::seam_node_state::get_database(&parsed)
            .is_some_and(|db_state| db_state.control_plane.settings.get().is_some())
    }

    static OBSERVE: std::sync::OnceLock<fn(&str)> = std::sync::OnceLock::new();

    /// Writes one observation line, once the fixture's plane is configured.
    pub(crate) fn observe(line: &str) {
        if let Some(observe) = OBSERVE.get() {
            observe(&format!("{PREFIX}\t{line}"));
        }
    }

    /// Exits the process at a named step of `follower rebootstrap` on the
    /// designated primary when a test asks for it
    /// (`RIFFDB_REBOOTSTRAP_CRASH_EDGE`): after the permission commits, or
    /// after the accepted-loss receipt commits and before its answer.
    /// A crash edge of `cluster switchover` (ADR-0387 Amendment 2 item 7):
    /// when `RIFFDB_SWITCHOVER_CRASH_EDGE` names `name`, reports
    /// `switchover-edge` and exits.
    pub(crate) fn switchover_edge(name: &str) {
        if std::env::var("RIFFDB_SWITCHOVER_CRASH_EDGE")
            .ok()
            .as_deref()
            == Some(name)
        {
            observe(&format!("switchover-edge\t{name}"));
            std::process::exit(91);
        }
    }

    /// The member whose streams the file named by
    /// `RIFFDB_TEST_MEMBER_STREAMS_REFUSED` names, while it exists: the
    /// primary closes that member's streams and refuses its opens as
    /// unavailable, as for a member it cannot serve (ADR-0387 Amendment 8
    /// item 8). Reports `member-streams-refused` once per episode, once the
    /// member's streams are closed.
    pub(crate) fn member_streams_refused(node: u64) -> bool {
        static REPORTED: AtomicBool = AtomicBool::new(false);
        let refused = std::env::var_os("RIFFDB_TEST_MEMBER_STREAMS_REFUSED")
            .and_then(|path| std::fs::read_to_string(path).ok())
            .is_some_and(|named| named.trim() == node.to_string());
        if !refused {
            REPORTED.store(false, Ordering::Release);
        } else if !REPORTED.swap(true, Ordering::AcqRel) {
            // Closed, and gone from the primary's member streams, before the
            // report, so a test that reads it finds the member detached.
            crate::member_streams::close_streams_of(node);
            observe(&format!("member-streams-refused\t{node}"));
        }
        refused
    }

    /// Completes once member `node`'s streams are refused (polled).
    pub(crate) async fn until_member_streams_refused(node: u64) {
        while !member_streams_refused(node) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// While the file named by `RIFFDB_TEST_SWITCHOVER_CAUGHT_UP_HOLD` exists,
    /// `cluster switchover` pauses right after `caught_up` succeeds and before
    /// closing admission, reporting `switchover-caught-up` once so a test can
    /// advance the primary's durable tail past what the target acknowledged
    /// before the hold begins; gives up after two minutes.
    pub(crate) async fn wait_switchover_caught_up() {
        if !held("RIFFDB_TEST_SWITCHOVER_CAUGHT_UP_HOLD") {
            return;
        }
        observe("switchover-caught-up");
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        for _ in 0..12_000 {
            if !held("RIFFDB_TEST_SWITCHOVER_CAUGHT_UP_HOLD") {
                break;
            }
            tick.tick().await;
        }
    }

    /// While the file named by `RIFFDB_TEST_SWITCHOVER_DROPS_TARGET_STREAM`
    /// exists, `cluster switchover` closes the target's member streams as it
    /// closes admission (ADR-0387 Amendment 8 item 8), and reports
    /// `member-streams-closed`.
    pub(crate) fn switchover_drops_target_stream(target: u64) {
        if held("RIFFDB_TEST_SWITCHOVER_DROPS_TARGET_STREAM") {
            let closed = crate::member_streams::close_streams_of(target);
            observe(&format!("member-streams-closed\t{target}\t{closed}"));
        }
    }

    /// Whether a test fails `cluster switchover`'s leadership transfer: while
    /// the file named by `RIFFDB_TEST_SWITCHOVER_TRANSFER_FAIL` exists, the
    /// transfer is not sent, as a refused or lost `TimeoutNow` would be.
    pub(crate) fn switchover_transfer_fails() -> bool {
        let fails = held("RIFFDB_TEST_SWITCHOVER_TRANSFER_FAIL");
        if fails {
            observe("switchover-transfer-failed");
        }
        fails
    }

    pub(crate) fn rebootstrap_edge(name: &str) {
        if std::env::var("RIFFDB_REBOOTSTRAP_CRASH_EDGE")
            .ok()
            .as_deref()
            == Some(name)
        {
            observe(&format!("rebootstrap-edge\t{name}"));
            std::process::exit(91);
        }
    }

    /// Reports a member's durable applied application commit head, only
    /// when the test asked for it with `RIFFDB_TEST_OBSERVE_APPLIED`, so no
    /// other test sees the lines.
    pub(crate) fn observe_applied(head: u64) {
        if std::env::var_os("RIFFDB_TEST_OBSERVE_APPLIED").is_some() {
            observe(&format!("member-applied\t{head}"));
        }
    }

    /// Reports the application commit head carried by a `FrontierReport`, only
    /// when the test asked for it with `RIFFDB_TEST_OBSERVE_FRONTIER_REPORT`.
    pub(crate) fn observe_frontier_report(head: u64) {
        if std::env::var_os("RIFFDB_TEST_OBSERVE_FRONTIER_REPORT").is_some() {
            observe(&format!("frontier-report\t{head}"));
        }
    }

    /// Raised once the daemon begins stopping a follower generation, and
    /// lowered when the next one starts, so a later generation's crossing
    /// in the same process is held again.
    static CROSSING_STOPPED: AtomicBool = AtomicBool::new(false);

    /// Releases a held `Fork` crossing: the daemon is stopping its follower
    /// generation.
    pub(crate) fn release_crossing_at_stop() {
        CROSSING_STOPPED.store(true, Ordering::Release);
    }

    /// A follower generation starts: a crossing it holds stays held until
    /// its own stop or the file's removal.
    pub(crate) fn arm_crossing_hold() {
        CROSSING_STOPPED.store(false, Ordering::Release);
    }

    /// Whether the file named by the environment variable `name` exists.
    fn held(name: &str) -> bool {
        std::env::var_os(name).is_some_and(|path| PathBuf::from(path).exists())
    }

    /// Reports `line` once per episode of `flag` being raised: true only on
    /// the call that raised it.
    fn report_once(flag: &AtomicBool, raised: bool, line: &str) {
        if !raised {
            flag.store(false, Ordering::Release);
        } else if !flag.swap(true, Ordering::AcqRel) {
            observe(line);
        }
    }

    static CUT_REPORTED: AtomicBool = AtomicBool::new(false);
    static PUBLICATION_REPORTED: AtomicBool = AtomicBool::new(false);
    static REGISTRATION_REPORTED: AtomicBool = AtomicBool::new(false);
    /// The test's cut of this node's control traffic: while the file named by
    /// `RIFFDB_TEST_CONTROL_CUT` exists, every control RPC this node sends
    /// fails as unreachable and every one it receives is refused as
    /// unavailable, so its peers hear nothing from it and it hears nothing
    /// from them; the data plane is untouched. If the file contains
    /// `after-rollback-check`, pre-participation `RollbackCheck` RPCs pass so
    /// a test can isolate post-startup Raft participation from leader contact
    /// without bypassing ADR-0387 Amendment 10. Reports `control-cut` once.
    pub(crate) fn control_cut_for(method: super::ControlRpcMethodV1) -> bool {
        let Some(path) = std::env::var_os("RIFFDB_TEST_CONTROL_CUT").map(PathBuf::from) else {
            return false;
        };
        let Ok(contents) = std::fs::read_to_string(&path) else {
            return false;
        };
        if method == super::ControlRpcMethodV1::RollbackCheck
            && contents.trim() == "after-rollback-check"
        {
            return false;
        }
        report_once(&CUT_REPORTED, true, "control-cut");
        true
    }

    /// Whether the test's hold on the replication stream is raised: the file
    /// named by `RIFFDB_TEST_STREAM_HOLD` exists.
    pub(crate) fn stream_hold_raised() -> bool {
        held("RIFFDB_TEST_STREAM_HOLD")
    }

    /// The test's hold on the replication stream: while the file named by
    /// `RIFFDB_TEST_STREAM_HOLD` exists, the follower receiver keeps a frame
    /// it has just received, before its vote check and its durable append.
    /// Reports `stream-held` with the frame's epoch once, then watches for the
    /// file's removal, the test's explicit release, and reports
    /// `stream-released`; it gives up after two minutes, so a lost release
    /// cannot hold a daemon forever.
    pub(crate) async fn hold_received_frame(epoch: Option<u64>) {
        if !held("RIFFDB_TEST_STREAM_HOLD") {
            return;
        }
        observe(&format!("stream-held\t{}", epoch.unwrap_or_default()));
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        for _ in 0..12_000 {
            if !held("RIFFDB_TEST_STREAM_HOLD") {
                break;
            }
            tick.tick().await;
        }
        observe("stream-released");
    }

    /// The test's hold on a pending attachment's open: while the file named
    /// by `RIFFDB_TEST_ATTACH_HOLD` exists, a follower that has installed its
    /// bootstrap keeps its attaching open back, before the vote check that
    /// decides how it opens. Reports `attach-held` once the plane's
    /// observation is installed (a follower may reach its open first), then
    /// `attach-released` on the file's removal; it gives up after four
    /// minutes, so a lost release cannot hold a daemon forever.
    ///
    /// A file whose content is [`ATTACH_RELEASE_ONE`] releases only the open
    /// it holds: the follower empties the file before it proceeds, so its
    /// next attaching open is held again, with no window in which an open
    /// can pass unheld.
    pub(crate) async fn hold_attach_open() {
        if !held("RIFFDB_TEST_ATTACH_HOLD") {
            return;
        }
        let mut reported = false;
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        for _ in 0..24_000 {
            if !reported && OBSERVE.get().is_some() {
                observe("attach-held");
                reported = true;
            }
            if !held("RIFFDB_TEST_ATTACH_HOLD") || release_one_attach_open() {
                break;
            }
            tick.tick().await;
        }
        observe("attach-released");
    }

    /// The content of an attach hold file that releases one held open.
    const ATTACH_RELEASE_ONE: &[u8] = b"release-one";

    /// Whether the attach hold file asks to release one open; if so, re-arms
    /// it (empties it) so the next open is held.
    fn release_one_attach_open() -> bool {
        let Some(path) = std::env::var_os("RIFFDB_TEST_ATTACH_HOLD") else {
            return false;
        };
        if std::fs::read(&path).ok().as_deref() != Some(ATTACH_RELEASE_ONE) {
            return false;
        }
        std::fs::write(&path, b"").is_ok()
    }

    static RESTART_DONE: AtomicBool = AtomicBool::new(false);
    static RESTART_REQUESTED: AtomicBool = AtomicBool::new(false);

    /// The test's restart of a follower generation: once per appearance of
    /// the file named by `RIFFDB_TEST_GENERATION_RESTART`, the follower's
    /// receiver ends so its generation is quarantined and restarted over the
    /// same store, as an offline maintenance run and its reopen do on a
    /// primary. Reports `generation-restart` when it ends the receiver.
    pub(crate) fn generation_restart_due() -> bool {
        let present = held("RIFFDB_TEST_GENERATION_RESTART");
        if !present {
            RESTART_DONE.store(false, Ordering::Release);
            return false;
        }
        if RESTART_DONE.swap(true, Ordering::AcqRel) {
            return false;
        }
        RESTART_REQUESTED.store(true, Ordering::Release);
        observe("generation-restart");
        true
    }

    /// Completes once [`generation_restart_due`] would request a restart, so
    /// a follower waiting on a quiet stream observes the request without a
    /// frame; a member stream writes no audit (ADR-0387 Amendment 8), so an
    /// idle cluster sends none until the source's idle limit.
    pub(crate) async fn generation_restart_pending() {
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        loop {
            if !RESTART_DONE.load(Ordering::Acquire) && held("RIFFDB_TEST_GENERATION_RESTART") {
                return;
            }
            tick.tick().await;
        }
    }

    /// Takes a restart [`generation_restart_due`] requested.
    pub(crate) fn take_generation_restart() -> bool {
        RESTART_REQUESTED.swap(false, Ordering::AcqRel)
    }

    /// The test's hold on offline maintenance: while the file named by
    /// `RIFFDB_TEST_MAINTENANCE_HOLD` exists, a database whose generation was
    /// quarantined for offline maintenance stays offline, its graph stopped
    /// and unbound from the plane, before the maintenance runs. Reports
    /// `maintenance-held` once, then `maintenance-released` on the file's
    /// removal; it gives up after two minutes, so a lost release cannot hold
    /// a daemon forever.
    pub(crate) async fn hold_maintenance() {
        if !held("RIFFDB_TEST_MAINTENANCE_HOLD") {
            return;
        }
        observe("maintenance-held");
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        for _ in 0..12_000 {
            if !held("RIFFDB_TEST_MAINTENANCE_HOLD") {
                break;
            }
            tick.tick().await;
        }
        observe("maintenance-released");
    }

    /// The test's hold on a `Fork` crossing: while the file named by
    /// `RIFFDB_TEST_CROSSING_HOLD` exists, a follower whose designee refused
    /// its lineage as foreign keeps its generation, serving reads and
    /// acknowledging nothing, before it ends it to cross. Reports `crossing-held` once, then
    /// `crossing-released` on the file's removal or once the daemon stops its
    /// follower generation (so a stop races the crossing's own end at a
    /// fixed point); it gives up after two minutes, so a lost release cannot
    /// hold a daemon forever.
    pub(crate) async fn hold_fork_crossing() {
        if !held("RIFFDB_TEST_CROSSING_HOLD") {
            return;
        }
        observe("crossing-held");
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        for _ in 0..12_000 {
            if !held("RIFFDB_TEST_CROSSING_HOLD") || CROSSING_STOPPED.load(Ordering::Acquire) {
                break;
            }
            tick.tick().await;
        }
        observe("crossing-released");
    }

    /// The test's hold at one bootstrap step, so it can kill the process
    /// there: while the file named by `RIFFDB_TEST_BOOTSTRAP_HOLD` exists and
    /// holds `step`, a process reaching `step` reports `bootstrap-held` with
    /// it and waits for the file to change. The steps are `begun` (the
    /// source's artifact is built and its bootstrap hold committed),
    /// `transfer` (the receiver made its
    /// first page durable), `stated` (a receiver resuming a recovered
    /// transfer has read the sender's statement and not judged it),
    /// `refused` (a receiver refused a sender's statement and has not
    /// answered), `attach-before` (the source is about to commit
    /// an attachment) and `attach-after` (it committed one and has not
    /// answered). It gives up after two minutes, so a lost release cannot
    /// hold a daemon forever.
    pub(crate) fn bootstrap_hold_active(step: &str) -> bool {
        std::env::var_os("RIFFDB_TEST_BOOTSTRAP_HOLD")
            .and_then(|path| std::fs::read_to_string(PathBuf::from(path)).ok())
            .is_some_and(|held| held.trim() == step)
    }

    pub(crate) async fn hold_bootstrap_step(step: &str) {
        if !bootstrap_hold_active(step) {
            return;
        }
        observe(&format!("bootstrap-held\t{step}"));
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        for _ in 0..12_000 {
            if !bootstrap_hold_active(step) {
                break;
            }
            tick.tick().await;
        }
    }

    /// The test's designee hint: while the file named by
    /// `RIFFDB_TEST_DESIGNEE_HINT` exists and holds a nonzero node id, this
    /// member names that node in its `NOT_DESIGNEE` answers instead of the
    /// designee its view names, so a test can make two members' hints
    /// disagree (ADR-0410 Amendment 7 decision 4). Its removal is the
    /// release.
    pub(crate) fn designee_hint(named: u64) -> u64 {
        std::env::var_os("RIFFDB_TEST_DESIGNEE_HINT")
            .and_then(|path| std::fs::read_to_string(PathBuf::from(path)).ok())
            .and_then(|text| text.trim().parse::<u64>().ok())
            .filter(|hint| *hint != 0)
            .unwrap_or(named)
    }

    /// The test's foreign answer: while the file named by
    /// `RIFFDB_TEST_FORK_ANSWER_FOREIGN` exists, a ready designee answers
    /// every tail or follower open of another incarnation `FOREIGN_LINEAGE`,
    /// whatever its retained fact would answer, so a test can assert what a
    /// member does with that answer (ADR-0410 Amendment 5 decision 3).
    pub(crate) fn fork_answers_foreign() -> bool {
        held("RIFFDB_TEST_FORK_ANSWER_FOREIGN")
    }

    /// The test's hold on the seed's formation: while the file named by
    /// `RIFFDB_TEST_FORMATION_HOLD` exists, the seed records none of its
    /// configured members, so a test can act before they are recorded.
    fn formation_held() -> bool {
        held("RIFFDB_TEST_FORMATION_HOLD")
    }

    /// The test's hold on a designee's registrations: while the file named by
    /// `RIFFDB_TEST_REGISTRATION_HOLD` exists, a primary whose store already
    /// writes at its designated epoch registers nothing: before its first
    /// round its cutover has committed and it is not yet ready (ADR-0410
    /// Amendment 5 decision 1); after it, a learner recorded since is not
    /// yet registered (Amendment 3 decision 6). Reports `registration-held` once per
    /// hold.
    pub(crate) fn registration_held() -> bool {
        let held = held("RIFFDB_TEST_REGISTRATION_HOLD");
        report_once(&REGISTRATION_REPORTED, held, "registration-held");
        held
    }

    /// The test's hold on a follower's read publication: while the file named
    /// by `RIFFDB_TEST_PUBLICATION_HOLD` exists, the receiver keeps back the
    /// reads of each frame it made durable, so publication trails the durable
    /// received frontier. Reports `publication-held` with the kept-back
    /// tail's sequence once per hold.
    pub(crate) fn publication_held(tail: riffdb_storage_api::ChangelogHistoryPointV3) -> bool {
        let held = held("RIFFDB_TEST_PUBLICATION_HOLD");
        report_once(
            &PUBLICATION_REPORTED,
            held,
            &format!("publication-held\t{}", tail.sequence().get()),
        );
        held
    }

    /// The test's hold on the read-index gate: while the file named by
    /// `RIFFDB_TEST_GATE_HOLD` exists, a confirmation round does not start.
    /// The round reports `gate-held` once when it finds the hold, then
    /// watches for the file's removal, the test's explicit release; it gives
    /// up after two minutes, so a lost release cannot hold a daemon forever.
    pub(crate) async fn hold_round() {
        let Some(path) = std::env::var_os("RIFFDB_TEST_GATE_HOLD").map(PathBuf::from) else {
            return;
        };
        if !path.exists() {
            return;
        }
        if let Some(observe) = OBSERVE.get() {
            observe(&format!("{PREFIX}	gate-held"));
        }
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        for _ in 0..12_000 {
            if !path.exists() {
                return;
            }
            tick.tick().await;
        }
    }

    /// The test's hold on lease renewal: while the file named by
    /// `RIFFDB_TEST_LEASE_HOLD` exists, the lease is not renewed, so it ends
    /// although heartbeats succeed. The node reports `lease-expired` once
    /// when the held lease has ended, and renews again once the file is
    /// removed, the test's explicit release.
    async fn watch_lease_hold(plane: Arc<ControlPlane>, observe: fn(&str)) {
        let Some(path) = std::env::var_os("RIFFDB_TEST_LEASE_HOLD").map(PathBuf::from) else {
            return;
        };
        let mut reported = false;
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        loop {
            let held = path.exists();
            plane.hold_lease_renewal(held);
            if !held {
                reported = false;
            } else if !reported && plane.held_lease_expired() {
                observe(&format!("{PREFIX}\tlease-expired"));
                reported = true;
            }
            tick.tick().await;
        }
    }

    /// The test's hold on a joiner's rounds: while the file named by
    /// `RIFFDB_TEST_JOIN_ROUND_HOLD` exists, an empty joiner waits before
    /// its next round and reports `join-round-held` once. Its removal is the
    /// release; it gives up after two minutes, so a lost release cannot hold
    /// a daemon forever.
    pub(crate) async fn hold_join_round() {
        let Some(path) = std::env::var_os("RIFFDB_TEST_JOIN_ROUND_HOLD").map(PathBuf::from) else {
            return;
        };
        if !path.exists() {
            return;
        }
        observe("join-round-held");
        let give_up = tokio::time::Instant::now() + Duration::from_secs(120);
        while path.exists() && tokio::time::Instant::now() < give_up {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// The test's hold on elections: while the file named by
    /// `RIFFDB_TEST_ELECTION_HOLD` exists, this node starts no term, so a
    /// survivor of a killed leader keeps its vote, and its answers, in the
    /// dead leader's term. Its removal is the release.
    async fn watch_election_hold(plane: Arc<ControlPlane>) {
        let Some(path) = std::env::var_os("RIFFDB_TEST_ELECTION_HOLD").map(PathBuf::from) else {
            return;
        };
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        let mut was = None;
        loop {
            let held = path.exists();
            if was != Some(held) {
                plane.hold_elections(held);
                was = Some(held);
            }
            tick.tick().await;
        }
    }

    /// The test's hold on apply: while the file named by
    /// `RIFFDB_TEST_APPLY_HOLD` exists, committed control entries wait before
    /// they are applied, so the node's applied designation stays behind its
    /// log while it votes and appends. The node reports `apply-held` once an
    /// entry waits, and applies again once the file is removed.
    async fn watch_apply_hold(plane: Arc<ControlPlane>, observe: fn(&str)) {
        let Some(path) = std::env::var_os("RIFFDB_TEST_APPLY_HOLD").map(PathBuf::from) else {
            return;
        };
        let mut reported = false;
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        loop {
            let held = path.exists();
            plane.hold_apply(held);
            if !held {
                reported = false;
            } else if !reported && plane.apply_waiting() {
                observe(&format!("{PREFIX}\tapply-held"));
                reported = true;
            }
            tick.tick().await;
        }
    }

    /// The test's leadership transfer: once the file named by
    /// `RIFFDB_TEST_TRANSFER` holds a node id, this node, while it leads,
    /// transfers leadership to that voter through the plane's own transfer
    /// path (which closes admission first) and reports `transferred` with
    /// the id, or `transfer-failed` with the refusal. It acts once per file;
    /// the test removes the file.
    ///
    /// A leader transfers only to a voter that answered a frontier report in
    /// its term (ADR-0393 Amendment 1 decision 6(b)), and the plane's own
    /// transfer collects one round bounded by L. A test arms the transfer
    /// once the primary released a write, which under local acknowledgement
    /// says nothing of the target's serving generation: the plane then
    /// refuses with `InvalidMembership` until the target reports. That
    /// refusal is the precondition not yet holding, so the watcher asks
    /// again, bounded, as an operator would; any other refusal is final.
    async fn watch_transfer(plane: Arc<ControlPlane>, observe: fn(&str)) {
        let Some(path) = std::env::var_os("RIFFDB_TEST_TRANSFER").map(PathBuf::from) else {
            return;
        };
        let mut done = false;
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        loop {
            tick.tick().await;
            let Ok(text) = std::fs::read_to_string(&path) else {
                done = false;
                continue;
            };
            if done {
                continue;
            }
            let Some(to) = text
                .trim()
                .parse::<u64>()
                .ok()
                .and_then(riffdb_storage_api::control_store::ControlNodeIdV1::new)
            else {
                continue;
            };
            done = true;
            // Bounded: each refused attempt collected one report round of at
            // most L itself; only the missing-report refusal is retried.
            let mut result = plane.transfer_leadership(to).await;
            for _ in 0..100 {
                if !matches!(result, Err(ControlPlaneError::InvalidMembership)) {
                    break;
                }
                tick.tick().await;
                result = plane.transfer_leadership(to).await;
            }
            match result {
                Ok(()) => observe(&format!("{PREFIX}\ttransferred\t{}", to.get())),
                Err(error) => observe(&format!("{PREFIX}\ttransfer-failed\t{error:?}")),
            }
        }
    }

    /// How long formation waits for this node to lead again after it lost
    /// the lead mid-formation before it reports `form-failed`, so a lost
    /// formation is named, never waited on silently.
    const LEAD_REGAIN_BOUND: Duration = Duration::from_secs(20);

    /// How a formation attempt ended.
    enum Formation {
        /// Every voter is in the membership.
        Formed,
        /// This node stopped leading before formation finished; it resumes
        /// from the membership it holds if it leads again.
        NotLeading,
        /// Formation cannot finish, and why.
        Failed(String),
    }

    async fn propose(plane: &ControlPlane, proposed: ControlMembershipV1) -> Formation {
        // Bounded: the leader's first entry and each earlier change commit
        // within a few heartbeats, and a new leader's writes are refused
        // until its lease is credited though it already reports leading
        // (OpenRaft answers NotLeader); each retry waits one tick.
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        for _ in 0..1_000 {
            match plane.propose_membership(proposed.clone()).await {
                Ok(()) => return Formation::Formed,
                Err(ControlPlaneError::MembershipInProgress) => {
                    tick.tick().await;
                }
                Err(ControlPlaneError::NotLeader) if plane.is_leader() => {
                    tick.tick().await;
                }
                Err(ControlPlaneError::NotLeader) => return Formation::NotLeading,
                Err(error) => return Formation::Failed(format!("propose: {error:?}")),
            }
        }
        Formation::Failed("propose: still in progress".to_owned())
    }

    async fn form(driver: &Driver, plane: &ControlPlane) -> Formation {
        let ids = driver
            .members
            .iter()
            .map(|(id, _)| *id)
            .filter(|id| !driver.learners.contains(id))
            .collect::<BTreeSet<_>>();
        let members = driver.members.iter().cloned().collect::<BTreeMap<_, _>>();
        let me = BTreeSet::from([plane.node_id()]);
        // A restarted seed leading again resumes from the membership it
        // already holds: a joint configuration needs only its final entry,
        // and a formed one nothing; it never shrinks back to itself.
        let Ok(view) = plane.membership() else {
            return Formation::Failed("membership unreadable".to_owned());
        };
        let start = if view.is_joint() {
            2
        } else if view.voters() == ids {
            return Formation::Formed;
        } else if view.voters() == me {
            0
        } else {
            return Formation::Failed(format!("unexpected voters {:?}", view.voters()));
        };
        for (phase, configurations) in [
            vec![me.clone()],
            vec![me.clone(), ids.clone()],
            vec![ids.clone()],
        ]
        .into_iter()
        .enumerate()
        .skip(start)
        {
            // Learners are promoted only once they hold the leader's log, as
            // etcd's promote requires: a joint configuration naming voters
            // that are not yet running would stall the quorum the lease and
            // so every write depends on, and a new member's bootstrap is one.
            if phase == 1 && !caught_up(plane).await {
                return if plane.is_leader() {
                    Formation::Failed("learners never caught up".to_owned())
                } else {
                    Formation::NotLeading
                };
            }
            let Ok(proposed) = ControlMembershipV1::new(configurations, members.clone()) else {
                return Formation::Failed("invalid membership record".to_owned());
            };
            match propose(plane, proposed).await {
                Formation::Formed => {}
                ended => return ended,
            }
        }
        Formation::Formed
    }

    /// Waits, bounded, until every learner holds the leader's log. False
    /// when it never does or this node stops leading.
    async fn caught_up(plane: &ControlPlane) -> bool {
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        for _ in 0..12_000 {
            if !plane.is_leader() {
                return false;
            }
            if plane.members_caught_up() {
                return true;
            }
            tick.tick().await;
        }
        false
    }

    /// Aborts its task when the drive ends.
    struct AbortOnDrop(tokio::task::JoinHandle<()>);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }

    pub(crate) async fn drive(driver: &Driver, plane: Option<Arc<ControlPlane>>) {
        let observe = driver.observe;
        let Some(plane) = plane else {
            observe(&format!("{PREFIX}\tfailed"));
            return;
        };
        let id = plane.node_id().get();
        observe(&format!("{PREFIX}\tstarted\t{id}"));
        let lease_hold = tokio::spawn(watch_lease_hold(Arc::clone(&plane), observe));
        let _lease_hold = AbortOnDrop(lease_hold);
        let election_hold = tokio::spawn(watch_election_hold(Arc::clone(&plane)));
        let _election_hold = AbortOnDrop(election_hold);
        let apply_hold = tokio::spawn(watch_apply_hold(Arc::clone(&plane), observe));
        let _apply_hold = AbortOnDrop(apply_hold);
        let transfer = tokio::spawn(watch_transfer(Arc::clone(&plane), observe));
        let _transfer = AbortOnDrop(transfer);
        // Each designation attempt's outcome, as the driver records it, also
        // while formation waits for its learners.
        let mut attempts = plane.designation_attempts();
        let attempts = tokio::spawn(async move {
            while attempts.changed().await.is_ok() {
                let attempt = *attempts.borrow_and_update();
                if let Some((term, attempt)) = attempt {
                    observe(&format!("{PREFIX}\tdesignation\t{term}\t{attempt:?}"));
                }
            }
        });
        let _attempts = AbortOnDrop(attempts);
        let mut formed = driver.members.is_empty();
        let mut leading = false;
        // When formation last stopped because this node lost the lead.
        let mut lead_lost: Option<Instant> = None;
        let mut joining = true;
        let mut voted = None;
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        loop {
            // Once, when the node first holds a membership recording it.
            if joining && !plane.is_joining() {
                joining = false;
                observe(&format!("{PREFIX}\tmember\t{id}"));
            }
            // Each epoch the persisted vote maps to, as the vote cell
            // publishes it.
            let vote = super::vote_cell().and_then(|cell| cell.epoch());
            if vote != voted {
                voted = vote;
                if let Some(epoch) = vote {
                    observe(&format!("{PREFIX}\tvoted\t{}", epoch.get()));
                }
            }
            tick.tick().await;
            let now_leading = plane.is_leader();
            if now_leading && !leading {
                observe(&format!("{PREFIX}\tleader\t{id}"));
            }
            leading = now_leading;
            if !formed
                && !leading
                && lead_lost.is_some_and(|lost| lost.elapsed() >= LEAD_REGAIN_BOUND)
            {
                observe(&format!(
                    "{PREFIX}\tform-failure\tlead lost and not regained within \
                     {LEAD_REGAIN_BOUND:?}"
                ));
                observe(&format!("{PREFIX}\tform-failed"));
                return;
            }
            if formed || !leading || formation_held() {
                continue;
            }
            lead_lost = None;
            match form(driver, &plane).await {
                Formation::Formed => {}
                // Formation resumes if this node leads again within
                // LEAD_REGAIN_BOUND; otherwise the driver says so and stops.
                Formation::NotLeading => {
                    lead_lost = Some(Instant::now());
                    continue;
                }
                Formation::Failed(reason) => {
                    observe(&format!("{PREFIX}\tform-failure\t{reason}"));
                    observe(&format!("{PREFIX}\tform-failed"));
                    return;
                }
            }
            formed = true;
            let voters = plane
                .membership()
                .map(|view| view.voters().len())
                .unwrap_or(0);
            observe(&format!("{PREFIX}\tformed\t{voters}"));
            // Each voter's report, collected until every voter has answered.
            for _ in 0..100 {
                let Ok(reports) = plane
                    .collect_frontier_reports(Duration::from_millis(1_000))
                    .await
                else {
                    break;
                };
                let answered = reports.values().filter(|report| report.is_ok()).count();
                if answered == reports.len() {
                    observe(&format!("{PREFIX}\treports\t{answered}"));
                    break;
                }
                tick.tick().await;
            }
        }
    }
}

#[cfg(feature = "test-fixtures")]
pub(crate) mod sim_support {
    use super::*;

    /// Callback invoked on a simulated node when production `StoreDesignee::promote`
    /// submits a committed `Fork` (or switchover `Continue`) designation.
    pub type SimPromoterCallback = Arc<
        dyn Fn(
                riffdb_storage_api::control_store::ControlClusterIdV1,
                riffdb_storage_api::control_store::ControlDesignatePrimaryV1,
                BTreeMap<
                    ControlNodeIdV1,
                    riffdb_storage_api::control_store::ControlReportDigestInputV1,
                >,
            ) -> bool
            + Send
            + Sync,
    >;

    /// RAII handle releasing a simulated graph binding on drop.
    pub struct SimGraphBinding {
        binding: u64,
        state: Arc<crate::seam_node_state::DatabaseSeamState>,
        promoter_task: Option<riffdb_commit::seam_ports::SeamJoinHandle<()>>,
    }

    impl Drop for SimGraphBinding {
        fn drop(&mut self) {
            if let Some(task) = self.promoter_task.take() {
                task.abort();
            }
            self.state.control_plane.graph.unbind(self.binding);
        }
    }

    /// Starts a production [`ControlPlane`] inside the active [`SeamNodeState`]
    /// over a caller-supplied [`ControlStorePort`], [`ControlLeaseClock`], and
    /// [`ControlPeerTransport`], attaching the production [`HistoryFrontier`]
    /// and [`StoreDesignee`] (ADR-0423 decision 3).
    pub(crate) async fn start_sim_plane(
        store: Arc<dyn ControlStorePort>,
        config: riffdb_replication::ControlPlaneConfig,
        clock: Arc<dyn riffdb_commit::ControlLeaseClock>,
        transport: Arc<dyn riffdb_replication::rpc::ControlPeerTransport>,
    ) -> Result<(Arc<ControlPlane>, ControlPlaneCells), riffdb_replication::ControlPlaneError> {
        let state = host();
        let identity = store.identity();
        let _ = state.control_plane.active.set(identity.cluster_id);
        *state
            .control_plane
            .store
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&store));
        let cells = cells_over(clock);
        let vote = Arc::clone(&cells.vote);
        *state
            .control_plane
            .cells
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(cells.clone());
        let plane = Arc::new(
            ControlPlane::start_with_peers(store, config, cells.clone(), transport).await?,
        );
        let graph = Arc::clone(&state.control_plane.graph);
        let frontier = Arc::new(HistoryFrontier {
            graph: Arc::clone(&graph),
            vote,
            state: Arc::clone(&state),
        });
        plane.attach_frontier_source(frontier.clone());
        graph.serve_plane(&plane);
        plane.start_designation(Arc::new(StoreDesignee { frontier, graph }));
        *state
            .control_plane
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Arc::downgrade(&plane));
        Ok((plane, cells))
    }

    /// Binds a simulated node's data-store history, optional epoch stepper,
    /// optional promoter callback, and optional handoff reader into the active
    /// [`HostState`] graph cell.
    pub(crate) fn bind_sim_graph(
        history: HistoryReader,
        stepper: Option<EpochStepper>,
        promoter_cb: Option<SimPromoterCallback>,
        handoff: Option<HandoffReader>,
    ) -> SimGraphBinding {
        let state = host();
        let (promoter, promoter_task) = match promoter_cb {
            Some(cb) => {
                let (controller, mut rx) =
                    crate::promotion_admission::PromotionController::channel();
                let handle = riffdb_commit::seam_ports::spawn(async move {
                    while let Some(trigger) = rx.recv().await {
                        if let crate::promotion_admission::PromotionTrigger::Designated {
                            designated,
                            completion,
                        } = trigger
                        {
                            let ok = cb(
                                designated.cluster_id,
                                designated.designation,
                                designated.reports,
                            );
                            let _ = completion.send(ok);
                        }
                    }
                });
                (Some(controller), Some(handle))
            }
            None => (None, None),
        };
        let binding = state
            .control_plane
            .graph
            .bind(history, stepper, promoter, handoff, None, None);
        SimGraphBinding {
            binding,
            state,
            promoter_task,
        }
    }

    /// Marks `epoch` as registered on the active node's registrar state (for
    /// simulated nodes that run control-plane registration directly against
    /// their store).
    pub(crate) fn set_registered_epoch(epoch: u64) {
        registrations::set_registered_epoch_for_sim(epoch);
    }

    /// Returns whether `PlaneRegistrations::authorizes` permits a registration
    /// at `epoch` for `hold`.
    pub(crate) fn registrations_authorize(
        epoch: riffdb_types::LeadershipEpochV1,
        hold: riffdb_storage_api::ReplicationSourceHoldIdV1,
    ) -> bool {
        use riffdb_commit::ControlRegistrationAuthority;
        registrations::PlaneRegistrations::for_current().authorizes(epoch, hold)
    }

    /// Returns whether `PlaneRegistrations::authorizes_handoff` permits
    /// recording a hand-off or accepted-loss permission at `epoch`.
    pub(crate) fn registrations_authorize_handoff(epoch: riffdb_types::LeadershipEpochV1) -> bool {
        use riffdb_commit::ControlRegistrationAuthority;
        registrations::PlaneRegistrations::for_current().authorizes_handoff(epoch)
    }
}

#[cfg(test)]
mod tests {
    /// WP-984 review I2 and N7: a promotion refuses a `Continue` of another
    /// node unless the previous designee's report in the evidence states its
    /// hand-off at exactly the anchor, and refuses any `Continue` that
    /// accepted loss; a `Fork` and a `Continue` of the same node pass.
    // req: CPC-013
    #[test]
    fn a_continue_needs_the_previous_designees_hand_off_and_accepts_no_loss() {
        use riffdb_storage_api::control_store::{
            ControlAcknowledgementModeV1, ControlDesignatePrimaryV1, ControlDesignationAnchorV1,
            ControlDesignationKindV1 as Kind, ControlDesignationLinkV1, ControlNodeIdV1,
            ControlReplicationPolicyV1, ControlReportDigestInputV1,
        };
        use std::collections::BTreeMap;
        let node = |id| ControlNodeIdV1::new(id).unwrap();
        let epoch = |value| riffdb_types::LeadershipEpochV1::new(value).unwrap();
        let anchor = ControlDesignationAnchorV1 {
            leadership_epoch: 3,
            transaction_sequence: 57,
            history_incarnation: 1,
            history_hash: [7; 32],
        };
        let policy = ControlReplicationPolicyV1 {
            mode: ControlAcknowledgementModeV1::Local,
            acknowledgement_count: 0,
            auto_failover: false,
        };
        let designation = |kind, accepted_loss| ControlDesignatePrimaryV1 {
            node_id: node(2),
            epoch: epoch(4),
            kind,
            anchor,
            policy,
            reports_digest: [0; 32],
            accepted_loss,
        };
        let link = |id, at| ControlDesignationLinkV1 {
            node_id: node(id),
            epoch: epoch(at),
            kind: Kind::Continue,
            anchor,
            policy,
        };
        let chain = [link(1, 3), link(2, 4)];
        let report = |handed_off, sequence| ControlReportDigestInputV1 {
            vote_term: 4,
            leadership_epoch: 3,
            transaction_sequence: sequence,
            history_incarnation: 1,
            history_hash: [7; 32],
            prepared_cutover: None,
            handed_off,
        };
        let reports = |entry: Option<ControlReportDigestInputV1>| {
            entry
                .map(|entry| BTreeMap::from([(node(1), entry)]))
                .unwrap_or_default()
        };
        let lossless = designation(Kind::Continue, false);
        assert!(super::continue_rule_holds(
            &lossless,
            &chain,
            &reports(Some(report(true, 57)))
        ));
        // A tie the previous designee did not hand off, a hand-off at
        // another point, and no report of it at all are refused.
        for missing in [
            reports(Some(report(false, 57))),
            reports(Some(report(true, 56))),
            reports(None),
        ] {
            assert!(!super::continue_rule_holds(&lossless, &chain, &missing));
        }
        // N7: a `Continue` never accepts loss.
        assert!(!super::continue_rule_holds(
            &designation(Kind::Continue, true),
            &chain,
            &reports(Some(report(true, 57)))
        ));
        // A `Continue` of the same node, and a `Fork`, are not this rule's.
        assert!(super::continue_rule_holds(
            &lossless,
            &[link(2, 3), link(2, 4)],
            &reports(None)
        ));
        assert!(super::continue_rule_holds(
            &designation(Kind::Fork, true),
            &chain,
            &reports(None)
        ));
    }

    /// WP-984: a new control store mints its node id from operating-system
    /// entropy, so two creations record distinct node ids, and a source
    /// that only returns the one value naming no node id is refused.
    #[test]
    fn two_control_store_creations_record_distinct_node_ids() {
        use riffdb_storage_api::control_store::{ControlClusterIdV1, ControlStorePort as _};
        let cluster = ControlClusterIdV1::new([0x5a; 16]).unwrap();
        let ids = (0..2)
            .map(|_| {
                let dir = tempfile::tempdir().unwrap();
                let root = dir.path().canonicalize().unwrap();
                let (owner, _) = riffdb_storage_redb::RedbMaintenanceStorage::open(
                    root.join("database.redb"),
                    root.join("backups"),
                )
                .unwrap();
                let store = super::create_control_store(&owner, None, cluster, |identity| {
                    riffdb_replication::ControlPlane::seed_genesis(
                        identity,
                        riffdb_storage_api::control_store::ControlClusterInitV1 {
                            database_id: riffdb_types::DatabaseId::from_bytes([
                                0x01, 0x8f, 0, 0, 0, 0, 0x70, 1, 0x80, 2, 0, 0, 0, 0, 0, 1,
                            ]).unwrap(),
                            cluster_id: cluster,
                            epoch_base: 1,
                            policy: riffdb_storage_api::control_store::ControlReplicationPolicyV1 {
                                mode: riffdb_storage_api::control_store::ControlAcknowledgementModeV1::Local,
                                acknowledgement_count: 0,
                                auto_failover: false,
                            },
                        },
                        riffdb_storage_api::control_store::ControlMemberV1 {
                            endpoint: "https://node-1.example.com:7444".to_owned(),
                            tls_identity: "node-1.example.com".to_owned(),
                            registration_hold: None,
                        },
                    )
                })
                .unwrap();
                // The store holds its seed from its first transaction.
                assert!(store.log_state().unwrap().last.is_some());
                store.identity().node_id
            })
            .collect::<Vec<_>>();
        assert_ne!(ids[0], ids[1]);
        assert!(matches!(
            super::sample_node_entropy(|bytes| {
                *bytes = [0; 8];
                Ok::<(), ()>(())
            }),
            Err(super::ControlPlaneStartError::Entropy)
        ));
    }

    /// WP-984: `cluster init` samples its cluster id from operating-system
    /// entropy, so two samplings differ, and a source that only returns the
    /// all-zero value, which names no cluster, is refused after its bounded
    /// redraws.
    #[test]
    fn two_cluster_inits_sample_distinct_cluster_ids() {
        let sample = || super::sample_cluster_id(|bytes| getrandom::fill(bytes)).unwrap();
        assert_ne!(sample(), sample());
        let draws = std::cell::Cell::new(0);
        assert!(matches!(
            super::sample_cluster_id(|bytes| {
                draws.set(draws.get() + 1);
                *bytes = [0; 16];
                Ok::<(), ()>(())
            }),
            Err(super::ControlPlaneStartError::Entropy)
        ));
        assert_eq!(draws.get(), super::MAX_CLUSTER_ID_DRAWS);
    }

    #[test]
    fn a_member_is_reached_only_over_https() {
        assert!(super::https_endpoint("https://node-1.example.com:7443").is_some());
        for endpoint in [
            "http://node-1.example.com:7443",
            "node-1.example.com:7443",
            "unix:///tmp/control.sock",
            "https://",
        ] {
            assert!(super::https_endpoint(endpoint).is_none(), "{endpoint}");
        }
    }

    /// CPC-008: a platform without a suspension-counting clock refuses to
    /// start the control plane with a typed error; on Linux the production
    /// clock reads CLOCK_BOOTTIME.
    // req: CPC-008
    #[test]
    fn a_control_plane_without_a_boot_time_clock_refuses_to_start() {
        use std::sync::Arc;
        assert!(matches!(
            super::lease_clock(Arc::new(|| None)),
            Err(super::ControlPlaneStartError::LeaseClock(
                riffdb_commit::LeaseClockUnavailable
            ))
        ));
        let system = super::lease_clock(super::boottime_source());
        assert_eq!(cfg!(target_os = "linux"), system.is_ok());
    }

    /// `start` builds its cells only over the lease clock `open_store` built
    /// on the boot-time source: with none it starts no plane, and never
    /// substitutes a monotonic clock.
    // req: CPC-008
    #[cfg(target_os = "linux")]
    #[test]
    fn the_plane_starts_only_on_the_boot_time_lease_clock() {
        use std::sync::{Arc, PoisonError};
        let host = super::host();
        let slot = || {
            host.control_plane
                .cells
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        };
        let saved = slot().take();
        assert!(super::plane_cells().is_none());
        assert!(super::admission(None).is_none(), "no plane, no lease check");

        // The source is CLOCK_BOOTTIME itself: each reading lies between
        // boot-time readings taken around it.
        let source = super::boottime_source();
        let before = riffdb_storage_redb::boottime::read_boottime_nanos().unwrap();
        let reading = source().unwrap();
        let after = riffdb_storage_redb::boottime::read_boottime_nanos().unwrap();
        assert!(before <= reading && reading <= after);

        let clock: Arc<dyn riffdb_commit::ControlLeaseClock> =
            Arc::new(super::lease_clock(source).unwrap());
        *slot() = Some(super::cells_over(Arc::clone(&clock)));
        let cells = super::plane_cells().unwrap();
        assert_eq!(
            Arc::as_ptr(&cells.clock).cast::<()>(),
            Arc::as_ptr(&clock).cast::<()>()
        );
        *slot() = saved;
    }

    /// The `test-fixtures` lease-clock freeze seam latches the last
    /// `CLOCK_BOOTTIME` reading while the configured marker file exists and
    /// resumes advancing monotonically once the file is removed.
    #[cfg(all(target_os = "linux", feature = "test-fixtures"))]
    #[test]
    fn test_fixtures_clock_freeze_seam_latches_and_resumes_monotonically() {
        let dir = tempfile::tempdir().unwrap();
        let freeze_file = dir.path().join("freeze-clock");
        let source = super::boottime_source_with_freeze(Some(freeze_file.clone()));

        let before = source().unwrap();
        std::fs::write(&freeze_file, b"frozen").unwrap();
        let frozen_first = source().unwrap();
        assert_eq!(
            frozen_first, before,
            "freezing latches the pre-freeze reading"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
        let frozen_second = source().unwrap();
        assert_eq!(
            frozen_second, before,
            "lease clock must not advance while the freeze marker exists"
        );

        std::fs::remove_file(&freeze_file).unwrap();
        let resumed = source().unwrap();
        assert!(
            resumed > before,
            "removing the freeze marker must resume advancing with CLOCK_BOOTTIME"
        );
    }

    /// NET-007 for the outbound and in-request side of the member CRL
    /// (ADR-0393 decisions 9 and 10): a rewritten CRL is used by the next
    /// snapshot, so new connections and in-request leaf checks refuse the
    /// leaf it revokes; a CRL that cannot be read is rejected and the last
    /// snapshot kept, as is a member CA that no longer verifies this node's
    /// own leaf.
    // req: CPC-025
    #[test]
    fn the_member_tls_snapshot_reloads_a_changed_crl_and_keeps_the_last_on_failure() {
        use riffdb_config::{
            IssuedTlsIdentityPem, SystemRandom, TlsServerIdentity, issue_member_ca,
            issue_member_leaf, issue_member_test_crl,
        };
        use rustls_pki_types::CertificateDer;
        use rustls_pki_types::pem::PemObject as _;
        use std::sync::Arc;
        let rng = SystemRandom::new();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let dir = tempfile::tempdir().unwrap();
        // Replaced as an operator would: written beside it, then renamed.
        let write = |name: &str, contents: &str, private: bool| {
            let path = dir.path().join(name);
            let staged = dir.path().join(format!("{name}.new"));
            riffdb_config::write_protected_pem_file(&staged, contents, private).unwrap();
            std::fs::rename(&staged, &path).unwrap();
            path
        };
        let ca = issue_member_ca(&rng, now - 60, now + 365 * 86_400).unwrap();
        let leaf = |name: &str| {
            issue_member_leaf(
                &rng,
                &ca,
                &TlsServerIdentity::parse(name).unwrap(),
                now - 60,
                now + 3_600,
            )
            .unwrap()
        };
        let own = leaf("node-2.example.com");
        let peer = leaf("node-1.example.com");
        let peer_leaf = CertificateDer::from_pem_slice(peer.certificate_pem().as_bytes()).unwrap();
        let crl = |number, revoked: &[&IssuedTlsIdentityPem]| {
            issue_member_test_crl(&rng, &ca, revoked, number, now - 60, now + 3_600).unwrap()
        };
        let settings = Arc::new(super::ControlPlaneSettings {
            node_entropy: None,
            cluster_id: None,
            seed: None,
            initial: None,
            trust_root: write("member-ca.pem", ca.certificate_pem(), false),
            revocation_list: Some(write("member.crl", &crl(1, &[]), false)),
            listen: "127.0.0.1:7444".parse().unwrap(),
            own: riffdb_storage_api::control_store::ControlMemberV1 {
                endpoint: "https://node-2.example.com:7444".to_owned(),
                tls_identity: "node-2.example.com".to_owned(),
                registration_hold: None,
            },
            credential_file: dir.path().join("credential"),
            certificate_chain: write("member.pem", own.certificate_pem(), false),
            private_key: write("member.key", own.private_key_pem(), true),
            database: "default".to_owned(),
            config: riffdb_replication::ControlPlaneConfig::default(),
            #[cfg(feature = "test-fixtures")]
            driver: None,
            joins_from_file: false,
            join_refusal: None,
            first_bootstrap: None,
        });
        let source = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(super::MemberTlsSource::load(settings))
            .unwrap();
        let reload = || {
            let mut state = source.state.lock().unwrap();
            source.reload(&mut state);
        };
        let first = source.current();
        assert!(first.client_leaf_valid_now(&peer_leaf));
        reload();
        assert!(
            Arc::ptr_eq(&first, &source.current()),
            "unchanged files keep the snapshot"
        );

        write("member.crl", &crl(2, &[&peer]), false);
        reload();
        let revoking = source.current();
        assert!(!Arc::ptr_eq(&first, &revoking));
        assert!(!revoking.client_leaf_valid_now(&peer_leaf));

        write("member.crl", "not a revocation list\n", false);
        reload();
        assert!(Arc::ptr_eq(&revoking, &source.current()));

        // A member CA bundle that does not verify this node's own leaf.
        write("member.crl", &crl(3, &[]), false);
        let other = issue_member_ca(&rng, now - 60, now + 86_400).unwrap();
        write("member-ca.pem", other.certificate_pem(), false);
        reload();
        assert!(Arc::ptr_eq(&revoking, &source.current()));
    }

    /// ADR-0380 Amendment 4 item 1: a control-plane RPC takes a cutover gate
    /// permit in its handler only after the caller's leaf binds to a recorded
    /// member; a certificate that does not bind is refused at once without
    /// parking.
    // req: MIG-022
    #[tokio::test]
    async fn control_rpc_parks_behind_cutover_only_after_member_certificate_check() {
        use riffdb_api_grpc::{ControlPlaneRpcHandler as _, VerifiedPeerCertificate};
        use riffdb_config::{SystemRandom, TlsServerIdentity, issue_member_ca, issue_member_leaf};
        use riffdb_replication::rpc::{
            ControlRpc, ControlRpcHeader, ControlRpcRefusal, ControlRpcRequest,
            ControlTransportError, ControlVoteRequest,
        };
        use riffdb_storage_api::control_store::{
            ControlClusterIdV1, ControlInitialMembershipV1, ControlMemberV1, ControlMembershipV1,
            ControlNodeEntropyV1, ControlNodeIdV1, ControlVoteV1,
        };
        use rustls_pki_types::CertificateDer;
        use rustls_pki_types::pem::PemObject as _;
        use std::collections::BTreeSet;
        use std::sync::Arc;

        let rng = SystemRandom::new();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let write = |name: &str, contents: &str, private: bool| {
            let path = root.join(name);
            riffdb_config::write_protected_pem_file(&path, contents, private).unwrap();
            path
        };
        let ca = issue_member_ca(&rng, now - 60, now + 365 * 86_400).unwrap();
        let leaf = |name: &str| {
            issue_member_leaf(
                &rng,
                &ca,
                &TlsServerIdentity::parse(name).unwrap(),
                now - 60,
                now + 3_600,
            )
            .unwrap()
        };
        let node1_pem = leaf("node-1.example.com");
        let node2_pem = leaf("node-2.example.com");
        let outsider_pem = leaf("node-3.example.com");
        let cert = |pem: &riffdb_config::IssuedTlsIdentityPem| {
            let der = CertificateDer::from_pem_slice(pem.certificate_pem().as_bytes()).unwrap();
            VerifiedPeerCertificate::new(der.as_ref())
        };
        let node1_cert = cert(&node1_pem);
        let outsider_cert = cert(&outsider_pem);

        let cluster = ControlClusterIdV1::new([0x7c; 16]).unwrap();
        let node1_id = ControlNodeIdV1::new(1).unwrap();
        let node2_id = ControlNodeIdV1::new(2).unwrap();
        let node1_member = ControlMemberV1 {
            endpoint: "https://node-1.example.com:7444".to_owned(),
            tls_identity: "node-1.example.com".to_owned(),
            registration_hold: None,
        };
        let node2_member = ControlMemberV1 {
            endpoint: "https://node-2.example.com:7444".to_owned(),
            tls_identity: "node-2.example.com".to_owned(),
            registration_hold: None,
        };
        let membership = ControlMembershipV1::new(
            vec![BTreeSet::from([node1_id, node2_id])],
            std::collections::BTreeMap::from([
                (node1_id, node1_member),
                (node2_id, node2_member.clone()),
            ]),
        )
        .unwrap();
        let initial = ControlInitialMembershipV1 {
            cluster_id: cluster,
            membership,
        };

        let (owner, _) = riffdb_storage_redb::RedbMaintenanceStorage::open(
            root.join("database.redb"),
            root.join("backups"),
        )
        .unwrap();
        let store = super::create_control_store(
            &owner,
            Some(ControlNodeEntropyV1::from_bytes(2_u64.to_le_bytes())),
            cluster,
            |identity| {
                assert_eq!(identity.node_id, node2_id);
                riffdb_replication::ControlPlane::initial_genesis(
                    identity,
                    initial.clone(),
                    &node2_member,
                )
            },
        )
        .unwrap();
        let settings = Arc::new(super::ControlPlaneSettings {
            node_entropy: None,
            cluster_id: None,
            seed: None,
            initial: None,
            trust_root: write("member-ca.pem", ca.certificate_pem(), false),
            revocation_list: None,
            listen: "127.0.0.1:7444".parse().unwrap(),
            own: node2_member,
            credential_file: root.join("credential"),
            certificate_chain: write("member.pem", node2_pem.certificate_pem(), false),
            private_key: write("member.key", node2_pem.private_key_pem(), true),
            database: "default".to_owned(),
            config: riffdb_replication::ControlPlaneConfig::default(),
            #[cfg(feature = "test-fixtures")]
            driver: None,
            joins_from_file: false,
            join_refusal: None,
            first_bootstrap: None,
        });
        let tls = Arc::new(super::MemberTlsSource::load(settings).await.unwrap());
        let clock = Arc::new(super::lease_clock(super::boottime_source()).unwrap());
        let plane = Arc::new(
            riffdb_replication::ControlPlane::start(
                Arc::new(store),
                riffdb_replication::ControlPlaneConfig::default(),
                super::cells_over(clock),
            )
            .await
            .unwrap(),
        );

        let (initializing, _activator, issuer) =
            riffdb_service::RiffDbService::begin_initialization();
        let lifecycle = Arc::new(crate::lifecycle::ProductionLifecycleRoute::new(
            initializing,
            issuer,
            crate::runtime_support::RuntimeRoutingState::new(),
        ));
        let cutover_route = crate::cutover_hold_gate::CutoverHoldRoute::new_initializing(lifecycle);
        cutover_route.gate().begin_proposal();

        let endpoint = Arc::new(super::ControlPlaneEndpoint {
            alias: None,
            plane: Arc::clone(&plane),
            cluster_id: cluster,
            tls,
            policy: None,
            capacity: Arc::new(tokio::sync::Semaphore::new(super::MAX_INBOUND_CONTROL_RPCS)),
            route_override: Some(cutover_route.clone()),
        });

        let append_request = ControlRpcRequest {
            header: ControlRpcHeader {
                cluster_id: cluster,
                sender: node1_id,
                target: node2_id,
                sender_rollback_counter: 0,
            },
            body: ControlRpc::Append(riffdb_replication::rpc::ControlAppendRequest {
                vote: ControlVoteV1 {
                    term: 1,
                    node_id: node1_id,
                    committed: true,
                },
                prev_log_id: None,
                entries: Vec::new(),
                leader_commit: None,
                peer_high_water: std::collections::BTreeMap::new(),
            }),
        };
        let (method, encoded) = super::wire::encode_request(&append_request).unwrap();

        // A certificate not valid for `node1_id` is refused at once and never parks.
        let refused = endpoint
            .handle_control_rpc(outsider_cert, method, encoded.clone())
            .await;
        assert_eq!(
            super::wire::decode_reply(method, &refused),
            Err(ControlTransportError::Refused(ControlRpcRefusal::NotMember))
        );
        assert_eq!(cutover_route.gate().parked_waiter_count(), 0);

        // A joining node refuses a Vote from a voter before parking too.
        let vote_request = ControlRpcRequest {
            header: ControlRpcHeader {
                cluster_id: cluster,
                sender: node1_id,
                target: node2_id,
                sender_rollback_counter: 0,
            },
            body: ControlRpc::Vote(ControlVoteRequest {
                vote: ControlVoteV1 {
                    term: 2,
                    node_id: node1_id,
                    committed: false,
                },
                last_log_id: None,
                leadership_transfer_from: None,
            }),
        };
        let (vote_method, vote_encoded) = super::wire::encode_request(&vote_request).unwrap();
        let vote_refused = endpoint
            .handle_control_rpc(node1_cert.clone(), vote_method, vote_encoded)
            .await;
        assert_eq!(
            super::wire::decode_reply(vote_method, &vote_refused),
            Err(ControlTransportError::Refused(ControlRpcRefusal::NotMember))
        );
        assert_eq!(cutover_route.gate().parked_waiter_count(), 0);

        // A valid member Append parks on the gate until released, then succeeds.
        let endpoint_call = Arc::clone(&endpoint);
        let parked_append = tokio::spawn(async move {
            endpoint_call
                .handle_control_rpc(node1_cert, method, encoded)
                .await
        });
        while cutover_route.gate().parked_waiter_count() == 0 {
            tokio::task::yield_now().await;
        }
        assert_eq!(cutover_route.gate().parked_waiter_count(), 1);
        assert!(!parked_append.is_finished());

        cutover_route.gate().release_hold();
        let completed = parked_append.await.unwrap();
        assert!(
            super::wire::decode_reply(method, &completed).is_ok(),
            "member Append succeeds after gate release"
        );
        drop(endpoint);
        if let Ok(plane) = Arc::try_unwrap(plane) {
            plane.shutdown().await;
        }
    }
}
