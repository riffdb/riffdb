//! The control plane of ADR-0387 hosted by the daemon: its peer transport over
//! verified TLS, its endpoint on the administrative replication listener, and
//! the frontier its reports read (decisions 2, 6b and 8).
//!
//! A node runs a control plane only when one is configured for it. Until
//! WP-984 adds the configuration surface, only the test-fixture daemon
//! configures one; every other daemon opens no control store and its
//! control-plane endpoint refuses as not ready.
//!
//! Inbound, the endpoint authorises the caller's administrative replication
//! permission (never an application role), bounds concurrent requests,
//! decodes each request strictly within its method's bound, and hands it to
//! the plane, which binds it to the recorded membership; every refusal is a
//! typed in-band outcome. Outbound, each member is reached at its recorded
//! endpoint over TLS verified against the configured trust root and the
//! member's recorded TLS identity, presenting the node's replication
//! credential, within the RPC's deadline.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use riffdb_api_grpc::{ControlPlaneRpcHandler, ControlPlaneWireClient, ControlPlaneWireError};
use riffdb_auth::AuthenticatedPrincipal;
use riffdb_commit::{AdmissionAuthorityCell, ControlVoteCell, MonotonicLeaseClock};
use riffdb_policy::ReplicationDecision;
use riffdb_replication::rpc::{
    ControlFrontierPosition, ControlFrontierSource, ControlPeerTransport, ControlRpcFuture,
    ControlRpcMethod as ControlRpcMethodV1, ControlRpcRefusal, ControlRpcRequest,
    ControlTransportError,
};
use riffdb_replication::{ControlPlane, ControlPlaneCells, ControlPlaneConfig, wire};
use riffdb_service::CurrentPolicyPort;
use riffdb_storage_api::ChangelogHistoryStateV3;
use riffdb_storage_api::control_store::{
    ControlClusterIdV1, ControlClusterInitV1, ControlMemberV1, ControlNodeEntropyV1,
    ControlStorePort, MAX_CONTROL_MEMBERS_V1,
};
use tokio::sync::Semaphore;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};

use crate::lifecycle::ProductionLifecycleRoute;

/// Concurrent inbound control RPCs one endpoint decodes at once.
const MAX_INBOUND_CONTROL_RPCS: usize = 4 * MAX_CONTROL_MEMBERS_V1;
/// Bytes of the configured trust root.
const MAX_TRUST_ROOT_BYTES: u64 = 256 * 1024;
/// Time to establish one peer connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// One node's control-plane configuration.
pub(crate) struct ControlPlaneSettings {
    /// The node id the store is created with, when it does not exist yet.
    pub(crate) node_entropy: ControlNodeEntropyV1,
    /// The cluster the store is created for.
    pub(crate) cluster_id: ControlClusterIdV1,
    /// Seeds a created store as a one-voter cluster of this node.
    pub(crate) seed: Option<(ControlClusterInitV1, ControlMemberV1)>,
    /// Trust root peers' server certificates are verified against.
    pub(crate) trust_root: PathBuf,
    /// The node's administrative replication credential.
    pub(crate) credential_file: PathBuf,
    /// The database alias peers serve the control plane under.
    pub(crate) database: String,
    /// Timing.
    pub(crate) config: ControlPlaneConfig,
    /// What the fixture daemon does with its running plane.
    #[cfg(feature = "test-fixtures")]
    pub(crate) driver: fixture::Driver,
}

static SETTINGS: OnceLock<ControlPlaneSettings> = OnceLock::new();
/// The control store opened by the maintenance owner at startup, until the
/// service graph starts the plane over it.
static STORE: Mutex<Option<Arc<dyn ControlStorePort>>> = Mutex::new(None);

/// Configures this process's control plane; only the first call takes effect.
#[cfg(feature = "test-fixtures")]
pub(crate) fn install(settings: ControlPlaneSettings) -> bool {
    SETTINGS.set(settings).is_ok()
}

/// Set once a control store has been opened in this process.
static OPENED: OnceLock<()> = OnceLock::new();

/// Opens, or on first start creates and seeds, the node's control store
/// through the exclusive maintenance owner, when a control plane is
/// configured. The store lives as long as the owner. A configured control
/// plane governs exactly one database, so a second database is refused.
pub(crate) fn open_store(
    owner: &riffdb_storage_redb::RedbMaintenanceStorage,
) -> Result<(), riffdb_storage_api::StorageError> {
    use riffdb_storage_api::{StorageError, StorageErrorKind};
    let Some(settings) = SETTINGS.get() else {
        return Ok(());
    };
    if OPENED.set(()).is_err() {
        return Err(StorageError::new(
            StorageErrorKind::InvariantViolation,
            None,
        ));
    }
    let store = match owner.open_control_store() {
        Ok(store) => store,
        Err(error) if error.kind() == StorageErrorKind::InvariantViolation => {
            // No store yet: this node's first start.
            let store = owner.create_control_store(settings.node_entropy, settings.cluster_id)?;
            if let Some((init, member)) = &settings.seed {
                ControlPlane::seed_cluster(&store, *init, member.clone())
                    .map_err(|_| StorageError::new(StorageErrorKind::InvariantViolation, None))?;
            }
            store
        }
        Err(error) => return Err(error),
    };
    let store: Arc<dyn ControlStorePort> = Arc::new(store);
    *STORE.lock().unwrap_or_else(PoisonError::into_inner) = Some(store);
    Ok(())
}

/// Reads the durable history a frontier report describes.
pub(crate) type HistoryReader = Arc<dyn Fn() -> Option<ChangelogHistoryStateV3> + Send + Sync>;

/// Starts the configured control plane over the opened store and installs
/// its endpoint into `lifecycle` once it runs. Without a configured plane
/// this does nothing, and the endpoint keeps refusing as not ready.
pub(crate) fn attach(
    lifecycle: &Arc<ProductionLifecycleRoute>,
    policy: Arc<dyn CurrentPolicyPort>,
    history: HistoryReader,
) {
    let Some(settings) = SETTINGS.get() else {
        return;
    };
    let Some(store) = STORE.lock().unwrap_or_else(PoisonError::into_inner).take() else {
        return;
    };
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let lifecycle = Arc::clone(lifecycle);
    runtime.spawn(async move {
        let started = start(settings, store, &lifecycle, policy, history).await;
        #[cfg(feature = "test-fixtures")]
        fixture::drive(&settings.driver, started).await;
        #[cfg(not(feature = "test-fixtures"))]
        drop(started);
    });
}

async fn start(
    settings: &'static ControlPlaneSettings,
    store: Arc<dyn ControlStorePort>,
    lifecycle: &ProductionLifecycleRoute,
    policy: Arc<dyn CurrentPolicyPort>,
    history: HistoryReader,
) -> Option<Arc<ControlPlane>> {
    let transport = GrpcControlTransport::load(settings).await?;
    let cells = ControlPlaneCells {
        authority: Arc::new(AdmissionAuthorityCell::closed()),
        vote: Arc::new(ControlVoteCell::new()),
        clock: Arc::new(MonotonicLeaseClock::new()),
    };
    let plane = Arc::new(
        ControlPlane::start_with_peers(store, settings.config, cells, Arc::new(transport))
            .await
            .ok()?,
    );
    plane.attach_frontier_source(Arc::new(HistoryFrontier(history)));
    lifecycle
        .install_control_plane(Arc::new(ControlPlaneEndpoint {
            plane: Arc::clone(&plane),
            policy,
            capacity: Arc::new(Semaphore::new(MAX_INBOUND_CONTROL_RPCS)),
        }))
        .ok()?;
    Some(plane)
}

/// The durable history's head as a frontier position. The prepared-cutover
/// rank of annex 4.2 is reported once WP-983 reads it under the report lock.
struct HistoryFrontier(HistoryReader);

impl ControlFrontierSource for HistoryFrontier {
    fn frontier(&self) -> Option<ControlFrontierPosition> {
        let history = (self.0)()?;
        let lineage = history.lineage();
        let tail = history.tail();
        Some(ControlFrontierPosition {
            leadership_epoch: lineage.leadership_epoch().get(),
            transaction_sequence: tail.sequence().get(),
            history_incarnation: lineage.history_incarnation(),
            history_hash: tail.history_hash(),
            prepared_cutover: None,
        })
    }
}

/// The control-plane endpoint of one database on this node.
struct ControlPlaneEndpoint {
    plane: Arc<ControlPlane>,
    policy: Arc<dyn CurrentPolicyPort>,
    capacity: Arc<Semaphore>,
}

impl ControlPlaneRpcHandler for ControlPlaneEndpoint {
    fn handle_control_rpc(
        &self,
        principal: AuthenticatedPrincipal,
        method: ControlRpcMethodV1,
        request: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Vec<u8>> + Send + '_>> {
        Box::pin(async move {
            let refuse = |refusal| wire::encode_reply(method, &Err(refusal));
            match self.policy.authorize_replication(&principal) {
                Ok(ReplicationDecision::Allow(_)) => {}
                Ok(ReplicationDecision::Deny(_)) => {
                    return refuse(ControlRpcRefusal::AuthorizationDenied);
                }
                Err(_) => return refuse(ControlRpcRefusal::Unavailable),
            }
            let Ok(_permit) = Arc::clone(&self.capacity).try_acquire_owned() else {
                return refuse(ControlRpcRefusal::Overloaded);
            };
            let request = match wire::decode_request(method, &request) {
                Ok(request) => request,
                Err(refusal) => return refuse(refusal),
            };
            wire::encode_reply(method, &self.plane.handle(request).await)
        })
    }
}

/// Reaches members over verified TLS with the node's replication credential.
struct GrpcControlTransport {
    roots: Vec<u8>,
    authorization: MetadataValue<Ascii>,
    database: Arc<str>,
    /// One lazily connected client per (endpoint, TLS identity).
    clients: Mutex<BTreeMap<(String, String), ControlPlaneWireClient>>,
}

impl GrpcControlTransport {
    async fn load(settings: &'static ControlPlaneSettings) -> Option<Self> {
        let roots = tokio::task::spawn_blocking(|| {
            use rustls_pki_types::{CertificateDer, pem::PemObject};
            let (bytes, _) = crate::daemon::read_transport_file(
                &settings.trust_root,
                MAX_TRUST_ROOT_BYTES,
                false,
            )
            .ok()?;
            let mut count = 0_usize;
            for certificate in CertificateDer::pem_slice_iter(&bytes).take(65) {
                certificate.ok()?;
                count += 1;
            }
            (1..=64).contains(&count).then_some(bytes)
        })
        .await
        .ok()??;
        let token = tokio::task::spawn_blocking(|| {
            riffdb_auth::load_capability_token_file(&settings.credential_file)
        })
        .await
        .ok()?
        .ok()?;
        let text = token.encode_text().ok()?;
        let mut bearer = zeroize::Zeroizing::new(String::from("Bearer "));
        bearer.push_str(std::str::from_utf8(text.expose_secret()).ok()?);
        let mut authorization: MetadataValue<Ascii> = bearer.parse().ok()?;
        authorization.set_sensitive(true);
        Some(Self {
            roots,
            authorization,
            database: Arc::from(settings.database.as_str()),
            clients: Mutex::new(BTreeMap::new()),
        })
    }

    fn client(&self, member: &ControlMemberV1) -> Option<ControlPlaneWireClient> {
        let key = (member.endpoint.clone(), member.tls_identity.clone());
        let mut clients = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(client) = clients.get(&key) {
            return Some(client.clone());
        }
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(&self.roots))
            .domain_name(member.tls_identity.as_str());
        let channel = https_endpoint(&member.endpoint)?
            .connect_timeout(CONNECT_TIMEOUT)
            .tls_config(tls)
            .ok()?
            .connect_lazy();
        let client = ControlPlaneWireClient::new(channel);
        // Records change; keep at most a bounded set of clients.
        if clients.len() >= 2 * MAX_CONTROL_MEMBERS_V1 {
            clients.clear();
        }
        clients.insert(key, client.clone());
        Some(client)
    }
}

/// The endpoint of a member reached over TLS. tonic connects in plaintext,
/// credential included, for any scheme but `https`, so no other is accepted.
fn https_endpoint(endpoint: &str) -> Option<Endpoint> {
    let endpoint = Endpoint::from_shared(endpoint.to_owned()).ok()?;
    (endpoint.uri().scheme_str() == Some("https") && endpoint.uri().host().is_some())
        .then_some(endpoint)
}

impl ControlPeerTransport for GrpcControlTransport {
    fn call(
        &self,
        member: &ControlMemberV1,
        request: ControlRpcRequest,
        timeout: Duration,
    ) -> ControlRpcFuture {
        let client = self.client(member);
        let encoded = wire::encode_request(&request);
        let authorization = self.authorization.clone();
        let database = Arc::clone(&self.database);
        Box::pin(async move {
            let client = client.ok_or(ControlTransportError::Unreachable)?;
            let (method, bytes) = encoded?;
            let response = client
                .call(method, bytes, authorization, &database, timeout)
                .await
                .map_err(|error| match error {
                    ControlPlaneWireError::Unreachable => ControlTransportError::Unreachable,
                    ControlPlaneWireError::Timeout => ControlTransportError::Timeout,
                    ControlPlaneWireError::Unauthenticated => {
                        ControlTransportError::Unauthenticated
                    }
                    ControlPlaneWireError::Refused => {
                        ControlTransportError::Refused(ControlRpcRefusal::Unavailable)
                    }
                })?;
            wire::decode_reply(method, &response)
        })
    }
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
    use std::time::Duration;

    use riffdb_replication::{ControlPlane, ControlPlaneConfig, ControlPlaneError};
    use riffdb_storage_api::control_store::{
        ControlAcknowledgementModeV1, ControlClusterIdV1, ControlClusterInitV1, ControlMemberV1,
        ControlMembershipV1, ControlNodeEntropyV1, ControlNodeIdV1, ControlReplicationPolicyV1,
    };
    use riffdb_types::DatabaseId;

    use super::ControlPlaneSettings;

    /// Observation lines start with this.
    const PREFIX: &str = "riffdb-control-plane-fixture-v1";

    /// What the fixture daemon does with its plane.
    pub(crate) struct Driver {
        /// Members the seed node forms the group with; empty on other nodes.
        members: Vec<(ControlNodeIdV1, ControlMemberV1)>,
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

    fn member(endpoint: &str) -> ControlMemberV1 {
        ControlMemberV1 {
            endpoint: endpoint.to_owned(),
            tls_identity: "127.0.0.1".to_owned(),
            registration_hold: None,
        }
    }

    /// Reads the fixture's control-plane settings from the environment:
    ///
    /// - `RIFFDB_TEST_CONTROL_NODE`: this node's id;
    /// - `RIFFDB_TEST_CONTROL_CLUSTER`: 32 hex digits;
    /// - `RIFFDB_TEST_CONTROL_TRUST_ROOT`, `RIFFDB_TEST_CONTROL_CREDENTIAL`;
    /// - on the seed node only, `RIFFDB_TEST_CONTROL_SEED`: the database id
    ///   in 32 hex digits, and `RIFFDB_TEST_CONTROL_MEMBERS`: comma-separated
    ///   `id@endpoint`, its own first.
    ///
    /// Returns `None` when a value is missing or malformed.
    fn settings(observe: fn(&str)) -> Option<ControlPlaneSettings> {
        let var = |name: &str| std::env::var(name).ok();
        let node = var("RIFFDB_TEST_CONTROL_NODE")?.parse::<u64>().ok()?;
        let node_entropy = ControlNodeEntropyV1::from_bytes(node.to_le_bytes());
        let me = node_entropy.node_id()?;
        let cluster_id = ControlClusterIdV1::new(hex(&var("RIFFDB_TEST_CONTROL_CLUSTER")?)?)?;
        let mut members = Vec::new();
        let mut seed = None;
        if let Some(database) = var("RIFFDB_TEST_CONTROL_SEED") {
            for entry in var("RIFFDB_TEST_CONTROL_MEMBERS")?.split(',').take(16) {
                let (id, endpoint) = entry.split_once('@')?;
                let id = ControlNodeIdV1::new(id.parse().ok()?)?;
                members.push((id, member(endpoint)));
            }
            let (first, own) = members.first()?.clone();
            if first != me {
                return None;
            }
            let init = ControlClusterInitV1 {
                database_id: DatabaseId::from_bytes(hex(&database)?).ok()?,
                cluster_id,
                epoch_base: 1,
                policy: ControlReplicationPolicyV1 {
                    mode: ControlAcknowledgementModeV1::Local,
                    acknowledgement_count: 0,
                    auto_failover: false,
                },
            };
            seed = Some((init, own));
        }
        Some(ControlPlaneSettings {
            node_entropy,
            cluster_id,
            seed,
            trust_root: PathBuf::from(var("RIFFDB_TEST_CONTROL_TRUST_ROOT")?),
            credential_file: PathBuf::from(var("RIFFDB_TEST_CONTROL_CREDENTIAL")?),
            database: "default".to_owned(),
            config: ControlPlaneConfig {
                lease_duration: Duration::from_millis(1_500),
                election_timeout_min: Duration::from_millis(750),
                heartbeat_interval: Duration::from_millis(150),
                max_clock_rate_error_ppm: 50_000,
                snapshot_after_entries: 512,
                entries_kept_after_snapshot: 64,
            },
            driver: Driver { members, observe },
        })
    }

    /// Configures this fixture process's control plane from its environment.
    /// Returns false when one is configured but malformed.
    pub(crate) fn install_from_environment(observe: fn(&str)) -> bool {
        if std::env::var_os("RIFFDB_TEST_CONTROL_NODE").is_none() {
            return true;
        }
        settings(observe).is_some_and(super::install)
    }

    async fn propose(plane: &ControlPlane, proposed: ControlMembershipV1) -> bool {
        // Bounded: the leader's first entry and each earlier change commit
        // within a few heartbeats; each retry waits one tick.
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        for _ in 0..1_000 {
            match plane.propose_membership(proposed.clone()).await {
                Ok(()) => return true,
                Err(ControlPlaneError::MembershipInProgress) => {
                    tick.tick().await;
                }
                Err(_) => return false,
            }
        }
        false
    }

    async fn form(driver: &Driver, plane: &ControlPlane) -> bool {
        let ids = driver
            .members
            .iter()
            .map(|(id, _)| *id)
            .collect::<BTreeSet<_>>();
        let members = driver.members.iter().cloned().collect::<BTreeMap<_, _>>();
        let me = BTreeSet::from([plane.node_id()]);
        for configurations in [
            vec![me.clone()],
            vec![me.clone(), ids.clone()],
            vec![ids.clone()],
        ] {
            let Ok(proposed) = ControlMembershipV1::new(configurations, members.clone()) else {
                return false;
            };
            if !propose(plane, proposed).await {
                return false;
            }
        }
        true
    }

    pub(crate) async fn drive(driver: &Driver, plane: Option<Arc<ControlPlane>>) {
        let observe = driver.observe;
        let Some(plane) = plane else {
            observe(&format!("{PREFIX}\tfailed"));
            return;
        };
        let id = plane.node_id().get();
        observe(&format!("{PREFIX}\tstarted\t{id}"));
        let mut formed = driver.members.is_empty();
        let mut leading = false;
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        loop {
            tick.tick().await;
            let now_leading = plane.is_leader();
            if now_leading && !leading {
                observe(&format!("{PREFIX}\tleader\t{id}"));
            }
            leading = now_leading;
            if formed || !leading {
                continue;
            }
            if !form(driver, &plane).await {
                observe(&format!("{PREFIX}\tform-failed"));
                return;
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

#[cfg(test)]
mod tests {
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
}
