//! Multi-database Raft control-plane listener sharing, per-peer HTTP/2 channel
//! pooling, and fail-closed startup/reload validation (`ADR-0444`, `WP-1050`).

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use riffdb_storage_api::control_store::{ControlMemberV1, ControlNodeEntropyV1};
use riffdb_types::MAX_DATABASES_PER_PROCESS;

use super::{
    ConnectedClients, ControlPlaneSettings, FirstBootstrap, MemberTlsSource, application_tls, join,
    material,
};
use crate::config::{DatabaseConfig, ServerConfig, ServerConfigError};

/// Node-level shared cluster listener identity and TLS material (`ADR-0444` Decision 2).
///
/// Every Raft-enabled database on a single `riffdbd` process must agree on all
/// seven fields below so the node binds one mTLS cluster listener (port 7444)
/// and pools one HTTP/2 transport channel per peer across all databases.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ClusterListenerMaterial {
    pub(crate) listen: SocketAddr,
    pub(crate) endpoint: String,
    pub(crate) tls_identity: String,
    pub(crate) trust_root: PathBuf,
    pub(crate) revocation_list: Option<PathBuf>,
    pub(crate) certificate_chain: PathBuf,
    pub(crate) private_key: PathBuf,
}

impl ClusterListenerMaterial {
    /// Extracts node-level cluster listener material from one database's control-plane config.
    pub(crate) fn from_config(plane: &crate::config::ConfiguredControlPlane) -> Self {
        Self {
            listen: plane.listen,
            endpoint: plane.endpoint.as_str().to_owned(),
            tls_identity: plane.tls_identity.as_str(),
            trust_root: plane.member_ca.as_path().to_path_buf(),
            revocation_list: plane
                .member_crl
                .as_ref()
                .map(|path| path.as_path().to_path_buf()),
            certificate_chain: plane.certificate_chain.as_path().to_path_buf(),
            private_key: plane.private_key.as_path().to_path_buf(),
        }
    }

    /// Extracts node-level cluster listener material from installed `ControlPlaneSettings`.
    pub(crate) fn from_settings(settings: &ControlPlaneSettings) -> Self {
        Self {
            listen: settings.listen,
            endpoint: settings.own.endpoint.clone(),
            tls_identity: settings.own.tls_identity.clone(),
            trust_root: settings.trust_root.clone(),
            revocation_list: settings.revocation_list.clone(),
            certificate_chain: settings.certificate_chain.clone(),
            private_key: settings.private_key.clone(),
        }
    }

    /// Builds the node's single direct-TLS cluster listener configuration (`ADR-0393` Decision 1).
    pub(crate) fn direct_tls_listener(
        &self,
    ) -> Result<riffdb_config::DirectTlsListenerConfig, riffdb_config::RemoteConfigError> {
        use riffdb_config::{
            CanonicalHttpsEndpoint, DirectTlsListenerConfig, ListenerBounds, ProtectedFilePath,
            ServerTlsFiles,
        };
        let public = CanonicalHttpsEndpoint::parse(&format!(
            "https://{}:{}",
            self.tls_identity,
            self.listen.port()
        ))?;
        let files = ServerTlsFiles::new(
            ProtectedFilePath::new(self.certificate_chain.clone())?,
            ProtectedFilePath::new(self.private_key.clone())?,
        )?
        .with_client_ca(ProtectedFilePath::new(self.trust_root.clone())?)?;
        DirectTlsListenerConfig::new(self.listen, public, files, ListenerBounds::alpha_default())
    }
}

/// Shared node-level member TLS reloader, per-peer HTTP/2 client channel pool,
/// and per-peer `AppendBatch` heartbeat coalescer (`ADR-0444` Decisions 2 & 3:
/// `O(members)` sockets across up to `512` Raft databases).
pub(crate) struct SharedTransportPool {
    pub(super) tls: Arc<MemberTlsSource>,
    pub(super) clients: Arc<Mutex<ConnectedClients>>,
    pub(super) coalescer: Arc<super::coalescer::AppendBatchCoalescer>,
}

impl SharedTransportPool {
    /// Returns the node's shared transport pool, lazily loading member TLS once.
    pub(super) async fn get_or_load(settings: Arc<ControlPlaneSettings>) -> Option<Arc<Self>> {
        let node = crate::seam_node_state::current();
        if let Some(existing) = node
            .shared_transport
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            return Some(existing);
        }
        let tls = Arc::new(MemberTlsSource::load(settings).await?);
        let mut slot = node
            .shared_transport
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = slot.as_ref() {
            return Some(Arc::clone(existing));
        }
        let pool = Arc::new(Self {
            tls,
            clients: Arc::new(Mutex::new((None, 0, BTreeMap::new()))),
            coalescer: Arc::new(super::coalescer::AppendBatchCoalescer::default()),
        });
        *slot = Some(Arc::clone(&pool));
        Some(pool)
    }
}

/// Validates and registers all control-plane-enabled databases in `config`
/// (`ADR-0444` Decisions 1, 2, and 4).
pub(super) fn configure_all(config: &ServerConfig) -> Result<(), ServerConfigError> {
    let planes: Vec<(&DatabaseConfig, &crate::config::ConfiguredControlPlane)> = config
        .databases()
        .iter()
        .filter_map(|database| {
            database
                .replication()
                .control_plane
                .as_ref()
                .map(|plane| (database, plane))
        })
        .collect();
    if planes.is_empty() {
        return Ok(());
    }
    if planes.len() > MAX_DATABASES_PER_PROCESS {
        return Err(ServerConfigError::TooManyControlPlaneDatabases);
    }

    // Validate every Raft-enabled database declares identical node-level listener material.
    let first_material = ClusterListenerMaterial::from_config(planes[0].1);
    for (_, plane) in planes.iter().skip(1) {
        if ClusterListenerMaterial::from_config(plane) != first_material {
            return Err(ServerConfigError::ControlPlaneListenerMismatch);
        }
    }

    let first_plane = planes[0].1;
    let other_listeners = [
        match config.application_listener() {
            riffdb_config::ApplicationListenerConfig::DirectTls(listener) => {
                Some(listener.listen_address())
            }
            riffdb_config::ApplicationListenerConfig::LoopbackCleartext(listener) => {
                Some(listener.listen_address())
            }
            riffdb_config::ApplicationListenerConfig::LocalSocket(_) => None,
        },
        config
            .mcp_listener()
            .map(|listener| listener.listen_address()),
        config
            .http_listener()
            .map(|listener| listener.listen_address()),
        config.metrics_listen_address(),
    ];
    if other_listeners.contains(&Some(first_plane.listen)) {
        return Err(ServerConfigError::InvalidListenAddress);
    }

    material::check(
        first_plane.member_ca.as_path(),
        first_plane
            .member_crl
            .as_ref()
            .map(riffdb_config::ProtectedFilePath::as_path),
        first_plane.certificate_chain.as_path(),
        first_plane.private_key.as_path(),
        &first_plane.tls_identity.as_str(),
        &application_tls(config),
    )
    .map_err(ServerConfigError::ControlPlaneMaterial)?;

    let node = crate::seam_node_state::current();
    *node
        .cluster_listener
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(first_material));

    for (database, plane) in planes {
        let settings = build_database_settings(database, plane);
        let db_state = node.for_database(database.alias());
        db_state
            .control_plane
            .settings
            .set(Arc::new(settings))
            .map_err(|_| ServerConfigError::InvalidControlPlaneConfiguration)?;
    }
    Ok(())
}

/// Validates and registers a single online-added Raft-enabled database during
/// config reload (`ADR-0444` Decision 4, amended by `ADR-0446` Decision 3 for
/// storage-only hibernation). Refuses listener drift or capacity overflow.
pub(crate) fn configure_online_added(database: &DatabaseConfig) -> Result<bool, ServerConfigError> {
    let Some(plane) = database.replication().control_plane.as_ref() else {
        return Ok(false);
    };
    let node = crate::seam_node_state::current();
    if node.database_count() >= MAX_DATABASES_PER_PROCESS {
        return Err(ServerConfigError::TooManyControlPlaneDatabases);
    }
    let incoming = ClusterListenerMaterial::from_config(plane);
    let existing_listener = node
        .cluster_listener
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    match existing_listener {
        Some(existing) if *existing != incoming => {
            return Err(ServerConfigError::ControlPlaneListenerMismatch);
        }
        None => {
            // Cannot bind a brand-new cluster TLS listener online when the daemon
            // started without one.
            return Err(ServerConfigError::ControlPlaneListenerMismatch);
        }
        Some(_) => {}
    }

    let settings = build_database_settings(database, plane);
    let db_state = node.for_database(database.alias());
    db_state
        .control_plane
        .settings
        .set(Arc::new(settings))
        .map_err(|_| ServerConfigError::InvalidControlPlaneConfiguration)?;

    // Wire the node's active GrpcDatabaseRoutes into this database's EndpointHold.
    if let Some(routes) = node
        .routes
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
    {
        let mut hold = db_state
            .control_plane
            .endpoint_hold
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        hold.routes = Some(routes);
        hold.register();
    }
    Ok(true)
}

/// Companion audit marker path beside `<alias>.control.redb` written by an
/// operator/administrator after removing all non-primary Raft members to
/// authorize clean online retirement (`ADR-0445` Decision 5).
pub(crate) fn control_retirement_marker_path(database_path: &std::path::Path) -> PathBuf {
    let mut os = riffdb_storage_redb::control_store_path(database_path).into_os_string();
    os.push(".retired");
    PathBuf::from(os)
}

/// Returns true iff `alias` is cleanly eligible for online Raft retirement
/// without restarting sibling databases (`ADR-0445` Decision 5).
///
/// Fails closed (`false`) if the database is still part of an active
/// multi-member Raft group or if `<alias>.control.redb` exists without an
/// audited retirement marker (preserving `ADR-0444` Decision 4 safety).
pub(crate) fn is_retired_for_online_removal(
    alias: &riffdb_types::DatabaseAlias,
    database_path: &std::path::Path,
) -> bool {
    let marker_present = matches!(
        std::fs::symlink_metadata(control_retirement_marker_path(database_path)),
        Ok(meta) if meta.is_file()
    );
    let node = crate::seam_node_state::current();
    if let Some(db_state) = node.get_database(alias) {
        let running_plane = db_state
            .control_plane
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(std::sync::Weak::upgrade);
        if let Some(plane) = running_plane {
            let Ok(membership) = plane.membership() else {
                return false;
            };
            let members = membership.members();
            let member_count = members.len();
            let own_present = members.contains_key(&plane.node_id());
            if own_present && member_count > 1 {
                return false;
            }
            if !own_present {
                return true;
            }
            return marker_present;
        }
    }
    let store_exists = !matches!(
        std::fs::symlink_metadata(riffdb_storage_redb::control_store_path(database_path)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound
    );
    if store_exists {
        return marker_present;
    }
    marker_present
}

/// Cleanly stops a retired Raft database's control plane and releases its
/// `<alias>.control.redb` handle and route state online without disturbing
/// sibling Raft databases sharing the same cluster listener (`ADR-0445` Decision 5).
pub(crate) async fn retire_online_removed(alias: &riffdb_types::DatabaseAlias) {
    let node = crate::seam_node_state::current();
    let Some(db_state) = node.remove_database(alias) else {
        return;
    };
    let running_plane = db_state
        .control_plane
        .running
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
        .and_then(|weak| weak.upgrade());
    if let Some(plane) = running_plane {
        plane.flush_peer_high_water().await;
        plane.halt_for_quarantine().await;
    }
    db_state
        .control_plane
        .store
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    db_state
        .control_plane
        .cells
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    db_state
        .control_plane
        .rollback_writer
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    db_state
        .control_plane
        .admission
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    db_state
        .control_plane
        .cutover
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    db_state
        .control_plane
        .primary_progress
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    {
        let mut hold = db_state
            .control_plane
            .endpoint_hold
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        hold.routes = None;
    }
}

/// Returns true iff `alias` is hosted by a Raft control plane on this node.
pub(crate) fn is_raft_hosted(alias: &riffdb_types::DatabaseAlias) -> bool {
    let node = crate::seam_node_state::current();
    node.get_database(alias)
        .is_some_and(|db_state| db_state.control_plane.settings.get().is_some())
}

/// Returns the resident control-plane RPC handler for `alias` without waking
/// a storage-hibernated data graph (`ADR-0446` Decision 3).
pub(crate) fn control_plane_handler(
    alias: &riffdb_types::DatabaseAlias,
) -> Option<Arc<dyn riffdb_api_grpc::ControlPlaneRpcHandler>> {
    let node = crate::seam_node_state::current();
    let db_state = node.get_database(alias)?;
    let proxy = db_state
        .control_plane
        .endpoint_proxy
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()?;
    Some(proxy)
}

/// Returns true iff `alias` is eligible for storage-only hibernation
/// (`ADR-0446` Decision 3). Standalone databases always return `true`.
///
/// For Raft-hosted databases, fails closed (`false`) unless:
/// - the resident `ControlPlane` is running and this node is not deposed;
/// - membership is settled (not in a joint configuration);
/// - this node is the current leader and latest applied designee;
/// - all Raft members are caught up in the control log; and
/// - every other active voter has acknowledged the primary's durable changelog
///   tail under the current leadership epoch.
pub(crate) fn can_hibernate_raft_storage(alias: &riffdb_types::DatabaseAlias) -> bool {
    if !is_raft_hosted(alias) {
        return true;
    }
    let _scope = crate::seam_node_state::enter_database(alias.clone());
    if super::is_deposed() {
        return false;
    }
    let Some(plane) = super::running() else {
        return false;
    };
    if !plane.is_leader() {
        return false;
    }
    let Ok(membership) = plane.membership() else {
        return false;
    };
    if membership.is_joint()
        || !membership.learners().is_empty()
        || !all_members_caught_up(&plane, &membership)
    {
        return false;
    }
    let applied = plane.applied();
    let own_id = plane.node_id();
    if !applied
        .designation
        .is_some_and(|designation| designation.node_id == own_id)
    {
        return false;
    }
    let other_voters: Vec<_> = membership
        .voters()
        .into_iter()
        .filter(|id| *id != own_id)
        .collect();
    if other_voters.is_empty() {
        return true;
    }
    let Some(progress) = super::current_primary_progress() else {
        return false;
    };
    let mut voter_holds = Vec::with_capacity(other_voters.len());
    for voter in &other_voters {
        let Some(hold) = applied
            .membership
            .members()
            .get(voter)
            .and_then(|member| member.registration_hold)
            .and_then(riffdb_storage_api::ReplicationSourceHoldIdV1::new)
        else {
            return false;
        };
        voter_holds.push(hold);
    }
    let counted = progress.points.counted();
    let Ok(release) = progress
        .storage
        .shared_read_ports()
        .observe_replication_source_release_progress_v3(Some(&voter_holds), &counted)
    else {
        return false;
    };
    let tail_epoch = release.history().lineage().leadership_epoch();
    let tail_seq = release.history().tail().sequence();
    voter_holds.iter().all(|hold| {
        counted.iter().any(|(counted_hold, lineage, point)| {
            counted_hold == hold
                && lineage.leadership_epoch() == tail_epoch
                && point.sequence() >= tail_seq
        })
    })
}

/// Captures the primary's lineage snapshot and acquires a resident
/// `OfflineMaintenanceGuard` before closing the data `redb` graph for Raft
/// storage-only hibernation (`ADR-0446` Decision 3).
///
/// Holding the guard keeps `hand_over_unserved` suppressed while the data
/// store is intentionally hibernated, while `ControlPlane` heartbeats,
/// elections, and deposition remain 100% active.
pub(crate) fn begin_raft_storage_hibernation(
    alias: &riffdb_types::DatabaseAlias,
) -> Option<riffdb_replication::OfflineMaintenanceGuard> {
    if !is_raft_hosted(alias) {
        return None;
    }
    let _scope = crate::seam_node_state::enter_database(alias.clone());
    let state = super::host();
    let lineage = state.control_plane.graph.primary_lineage();
    state
        .control_plane
        .graph
        .set_hibernated_primary_lineage(lineage);
    super::begin_offline_maintenance()
}

/// Clears any hibernated-primary lineage snapshot when the hibernatable route
/// is stopped or replaced.
pub(crate) fn clear_raft_storage_hibernation(alias: &riffdb_types::DatabaseAlias) {
    if !is_raft_hosted(alias) {
        return;
    }
    let node = crate::seam_node_state::current();
    if let Some(db_state) = node.get_database(alias) {
        db_state
            .control_plane
            .graph
            .set_hibernated_primary_lineage(None);
    }
}

fn all_members_caught_up(
    plane: &riffdb_replication::ControlPlane,
    membership: &riffdb_replication::ControlMembershipView,
) -> bool {
    let own = plane.node_id();
    membership
        .members()
        .keys()
        .all(|node| *node == own || plane.member_caught_up(*node))
}

/// Returns true iff a Raft member is behind the control log while this
/// database is storage-hibernated, justifying a wake on `admit_replication`.
pub(crate) fn any_raft_member_behind_hibernated_tail(alias: &riffdb_types::DatabaseAlias) -> bool {
    if !is_raft_hosted(alias) {
        return false;
    }
    let _scope = crate::seam_node_state::enter_database(alias.clone());
    super::running().is_some_and(|plane| {
        plane.membership().is_ok_and(|membership| {
            !membership.learners().is_empty() || !all_members_caught_up(&plane, &membership)
        })
    })
}

/// Verifies under the resident `ControlPlane` and persisted `ControlVoteCell`
/// that waking a storage-hibernated Raft primary is still authorized
/// (`ADR-0446` Decision 3). Fails closed if this node was deposed or voted at
/// a higher epoch while its data store was closed.
pub(crate) fn verify_raft_primary_wake_allowed(alias: &riffdb_types::DatabaseAlias) -> bool {
    if !is_raft_hosted(alias) {
        return true;
    }
    let _scope = crate::seam_node_state::enter_database(alias.clone());
    if super::is_deposed() {
        return false;
    }
    let Some(plane) = super::running() else {
        return false;
    };
    let applied = plane.applied();
    if let Some(designation) = applied.designation {
        if designation.node_id != plane.node_id() {
            super::depose(designation.epoch);
            return false;
        }
        let vote_epoch = super::host()
            .control_plane
            .cells
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(|cells| cells.vote.epoch());
        if let Some(vote_epoch) = vote_epoch
            && vote_epoch > designation.epoch
        {
            super::depose(vote_epoch);
            return false;
        }
    }
    true
}

/// Installs the per-database persisted-vote fence (`ADR-0444`), resolving
/// `DatabaseId` from the applied control state machine, seed/join config, or
/// the local data store's history lineage so sibling databases sharing a
/// process never fall back to a shared global vote fence even on first restart
/// right after `cluster init` before `ClusterInit` is applied.
pub(super) fn install_vote_fence(
    owner: &riffdb_storage_redb::RedbMaintenanceStorage,
    store: &dyn riffdb_storage_api::control_store::ControlStorePort,
    settings: &ControlPlaneSettings,
    fence_source: Arc<dyn Fn() -> Option<riffdb_types::LeadershipEpochV1> + Send + Sync>,
) {
    let database_id = store
        .read_state_machine()
        .ok()
        .and_then(|sm| sm.cluster_init.map(|init| init.database_id))
        .or_else(|| settings.seed.as_ref().map(|(init, _)| init.database_id))
        .or_else(|| {
            settings
                .first_bootstrap
                .and_then(|fb| riffdb_types::DatabaseId::from_bytes(fb.database_id).ok())
        })
        .or_else(|| {
            owner
                .read_attached_follower_history_state()
                .ok()
                .flatten()
                .map(|history| history.lineage().database_id())
        })
        .or_else(|| {
            owner
                .recover_primary_history_state()
                .ok()
                .flatten()
                .map(|history| history.lineage().database_id())
        });
    if let Some(database_id) = database_id {
        riffdb_storage_redb::install_vote_epoch_source_for_database(database_id, fence_source);
    } else {
        riffdb_storage_redb::install_vote_epoch_source(fence_source);
    }
}

fn build_database_settings(
    database: &DatabaseConfig,
    plane: &crate::config::ConfiguredControlPlane,
) -> ControlPlaneSettings {
    let endpoint = plane.endpoint.as_str().to_owned();
    let tls_identity = plane.tls_identity.as_str();
    let (join, join_refusal) = match &plane.join_file {
        None => (None, None),
        Some(path) => match join::read(path, &endpoint, &tls_identity) {
            Ok(join) => (Some(join), None),
            Err(refusal) => (None, Some(refusal)),
        },
    };
    ControlPlaneSettings {
        node_entropy: join
            .as_ref()
            .map(|join| ControlNodeEntropyV1::from_bytes(join.node_id.get().to_le_bytes())),
        cluster_id: join.as_ref().map(|join| join.initial.cluster_id),
        seed: None,
        initial: join.as_ref().map(|join| join.initial.clone()),
        trust_root: plane.member_ca.as_path().to_path_buf(),
        revocation_list: plane
            .member_crl
            .as_ref()
            .map(|path| path.as_path().to_path_buf()),
        listen: plane.listen,
        own: ControlMemberV1 {
            endpoint,
            tls_identity,
            registration_hold: join.as_ref().map(|join| join.hold),
        },
        credential_file: plane.credential_file.as_path().to_path_buf(),
        certificate_chain: plane.certificate_chain.as_path().to_path_buf(),
        private_key: plane.private_key.as_path().to_path_buf(),
        database: database.alias().as_str().to_owned(),
        config: plane.timing,
        #[cfg(feature = "test-fixtures")]
        driver: None,
        joins_from_file: plane.join_file.is_some(),
        join_refusal,
        first_bootstrap: join.as_ref().map(|join| FirstBootstrap {
            designee: join.designee,
            database_id: join.database_id,
            history_incarnation: join.history_incarnation,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::{control_retirement_marker_path, is_retired_for_online_removal};
    use riffdb_types::DatabaseAlias;

    #[test]
    fn online_removal_requires_retirement_marker_for_control_store() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("tenant_a.redb");
        let control_path = riffdb_storage_redb::control_store_path(&db_path);
        std::fs::write(&control_path, b"control-state").expect("write control store");
        let alias = DatabaseAlias::new("tenant_a").expect("alias");

        assert!(
            !is_retired_for_online_removal(&alias, &db_path),
            "unretired Raft control store must fail closed on online removal"
        );

        let marker = control_retirement_marker_path(&db_path);
        std::fs::write(&marker, b"retired").expect("write retirement marker");
        assert!(
            is_retired_for_online_removal(&alias, &db_path),
            "control store with explicit retirement marker must be eligible for online removal"
        );
    }
}
