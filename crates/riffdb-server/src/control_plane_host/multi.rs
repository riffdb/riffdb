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

    // Refuse hibernation on any Raft-enabled database (`ADR-0444` Decision 4).
    for (database, _) in &planes {
        if database.limits().idle_hibernate().is_some() {
            return Err(ServerConfigError::ControlPlaneWithHibernation {
                alias: database.alias().clone(),
            });
        }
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
/// config reload (`ADR-0444` Decision 4). Refuses listener drift or hibernation.
pub(crate) fn configure_online_added(database: &DatabaseConfig) -> Result<bool, ServerConfigError> {
    let Some(plane) = database.replication().control_plane.as_ref() else {
        return Ok(false);
    };
    if database.limits().idle_hibernate().is_some() {
        return Err(ServerConfigError::ControlPlaneWithHibernation {
            alias: database.alias().clone(),
        });
    }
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
