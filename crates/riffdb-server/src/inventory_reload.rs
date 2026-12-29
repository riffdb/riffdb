//! Online dynamic multi-database inventory provisioning and deprovisioning (`ADR-0319`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use riffdb_api_grpc::{GrpcDatabaseRoutes, GrpcLifecycleRoute};
use riffdb_service::RiffDbService;
use riffdb_types::{DatabaseAlias, MAX_DATABASES_PER_PROCESS, Timestamp};
use tokio::task::JoinHandle as TokioJoinHandle;

use crate::config::{DatabaseConfig, ServerConfig, ServerConfigError, ServerMode};
use crate::daemon::{
    DaemonError, GenerationInputs, InitialDatabaseAction, MultiDatabaseEvent, MultiDatabaseGraph,
    build_info, incomplete_contract_migration, initial_database_action, replication_roles,
    spawn_multi_runtime_monitor,
};
use crate::hosted_mcp::HostedMcp;
use crate::http_ingress::HostedHttp;
use crate::lifecycle::ProductionLifecycleRoute;
use crate::maintenance_adapter::{
    MaintenanceController, MigrationProcessExclusion, maintenance_trigger_channel,
    shared_maintenance_storage,
};
use crate::maintenance_lifecycle::MaintenanceLifecycle;
use crate::maintenance_recovery_controller::MaintenanceRecoveryController;
use crate::process_graph::ProductionGraphBuilder;
use crate::runtime_support::RuntimeRoutingState;
use crate::startup::open_redb_startup_with_profiles;

/// Closed failure reason for a rejected online multi-database inventory reload.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum InventoryReloadError {
    /// The configuration file could not be read or failed validation.
    ConfigParse,
    /// Either the current or candidate configuration is not a primary multi-database inventory.
    IncompatibleMode,
    /// A process-global listener, audience, or key-custody path changed across the reload.
    ProcessGlobalChanged,
    /// A retained database alias changed its immutable storage paths, environment, or topology.
    RetainedDatabaseChanged,
    /// A removed database alias is currently executing an offline maintenance or migration transition.
    DeprovisionBusy,
    /// A newly added database alias failed startup validation or graph construction.
    ProvisioningFailed,
    /// Dynamic route table insertion or removal failed.
    RouteMutationFailed,
    /// Graceful close of a deprovisioned database graph failed.
    DeprovisionFailed,
    /// Another `riffdbd` owns the data directory of an added database.
    DataDirectoryInUse,
    /// The role state beside an added database was not written for its store.
    RoleStateOfAnotherStore,
    /// A primary role state is beside an added database whose store is not.
    RoleStateWithoutStore,
    /// AFC-015: another release's format wrote an added database's store, or
    /// its markers do not decode. Refused from its markers before its role
    /// state is bound, with the ordinary `RDB-FORMAT-0101` refusal naming
    /// the added database's alias.
    UnsupportedFormat {
        /// The added database whose store was refused.
        database: DatabaseAlias,
        /// Both identities and the remedy, with no path or stored value.
        refusal: crate::startup::StartupFormatFailure,
    },
}

impl InventoryReloadError {
    /// Stable, non-secret reason code logged when a configuration reload is rejected.
    #[must_use]
    pub(crate) const fn kind(&self) -> &'static str {
        match self {
            Self::ConfigParse => "config_parse",
            Self::IncompatibleMode => "incompatible_mode",
            Self::ProcessGlobalChanged => "process_global_changed",
            Self::RetainedDatabaseChanged => "retained_database_changed",
            Self::DeprovisionBusy => "deprovision_busy",
            Self::ProvisioningFailed => "provisioning_failed",
            Self::RouteMutationFailed => "route_mutation_failed",
            Self::DeprovisionFailed => "deprovision_failed",
            Self::DataDirectoryInUse => "data_directory_in_use",
            Self::RoleStateOfAnotherStore => "role_state_of_another_store",
            Self::RoleStateWithoutStore => "role_state_without_store",
            Self::UnsupportedFormat { .. } => "unsupported_format",
        }
    }

    /// The database a rejection names on its own: an added database refused
    /// for another release's format.
    pub(crate) const fn database(&self) -> Option<&DatabaseAlias> {
        match self {
            Self::UnsupportedFormat { database, .. } => Some(database),
            _ => None,
        }
    }

    /// The reload refusal for a data-directory ownership or role-state
    /// binding failure; any other role-state failure is a refused document.
    fn from_ownership(error: &crate::data_directory::ReloadOwnershipError) -> Self {
        use crate::data_directory::ReloadOwnershipError;
        let error = match error {
            ReloadOwnershipError::UnsupportedFormat { database, refusal } => {
                return Self::UnsupportedFormat {
                    database: database.clone(),
                    refusal: *refusal,
                };
            }
            ReloadOwnershipError::Configuration(error) => error,
        };
        match error {
            ServerConfigError::DataDirectoryInUse { .. } => Self::DataDirectoryInUse,
            ServerConfigError::RoleStateOfAnotherStore { .. } => Self::RoleStateOfAnotherStore,
            ServerConfigError::RoleStateWithoutStore { .. } => Self::RoleStateWithoutStore,
            _ => Self::ConfigParse,
        }
    }
}

/// Summary of aliases provisioned and deprovisioned by one online reconciliation pass.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct InventoryReconciliationSummary {
    pub(crate) added: Vec<DatabaseAlias>,
    pub(crate) removed: Vec<DatabaseAlias>,
}

/// Target regular-file identity of a reloadable TOML configuration file.
///
/// Follows symlinks via `std::fs::metadata` so Kubernetes `ConfigMap` volume mounts
/// (`riffdbd.toml -> ..data/riffdbd.toml -> ..<timestamp>/riffdbd.toml`) resolve to
/// their active target file and detect atomic `..data` swaps cleanly.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ConfigFileIdentity {
    bytes: u64,
    modified: Option<SystemTime>,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
}

fn config_file_identity(path: &Path) -> Result<ConfigFileIdentity, DaemonError> {
    let metadata = std::fs::metadata(path).map_err(|_| DaemonError::TlsMaterial)?;
    if !metadata.file_type().is_file() || metadata.len() == 0 {
        return Err(DaemonError::TlsMaterial);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
        if metadata.permissions().mode() & 0o002 != 0 {
            return Err(DaemonError::TlsMaterialPermissions);
        }
        Ok(ConfigFileIdentity {
            bytes: metadata.len(),
            modified: metadata.modified().ok(),
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
    #[cfg(not(unix))]
    {
        Ok(ConfigFileIdentity {
            bytes: metadata.len(),
            modified: metadata.modified().ok(),
        })
    }
}

fn supports_named_database_reload(config: &ServerConfig) -> bool {
    if !config.uses_named_databases() {
        return false;
    }
    config
        .databases()
        .iter()
        .all(|db| db.follower().is_none() || db.replication().control_plane.is_some())
}

fn preserve_raft_runtime_overrides(current: &ServerConfig, candidate: &mut ServerConfig) {
    let mut any_follower = false;
    for candidate_db in candidate.databases_mut() {
        if candidate_db.replication().control_plane.is_some()
            && let Some(existing_db) = current
                .databases()
                .iter()
                .find(|db| db.alias() == candidate_db.alias())
        {
            candidate_db.set_follower_override(existing_db.follower().cloned());
        }
        if candidate_db.follower().is_some() {
            any_follower = true;
        }
    }
    if any_follower {
        candidate.set_mode_override(ServerMode::Follower);
    }
}

/// Monitors the server's TOML configuration file and reconciles `[databases.<alias>]` deltas.
pub(crate) struct ReloadableDatabaseInventory {
    config_path: PathBuf,
    current_file: ConfigFileIdentity,
    rejected_file: Option<ConfigFileIdentity>,
    unavailable_reported: bool,
}

impl ReloadableDatabaseInventory {
    /// Initializes file-identity tracking when `config` was loaded from a named-database TOML file
    /// in primary mode or multi-database Raft control-plane mode.
    pub(crate) fn load(config: &ServerConfig) -> Option<Self> {
        if !supports_named_database_reload(config) {
            return None;
        }
        let config_path = config.config_file_path()?.to_path_buf();
        let current_file = config_file_identity(&config_path).ok()?;
        Some(Self {
            config_path,
            current_file,
            rejected_file: None,
            unavailable_reported: false,
        })
    }

    /// Checks whether the configuration file's `(dev, ino, mtime, bytes)` identity has changed
    /// and reconciles any added or removed `[databases.<alias>]` sections.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn poll_and_reconcile(
        &mut self,
        current_config: &mut ServerConfig,
        started_at: Timestamp,
        migration_exclusion: &Arc<MigrationProcessExclusion>,
        routes: &GrpcDatabaseRoutes,
        hosted_mcp: &Option<HostedMcp>,
        hosted_http: &Option<HostedHttp>,
        graphs: &mut Vec<MultiDatabaseGraph>,
        monitors: &mut Vec<TokioJoinHandle<()>>,
        event_sender: &tokio::sync::mpsc::Sender<MultiDatabaseEvent>,
        recovery: MaintenanceRecoveryController,
    ) {
        let cap_path = current_config.capability_key_path().to_path_buf();
        let idem_path = current_config.idempotency_key_path().to_path_buf();
        let _ = tokio::task::spawn_blocking(move || {
            crate::key_reload::poll_digest_keys_for_paths(&cap_path, &idem_path);
        })
        .await;
        let Ok(observed) = config_file_identity(&self.config_path) else {
            if !self.unavailable_reported {
                crate::operational_logging::emit(
                    crate::operational_logging::OperationalEvent::ReloadUnavailable,
                );
                self.unavailable_reported = true;
            }
            return;
        };
        self.unavailable_reported = false;
        if observed == self.current_file || self.rejected_file.as_ref() == Some(&observed) {
            return;
        }
        let candidate = match ServerConfig::reload_from_config_file(&self.config_path) {
            Ok(candidate) => candidate,
            Err(_) => {
                crate::operational_logging::emit(
                    crate::operational_logging::OperationalEvent::ReloadRejected {
                        reason: &InventoryReloadError::ConfigParse,
                        database: None,
                    },
                );
                self.rejected_file = Some(observed);
                return;
            }
        };
        let changed_alias = candidate.databases().iter().find_map(|next| {
            current_config
                .databases()
                .iter()
                .find(|previous| previous.alias() == next.alias())
                .filter(|previous| !retained_database_compatible(previous, next))
                .map(|_| next.alias().clone())
        });
        match reconcile_multi_database_inventory(
            current_config,
            candidate,
            started_at,
            migration_exclusion,
            routes,
            hosted_mcp,
            hosted_http,
            graphs,
            monitors,
            event_sender,
            recovery,
        )
        .await
        {
            Ok(summary) => {
                crate::operational_logging::emit(
                    crate::operational_logging::OperationalEvent::ReloadApplied {
                        added: summary.added.len(),
                        removed: summary.removed.len(),
                    },
                );
                self.current_file = observed;
                self.rejected_file = None;
            }
            Err(error) => {
                crate::operational_logging::emit(
                    crate::operational_logging::OperationalEvent::ReloadRejected {
                        database: error.database().or(changed_alias.as_ref()),
                        reason: &error,
                    },
                );
                self.rejected_file = Some(observed);
            }
        }
    }
}

/// Validates and applies the delta between `current_config` and `candidate_config` onto a running
/// multi-database server without interrupting retained peer databases.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn reconcile_multi_database_inventory(
    current_config: &mut ServerConfig,
    candidate_config: ServerConfig,
    started_at: Timestamp,
    migration_exclusion: &Arc<MigrationProcessExclusion>,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
    graphs: &mut Vec<MultiDatabaseGraph>,
    monitors: &mut Vec<TokioJoinHandle<()>>,
    event_sender: &tokio::sync::mpsc::Sender<MultiDatabaseEvent>,
    recovery: MaintenanceRecoveryController,
) -> Result<InventoryReconciliationSummary, InventoryReloadError> {
    // An added database joins the process's owned data directories, and every
    // role state is read once under those locks and applied, with an added
    // database's bound to its store, exactly as at startup (`ADR-0353`). The
    // claims are released below unless the added databases are installed.
    let added: BTreeSet<DatabaseAlias> = candidate_config
        .databases()
        .iter()
        .map(|db| db.alias().clone())
        .filter(|alias| {
            !current_config
                .databases()
                .iter()
                .any(|db| db.alias() == alias)
        })
        .collect();
    let current_directory =
        std::env::current_dir().map_err(|_| InventoryReloadError::ProvisioningFailed)?;
    let (candidate_config, claims) = tokio::task::spawn_blocking(move || {
        let mut candidate = candidate_config;
        crate::data_directory::own_and_bind_for_reload(&mut candidate, &added, &current_directory)
            .map(|claims| (candidate, claims))
    })
    .await
    .map_err(|_| InventoryReloadError::ProvisioningFailed)?
    .map_err(|error| InventoryReloadError::from_ownership(&error))?;

    validate_reload_compatibility(current_config, &candidate_config, graphs)?;

    let current_by_alias: BTreeMap<&DatabaseAlias, &DatabaseConfig> = current_config
        .databases()
        .iter()
        .map(|db| (db.alias(), db))
        .collect();
    let candidate_by_alias: BTreeMap<&DatabaseAlias, &DatabaseConfig> = candidate_config
        .databases()
        .iter()
        .map(|db| (db.alias(), db))
        .collect();

    let added_configs: Vec<&DatabaseConfig> = candidate_config
        .databases()
        .iter()
        .filter(|db| !current_by_alias.contains_key(db.alias()))
        .collect();
    let removed_aliases: Vec<DatabaseAlias> = current_config
        .databases()
        .iter()
        .filter(|db| !candidate_by_alias.contains_key(db.alias()))
        .map(|db| db.alias().clone())
        .collect();

    if added_configs.is_empty() && removed_aliases.is_empty() {
        apply_retained_soft_limit_updates(&current_by_alias, &candidate_by_alias, graphs);
        let mut candidate_config = candidate_config;
        preserve_raft_runtime_overrides(current_config, &mut candidate_config);
        *current_config = candidate_config;
        return Ok(InventoryReconciliationSummary::default());
    }

    // Phase 1: Open, validate, and build every newly added database graph before touching
    // any public route or deprovisioning any existing database.
    let mut prepared_additions = Vec::with_capacity(added_configs.len());
    for database in &added_configs {
        let candidate_clone = candidate_config.clone();
        let database_clone: DatabaseConfig = (*database).clone();
        let migration_exclusion_clone = migration_exclusion.clone();
        let build_result = tokio::task::spawn_blocking(move || {
            build_provisioned_database_graph(
                &candidate_clone,
                &database_clone,
                started_at,
                &migration_exclusion_clone,
                recovery,
            )
        })
        .await;
        match build_result {
            Ok(Ok(built)) => prepared_additions.push(built),
            Ok(Err(_)) | Err(_) => {
                for graph in prepared_additions {
                    stop_and_shutdown_graph(graph).await;
                }
                return Err(InventoryReloadError::ProvisioningFailed);
            }
        }
    }

    // Phase 1b (F-146): Pre-validate every hosted MCP / HTTP dependency for all
    // prepared additions before touching any live route or deprovisioning any
    // existing database so dependency extraction can never fail mid-batch.
    let dependencies_valid = prepared_additions.iter().all(|graph| {
        (hosted_mcp.is_none() || graph.hosted_mcp_dependencies().is_some())
            && (hosted_http.is_none() || graph.hosted_http_dependencies().is_some())
    });
    if !dependencies_valid {
        for graph in prepared_additions {
            stop_and_shutdown_graph(graph).await;
        }
        return Err(InventoryReloadError::RouteMutationFailed);
    }

    // Phase 2: Publish route additions and unpublish/drain removals while preserving
    // 1 <= active_routes <= MAX_DATABASES_PER_PROCESS at every step.
    let active_before = current_config.databases().len();
    let remove_first =
        active_before.saturating_add(prepared_additions.len()) > MAX_DATABASES_PER_PROCESS;

    let mut deprovision_error = None;
    let mut removed_before_add = Vec::new();
    if remove_first {
        for alias in &removed_aliases {
            match deprovision_database_alias(alias, routes, hosted_mcp, hosted_http, graphs).await {
                Ok(()) => {
                    crate::data_directory::release(alias);
                    removed_before_add.push(alias.clone());
                }
                Err(err) => {
                    removed_before_add.push(alias.clone());
                    deprovision_error = Some(err);
                }
            }
        }
    }

    let mut added_aliases = Vec::with_capacity(prepared_additions.len());
    let mut pending_additions = prepared_additions.into_iter();
    while let Some(graph) = pending_additions.next() {
        let alias = graph.alias.clone();
        if let Err(boxed) = install_provisioned_database_graph(
            graph,
            routes,
            hosted_mcp,
            hosted_http,
            graphs,
            monitors,
            event_sender,
        ) {
            let (failed_graph, err) = *boxed;
            stop_and_shutdown_graph(failed_graph).await;
            for remaining in pending_additions {
                stop_and_shutdown_graph(remaining).await;
            }
            for installed_alias in added_aliases.into_iter().rev() {
                let _ = deprovision_database_alias(
                    &installed_alias,
                    routes,
                    hosted_mcp,
                    hosted_http,
                    graphs,
                )
                .await;
            }
            if !removed_before_add.is_empty() {
                current_config.retain_databases(|alias| !removed_before_add.contains(alias));
            }
            return Err(err);
        }
        added_aliases.push(alias);
    }

    if !remove_first {
        for alias in &removed_aliases {
            match deprovision_database_alias(alias, routes, hosted_mcp, hosted_http, graphs).await {
                Ok(()) => crate::data_directory::release(alias),
                Err(err) => deprovision_error = Some(err),
            }
        }
    }

    // The added databases are installed: they hold their directories now.
    apply_retained_soft_limit_updates(&current_by_alias, &candidate_by_alias, graphs);
    claims.keep();
    let mut candidate_config = candidate_config;
    preserve_raft_runtime_overrides(current_config, &mut candidate_config);
    *current_config = candidate_config;
    if let Some(err) = deprovision_error {
        return Err(err);
    }

    Ok(InventoryReconciliationSummary {
        added: added_aliases,
        removed: removed_aliases,
    })
}

fn validate_reload_compatibility(
    current: &ServerConfig,
    candidate: &ServerConfig,
    graphs: &[MultiDatabaseGraph],
) -> Result<(), InventoryReloadError> {
    let raft_managed = current
        .databases()
        .iter()
        .any(|db| db.replication().control_plane.is_some())
        || candidate
            .databases()
            .iter()
            .any(|db| db.replication().control_plane.is_some());
    if !supports_named_database_reload(current)
        || !supports_named_database_reload(candidate)
        || (!raft_managed && current.mode() != candidate.mode())
    {
        return Err(InventoryReloadError::IncompatibleMode);
    }
    if candidate.databases().is_empty() || candidate.databases().len() > MAX_DATABASES_PER_PROCESS {
        return Err(InventoryReloadError::ConfigParse);
    }
    if current.application_listener() != candidate.application_listener()
        || current.audience() != candidate.audience()
        || current.mcp_audience() != candidate.mcp_audience()
        || current.mcp_listener() != candidate.mcp_listener()
        || current.mcp_origins() != candidate.mcp_origins()
        || current.http_listener() != candidate.http_listener()
        || current.logging() != candidate.logging()
        || current.telemetry_signals() != candidate.telemetry_signals()
        || current.metrics_listen_address() != candidate.metrics_listen_address()
        || current.telemetry_flight_recorder_path() != candidate.telemetry_flight_recorder_path()
        || current.telemetry_flight_interval() != candidate.telemetry_flight_interval()
        || current.telemetry_push() != candidate.telemetry_push()
        || current.capability_key_path() != candidate.capability_key_path()
        || current.idempotency_key_path() != candidate.idempotency_key_path()
        || current.redb_commit_profile() != candidate.redb_commit_profile()
    {
        return Err(InventoryReloadError::ProcessGlobalChanged);
    }

    let current_by_alias: BTreeMap<&DatabaseAlias, &DatabaseConfig> = current
        .databases()
        .iter()
        .map(|db| (db.alias(), db))
        .collect();
    let candidate_aliases: BTreeSet<&DatabaseAlias> =
        candidate.databases().iter().map(|db| db.alias()).collect();

    for candidate_db in candidate.databases() {
        if candidate_db.follower().is_some() && candidate_db.replication().control_plane.is_none() {
            return Err(InventoryReloadError::IncompatibleMode);
        }
        if let Some(existing_db) = current_by_alias.get(candidate_db.alias())
            && !retained_database_compatible(existing_db, candidate_db)
        {
            return Err(InventoryReloadError::RetainedDatabaseChanged);
        }
    }

    for existing_db in current.databases() {
        if !candidate_aliases.contains(existing_db.alias()) {
            // ADR-0444 Decision 4 + ADR-0445 Decision 5: refuse online removal of
            // any unretired Raft database or `<alias>.control.redb`, while allowing
            // cleanly retired Raft groups to release their control store online.
            let has_raft_state = existing_db.replication().control_plane.is_some()
                || crate::control_plane_host::hosted_for(existing_db.alias())
                || !matches!(
                    std::fs::symlink_metadata(riffdb_storage_redb::control_store_path(
                        existing_db.database_path()
                    )),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound
                );
            if has_raft_state
                && !crate::control_plane_host::multi::is_retired_for_online_removal(
                    existing_db.alias(),
                    existing_db.database_path(),
                )
            {
                return Err(InventoryReloadError::DeprovisionBusy);
            }
            let Some(graph) = graphs
                .iter()
                .find(|g| !g.deprovisioned && &g.alias == existing_db.alias())
            else {
                return Err(InventoryReloadError::DeprovisionBusy);
            };
            if !graph.maintenance_lifecycle.ordinary_admission_available() {
                return Err(InventoryReloadError::DeprovisionBusy);
            }
        }
    }

    Ok(())
}

fn apply_retained_soft_limit_updates(
    current_by_alias: &BTreeMap<&DatabaseAlias, &DatabaseConfig>,
    candidate_by_alias: &BTreeMap<&DatabaseAlias, &DatabaseConfig>,
    graphs: &[MultiDatabaseGraph],
) {
    for (alias, candidate_db) in candidate_by_alias {
        let Some(existing_db) = current_by_alias.get(alias) else {
            continue;
        };
        if existing_db.limits() == candidate_db.limits() {
            continue;
        }
        if let Some(entry) = graphs
            .iter()
            .find(|g| !g.deprovisioned && &g.alias == *alias)
        {
            if let Some(running) = entry.graph.as_ref() {
                running.update_soft_limits(candidate_db.limits());
            } else if let Some(follower) = entry.follower.as_ref() {
                follower.update_storage_quota(
                    candidate_db
                        .limits()
                        .max_storage_bytes()
                        .map(std::num::NonZeroU64::get),
                );
            }
        }
    }
}

fn retained_database_compatible(existing: &DatabaseConfig, candidate: &DatabaseConfig) -> bool {
    let raft_controlled = existing.replication().control_plane.is_some()
        && existing.replication().control_plane == candidate.replication().control_plane;
    existing.database_path() == candidate.database_path()
        && existing.backup_root() == candidate.backup_root()
        && existing.projections_root() == candidate.projections_root()
        && existing.environment() == candidate.environment()
        && existing.projections() == candidate.projections()
        && existing.outbox() == candidate.outbox()
        && existing.archives() == candidate.archives()
        && existing.limits().immutable_fields_equal(candidate.limits())
        && existing.replication().control_plane == candidate.replication().control_plane
        && (raft_controlled || (existing.follower().is_none() && candidate.follower().is_none()))
}

pub(crate) fn build_provisioned_database_graph(
    config: &ServerConfig,
    database: &DatabaseConfig,
    started_at: Timestamp,
    migration_exclusion: &Arc<MigrationProcessExclusion>,
    recovery: MaintenanceRecoveryController,
) -> Result<MultiDatabaseGraph, DaemonError> {
    let _db_scope = crate::seam_node_state::enter_database(database.alias().clone());
    if database.replication().control_plane.is_some() {
        crate::control_plane_host::configure_online_added(database).map_err(DaemonError::Config)?;
    }
    let prepared = GenerationInputs::load(config)?;
    let replication_roles::PreparedMaintenanceStartup {
        owner: mut maintenance_storage,
        reconciliation,
        promoted: mut promoted_startup,
    } = replication_roles::prepare(
        database.database_path(),
        database.alias(),
        database.backup_root(),
        None,
        prepared.startup_inputs.clone(),
        config.redb_commit_profile(),
        database.limits().extent_profile(),
    )
    .map_err(|err| err.with_database_backup_root(database.alias().clone()))?;

    if incomplete_contract_migration(&reconciliation)?.is_some() {
        return Err(DaemonError::MaintenanceDriver);
    }
    let target_requires_recovery = if promoted_startup.is_some() {
        false
    } else {
        maintenance_storage
            .configured_target_requires_recovery()
            .map_err(|source| {
                DaemonError::maintenance_startup(
                    source,
                    crate::daemon::MaintenanceStartupOrigin::TargetRecoveryInspection,
                )
                .with_database_backup_root(database.alias().clone())
            })?
    };
    let initial_action = initial_database_action(
        &mut maintenance_storage,
        &reconciliation,
        target_requires_recovery,
    )?;
    if !matches!(initial_action, InitialDatabaseAction::OpenCurrent) {
        return Err(DaemonError::MaintenanceDriver);
    }

    let (maintenance_triggers, maintenance_receiver) = maintenance_trigger_channel();
    let maintenance_lifecycle = Arc::new(MaintenanceLifecycle::ready());
    // Granted here, from the owner this function still holds and before any
    // route of the graph is installed, exactly as startup grants it: an online
    // migration admitted on a newly provisioned database must never run as an
    // offline one because the grant came late or was skipped.
    maintenance_lifecycle.set_online_execution_enabled(
        !recovery.is_armed() && !maintenance_storage.has_test_controller(),
    );
    let maintenance = MaintenanceController::new_with_migration_exclusion(
        shared_maintenance_storage(maintenance_storage),
        Arc::clone(&maintenance_lifecycle),
        maintenance_triggers,
        Arc::clone(migration_exclusion),
        database.archive_names(),
    );

    let startup = match promoted_startup.take() {
        Some(startup) => startup,
        None => open_redb_startup_with_profiles(
            database.database_path(),
            prepared.startup_inputs,
            &prepared.identifiers.database_ids(),
            config.redb_commit_profile(),
            database.limits().storage_profiles(),
        )
        .map_err(DaemonError::Startup)?,
    };

    let (demotion, demotion_receiver) = crate::demotion_admission::DemotionController::channel();
    let (initializing, activator, issuer) = RiffDbService::begin_initialization();
    let routing = RuntimeRoutingState::new();
    let lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        initializing,
        issuer,
        routing.clone(),
        Arc::clone(&maintenance_lifecycle),
    ));
    let build = build_info(&startup)?;
    let graph = ProductionGraphBuilder::new(
        startup,
        activator,
        prepared.digest_keys,
        config,
        database,
        started_at,
        build,
        prepared.identifiers,
        prepared.clocks,
        Arc::clone(&lifecycle),
        maintenance.clone(),
    )
    .with_demotion(Some(demotion.clone()))
    .build()
    .map_err(DaemonError::GraphBuild)?;

    if !routing.is_routing_allowed() {
        return Err(DaemonError::RuntimeStopped);
    }

    let idle_hibernate = database.limits().idle_hibernate();
    let hibernatable = idle_hibernate.map(|_| {
        crate::hibernation::make_production_hibernatable_route(
            graph.active_generation_routes(),
            config.clone(),
            database.clone(),
            started_at,
            Arc::clone(&maintenance_lifecycle),
            maintenance.clone(),
            Some(demotion.clone()),
        )
    });

    Ok(MultiDatabaseGraph::new_provisioned(
        database.alias().clone(),
        graph,
        lifecycle,
        routing,
        maintenance_lifecycle,
        maintenance,
        maintenance_receiver,
        demotion,
        demotion_receiver,
        hibernatable,
        idle_hibernate,
    ))
}

fn install_provisioned_database_graph(
    mut graph: MultiDatabaseGraph,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
    graphs: &mut Vec<MultiDatabaseGraph>,
    monitors: &mut Vec<TokioJoinHandle<()>>,
    event_sender: &tokio::sync::mpsc::Sender<MultiDatabaseEvent>,
) -> Result<(), Box<(MultiDatabaseGraph, InventoryReloadError)>> {
    let route: Arc<dyn GrpcLifecycleRoute> = graph.grpc_route();
    let mcp_dependencies = if hosted_mcp.is_some() {
        match graph.hosted_mcp_dependencies() {
            Some(deps) => Some(deps),
            None => return Err(Box::new((graph, InventoryReloadError::RouteMutationFailed))),
        }
    } else {
        None
    };
    let http_dependencies = if hosted_http.is_some() {
        match graph.hosted_http_dependencies() {
            Some(deps) => Some(deps),
            None => return Err(Box::new((graph, InventoryReloadError::RouteMutationFailed))),
        }
    } else {
        None
    };

    if routes.insert(graph.alias.clone(), route).is_err() {
        return Err(Box::new((graph, InventoryReloadError::RouteMutationFailed)));
    }
    if let (Some(hosted), Some(dependencies)) = (hosted_mcp.as_ref(), mcp_dependencies)
        && hosted.insert(graph.alias.clone(), dependencies).is_err()
    {
        let _ = routes.remove(&graph.alias);
        return Err(Box::new((graph, InventoryReloadError::RouteMutationFailed)));
    }
    if let (Some(hosted), Some(dependencies)) = (hosted_http.as_ref(), http_dependencies)
        && hosted.insert(graph.alias.clone(), dependencies).is_err()
    {
        if let Some(mcp) = hosted_mcp.as_ref() {
            let _ = mcp.remove(&graph.alias);
        }
        let _ = routes.remove(&graph.alias);
        return Err(Box::new((graph, InventoryReloadError::RouteMutationFailed)));
    }

    let database_index = if let Some(existing_index) = graphs
        .iter()
        .position(|slot| slot.deprovisioned && slot.alias == graph.alias)
    {
        let next_generation = graphs[existing_index].generation.wrapping_add(1);
        graph.generation = next_generation;
        graphs[existing_index] = graph;
        existing_index
    } else {
        let index = graphs.len();
        graphs.push(graph);
        index
    };

    let slot = &mut graphs[database_index];
    if let Some(mut receiver) = slot.maintenance_receiver.take() {
        let sender = event_sender.clone();
        monitors.push(tokio::spawn(async move {
            while let Some(trigger) = receiver.recv().await {
                if sender
                    .send(MultiDatabaseEvent::Maintenance {
                        database_index,
                        trigger,
                    })
                    .await
                    .is_err()
                {
                    return;
                }
            }
            let _ = sender
                .send(MultiDatabaseEvent::MaintenanceClosed { database_index })
                .await;
        }));
    }
    if let Some(mut receiver) = slot.demotion_receiver.take() {
        let sender = event_sender.clone();
        monitors.push(tokio::spawn(async move {
            while let Some(trigger) = receiver.recv().await {
                if sender
                    .send(MultiDatabaseEvent::Demotion {
                        database_index,
                        trigger,
                    })
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }));
    }
    monitors.push(spawn_multi_runtime_monitor(
        database_index,
        slot.generation,
        slot.routing.clone(),
        event_sender.clone(),
    ));

    Ok(())
}

async fn deprovision_database_alias(
    alias: &DatabaseAlias,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
    graphs: &mut [MultiDatabaseGraph],
) -> Result<(), InventoryReloadError> {
    let Some(generation) = graphs
        .iter_mut()
        .find(|slot| !slot.deprovisioned && &slot.alias == alias)
    else {
        return Err(InventoryReloadError::RouteMutationFailed);
    };

    let mut route_error = Ok(());
    if routes.remove(alias).is_err() {
        route_error = Err(InventoryReloadError::RouteMutationFailed);
    }
    if let Some(hosted) = hosted_mcp.as_ref()
        && hosted.remove(alias).is_err()
    {
        route_error = Err(InventoryReloadError::RouteMutationFailed);
    }
    if let Some(hosted) = hosted_http.as_ref()
        && hosted.remove(alias).is_err()
    {
        route_error = Err(InventoryReloadError::RouteMutationFailed);
    }

    crate::hibernation::prepare_for_offline_or_shutdown(generation);
    crate::control_plane_host::multi::retire_online_removed(alias).await;
    generation.deprovisioned = true;
    generation.generation = u64::MAX;
    generation.lifecycle.stop();
    let (offline_service, _offline_activator, offline_issuer) =
        RiffDbService::begin_initialization();
    generation.lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        offline_service,
        offline_issuer,
        RuntimeRoutingState::new(),
        Arc::clone(&generation.maintenance_lifecycle),
    ));
    generation.hibernatable = None;
    if let Some(cutover_route) = generation.cutover_route.take() {
        cutover_route.stop();
    }
    generation.maintenance = None;
    let _ = generation.maintenance_receiver.take();
    let _ = generation.promotion_receiver.take();

    let mut clean_close = Ok(());
    if let Some(graph) = generation.graph.take() {
        if graph.begin_transport_shutdown().is_err() {
            clean_close = Err(InventoryReloadError::DeprovisionFailed);
        }
        if graph.shutdown().await.is_err() {
            clean_close = Err(InventoryReloadError::DeprovisionFailed);
        }
    }
    route_error.and(clean_close)
}

async fn stop_and_shutdown_graph(mut generation: MultiDatabaseGraph) {
    crate::hibernation::prepare_for_offline_or_shutdown(&mut generation);
    generation.lifecycle.stop();
    generation.hibernatable = None;
    if let Some(cutover_route) = generation.cutover_route.take() {
        cutover_route.stop();
    }
    generation.maintenance = None;
    if let Some(graph) = generation.graph.take() {
        let _ = graph.begin_transport_shutdown();
        let _ = graph.shutdown().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;

    use crate::real_storage_support::temporary_database_scope;

    fn write_protected_key_file(path: &Path, content: &str) {
        fs::write(path, content).expect("write key file");
        #[cfg(unix)]
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
            .expect("set 0600 permissions on key file");
    }

    fn ensure_protected_dir(path: &Path) {
        fs::create_dir_all(path).expect("create protected dir");
        #[cfg(unix)]
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))
            .expect("set 0700 permissions on dir");
    }

    fn write_multi_database_toml(
        scope_dir: &Path,
        audience: &str,
        aliases: &[(&str, &Path)],
    ) -> PathBuf {
        let cap_key = scope_dir.join("cap.key");
        let idem_key = scope_dir.join("idem.key");
        if !cap_key.exists() {
            write_protected_key_file(
                &cap_key,
                "riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n",
            );
        }
        if !idem_key.exists() {
            write_protected_key_file(
                &idem_key,
                "riffdb-idempotency-digest-keys-v1\n1:1f1e1d1c1b1a191817161514131211100f0e0d0c0b0a09080706050403020100\n",
            );
        }

        let mcp_port_file = scope_dir.join("mcp.port");
        let mcp_port: u16 = if mcp_port_file.exists() {
            fs::read_to_string(&mcp_port_file)
                .expect("read mcp.port")
                .trim()
                .parse()
                .expect("parse mcp.port")
        } else {
            let probe =
                std::net::TcpListener::bind("127.0.0.1:0").expect("allocate ephemeral mcp port");
            let port = probe.local_addr().expect("probe local_addr").port();
            drop(probe);
            fs::write(&mcp_port_file, port.to_string()).expect("write mcp.port");
            port
        };

        let http_port_file = scope_dir.join("http.port");
        let http_port: u16 = if http_port_file.exists() {
            fs::read_to_string(&http_port_file)
                .expect("read http.port")
                .trim()
                .parse()
                .expect("parse http.port")
        } else {
            let probe =
                std::net::TcpListener::bind("127.0.0.1:0").expect("allocate ephemeral http port");
            let port = probe.local_addr().expect("probe local_addr").port();
            drop(probe);
            fs::write(&http_port_file, port.to_string()).expect("write http.port");
            port
        };

        let mut document = format!(
            r#"[server]
grpc_listen = "127.0.0.1:7443"
audience = "{audience}"
mcp_listen = "127.0.0.1:{mcp_port}"
mcp_origins = ["http://127.0.0.1:3000"]
http_listen = "127.0.0.1:{http_port}"
capability_keys = "{}"
idempotency_keys = "{}"
"#,
            cap_key.display(),
            idem_key.display(),
        );
        for (alias, db_path) in aliases {
            let backup_root = scope_dir.join(format!("backups-{alias}"));
            let projections_root = scope_dir.join(format!("projections-{alias}"));
            ensure_protected_dir(&backup_root);
            ensure_protected_dir(&projections_root);
            document.push_str(&format!(
                r#"
[databases.{alias}]
path = "{}"
backup_root = "{}"
projections_root = "{}"
environment = "local"

[databases.{alias}.limits]
extent_profile = "compact"
"#,
                db_path.display(),
                backup_root.display(),
                projections_root.display(),
            ));
        }
        let config_path = scope_dir.join("riffdbd.toml");
        fs::write(&config_path, document).expect("write multi-database config");
        config_path
    }

    async fn start_multi_database_harness(
        config: &ServerConfig,
        started_at: Timestamp,
        migration_exclusion: &Arc<MigrationProcessExclusion>,
    ) -> (
        Arc<GrpcDatabaseRoutes>,
        Option<HostedMcp>,
        Option<HostedHttp>,
        Vec<MultiDatabaseGraph>,
        Vec<TokioJoinHandle<()>>,
        tokio::sync::mpsc::Sender<MultiDatabaseEvent>,
        tokio::sync::mpsc::Receiver<MultiDatabaseEvent>,
    ) {
        let mut graphs = Vec::with_capacity(config.databases().len());
        let mut route_entries = Vec::with_capacity(config.databases().len());
        let mut mcp_entries = Vec::with_capacity(config.databases().len());
        let mut http_entries = Vec::with_capacity(config.databases().len());

        for database in config.databases() {
            let graph = build_provisioned_database_graph(
                config,
                database,
                started_at,
                migration_exclusion,
                MaintenanceRecoveryController::disabled(),
            )
            .expect("build initial database graph");
            let route: Arc<dyn GrpcLifecycleRoute> = graph.grpc_route();
            route_entries.push((database.alias().clone(), route));
            mcp_entries.push((
                database.alias().clone(),
                graph
                    .hosted_mcp_dependencies()
                    .expect("hosted mcp dependencies"),
            ));
            http_entries.push((
                database.alias().clone(),
                graph
                    .hosted_http_dependencies()
                    .expect("hosted http dependencies"),
            ));
            graphs.push(graph);
        }

        let routes = Arc::new(GrpcDatabaseRoutes::new(route_entries).expect("grpc routes"));
        let hosted_mcp = match config.mcp_listener() {
            Some(listener) => Some(
                HostedMcp::bind_listener_routes(listener, config.mcp_origins(), mcp_entries)
                    .await
                    .expect("bind hosted mcp"),
            ),
            None => None,
        };
        let hosted_http = match config.http_listener() {
            Some(listener) => Some(
                HostedHttp::bind_listener_routes(listener, http_entries)
                    .await
                    .expect("bind hosted http"),
            ),
            None => None,
        };

        let (event_sender, event_receiver) =
            tokio::sync::mpsc::channel(MAX_DATABASES_PER_PROCESS.saturating_mul(2));
        let mut monitors = Vec::new();
        for (database_index, graph) in graphs.iter_mut().enumerate() {
            let mut receiver = graph
                .maintenance_receiver
                .take()
                .expect("maintenance receiver");
            let sender = event_sender.clone();
            monitors.push(tokio::spawn(async move {
                while let Some(trigger) = receiver.recv().await {
                    if sender
                        .send(MultiDatabaseEvent::Maintenance {
                            database_index,
                            trigger,
                        })
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }));
            monitors.push(spawn_multi_runtime_monitor(
                database_index,
                graph.generation,
                graph.routing.clone(),
                event_sender.clone(),
            ));
        }

        (
            routes,
            hosted_mcp,
            hosted_http,
            graphs,
            monitors,
            event_sender,
            event_receiver,
        )
    }

    async fn shutdown_harness(
        mut hosted_mcp: Option<HostedMcp>,
        mut hosted_http: Option<HostedHttp>,
        mut graphs: Vec<MultiDatabaseGraph>,
        monitors: Vec<TokioJoinHandle<()>>,
    ) {
        for monitor in monitors {
            monitor.abort();
        }
        if let Some(hosted) = hosted_mcp.as_mut() {
            let _ = hosted.drain_after_signal().await;
        }
        if let Some(hosted) = hosted_http.as_mut() {
            let _ = hosted.drain_after_signal().await;
        }
        for graph in &mut graphs {
            if graph.deprovisioned {
                continue;
            }
            crate::hibernation::prepare_for_offline_or_shutdown(graph);
            graph.lifecycle.stop();
            if let Some(running) = graph.graph.as_ref() {
                let _ = running.begin_transport_shutdown();
            }
        }
        for graph in graphs {
            if graph.deprovisioned {
                continue;
            }
            graph.shutdown().await.expect("clean shutdown");
        }
    }

    // req: NET-005, REC-001, REC-002, REC-004, PERF-007, PERF-019
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn online_multi_database_reload_provisions_and_deprovisions_aliases_without_interrupting_peers()
     {
        let (scope, alpha_path) = temporary_database_scope("online-reload-alpha");
        let beta_path = scope.path().join("beta.redb");
        let gamma_path = scope.path().join("gamma.redb");

        let config_path = write_multi_database_toml(
            scope.path(),
            "riffdb-grpc-loopback",
            &[("alpha", &alpha_path), ("beta", &beta_path)],
        );
        let mut current_config =
            ServerConfig::parse_config_file(&config_path, scope.path()).expect("initial config");
        let started_at = Timestamp::new(1_700_000_000, 0).expect("valid started_at");
        let migration_exclusion = Arc::new(MigrationProcessExclusion::new());

        let (
            routes,
            hosted_mcp,
            hosted_http,
            mut graphs,
            mut monitors,
            event_sender,
            _event_receiver,
        ) = start_multi_database_harness(&current_config, started_at, &migration_exclusion).await;

        let alpha_alias = DatabaseAlias::new("alpha").expect("alpha alias");
        let beta_alias = DatabaseAlias::new("beta").expect("beta alias");
        let gamma_alias = DatabaseAlias::new("gamma").expect("gamma alias");

        assert!(routes.contains(&alpha_alias));
        assert!(routes.contains(&beta_alias));
        assert!(!routes.contains(&gamma_alias));
        assert!(hosted_mcp.as_ref().unwrap().contains(&alpha_alias));
        assert!(hosted_mcp.as_ref().unwrap().contains(&beta_alias));
        assert!(hosted_http.as_ref().unwrap().contains(&alpha_alias));
        assert!(hosted_http.as_ref().unwrap().contains(&beta_alias));

        // Update the TOML configuration to retain `alpha`, remove `beta`, and add `gamma`.
        write_multi_database_toml(
            scope.path(),
            "riffdb-grpc-loopback",
            &[("alpha", &alpha_path), ("gamma", &gamma_path)],
        );
        let candidate_config =
            ServerConfig::parse_config_file(&config_path, scope.path()).expect("candidate config");

        let summary = reconcile_multi_database_inventory(
            &mut current_config,
            candidate_config,
            started_at,
            &migration_exclusion,
            &routes,
            &hosted_mcp,
            &hosted_http,
            &mut graphs,
            &mut monitors,
            &event_sender,
            MaintenanceRecoveryController::disabled(),
        )
        .await
        .expect("reconcile multi-database inventory");

        assert_eq!(summary.added, vec![gamma_alias.clone()]);
        assert_eq!(summary.removed, vec![beta_alias.clone()]);
        assert!(routes.contains(&alpha_alias));
        assert!(!routes.contains(&beta_alias));
        assert!(routes.contains(&gamma_alias));
        assert!(hosted_mcp.as_ref().unwrap().contains(&alpha_alias));
        assert!(!hosted_mcp.as_ref().unwrap().contains(&beta_alias));
        assert!(hosted_mcp.as_ref().unwrap().contains(&gamma_alias));
        assert!(hosted_http.as_ref().unwrap().contains(&alpha_alias));
        assert!(!hosted_http.as_ref().unwrap().contains(&beta_alias));
        assert!(hosted_http.as_ref().unwrap().contains(&gamma_alias));

        // Verify that retained `alpha` and newly provisioned `gamma` remain active on their routes.
        assert!(!graphs[0].deprovisioned);
        assert!(graphs[0].graph.is_some());
        assert!(graphs[1].deprovisioned);
        assert!(graphs[1].graph.is_none());
        assert!(!graphs[2].deprovisioned);
        assert!(graphs[2].graph.is_some());
        // A database provisioned online is granted online maintenance before
        // its routes are installed, as startup grants it, so an online
        // migration on it is never admitted and run as an offline one.
        assert!(
            graphs[2].maintenance_lifecycle.online_execution_enabled(),
            "a provisioned database must have online maintenance enabled when it is routed"
        );

        // Verify that deprovisioned `beta` released its redb lock and reopens
        // through bounded startup.
        let prepared = GenerationInputs::load(&current_config).expect("load generation inputs");
        let reopened_beta = open_redb_startup_with_profiles(
            &beta_path,
            prepared.startup_inputs,
            &prepared.identifiers.database_ids(),
            current_config.redb_commit_profile(),
            crate::config::DatabaseStorageProfiles {
                extent_profile: riffdb_storage_redb::JournalExtentProfile::Compact,
                cache_profile: riffdb_storage_redb::RedbCacheProfile::Standard,
            },
        )
        .expect("reopen deprovisioned beta database immediately without lock contention");
        let (_id, _retained, _history, _lifecycle, _capacity, ports) = reopened_beta.into_parts();
        assert!(
            ports.bounded_startup(),
            "a deprovisioned database must reopen through bounded startup"
        );
        let _ = ports.complete_graceful_close();
        drop(ports);

        // Re-adding `beta` online reuses the deprovisioned slot cleanly.
        write_multi_database_toml(
            scope.path(),
            "riffdb-grpc-loopback",
            &[
                ("alpha", &alpha_path),
                ("beta", &beta_path),
                ("gamma", &gamma_path),
            ],
        );
        let readd_config =
            ServerConfig::parse_config_file(&config_path, scope.path()).expect("readd config");
        let readd_summary = reconcile_multi_database_inventory(
            &mut current_config,
            readd_config,
            started_at,
            &migration_exclusion,
            &routes,
            &hosted_mcp,
            &hosted_http,
            &mut graphs,
            &mut monitors,
            &event_sender,
            MaintenanceRecoveryController::disabled(),
        )
        .await
        .expect("re-provision beta online");
        assert_eq!(readd_summary.added, vec![beta_alias.clone()]);
        assert!(routes.contains(&beta_alias));
        assert!(hosted_mcp.as_ref().unwrap().contains(&beta_alias));
        assert!(hosted_http.as_ref().unwrap().contains(&beta_alias));

        shutdown_harness(hosted_mcp, hosted_http, graphs, monitors).await;
    }

    // req: NET-005, REC-001, REC-002, REC-004
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn invalid_or_incompatible_multi_database_reload_fails_closed_and_retains_active_inventory()
     {
        let (scope, alpha_path) = temporary_database_scope("online-reload-fail-closed");
        let beta_path = scope.path().join("beta.redb");

        let config_path = write_multi_database_toml(
            scope.path(),
            "riffdb-grpc-loopback",
            &[("alpha", &alpha_path), ("beta", &beta_path)],
        );
        let mut current_config =
            ServerConfig::parse_config_file(&config_path, scope.path()).expect("initial config");
        let started_at = Timestamp::new(1_700_000_000, 0).expect("valid started_at");
        let migration_exclusion = Arc::new(MigrationProcessExclusion::new());

        let (
            routes,
            hosted_mcp,
            hosted_http,
            mut graphs,
            mut monitors,
            event_sender,
            _event_receiver,
        ) = start_multi_database_harness(&current_config, started_at, &migration_exclusion).await;

        let alpha_alias = DatabaseAlias::new("alpha").expect("alpha alias");
        let beta_alias = DatabaseAlias::new("beta").expect("beta alias");

        // 1. Mutating a process-global setting (audience) fails closed with ProcessGlobalChanged.
        write_multi_database_toml(
            scope.path(),
            "mutated-audience",
            &[("alpha", &alpha_path), ("beta", &beta_path)],
        );
        let mutated_global =
            ServerConfig::parse_config_file(&config_path, scope.path()).expect("parse mutated");
        assert_eq!(
            reconcile_multi_database_inventory(
                &mut current_config,
                mutated_global,
                started_at,
                &migration_exclusion,
                &routes,
                &hosted_mcp,
                &hosted_http,
                &mut graphs,
                &mut monitors,
                &event_sender,
                MaintenanceRecoveryController::disabled(),
            )
            .await
            .unwrap_err(),
            InventoryReloadError::ProcessGlobalChanged
        );
        assert_eq!(current_config.audience().as_str(), "riffdb-grpc-loopback");

        // 2. Mutating a retained database's storage path fails closed with RetainedDatabaseChanged.
        let relocated_beta = scope.path().join("beta-relocated.redb");
        write_multi_database_toml(
            scope.path(),
            "riffdb-grpc-loopback",
            &[("alpha", &alpha_path), ("beta", &relocated_beta)],
        );
        let mutated_retained = ServerConfig::parse_config_file(&config_path, scope.path())
            .expect("parse relocated beta");
        assert_eq!(
            reconcile_multi_database_inventory(
                &mut current_config,
                mutated_retained,
                started_at,
                &migration_exclusion,
                &routes,
                &hosted_mcp,
                &hosted_http,
                &mut graphs,
                &mut monitors,
                &event_sender,
                MaintenanceRecoveryController::disabled(),
            )
            .await
            .unwrap_err(),
            InventoryReloadError::RetainedDatabaseChanged
        );

        // 3. Provisioning a newly added database whose path is a directory fails closed with
        // ProvisioningFailed before mutating any routes or deprovisioning peers.
        let invalid_gamma_dir = scope.path().join("gamma-is-a-directory.redb");
        fs::create_dir_all(&invalid_gamma_dir).expect("create directory at database path");
        write_multi_database_toml(
            scope.path(),
            "riffdb-grpc-loopback",
            &[("alpha", &alpha_path), ("gamma", &invalid_gamma_dir)],
        );
        let failing_candidate = ServerConfig::parse_config_file(&config_path, scope.path())
            .expect("parse candidate with directory path");
        assert_eq!(
            reconcile_multi_database_inventory(
                &mut current_config,
                failing_candidate,
                started_at,
                &migration_exclusion,
                &routes,
                &hosted_mcp,
                &hosted_http,
                &mut graphs,
                &mut monitors,
                &event_sender,
                MaintenanceRecoveryController::disabled(),
            )
            .await
            .unwrap_err(),
            InventoryReloadError::ProvisioningFailed
        );

        // Both `alpha` and `beta` remain active and routable on gRPC, Hosted MCP, and Hosted HTTP.
        assert!(routes.contains(&alpha_alias));
        assert!(routes.contains(&beta_alias));
        assert!(hosted_mcp.as_ref().unwrap().contains(&alpha_alias));
        assert!(hosted_mcp.as_ref().unwrap().contains(&beta_alias));
        assert!(hosted_http.as_ref().unwrap().contains(&alpha_alias));
        assert!(hosted_http.as_ref().unwrap().contains(&beta_alias));
        assert_eq!(
            current_config
                .databases()
                .iter()
                .map(|db| db.alias().as_str())
                .collect::<Vec<_>>(),
            vec!["alpha", "beta"]
        );

        shutdown_harness(hosted_mcp, hosted_http, graphs, monitors).await;
    }

    #[test]
    fn raft_demoted_follower_override_allows_online_soft_limit_reload() {
        let scope = tempfile::tempdir().expect("tempdir");
        let cap_keys = scope.path().join("cap.keys");
        let idem_keys = scope.path().join("idem.keys");
        let member_ca = scope.path().join("member-ca.pem");
        let member_chain = scope.path().join("member-chain.pem");
        let member_key = scope.path().join("member-key.pem");
        let cred_file = scope.path().join("repl.cred");
        for p in [
            &cap_keys,
            &idem_keys,
            &member_ca,
            &member_chain,
            &member_key,
            &cred_file,
        ] {
            fs::write(p, b"placeholder").expect("write placeholder");
        }
        let render = |sessions_quota: u64| {
            format!(
                "[server]\n\
                 audience = \"raft-reload-test\"\n\
                 capability_keys = {cap:?}\n\
                 idempotency_keys = {idem:?}\n\
                 \n\
                 [server.application_listener]\n\
                 mode = \"loopback_cleartext\"\n\
                 listen = \"127.0.0.1:17443\"\n\
                 \n\
                 [databases.catalog]\n\
                 path = {cat_path:?}\n\
                 backup_root = {cat_bak:?}\n\
                 projections_root = {cat_proj:?}\n\
                 environment = \"test\"\n\
                 \n\
                 [databases.catalog.replication.control_plane]\n\
                 listen = \"127.0.0.1:17444\"\n\
                 endpoint = \"https://node-1.example.com:17444\"\n\
                 tls_identity = \"node-1.example.com\"\n\
                 member_ca = {ca:?}\n\
                 certificate_chain = {chain:?}\n\
                 private_key = {key:?}\n\
                 credential_file = {cred:?}\n\
                 \n\
                 [databases.sessions]\n\
                 path = {ses_path:?}\n\
                 backup_root = {ses_bak:?}\n\
                 projections_root = {ses_proj:?}\n\
                 environment = \"test\"\n\
                 \n\
                 [databases.sessions.limits]\n\
                 max_storage_bytes = {sessions_quota}\n\
                 \n\
                 [databases.sessions.replication.control_plane]\n\
                 listen = \"127.0.0.1:17444\"\n\
                 endpoint = \"https://node-1.example.com:17444\"\n\
                 tls_identity = \"node-1.example.com\"\n\
                 member_ca = {ca:?}\n\
                 certificate_chain = {chain:?}\n\
                 private_key = {key:?}\n\
                 credential_file = {cred:?}\n",
                cap = cap_keys,
                idem = idem_keys,
                cat_path = scope.path().join("catalog.redb"),
                cat_bak = scope.path().join("catalog-bak"),
                cat_proj = scope.path().join("catalog-proj"),
                ses_path = scope.path().join("sessions.redb"),
                ses_bak = scope.path().join("sessions-bak"),
                ses_proj = scope.path().join("sessions-proj"),
                ca = member_ca,
                chain = member_chain,
                key = member_key,
                cred = cred_file,
            )
        };

        let cfg_path = scope.path().join("riffdbd.toml");
        fs::write(&cfg_path, render(536_870_912)).expect("write v1");
        let mut current = ServerConfig::parse_config_file(&cfg_path, scope.path()).expect("v1");

        // Simulate runtime Raft demotion of `catalog` on this member (setting follower
        // override + process mode override while the static TOML remains unchanged).
        let follower_override = crate::config::FollowerSourceConfig {
            tls: None,
            credential: riffdb_config::ProtectedFilePath::new(cred_file.clone())
                .expect("cred path"),
            database: DatabaseAlias::new("catalog").expect("alias"),
            lineage: riffdb_storage_api::ChangelogLineageV3::new_frozen_catalog_v1(
                riffdb_types::DatabaseId::from_unix_milliseconds_and_random(1, [7; 10])
                    .expect("db id"),
                1,
                riffdb_types::LeadershipEpochV1::new(1).expect("epoch"),
            )
            .expect("lineage"),
            hold: riffdb_storage_api::ReplicationSourceHoldIdV1::new([9; 16]).expect("hold"),
        };
        current.databases_mut()[0].set_follower_override(Some(follower_override));
        current.set_mode_override(ServerMode::Follower);

        fs::write(&cfg_path, render(1_073_741_824)).expect("write v2");
        let mut candidate = ServerConfig::parse_config_file(&cfg_path, scope.path()).expect("v2");

        validate_reload_compatibility(&current, &candidate, &[])
            .expect("demoted Raft database must allow sibling soft-limit reload");
        preserve_raft_runtime_overrides(&current, &mut candidate);
        assert!(candidate.databases()[0].follower().is_some());
        assert_eq!(candidate.mode(), ServerMode::Follower);
        assert_eq!(
            candidate.databases()[1]
                .limits()
                .max_storage_bytes()
                .map(std::num::NonZeroU64::get),
            Some(1_073_741_824)
        );
    }
}
