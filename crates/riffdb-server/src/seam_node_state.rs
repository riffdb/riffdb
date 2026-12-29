//! Per-node and per-database instance state for control-plane and replication
//! seam globals (`ADR-0423` decision 3, `ADR-0444` decision 1).
//!
//! Each database configured with `[databases.replication.control_plane]` owns
//! an isolated [`DatabaseSeamState`] keyed by [`DatabaseAlias`], while all
//! Raft-enabled databases on one node share a single validated cluster listener
//! and pooled per-peer HTTP/2 transport.
//!
//! Under `feature = "test-fixtures"`, the single-threaded seam simulator creates
//! one [`SeamNodeState`] per simulated node and enters it via [`enter`], so N
//! simulated nodes × M databases coexist in one process with complete isolation
//! and clean crash/restart semantics.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, LazyLock, Mutex, PoisonError, RwLock, Weak};

use riffdb_types::DatabaseAlias;

/// Isolated per-database control-plane and replication seam state (`ADR-0444`).
pub(crate) struct DatabaseSeamState {
    pub(crate) control_plane: crate::control_plane_host::HostState,
    pub(crate) registrations: crate::control_plane_host::registrations::State,
    pub(crate) cluster_admin: crate::cluster_administration::State,
    pub(crate) member_streams: crate::member_streams::State,
    pub(crate) member_registration_log: crate::member_registration_log::State,
    pub(crate) follower_refusal: crate::replication_follower_refusal::State,
}

impl DatabaseSeamState {
    pub(crate) fn new(alias: Option<DatabaseAlias>) -> Self {
        Self {
            control_plane: crate::control_plane_host::HostState::new_for(alias),
            registrations: crate::control_plane_host::registrations::State::new(),
            cluster_admin: crate::cluster_administration::State::new(),
            member_streams: crate::member_streams::State::new(),
            member_registration_log: crate::member_registration_log::State::new(),
            follower_refusal: crate::replication_follower_refusal::State::new(),
        }
    }
}

/// All per-node mutable host state, partitioning control-plane state per database.
#[cfg_attr(not(feature = "test-fixtures"), allow(unreachable_pub))]
pub struct SeamNodeState {
    /// Node-level validated shared cluster listener settings (`ADR-0444` Decision 2).
    pub(crate) cluster_listener:
        Mutex<Option<Arc<crate::control_plane_host::ClusterListenerMaterial>>>,
    /// Node-level pooled per-peer HTTP/2 transport (`O(members)` sockets across all DBs).
    pub(crate) shared_transport: Mutex<Option<Arc<crate::control_plane_host::SharedTransportPool>>>,
    /// Active gRPC database route table so late-bound / reloaded Raft DBs register immediately.
    pub(crate) routes: Mutex<Option<Weak<riffdb_api_grpc::GrpcDatabaseRoutes>>>,
    /// Per-database isolated control-plane and replication states.
    pub(crate) databases: RwLock<BTreeMap<DatabaseAlias, Arc<DatabaseSeamState>>>,
    /// Set ONLY when `databases.len() == 1` so single-DB callers resolve transparently.
    pub(crate) default_database: RwLock<Option<DatabaseAlias>>,
    /// Inert empty state returned when no control plane is configured on this node.
    fallback_empty: Arc<DatabaseSeamState>,
}

impl SeamNodeState {
    /// Creates fresh per-node state (equivalent to a newly started daemon process).
    #[must_use]
    #[cfg_attr(not(feature = "test-fixtures"), allow(unreachable_pub))]
    pub fn new() -> Self {
        Self {
            cluster_listener: Mutex::new(None),
            shared_transport: Mutex::new(None),
            routes: Mutex::new(None),
            databases: RwLock::new(BTreeMap::new()),
            default_database: RwLock::new(None),
            fallback_empty: Arc::new(DatabaseSeamState::new(None)),
        }
    }

    /// Returns (or creates) the isolated [`DatabaseSeamState`] for `alias`.
    pub(crate) fn for_database(&self, alias: &DatabaseAlias) -> Arc<DatabaseSeamState> {
        if let Some(existing) = self
            .databases
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(alias)
            .cloned()
        {
            return existing;
        }
        let mut map = self
            .databases
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let entry = map
            .entry(alias.clone())
            .or_insert_with(|| Arc::new(DatabaseSeamState::new(Some(alias.clone()))));
        let state = Arc::clone(entry);
        let sole = (map.len() == 1)
            .then(|| map.keys().next().cloned())
            .flatten();
        *self
            .default_database
            .write()
            .unwrap_or_else(PoisonError::into_inner) = sole;
        state
    }

    /// Returns the isolated [`DatabaseSeamState`] for `alias` if registered.
    pub(crate) fn get_database(&self, alias: &DatabaseAlias) -> Option<Arc<DatabaseSeamState>> {
        self.databases
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(alias)
            .cloned()
    }

    /// Removes and returns the isolated [`DatabaseSeamState`] for `alias` during
    /// audited online Raft database retirement (`ADR-0445` Decision 5).
    pub(crate) fn remove_database(&self, alias: &DatabaseAlias) -> Option<Arc<DatabaseSeamState>> {
        let mut map = self
            .databases
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let removed = map.remove(alias);
        let sole = (map.len() == 1)
            .then(|| map.keys().next().cloned())
            .flatten();
        *self
            .default_database
            .write()
            .unwrap_or_else(PoisonError::into_inner) = sole;
        removed
    }

    /// Returns all registered `(DatabaseAlias, Arc<DatabaseSeamState>)` pairs in canonical order.
    pub(crate) fn all_databases(&self) -> Vec<(DatabaseAlias, Arc<DatabaseSeamState>)> {
        self.databases
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect()
    }

    /// Number of registered control-plane database states on this node.
    pub(crate) fn database_count(&self) -> usize {
        self.databases
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Resolves the active [`DatabaseSeamState`] for the current sync or async scope.
    pub(crate) fn resolve_active_database(&self) -> Arc<DatabaseSeamState> {
        if let Some(alias) = active_database_alias_explicit() {
            return self
                .get_database(&alias)
                .unwrap_or_else(|| Arc::clone(&self.fallback_empty));
        }
        if let Some(sole) = self
            .default_database
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            && let Some(state) = self.get_database(&sole)
        {
            return state;
        }
        let count = self.database_count();
        debug_assert!(
            count <= 1,
            "multi-database control-plane access without active DatabaseAlias scope ({count} databases configured)"
        );
        Arc::clone(&self.fallback_empty)
    }
}

impl Default for SeamNodeState {
    fn default() -> Self {
        Self::new()
    }
}

static PROCESS_STATE: LazyLock<Arc<SeamNodeState>> =
    LazyLock::new(|| Arc::new(SeamNodeState::new()));

#[cfg(feature = "test-fixtures")]
thread_local! {
    static ACTIVE_STATE: RefCell<Option<Arc<SeamNodeState>>> = const { RefCell::new(None) };
}

thread_local! {
    static ACTIVE_DB_SYNC: RefCell<Option<DatabaseAlias>> = const { RefCell::new(None) };
}

tokio::task_local! {
    static ACTIVE_DB_TASK: DatabaseAlias;
}

/// Returns the explicitly scoped [`DatabaseAlias`] from sync TLS or async task-local, if any.
pub(crate) fn active_database_alias_explicit() -> Option<DatabaseAlias> {
    if let Some(sync_alias) = ACTIVE_DB_SYNC.with(|slot| slot.borrow().clone()) {
        return Some(sync_alias);
    }
    ACTIVE_DB_TASK.try_with(Clone::clone).ok()
}

/// Returns the active [`DatabaseAlias`] (explicit scope, or sole configured database if `len == 1`).
pub(crate) fn active_database_alias() -> Option<DatabaseAlias> {
    if let Some(explicit) = active_database_alias_explicit() {
        return Some(explicit);
    }
    current()
        .default_database
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

/// Returns the active node's [`SeamNodeState`].
pub(crate) fn current() -> Arc<SeamNodeState> {
    #[cfg(feature = "test-fixtures")]
    {
        let active = ACTIVE_STATE.with(|slot| slot.borrow().clone());
        if let Some(state) = active {
            return state;
        }
    }
    Arc::clone(&PROCESS_STATE)
}

/// Returns the active database's isolated [`DatabaseSeamState`] on the current node.
pub(crate) fn current_database() -> Arc<DatabaseSeamState> {
    current().resolve_active_database()
}

/// Returns the isolated [`DatabaseSeamState`] for `alias` if already registered on the current node.
pub(crate) fn get_database(alias: &DatabaseAlias) -> Option<Arc<DatabaseSeamState>> {
    current().get_database(alias)
}

/// RAII guard restoring the previous synchronous [`DatabaseAlias`] scope on drop.
#[cfg(feature = "test-fixtures")]
pub struct DatabaseScopeGuard {
    previous: Option<DatabaseAlias>,
}

/// RAII guard restoring the previous synchronous [`DatabaseAlias`] scope on drop.
#[cfg(not(feature = "test-fixtures"))]
pub(crate) struct DatabaseScopeGuard {
    previous: Option<DatabaseAlias>,
}

impl Drop for DatabaseScopeGuard {
    fn drop(&mut self) {
        ACTIVE_DB_SYNC.with(|slot| {
            *slot.borrow_mut() = self.previous.take();
        });
    }
}

/// Enters `alias` as the active database scope on the current thread until dropped.
#[must_use]
pub(crate) fn enter_database(alias: DatabaseAlias) -> DatabaseScopeGuard {
    let previous = ACTIVE_DB_SYNC.with(|slot| slot.borrow_mut().replace(alias));
    DatabaseScopeGuard { previous }
}

/// Enters `alias` as the active database scope when present.
#[must_use]
pub(crate) fn enter_optional_database(alias: Option<DatabaseAlias>) -> Option<DatabaseScopeGuard> {
    alias.map(enter_database)
}

/// Runs an async future with `alias` bound in `tokio::task_local!` across `.await` points.
pub(crate) async fn scope_database<F>(alias: DatabaseAlias, fut: F) -> F::Output
where
    F: Future,
{
    ACTIVE_DB_TASK.scope(alias, fut).await
}

/// Runs an async future with `alias` bound in `tokio::task_local!` when present.
pub(crate) async fn scope_optional_database<F>(alias: Option<DatabaseAlias>, fut: F) -> F::Output
where
    F: Future,
{
    match alias {
        Some(alias) => ACTIVE_DB_TASK.scope(alias, fut).await,
        None => fut.await,
    }
}

/// Spawns a future on the seam executor with `alias` bound in `tokio::task_local!`.
pub(crate) fn spawn_in_database<F>(
    alias: DatabaseAlias,
    fut: F,
) -> riffdb_commit::seam_ports::SeamJoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    riffdb_commit::seam_ports::spawn(ACTIVE_DB_TASK.scope(alias, fut))
}

/// Tries to spawn a future on the seam executor with `alias` bound in `tokio::task_local!`.
pub(crate) fn try_spawn_in_database<F>(
    alias: DatabaseAlias,
    fut: F,
) -> Option<riffdb_commit::seam_ports::SeamJoinHandle<F::Output>>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    riffdb_commit::seam_ports::try_spawn(ACTIVE_DB_TASK.scope(alias, fut))
}

/// Spawns a future inheriting the current active [`DatabaseAlias`] scope if one is set.
pub(crate) fn spawn_inheriting_database<F>(
    fut: F,
) -> riffdb_commit::seam_ports::SeamJoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match active_database_alias() {
        Some(alias) => spawn_in_database(alias, fut),
        None => riffdb_commit::seam_ports::spawn(fut),
    }
}

/// Tries to spawn a future inheriting the current active [`DatabaseAlias`] scope if one is set.
pub(crate) fn try_spawn_inheriting_database<F>(
    fut: F,
) -> Option<riffdb_commit::seam_ports::SeamJoinHandle<F::Output>>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match active_database_alias() {
        Some(alias) => try_spawn_in_database(alias, fut),
        None => riffdb_commit::seam_ports::try_spawn(fut),
    }
}

/// RAII guard restoring the previous active [`SeamNodeState`] on drop.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub struct SeamNodeStateGuard {
    previous: Option<Arc<SeamNodeState>>,
}

#[cfg(feature = "test-fixtures")]
impl Drop for SeamNodeStateGuard {
    fn drop(&mut self) {
        ACTIVE_STATE.with(|slot| {
            *slot.borrow_mut() = self.previous.take();
        });
    }
}

/// Enters `state` as the active node state on the current thread until dropped.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
#[must_use]
pub fn enter(state: Arc<SeamNodeState>) -> SeamNodeStateGuard {
    let previous = ACTIVE_STATE.with(|slot| slot.borrow_mut().replace(state));
    SeamNodeStateGuard { previous }
}

/// Enters `alias` as the active database scope on the current thread for multi-DB simulation.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
#[must_use]
pub fn enter_database_for_sim(alias: DatabaseAlias) -> DatabaseScopeGuard {
    enter_database(alias)
}

/// Registers `alias` on `state` for multi-DB simulation.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub fn register_database_for_sim(state: &SeamNodeState, alias: &DatabaseAlias) {
    let _ = state.for_database(alias);
}

/// Returns the number of registered databases on `state` for multi-DB simulation.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
#[must_use]
pub fn database_count_for_sim(state: &SeamNodeState) -> usize {
    state.database_count()
}
