//! Bounded FIFO `CutoverHoldGate` and swappable `CutoverHoldRoute` for `<500ms`
//! zero-error online contract migration cutover (`ADR-0352` Decision 1.4, `MIG-022`).

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

use riffdb_api_grpc::{
    CheckedGrpcRestoreRetrySecurityContext, CheckedGrpcSecurityContext, CutoverInFlightGuard,
    CutoverPermitAttempt, GrpcApplicationExportOperation, GrpcApplicationReimportOperation,
    GrpcBootstrapCompletion, GrpcContractMigrationOperation, GrpcDeploymentCompletion,
    GrpcLifecycleRoute, GrpcOfflineMaintenanceOperation,
};
use riffdb_auth::{
    AuthenticatedPrincipal, AuthenticationContext, AuthenticationFailure, CredentialAuthenticator,
    OpaqueCredential,
};
use riffdb_errors::PublicError;
use riffdb_service::{
    ApplicationExportApplication, ApplicationReimportApplication, ApplicationService,
    ContractMigrationApplication, FollowerPromotionApplication, HealthRequest, HealthResult,
    RecoveryOfflineMaintenanceApplication, ReplicationApplication,
    RestoreRetryOfflineMaintenanceApplication, ServiceFuture, ServiceTelemetry,
};
use riffdb_storage_api::{CUTOVER_HOLD_MAX_DURATION_MS, CUTOVER_HOLD_MAX_WAITERS};
use riffdb_types::{
    OfflineMaintenanceInputHash, OfflineMaintenanceOperationId, ServiceOperationV1,
};
use tokio::sync::{Notify, oneshot};

use crate::hibernation::ActiveGenerationRoutes;
use crate::lifecycle::ProductionLifecycleRoute;
use crate::lifecycle_service::LifecycleApplicationService;
use crate::process_graph::{HostedHttpDependencies, HostedMcpDependencies};
use crate::server_generation::SERVER_GENERATION_BYTES;

struct InitializingRejectAuthenticator;

impl CredentialAuthenticator for InitializingRejectAuthenticator {
    fn authenticate(
        &self,
        _credential: OpaqueCredential<'_>,
        _context: &AuthenticationContext,
    ) -> Result<AuthenticatedPrincipal, AuthenticationFailure> {
        Err(AuthenticationFailure::Internal)
    }
}

struct GateState {
    holding: bool,
    in_flight: usize,
    next_waiter_id: u64,
    waiters: VecDeque<(
        u64,
        oneshot::Sender<Result<CutoverInFlightGuard, PublicError>>,
    )>,
}

struct ParkedWaiterCleanupGuard {
    gate: Option<Arc<CutoverHoldGate>>,
    waiter_id: u64,
}

impl ParkedWaiterCleanupGuard {
    fn new(gate: Arc<CutoverHoldGate>, waiter_id: u64) -> Self {
        Self {
            gate: Some(gate),
            waiter_id,
        }
    }

    fn disarm(&mut self) {
        self.gate = None;
    }
}

impl Drop for ParkedWaiterCleanupGuard {
    fn drop(&mut self) {
        if let Some(gate) = self.gate.take() {
            gate.remove_waiter(self.waiter_id);
        }
    }
}

/// Bounded FIFO hold gate that parks incoming requests during `CuttingOver`
/// (`<= 4,096` waiters, `<= 3s` hold ceiling before retryable `StorageUnavailable`)
/// and drains pre-hold in-flight requests without sleeps or mutexes across `.await`.
pub struct CutoverHoldGate {
    state: Mutex<GateState>,
    drain_notify: Notify,
    max_waiters: usize,
    max_hold_duration: Duration,
}

impl Default for CutoverHoldGate {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for CutoverHoldGate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.lock_state();
        formatter
            .debug_struct("CutoverHoldGate")
            .field("holding", &state.holding)
            .field("in_flight", &state.in_flight)
            .field("waiters", &state.waiters.len())
            .finish_non_exhaustive()
    }
}

impl CutoverHoldGate {
    /// Constructs a production `CutoverHoldGate` (`4,096` max waiters, `3,000ms` max hold).
    #[must_use]
    pub fn new() -> Self {
        Self::with_bounds(
            CUTOVER_HOLD_MAX_WAITERS,
            Duration::from_millis(CUTOVER_HOLD_MAX_DURATION_MS),
        )
    }

    /// Constructs a `CutoverHoldGate` with explicit waiter and timeout ceilings.
    #[must_use]
    pub fn with_bounds(max_waiters: usize, max_hold_duration: Duration) -> Self {
        Self {
            state: Mutex::new(GateState {
                holding: false,
                in_flight: 0,
                next_waiter_id: 1,
                waiters: VecDeque::new(),
            }),
            drain_notify: Notify::new(),
            max_waiters: max_waiters.max(1),
            max_hold_duration,
        }
    }

    /// Enters `Holding` mode so subsequent arrivals park in FIFO order.
    pub fn begin_hold(&self) {
        let mut state = self.lock_state();
        state.holding = true;
        if state.in_flight == 0 {
            self.drain_notify.notify_waiters();
        }
    }

    /// Returns whether the gate is currently holding incoming callers.
    #[must_use]
    pub fn is_holding(&self) -> bool {
        self.lock_state().holding
    }

    /// Returns the number of currently parked callers.
    #[must_use]
    pub fn parked_waiter_count(&self) -> usize {
        self.lock_state().waiters.len()
    }

    /// Returns the number of currently admitted in-flight requests.
    #[must_use]
    pub fn in_flight_count(&self) -> usize {
        self.lock_state().in_flight
    }

    /// Waits until all pre-hold in-flight requests have completed (`in_flight == 0`).
    pub async fn wait_for_in_flight_drain(&self) {
        loop {
            let notified = self.drain_notify.notified();
            {
                let state = self.lock_state();
                if state.in_flight == 0 {
                    return;
                }
            }
            notified.await;
        }
    }

    /// Releases `Holding` mode and wakes all parked callers in exact FIFO order.
    pub fn release_hold(self: &Arc<Self>) {
        let pending = {
            let mut state = self.lock_state();
            state.holding = false;
            std::mem::take(&mut state.waiters)
        };
        for (_, tx) in pending {
            if tx.is_closed() {
                continue;
            }
            let guard = {
                let mut state = self.lock_state();
                state.in_flight = state.in_flight.saturating_add(1);
                let drop_gate = Arc::clone(self);
                CutoverInFlightGuard::new(move || {
                    drop_gate.decrement_in_flight();
                })
            };
            let _ = tx.send(Ok(guard));
        }
    }

    /// Releases `Holding` mode and fails all parked callers with `error`.
    pub fn fail_hold(&self, error: PublicError) {
        let pending = {
            let mut state = self.lock_state();
            state.holding = false;
            std::mem::take(&mut state.waiters)
        };
        for (_, tx) in pending {
            let _ = tx.send(Err(error.clone()));
        }
    }

    /// Attempts to acquire an in-flight cutover permit without holding any
    /// synchronous mutex across `.await`.
    pub fn try_acquire(self: &Arc<Self>) -> CutoverPermitAttempt {
        let (waiter_id, rx) = {
            let mut state = self.lock_state();
            if !state.holding {
                state.in_flight = state.in_flight.saturating_add(1);
                let gate = Arc::clone(self);
                return CutoverPermitAttempt::Immediate(CutoverInFlightGuard::new(move || {
                    gate.decrement_in_flight();
                }));
            }
            if state.waiters.len() >= self.max_waiters {
                return CutoverPermitAttempt::Rejected(PublicError::storage_unavailable());
            }
            let waiter_id = state.next_waiter_id;
            state.next_waiter_id = state.next_waiter_id.wrapping_add(1);
            let (tx, rx) = oneshot::channel();
            state.waiters.push_back((waiter_id, tx));
            (waiter_id, rx)
        };

        let mut waiter_cleanup = ParkedWaiterCleanupGuard::new(Arc::clone(self), waiter_id);
        let timeout = self.max_hold_duration;
        CutoverPermitAttempt::Parked(Box::pin(async move {
            match tokio::time::timeout(timeout, rx).await {
                Ok(Ok(result)) => {
                    waiter_cleanup.disarm();
                    result
                }
                Ok(Err(_closed)) => {
                    waiter_cleanup.disarm();
                    Err(PublicError::storage_unavailable())
                }
                Err(_elapsed) => Err(PublicError::storage_unavailable()),
            }
        }))
    }

    fn decrement_in_flight(&self) {
        let mut state = self.lock_state();
        state.in_flight = state.in_flight.saturating_sub(1);
        if state.holding && state.in_flight == 0 {
            self.drain_notify.notify_waiters();
        }
    }

    fn remove_waiter(&self, waiter_id: u64) {
        let mut state = self.lock_state();
        if let Some(pos) = state.waiters.iter().position(|(id, _)| *id == waiter_id) {
            state.waiters.remove(pos);
        }
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Transport-facing route wrapper that pairs an atomically swappable
/// `ActiveGenerationRoutes` slot with a `CutoverHoldGate` (`ADR-0352`, `MIG-022`).
pub(crate) struct CutoverHoldRoute {
    active: Mutex<Option<ActiveGenerationRoutes>>,
    active_condvar: Condvar,
    gate: Arc<CutoverHoldGate>,
}

impl fmt::Debug for CutoverHoldRoute {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CutoverHoldRoute([CAPABILITY])")
    }
}

impl CutoverHoldRoute {
    pub(crate) fn new(active: ActiveGenerationRoutes) -> Arc<Self> {
        Self::with_gate(active, Arc::new(CutoverHoldGate::new()))
    }

    pub(crate) fn new_initializing(lifecycle: Arc<ProductionLifecycleRoute>) -> Arc<Self> {
        Self::new(ActiveGenerationRoutes {
            lifecycle,
            hosted_authenticator: Arc::new(InitializingRejectAuthenticator),
        })
    }

    pub(crate) fn with_gate(
        active: ActiveGenerationRoutes,
        gate: Arc<CutoverHoldGate>,
    ) -> Arc<Self> {
        Arc::new(Self {
            active: Mutex::new(Some(active)),
            active_condvar: Condvar::new(),
            gate,
        })
    }

    pub(crate) fn install_active(&self, next: ActiveGenerationRoutes) {
        let mut slot = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        *slot = Some(next);
        self.active_condvar.notify_all();
    }

    #[must_use]
    pub(crate) fn gate(&self) -> &Arc<CutoverHoldGate> {
        &self.gate
    }

    /// Drops the active route reference after `wait_for_in_flight_drain()` so
    /// the retiring `v1` `RunningProductionGraph` releases its file lock cleanly.
    pub(crate) fn clear_active_for_swap(&self) -> Option<ActiveGenerationRoutes> {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    /// Installs the newly opened `v2` routes and releases all FIFO-parked callers.
    pub(crate) fn install_and_release(&self, next: ActiveGenerationRoutes) {
        {
            let mut slot = self.active.lock().unwrap_or_else(PoisonError::into_inner);
            *slot = Some(next);
            self.active_condvar.notify_all();
        }
        self.gate.release_hold();
    }

    /// Stops routing permanently on server shutdown.
    pub(crate) fn stop(&self) {
        {
            let mut slot = self.active.lock().unwrap_or_else(PoisonError::into_inner);
            *slot = None;
            self.active_condvar.notify_all();
        }
        self.gate.fail_hold(PublicError::storage_unavailable());
    }

    pub(crate) fn wrap_hosted_mcp_dependencies(
        self: &Arc<Self>,
        mut dependencies: HostedMcpDependencies,
    ) -> HostedMcpDependencies {
        let route: Arc<dyn GrpcLifecycleRoute> = self.clone();
        let authenticator: Arc<dyn CredentialAuthenticator> = self.clone();
        dependencies.authenticator = authenticator;
        dependencies.service = Arc::new(LifecycleApplicationService::new(route));
        dependencies
    }

    pub(crate) fn wrap_hosted_http_dependencies(
        self: &Arc<Self>,
        mut dependencies: HostedHttpDependencies,
    ) -> HostedHttpDependencies {
        let route: Arc<dyn GrpcLifecycleRoute> = self.clone();
        let authenticator: Arc<dyn CredentialAuthenticator> = self.clone();
        dependencies.authenticator = authenticator;
        dependencies.service = Arc::new(LifecycleApplicationService::new(route));
        dependencies
    }

    fn current_active(&self) -> Option<ActiveGenerationRoutes> {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn wait_active_for_auth(&self) -> Option<ActiveGenerationRoutes> {
        {
            let slot = self.active.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(active) = slot.as_ref() {
                return Some(active.clone());
            }
            if !self.gate.is_holding() {
                return None;
            }
        }
        let deadline = Instant::now() + self.gate.max_hold_duration;
        let wait_fn = || {
            let mut slot = self.active.lock().unwrap_or_else(PoisonError::into_inner);
            loop {
                if let Some(active) = slot.as_ref() {
                    return Some(active.clone());
                }
                if !self.gate.is_holding() {
                    return None;
                }
                let now = Instant::now();
                let rem = deadline.checked_duration_since(now)?;
                let (next_slot, timeout) = self
                    .active_condvar
                    .wait_timeout(slot, rem)
                    .unwrap_or_else(PoisonError::into_inner);
                slot = next_slot;
                if timeout.timed_out() {
                    return slot.clone();
                }
            }
        };
        if tokio::runtime::Handle::try_current()
            .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
        {
            tokio::task::block_in_place(wait_fn)
        } else {
            wait_fn()
        }
    }
}

impl CredentialAuthenticator for CutoverHoldRoute {
    fn authenticate(
        &self,
        credential: OpaqueCredential<'_>,
        context: &AuthenticationContext,
    ) -> Result<AuthenticatedPrincipal, AuthenticationFailure> {
        let Some(active) = self.wait_active_for_auth() else {
            return Err(AuthenticationFailure::Internal);
        };
        active
            .hosted_authenticator
            .authenticate(credential, context)
    }
}

impl GrpcLifecycleRoute for CutoverHoldRoute {
    fn try_acquire_cutover_permit(&self) -> Option<CutoverPermitAttempt> {
        Some(self.gate.try_acquire())
    }

    fn admit_follower_promotion(&self) -> Option<Arc<dyn FollowerPromotionApplication>> {
        self.current_active()?.lifecycle.admit_follower_promotion()
    }

    fn admit_primary_demotion(
        &self,
    ) -> Option<Arc<dyn riffdb_service::PrimaryDemotionApplication>> {
        self.current_active()?.lifecycle.admit_primary_demotion()
    }

    fn admit_replication(&self) -> Option<Arc<dyn ReplicationApplication>> {
        self.current_active()?.lifecycle.admit_replication()
    }

    fn admit_replication_epoch_vote(
        &self,
    ) -> Option<Arc<dyn riffdb_api_grpc::ReplicationEpochVoteHandler>> {
        self.current_active()?
            .lifecycle
            .admit_replication_epoch_vote()
    }

    fn admit_control_plane(&self) -> Option<Arc<dyn riffdb_api_grpc::ControlPlaneRpcHandler>> {
        self.current_active()?.lifecycle.admit_control_plane()
    }

    fn admit_authenticated(
        &self,
        operation: ServiceOperationV1,
    ) -> Option<Arc<dyn ApplicationService>> {
        self.current_active()?
            .lifecycle
            .admit_authenticated(operation)
    }

    fn admit_offline_maintenance(
        &self,
        operation: GrpcOfflineMaintenanceOperation,
    ) -> Option<Arc<dyn ApplicationService>> {
        self.current_active()?
            .lifecycle
            .admit_offline_maintenance(operation)
    }

    fn admit_contract_migration(
        &self,
        operation: GrpcContractMigrationOperation,
    ) -> Option<Arc<dyn ContractMigrationApplication>> {
        self.current_active()?
            .lifecycle
            .admit_contract_migration(operation)
    }

    fn admit_application_export(
        &self,
        operation: GrpcApplicationExportOperation,
    ) -> Option<Arc<dyn ApplicationExportApplication>> {
        self.current_active()?
            .lifecycle
            .admit_application_export(operation)
    }

    fn admit_application_reimport(
        &self,
        operation: GrpcApplicationReimportOperation,
    ) -> Option<Arc<dyn ApplicationReimportApplication>> {
        self.current_active()?
            .lifecycle
            .admit_application_reimport(operation)
    }

    fn admit_restore_retry(
        &self,
        operation_id: OfflineMaintenanceOperationId,
        input_hash: OfflineMaintenanceInputHash,
    ) -> Option<Arc<dyn RestoreRetryOfflineMaintenanceApplication>> {
        self.current_active()?
            .lifecycle
            .admit_restore_retry(operation_id, input_hash)
    }

    fn admit_recovery_restore(
        &self,
        operation_id: OfflineMaintenanceOperationId,
        input_hash: OfflineMaintenanceInputHash,
    ) -> Option<Arc<dyn RecoveryOfflineMaintenanceApplication>> {
        self.current_active()?
            .lifecycle
            .admit_recovery_restore(operation_id, input_hash)
    }

    fn security_context(&self) -> Option<CheckedGrpcSecurityContext> {
        self.current_active()?.lifecycle.security_context()
    }

    fn restore_retry_security_context(&self) -> Option<CheckedGrpcRestoreRetrySecurityContext> {
        self.current_active()?
            .lifecycle
            .restore_retry_security_context()
    }

    fn server_generation(&self) -> Option<[u8; SERVER_GENERATION_BYTES]> {
        self.current_active()?.lifecycle.server_generation()
    }

    fn history_incarnation(&self) -> Option<u64> {
        self.current_active()?.lifecycle.history_incarnation()
    }

    fn read_stage_telemetry(&self) -> Option<Arc<dyn ServiceTelemetry>> {
        self.current_active()?.lifecycle.read_stage_telemetry()
    }

    fn restricted_health(&self, request: HealthRequest) -> Option<ServiceFuture<'_, HealthResult>> {
        self.current_active()?
            .lifecycle
            .restricted_health_owned(request)
    }

    fn bootstrap_available(&self) -> bool {
        self.current_active()
            .is_some_and(|active| active.lifecycle.bootstrap_available())
    }

    fn begin_bootstrap(&self) -> Option<Arc<dyn ApplicationService>> {
        self.current_active()?.lifecycle.begin_bootstrap()
    }

    fn finish_bootstrap(&self, completion: GrpcBootstrapCompletion) {
        if let Some(active) = self.current_active() {
            active.lifecycle.finish_bootstrap(completion);
        }
    }

    fn finish_deployment(&self, completion: GrpcDeploymentCompletion) {
        if let Some(active) = self.current_active() {
            active.lifecycle.finish_deployment(completion);
        }
    }
}
