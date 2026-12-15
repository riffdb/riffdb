//! Bounded FIFO `CutoverHoldGate` and swappable `CutoverHoldRoute` for `<500ms`
//! zero-error online contract migration cutover (`ADR-0352` Decision 1.4, `MIG-022`).

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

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
    CutoverHoldClassV1, OfflineMaintenanceInputHash, OfflineMaintenanceOperationId,
    ServiceOperationV1,
};
use tokio::sync::{Notify, oneshot};

use crate::hibernation::ActiveGenerationRoutes;

/// The demotion a `Proposed` cutover answers with: the typed retryable
/// refusal, before anything is authorized or changed (`ADR-0380` decision
/// 13). The client retries once the attempt withdraws or activates.
struct RefusedWhileProposed;

impl riffdb_service::PrimaryDemotionApplication for RefusedWhileProposed {
    fn demote_primary_to_follower(
        &self,
        _context: riffdb_service::RequestContext,
        _request: riffdb_service::DemotePrimaryToFollowerRequest,
    ) -> ServiceFuture<'static, riffdb_service::DemotePrimaryToFollowerResult> {
        Box::pin(async { Err(PublicError::storage_unavailable().into()) })
    }
}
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

/// What an open cutover hold admits (`ADR-0380` decisions 3, 10 and 17).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GateMode {
    /// No hold: every class proceeds.
    Open,
    /// A proposal is open on a live predecessor: writes park, reads and
    /// controls pass.
    Proposal,
    /// The local swap: reads close too, and every class parks.
    Swap,
}

type WaiterSender = oneshot::Sender<Result<CutoverInFlightGuard, PublicError>>;

struct GateState {
    mode: GateMode,
    /// Parked callers are being let through at the release pace.
    releasing: bool,
    /// The attempt is durably `Activating` (`ADR-0380` Amendment 3 item 3):
    /// its swap is committed, so a parked caller waits for the release or
    /// its own deadline, never the park ceiling. Kept through the paced
    /// release, and cleared once it ends, by a failed hold, or by the next
    /// proposal.
    committed: bool,
    in_flight_writes: usize,
    in_flight_reads: usize,
    next_waiter_id: u64,
    waiters: VecDeque<(u64, WaiterSender)>,
}

impl GateState {
    const fn in_flight(&self) -> usize {
        self.in_flight_writes.saturating_add(self.in_flight_reads)
    }

    /// Whether the callers the current mode drains have all finished.
    const fn drained(&self) -> bool {
        match self.mode {
            GateMode::Open | GateMode::Proposal => self.in_flight_writes == 0,
            GateMode::Swap => self.in_flight() == 0,
        }
    }

    /// Whether a caller of `class` must queue behind the parked callers.
    const fn parks(&self, class: CutoverHoldClassV1) -> bool {
        match (self.mode, class) {
            (GateMode::Swap, _) | (GateMode::Proposal, CutoverHoldClassV1::Write) => true,
            // FIFO: while parked callers are released at the pace, a new
            // writer queues behind them.
            (GateMode::Open, CutoverHoldClassV1::Write) => self.releasing,
            (GateMode::Open | GateMode::Proposal, _) => false,
        }
    }
}

/// Which counter an admitted permit holds.
#[derive(Clone, Copy)]
enum PermitKind {
    Write,
    Read,
}

impl PermitKind {
    const fn of(class: CutoverHoldClassV1) -> Self {
        match class {
            CutoverHoldClassV1::Write => Self::Write,
            CutoverHoldClassV1::Read | CutoverHoldClassV1::Control => Self::Read,
        }
    }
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

/// At most this many released callers are in flight at once while parked
/// callers drain after a hold: half the coordinator's 512-entry workload
/// queue, so the release never meets the queue bound or the admission shed
/// as one burst (`ADR-0380` decision 3).
pub const CUTOVER_RELEASE_WINDOW: usize = 256;

/// Bounded FIFO hold gate for online contract cutover (`ADR-0352` decision
/// 1.4, `ADR-0380` decisions 3 and 10).
///
/// While a proposal is open, write-class callers park (`<= 4,096` waiters,
/// the hold ceiling before retryable `StorageUnavailable` until the cutover
/// activates, then the caller's own deadline) and reads and controls pass;
/// during the swap every class parks. Release is paced: at
/// most [`CUTOVER_RELEASE_WINDOW`] callers are in flight while parked callers
/// remain, and each one that finishes lets the next through. No sleep is used
/// and no mutex is held across `.await`.
pub struct CutoverHoldGate {
    state: Mutex<GateState>,
    drain_notify: Notify,
    max_waiters: usize,
    max_hold_duration: Duration,
    release_window: usize,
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
            .field("mode", &state.mode)
            .field("releasing", &state.releasing)
            .field("in_flight_writes", &state.in_flight_writes)
            .field("in_flight_reads", &state.in_flight_reads)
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
        Self::with_release_window(max_waiters, max_hold_duration, CUTOVER_RELEASE_WINDOW)
    }

    /// Constructs a `CutoverHoldGate` with an explicit release window.
    #[must_use]
    pub fn with_release_window(
        max_waiters: usize,
        max_hold_duration: Duration,
        release_window: usize,
    ) -> Self {
        Self {
            state: Mutex::new(GateState {
                mode: GateMode::Open,
                releasing: false,
                committed: false,
                in_flight_writes: 0,
                in_flight_reads: 0,
                next_waiter_id: 1,
                waiters: VecDeque::new(),
            }),
            drain_notify: Notify::new(),
            max_waiters: max_waiters.max(1),
            max_hold_duration,
            release_window: release_window.max(1),
        }
    }

    /// Closes the gate for the swap: every class parks, and
    /// [`Self::wait_for_in_flight_drain`] waits for reads too.
    pub fn begin_hold(&self) {
        self.enter(GateMode::Swap);
    }

    /// Opens a proposal (`ADR-0380` decision 3): writes park, reads and
    /// controls pass, and [`Self::wait_for_in_flight_drain`] waits for the
    /// writes admitted before it.
    pub fn begin_proposal(&self) {
        self.lock_state().committed = false;
        self.enter(GateMode::Proposal);
    }

    /// Marks the attempt durably `Activating` (`ADR-0380` Amendment 3 item
    /// 3): from now on the park ceiling no longer applies, and every parked
    /// caller waits for the release or its own deadline.
    pub fn commit_hold(&self) {
        let mut state = self.lock_state();
        if state.mode != GateMode::Open {
            state.committed = true;
        }
    }

    /// Whether the held attempt is committed to its swap.
    #[must_use]
    pub fn is_committed(&self) -> bool {
        self.lock_state().committed
    }

    fn enter(&self, mode: GateMode) {
        let mut state = self.lock_state();
        state.mode = mode;
        if state.drained() {
            self.drain_notify.notify_waiters();
        }
    }

    /// Returns whether the gate is currently holding incoming callers.
    #[must_use]
    pub fn is_holding(&self) -> bool {
        self.lock_state().mode != GateMode::Open
    }

    /// Returns whether a proposal is open and reads still pass.
    #[must_use]
    pub fn is_proposing(&self) -> bool {
        self.lock_state().mode == GateMode::Proposal
    }

    /// Returns the number of currently parked callers.
    #[must_use]
    pub fn parked_waiter_count(&self) -> usize {
        self.lock_state().waiters.len()
    }

    /// Returns the number of currently admitted in-flight requests.
    #[must_use]
    pub fn in_flight_count(&self) -> usize {
        self.lock_state().in_flight()
    }

    /// Waits until the callers the current mode drains have completed: the
    /// writes under a proposal, every caller under the swap.
    pub async fn wait_for_in_flight_drain(&self) {
        loop {
            let notified = self.drain_notify.notified();
            {
                let state = self.lock_state();
                if state.drained() {
                    return;
                }
            }
            notified.await;
        }
    }

    /// Ends the hold and lets the parked callers through in FIFO order at
    /// the release pace; each proceeds on whatever route is installed then
    /// (the predecessor after a withdrawal, the successor after activation).
    pub fn release_hold(self: &Arc<Self>) {
        let released = {
            let mut state = self.lock_state();
            state.mode = GateMode::Open;
            state.releasing = true;
            self.take_within_window(&mut state)
        };
        Self::hand_over(released);
    }

    /// Admits parked callers while the window has room, under the lock, and
    /// ends the release once none is left. The permits are handed over
    /// outside the lock, because a caller that gave up returns its permit,
    /// whose drop takes the lock again.
    fn take_within_window(
        self: &Arc<Self>,
        state: &mut GateState,
    ) -> Vec<(WaiterSender, CutoverInFlightGuard)> {
        let mut released = Vec::new();
        if !state.releasing || state.mode != GateMode::Open {
            return released;
        }
        while state.in_flight() < self.release_window {
            let Some((_, tx)) = state.waiters.pop_front() else {
                break;
            };
            if tx.is_closed() {
                continue;
            }
            // A released caller holds a write permit: the window paces what
            // reaches the coordinator.
            let guard = self.admit_locked(state, PermitKind::Write);
            released.push((tx, guard));
        }
        if state.waiters.is_empty() {
            state.releasing = false;
            state.committed = false;
        }
        released
    }

    fn hand_over(released: Vec<(WaiterSender, CutoverInFlightGuard)>) {
        for (tx, guard) in released {
            // A caller that left after the check drops the permit here,
            // which lets the next parked caller through.
            let _ = tx.send(Ok(guard));
        }
    }

    /// Releases the hold and fails all parked callers with `error`.
    pub fn fail_hold(&self, error: PublicError) {
        let pending = {
            let mut state = self.lock_state();
            state.mode = GateMode::Open;
            state.releasing = false;
            state.committed = false;
            std::mem::take(&mut state.waiters)
        };
        for (_, tx) in pending {
            let _ = tx.send(Err(error.clone()));
        }
    }

    /// Attempts to acquire an in-flight cutover permit for a caller of
    /// `class` without holding any synchronous mutex across `.await`.
    pub fn try_acquire(self: &Arc<Self>, class: CutoverHoldClassV1) -> CutoverPermitAttempt {
        let (waiter_id, rx) = {
            let mut state = self.lock_state();
            if !state.parks(class) {
                return CutoverPermitAttempt::Immediate(
                    self.admit_locked(&mut state, PermitKind::of(class)),
                );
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
        let gate = Arc::clone(self);
        CutoverPermitAttempt::Parked(Box::pin(async move {
            let mut rx = rx;
            let received = match riffdb_commit::seam_ports::timeout(timeout, &mut rx).await {
                Ok(received) => received,
                // Past the ceiling, a caller parked behind a committed swap
                // waits for the release; its own deadline, enforced by the
                // transport dropping this future, is the backstop
                // (`ADR-0380` Amendment 3 item 3).
                Err(_elapsed) if gate.is_committed() => rx.await,
                Err(_elapsed) => return Err(PublicError::storage_unavailable()),
            };
            waiter_cleanup.disarm();
            match received {
                Ok(result) => result,
                Err(_closed) => Err(PublicError::storage_unavailable()),
            }
        }))
    }

    fn admit_locked(
        self: &Arc<Self>,
        state: &mut GateState,
        kind: PermitKind,
    ) -> CutoverInFlightGuard {
        match kind {
            PermitKind::Write => {
                state.in_flight_writes = state.in_flight_writes.saturating_add(1);
            }
            PermitKind::Read => state.in_flight_reads = state.in_flight_reads.saturating_add(1),
        }
        let gate = Arc::clone(self);
        CutoverInFlightGuard::new(move || gate.finish(kind))
    }

    fn finish(self: &Arc<Self>, kind: PermitKind) {
        let released = {
            let mut state = self.lock_state();
            match kind {
                PermitKind::Write => {
                    state.in_flight_writes = state.in_flight_writes.saturating_sub(1);
                }
                PermitKind::Read => {
                    state.in_flight_reads = state.in_flight_reads.saturating_sub(1);
                }
            }
            if state.mode != GateMode::Open && state.drained() {
                self.drain_notify.notify_waiters();
            }
            self.take_within_window(&mut state)
        };
        Self::hand_over(released);
    }

    fn remove_waiter(self: &Arc<Self>, waiter_id: u64) {
        let mut state = self.lock_state();
        if let Some(pos) = state.waiters.iter().position(|(id, _)| *id == waiter_id) {
            state.waiters.remove(pos);
        }
        if state.waiters.is_empty() {
            state.releasing = false;
            if state.mode == GateMode::Open {
                state.committed = false;
            }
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
    gate: Arc<CutoverHoldGate>,
    /// Weak handle to the active cutover proposal's withdrawal signal so
    /// incoming voter-membership changes can withdraw `Proposed` before
    /// parking behind the gate (`ADR-0380` decision 13).
    active_proposal:
        Mutex<Option<std::sync::Weak<crate::online_cutover_proposal::CutoverProposalSignal>>>,
    /// Wakes the requests waiting for routes to authenticate against once
    /// routes are installed, or routing stops (`ADR-0380` Amendment 4 item 2).
    installed: Notify,
    #[cfg(test)]
    swap_waiter_entered: Notify,
    stopped: AtomicBool,
}

impl fmt::Debug for CutoverHoldRoute {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CutoverHoldRoute([CAPABILITY])")
    }
}

impl CutoverHoldRoute {
    pub(crate) fn new(active: ActiveGenerationRoutes) -> Arc<Self> {
        Self::with_gate(active, Arc::new(production_gate()))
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
            gate,
            active_proposal: Mutex::new(None),
            installed: Notify::new(),
            #[cfg(test)]
            swap_waiter_entered: Notify::new(),
            stopped: AtomicBool::new(false),
        })
    }

    pub(crate) fn install_active(&self, next: ActiveGenerationRoutes) {
        {
            let mut slot = self.active.lock().unwrap_or_else(PoisonError::into_inner);
            *slot = Some(next);
        }
        self.installed.notify_waiters();
    }

    #[must_use]
    pub(crate) fn gate(&self) -> &Arc<CutoverHoldGate> {
        &self.gate
    }

    /// Registers the active cutover proposal's withdrawal signal on this route.
    pub(crate) fn set_proposal_signal(
        &self,
        signal: Option<&Arc<crate::online_cutover_proposal::CutoverProposalSignal>>,
    ) {
        let mut slot = self
            .active_proposal
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *slot = signal.map(Arc::downgrade);
    }

    /// Drops the active route reference after `wait_for_in_flight_drain()` so
    /// the retiring `v1` `RunningProductionGraph` releases its file lock cleanly.
    pub(crate) fn clear_active_for_swap(&self) -> Option<ActiveGenerationRoutes> {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    /// Installs the newly opened `v2` routes and releases all FIFO-parked
    /// callers, then wakes the requests that waited for routes to
    /// authenticate against: they authenticate behind the parked callers.
    pub(crate) fn install_and_release(&self, next: ActiveGenerationRoutes) {
        {
            let mut slot = self.active.lock().unwrap_or_else(PoisonError::into_inner);
            *slot = Some(next);
        }
        self.gate.release_hold();
        self.installed.notify_waiters();
    }

    /// Stops routing permanently on server shutdown.
    pub(crate) fn stop(&self) {
        {
            let mut slot = self.active.lock().unwrap_or_else(PoisonError::into_inner);
            *slot = None;
        }
        self.stopped.store(true, Ordering::Release);
        self.installed.notify_waiters();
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
        dependencies.cutover_route = Some(Arc::clone(self));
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
        dependencies.cutover_route = Some(Arc::clone(self));
        dependencies
    }

    fn current_active(&self) -> Option<ActiveGenerationRoutes> {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn routes_installed(&self) -> bool {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    /// Waits, holding no thread, no inbound permit and no gate waiter slot,
    /// until this database has routes to authenticate against (`ADR-0380`
    /// Amendment 4 item 2), or `until` passes; returns whether routes are
    /// installed. Outside a committed swap it returns at once. A request
    /// authenticates only after this wait, so only an authenticated request
    /// ever parks in the gate (item 1). Routing stopped for shutdown ends the
    /// wait with no routes.
    pub(crate) async fn wait_for_successor_routes(
        &self,
        until: riffdb_commit::seam_ports::SeamInstant,
    ) -> bool {
        loop {
            let notified = self.installed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.routes_installed() {
                return true;
            }
            if self.stopped.load(Ordering::Acquire) {
                return false;
            }
            #[cfg(test)]
            self.swap_waiter_entered.notify_waiters();
            if riffdb_commit::seam_ports::timeout_at(until, notified)
                .await
                .is_err()
            {
                return self.routes_installed();
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn swap_waiter_entered(&self) -> &Notify {
        &self.swap_waiter_entered
    }
}

/// The gate a database's routes use: 4,096 waiters and a 3 s park ceiling.
/// Fixture builds only: `RIFFDB_TEST_CUTOVER_MAX_WAITERS=<n>` lowers the
/// waiter bound, so a test can show that only authenticated callers take
/// waiter slots (`ADR-0380` Amendment 4 item 8).
fn production_gate() -> CutoverHoldGate {
    #[cfg(feature = "test-fixtures")]
    if let Some(waiters) = std::env::var("RIFFDB_TEST_CUTOVER_MAX_WAITERS")
        .ok()
        .and_then(|waiters| waiters.parse::<usize>().ok())
        .filter(|waiters| *waiters > 0)
    {
        return CutoverHoldGate::with_bounds(
            waiters,
            Duration::from_millis(CUTOVER_HOLD_MAX_DURATION_MS),
        );
    }
    CutoverHoldGate::new()
}

impl CredentialAuthenticator for CutoverHoldRoute {
    fn authenticate(
        &self,
        credential: OpaqueCredential<'_>,
        context: &AuthenticationContext,
    ) -> Result<AuthenticatedPrincipal, AuthenticationFailure> {
        // Never waits: a hosted transport waits asynchronously first
        // (`Self::wait_for_successor_routes`).
        let Some(active) = self.current_active() else {
            return Err(AuthenticationFailure::Unavailable);
        };
        active
            .hosted_authenticator
            .authenticate(credential, context)
    }
}

impl GrpcLifecycleRoute for CutoverHoldRoute {
    fn serving_security_context(&self) -> Option<CheckedGrpcSecurityContext> {
        self.current_active()?.lifecycle.serving_security_context()
    }

    fn admission_security_context(&self) -> riffdb_api_grpc::GrpcAdmissionSecurityContext {
        use riffdb_api_grpc::GrpcAdmissionSecurityContext;
        // Withdrawal clears this slot before stopping the predecessor. Keep
        // it held until the lifecycle samples its synchronous security context.
        let active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        match active.as_ref() {
            Some(active) => active.lifecycle.serving_security_context().map_or(
                GrpcAdmissionSecurityContext::Unavailable,
                GrpcAdmissionSecurityContext::Serving,
            ),
            None => GrpcAdmissionSecurityContext::AwaitingSuccessor,
        }
    }

    fn try_acquire_cutover_permit(
        &self,
        class: CutoverHoldClassV1,
    ) -> Option<CutoverPermitAttempt> {
        Some(self.gate.try_acquire(class))
    }

    fn awaiting_successor_routes(&self) -> bool {
        !self.routes_installed()
    }

    fn wait_for_successor_routes(
        &self,
        until: std::time::Instant,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + '_>> {
        Box::pin(CutoverHoldRoute::wait_for_successor_routes(
            self,
            riffdb_commit::seam_ports::SeamInstant::from_std_deadline(until),
        ))
    }

    fn admit_follower_promotion(&self) -> Option<Arc<dyn FollowerPromotionApplication>> {
        self.current_active()?.lifecycle.admit_follower_promotion()
    }

    fn admit_primary_demotion(
        &self,
    ) -> Option<Arc<dyn riffdb_service::PrimaryDemotionApplication>> {
        let demotion = self.current_active()?.lifecycle.admit_primary_demotion()?;
        // `ADR-0380` decision 13: a switchover answers a typed retryable
        // refusal while a cutover is `Proposed`. While `Activating` (gate
        // committed to swap) it waits behind the swap, which the daemon
        // completes first.
        if self.gate.is_proposing() && !self.gate.is_committed() {
            return Some(Arc::new(RefusedWhileProposed));
        }
        Some(demotion)
    }

    fn admit_replication(&self) -> Option<Arc<dyn ReplicationApplication>> {
        self.current_active()?.lifecycle.admit_replication()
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

    fn offline_maintenance_refusal(&self) -> Option<PublicError> {
        self.current_active()?
            .lifecycle
            .offline_maintenance_refusal()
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

    fn prepare_cluster_change_for_cutover(&self, change: &riffdb_service::ClusterChange) -> bool {
        if !self.gate.is_proposing() || self.gate.is_committed() {
            return true;
        }
        match change {
            riffdb_service::ClusterChange::SwitchoverTo(_) => false,
            riffdb_service::ClusterChange::RemoveMember(_)
            | riffdb_service::ClusterChange::PromoteLearner(_)
            | riffdb_service::ClusterChange::ReplaceVoter { .. } => {
                let signal = self
                    .active_proposal
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .as_ref()
                    .and_then(std::sync::Weak::upgrade);
                if let Some(signal) = signal {
                    signal.request(
                        crate::online_cutover_proposal::CutoverWithdrawalCause::MembershipChange,
                    );
                    #[cfg(feature = "test-fixtures")]
                    crate::online_cutover_probe::observe(
                        crate::online_cutover_probe::OnlineCutoverTestPoint::WithdrawalRequested,
                        None,
                    );
                }
                true
            }
            _ => true,
        }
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
