//! Production saga coordination port and background recovery worker (`ADR-0334`).

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use riffdb_idempotency::{
    CommandIdempotencyScopeV1, IdempotencyDigestProvider, prepare_idempotency_lookup,
};
use riffdb_policy::AuthorizationClock;
use riffdb_service::{
    PortFuture, RequestControl, RiffDbService, SagaCoordinationPort, SagaPortError,
};
use riffdb_storage_api::{SagaCoordinationRepository, StorageError, StorageErrorKind};
use riffdb_types::{
    DatabaseId, Environment, FieldId, PendingStepInvocationV1, SagaAdmissionStorageOutcomeV1,
    SagaCasOutcomeV1, SagaCompareExpectedV1, SagaDropPendingOutcomeV1, SagaId, SagaRevision,
    StoredSagaInstanceV2, Timestamp,
};
use tokio::sync::Notify;

use crate::clocks::ServerAuthorizationClock;
use crate::port_driver::{BlockingPortDriver, BlockingPortExecutor};
use crate::storage::SharedRedbOperationalPorts;

const SAGA_WORKER_BATCH_LIMIT: usize = 8;
const SAGA_WORKER_LEASE_SECS: i64 = 30;
const SAGA_WORKER_ACTIVE_POLL: Duration = Duration::from_millis(100);
const SAGA_WORKER_IDLE_POLL: Duration = Duration::from_secs(1);
const SAGA_WORKER_FAILURE_REPORT_INTERVAL: Duration = Duration::from_secs(30);

/// Notification hub waking the background saga worker when new saga transitions are persisted.
pub(crate) struct SagaWorkNotification {
    stopped: AtomicBool,
    wake: Notify,
    #[cfg(test)]
    completed_passes: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    pass_done: Notify,
}

impl SagaWorkNotification {
    pub(crate) fn new() -> Self {
        Self {
            stopped: AtomicBool::new(false),
            wake: Notify::new(),
            #[cfg(test)]
            completed_passes: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            pass_done: Notify::new(),
        }
    }

    pub(crate) fn notify_work(&self) {
        self.wake.notify_one();
    }

    pub(crate) fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.wake.notify_one();
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    #[cfg(test)]
    fn record_pass(&self) {
        self.completed_passes.fetch_add(1, Ordering::AcqRel);
        self.pass_done.notify_waiters();
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_pass_at_least(&self, target: u64) {
        loop {
            let notified = self.pass_done.notified();
            if self.completed_passes.load(Ordering::Acquire) >= target {
                return;
            }
            notified.await;
        }
    }
}

impl fmt::Debug for SagaWorkNotification {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SagaWorkNotification([BOUNDED])")
    }
}

/// Bounded blocking adapter over authoritative saga coordination storage.
pub(crate) struct ServerSagaCoordinator {
    admit: BlockingPortExecutor<
        (StoredSagaInstanceV2, FieldId),
        SagaAdmissionStorageOutcomeV1,
        SagaPortError,
    >,
    read: BlockingPortExecutor<SagaId, Option<StoredSagaInstanceV2>, SagaPortError>,
    commit_capability: BlockingPortExecutor<
        riffdb_types::RequestId,
        Option<(riffdb_types::CapabilityId, std::num::NonZeroU64)>,
        SagaPortError,
    >,
    cas: BlockingPortExecutor<
        (SagaCompareExpectedV1, StoredSagaInstanceV2),
        SagaCasOutcomeV1,
        SagaPortError,
    >,
    drop_pending: BlockingPortExecutor<
        (SagaRevision, StoredSagaInstanceV2, PendingStepInvocationV1),
        SagaDropPendingOutcomeV1,
        SagaPortError,
    >,
    notify: Arc<SagaWorkNotification>,
}

/// What the atomic drop needs to name a pending step's idempotency identity
/// under every readable digest key, exactly as an outcome lookup does.
pub(crate) struct SagaStepIdentityResolver {
    pub(crate) database_id: DatabaseId,
    pub(crate) environment: Environment,
    pub(crate) digests: Arc<dyn IdempotencyDigestProvider>,
}

impl ServerSagaCoordinator {
    pub(crate) fn new(
        storage: SharedRedbOperationalPorts,
        driver: &BlockingPortDriver,
        notify: Arc<SagaWorkNotification>,
        identities: SagaStepIdentityResolver,
    ) -> Self {
        let admit_storage = storage.clone();
        let read_storage = storage.clone();
        let capability_storage = storage.clone();
        let drop_storage = storage.clone();
        let cas_storage = storage;
        Self {
            drop_pending: driver.executor(move |request| {
                let (expected_revision, next, pending): (
                    SagaRevision,
                    StoredSagaInstanceV2,
                    PendingStepInvocationV1,
                ) = request;
                // The same bounded candidate set the writer rechecks for the
                // step command: one identity per readable digest key.
                let scope = CommandIdempotencyScopeV1::new(
                    identities.database_id,
                    identities.environment.clone(),
                    pending.tenant_scope().clone(),
                    pending.delegated_actor_id().clone(),
                    pending.contract_lineage().clone(),
                    pending.command_id(),
                );
                let lookup = prepare_idempotency_lookup(
                    &scope,
                    pending.caller_idempotency_key(),
                    identities.digests.as_ref(),
                )
                .map_err(|_| SagaPortError::Unavailable)?;
                drop_storage
                    .drop_pending_saga_step_if_no_terminal(
                        expected_revision,
                        &next,
                        lookup.lookup_candidates(),
                    )
                    .map_err(map_storage_error)
            }),
            admit: driver.executor(move |(candidate, saga_id_field)| {
                admit_storage
                    .admit_or_get_saga(&candidate, saga_id_field)
                    .map_err(map_storage_error)
            }),
            read: driver.executor(move |saga_id| {
                read_storage.read_saga(saga_id).map_err(map_storage_error)
            }),
            commit_capability: driver.executor(move |request_id| {
                capability_storage
                    .read_command_commit_capability(request_id)
                    .map_err(map_storage_error)
            }),
            cas: driver.executor(move |(expected, replacement)| {
                cas_storage
                    .compare_and_swap_saga(expected, &replacement)
                    .map_err(map_storage_error)
            }),
            notify,
        }
    }
}

impl SagaCoordinationPort for ServerSagaCoordinator {
    fn admit_or_get_saga(
        &self,
        candidate: StoredSagaInstanceV2,
        saga_id_field: FieldId,
        control: &RequestControl,
    ) -> PortFuture<'_, SagaAdmissionStorageOutcomeV1, SagaPortError> {
        let permit = self.admit.reserve(control);
        Box::pin(async move {
            let permit = permit.map_err(|_| SagaPortError::Unavailable)?;
            permit
                .submit((candidate, saga_id_field))
                .map_err(|_| SagaPortError::Unavailable)?
                .completion()
                .await
                .map_err(|_| SagaPortError::Unavailable)?
        })
    }

    fn read_saga(
        &self,
        saga_id: SagaId,
        control: &RequestControl,
    ) -> PortFuture<'_, Option<StoredSagaInstanceV2>, SagaPortError> {
        let permit = self.read.reserve(control);
        Box::pin(async move {
            let permit = permit.map_err(|_| SagaPortError::Unavailable)?;
            permit
                .submit(saga_id)
                .map_err(|_| SagaPortError::Unavailable)?
                .completion()
                .await
                .map_err(|_| SagaPortError::Unavailable)?
        })
    }

    fn compare_and_swap_saga(
        &self,
        expected: SagaCompareExpectedV1,
        replacement: StoredSagaInstanceV2,
        control: &RequestControl,
    ) -> PortFuture<'_, SagaCasOutcomeV1, SagaPortError> {
        let permit = self.cas.reserve(control);
        Box::pin(async move {
            let permit = permit.map_err(|_| SagaPortError::Unavailable)?;
            permit
                .submit((expected, replacement))
                .map_err(|_| SagaPortError::Unavailable)?
                .completion()
                .await
                .map_err(|_| SagaPortError::Unavailable)?
        })
    }

    fn drop_pending_if_no_terminal(
        &self,
        expected_revision: SagaRevision,
        next: StoredSagaInstanceV2,
        pending: PendingStepInvocationV1,
        control: &RequestControl,
    ) -> PortFuture<'_, SagaDropPendingOutcomeV1, SagaPortError> {
        let permit = self.drop_pending.reserve(control);
        Box::pin(async move {
            let permit = permit.map_err(|_| SagaPortError::Unavailable)?;
            permit
                .submit((expected_revision, next, pending))
                .map_err(|_| SagaPortError::Unavailable)?
                .completion()
                .await
                .map_err(|_| SagaPortError::Unavailable)?
        })
    }

    fn read_command_commit_capability(
        &self,
        request_id: riffdb_types::RequestId,
        control: &RequestControl,
    ) -> PortFuture<'_, Option<(riffdb_types::CapabilityId, std::num::NonZeroU64)>, SagaPortError>
    {
        let permit = self.commit_capability.reserve(control);
        Box::pin(async move {
            let permit = permit.map_err(|_| SagaPortError::Unavailable)?;
            permit
                .submit(request_id)
                .map_err(|_| SagaPortError::Unavailable)?
                .completion()
                .await
                .map_err(|_| SagaPortError::Unavailable)?
        })
    }

    fn notify_work(&self) {
        self.notify.notify_work();
    }
}

impl fmt::Debug for ServerSagaCoordinator {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ServerSagaCoordinator([AUTHORITATIVE_SAGA_STATE])")
    }
}

fn map_storage_error(error: StorageError) -> SagaPortError {
    match error.kind() {
        StorageErrorKind::Unavailable => SagaPortError::Unavailable,
        StorageErrorKind::SequenceExhausted => SagaPortError::SequenceExhausted,
        _ => SagaPortError::Integrity,
    }
}

/// Graph-owned background saga worker driving leased recovery and compensation (`ADR-0334`).
pub(crate) struct RunningSagaWorker {
    notify: Arc<SagaWorkNotification>,
    thread: Option<JoinHandle<()>>,
    hold: Arc<crate::writer_hold::WriterHold>,
}

impl RunningSagaWorker {
    pub(crate) fn start(
        storage: SharedRedbOperationalPorts,
        service: Arc<RiffDbService>,
        clock: ServerAuthorizationClock,
        worker_id: [u8; 16],
        notify: Arc<SagaWorkNotification>,
        control: Option<Arc<riffdb_commit::ControlAdmission>>,
    ) -> std::io::Result<Self> {
        let worker_notify = Arc::clone(&notify);
        let hold = crate::writer_hold::WriterHold::new();
        let worker_hold = Arc::clone(&hold);
        let runtime = tokio::runtime::Handle::current();
        #[cfg(feature = "test-fixtures")]
        if std::env::var_os("RIFFDB_TEST_REFUSE_SAGA_WORKER_START")
            .is_some_and(|value| value == "1")
        {
            return Err(std::io::Error::from(std::io::ErrorKind::WouldBlock));
        }
        let thread = std::thread::Builder::new()
            .name("riffdb-saga".to_owned())
            .stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)
            .spawn(move || {
                runtime.block_on(async move {
                    run_saga_worker_loop(
                        &storage,
                        &service,
                        &clock,
                        worker_id,
                        &worker_notify,
                        control.as_deref(),
                        &worker_hold,
                    )
                    .await;
                });
            })?;
        Ok(Self {
            notify,
            thread: Some(thread),
            hold,
        })
    }

    /// The worker's hold point outside the cutover gate (`ADR-0380`
    /// decision 4): a held worker finishes its claim-and-advance pass and
    /// claims nothing more until resumed.
    pub(crate) fn writer_hold(&self) -> Arc<crate::writer_hold::WriterHold> {
        Arc::clone(&self.hold)
    }

    pub(crate) fn shutdown(&mut self) {
        self.notify.stop();
        self.hold.close();
        if let Some(thread) = self.thread.take()
            && thread.join().is_err()
        {
            tracing::warn!(stage = "join", "saga worker failed");
        }
    }
}

impl Drop for RunningSagaWorker {
    fn drop(&mut self) {
        self.shutdown();
    }
}

async fn run_saga_worker_loop(
    storage: &SharedRedbOperationalPorts,
    service: &Arc<RiffDbService>,
    clock: &ServerAuthorizationClock,
    worker_id: [u8; 16],
    notify: &SagaWorkNotification,
    control: Option<&riffdb_commit::ControlAdmission>,
    hold: &Arc<crate::writer_hold::WriterHold>,
) {
    let mut check_pending = true;
    let mut cursor_partition_hash = 0_u64;
    let mut last_failure_report = None;
    let mut report_failure = |stage| {
        let now = Instant::now();
        if last_failure_report
            .is_none_or(|last| now.duration_since(last) >= SAGA_WORKER_FAILURE_REPORT_INTERVAL)
        {
            last_failure_report = Some(now);
            tracing::warn!(stage, "saga worker pass failed");
        }
    };
    loop {
        if notify.is_stopped() {
            return;
        }
        let mut keep_polling = false;
        // A held worker claims nothing: the turn spans the claim and every
        // advance of the claimed sagas.
        let Some(turn) = hold.begin_turn().await else {
            return;
        };
        let lease_valid = control.is_none_or(|control| control.admit().is_ok());
        if check_pending && lease_valid {
            if let Ok(now) = clock.now() {
                let lease_expires_at = Timestamp::new(
                    now.seconds().saturating_add(SAGA_WORKER_LEASE_SECS),
                    now.nanoseconds(),
                )
                .unwrap_or(now);
                let claimed = storage
                    .claim_due_sagas(
                        worker_id,
                        now,
                        lease_expires_at,
                        SAGA_WORKER_BATCH_LIMIT,
                        cursor_partition_hash,
                    )
                    .unwrap_or_else(|_| {
                        report_failure("claim");
                        Vec::new()
                    });
                if let Some(last) = claimed.last() {
                    cursor_partition_hash = last.partition_hash().wrapping_add(1);
                } else {
                    cursor_partition_hash = 0;
                }
                if claimed.len() == SAGA_WORKER_BATCH_LIMIT {
                    keep_polling = true;
                }
                for instance in claimed {
                    if notify.is_stopped() {
                        return;
                    }
                    if control.is_some_and(|control| control.admit().is_err()) {
                        break;
                    }
                    match service.advance_claimed_saga(instance, now).await {
                        Ok(updated)
                            if updated
                                .lifecycle_status()
                                .is_auto_claimable(updated.retry_count()) =>
                        {
                            keep_polling = true
                        }
                        Ok(_) => {}
                        Err(_) => report_failure("advance"),
                    }
                }
                if !keep_polling {
                    match storage.has_claimable_saga() {
                        Ok(claimable) => keep_polling = claimable,
                        Err(_) => report_failure("check_claimable"),
                    }
                }
            } else {
                report_failure("clock");
            }
            check_pending = keep_polling;
            #[cfg(test)]
            notify.record_pass();
        }
        drop(turn);

        if notify.is_stopped() {
            return;
        }
        if check_pending {
            tokio::select! {
                biased;
                _ = notify.wake.notified() => {
                    check_pending = true;
                }
                _ = tokio::time::sleep(SAGA_WORKER_ACTIVE_POLL) => {
                    check_pending = true;
                }
            }
        } else {
            tokio::select! {
                biased;
                _ = notify.wake.notified() => {
                    check_pending = true;
                }
                _ = tokio::time::sleep(SAGA_WORKER_IDLE_POLL) => {
                    check_pending = true;
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "saga_worker_tests.rs"]
mod tests;
