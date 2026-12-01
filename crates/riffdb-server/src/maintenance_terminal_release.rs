//! A start, or any other administrative slot writer, after a terminal status
//! (ADR-0389 Amendments 2 and 3).
//!
//! A status read reports a terminal receipt as soon as it is renamed into
//! place, while the online task that wrote it still holds the maintenance slot
//! for its directory sync, lifecycle transition and release. A request that
//! writes through the slot and is sent in that window must be admitted, not
//! refused:
//!
//! - a repeat of an existing start's operation ID is answered from its
//!   published receipt before the slot is consulted (decision 8's first
//!   bullet);
//! - any other start, and any other administrative slot writer such as the
//!   promotion receipt-loss acknowledgement (Amendment 3), that finds the slot
//!   held by an online task whose own receipt is already terminal waits for
//!   that task's release, on a blocking task and never on a port-pool worker,
//!   for at most [`TERMINAL_RELEASE_WAIT`]. A writer against a holder whose
//!   receipt is not terminal never waits. At most
//!   [`MAX_TERMINAL_RELEASE_WAITERS`] writers wait at once; a writer that
//!   finds them all taken is refused at once with the same retryable refusal
//!   as a wait past its limit.

use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Condvar, Mutex, PoisonError, RwLockWriteGuard};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use riffdb_service::{
    AcknowledgePromotionReceiptLossResult, AuthorizedContractMigrationStart,
    AuthorizedOfflineMaintenanceStart, BoxPortCapacityPermit, ContractMigrationStartPortError,
    ContractMigrationStartResult, OfflineMaintenanceStartPortError, OfflineMaintenanceStartResult,
    PortAdmissionError, PortCapacityPermit, PortReceipt, PromotionReceiptLossAcknowledgementMode,
    PromotionReceiptLossAcknowledgementPortError, port_completion_channel,
};
use riffdb_storage_redb::{
    MaintenanceReceiptReader, OfflineMaintenanceReceiptReadV1, SourceOfflineStorageSlotV1,
};
use riffdb_types::{ContractMigrationOperationId, OfflineMaintenanceOperationId};

use super::{MaintenanceController, SharedMaintenanceStorage};
use crate::port_driver::BlockingPortExecutor;
use crate::storage::SharedRedbOperationalPorts;

/// `terminal_release_wait_ms`: the longest a slot writer waits for a finished
/// online task to release the slot (ADR-0389 Amendment 2, fixed at 2,000).
pub(crate) const TERMINAL_RELEASE_WAIT: Duration = Duration::from_millis(2_000);

/// The most slot writers that wait for a finished task's release at once.
/// Each waits on its own blocking-pool thread, so the bound keeps a burst of
/// writers
/// from filling that pool, which would let waits outlast
/// [`TERMINAL_RELEASE_WAIT`].
pub(crate) const MAX_TERMINAL_RELEASE_WAITERS: usize = 8;

/// The online maintenance task currently holding the slot write, if any, and
/// the bounded set of slot writers waiting for its release.
#[derive(Debug)]
pub(crate) struct OnlineTaskHolder {
    holder: Mutex<Option<OfflineMaintenanceOperationId>>,
    released: Condvar,
    waiters: Arc<Semaphore>,
    /// Signalled each time a start takes a waiter permit.
    #[cfg(test)]
    waiter_claimed: tokio::sync::Notify,
}

impl Default for OnlineTaskHolder {
    fn default() -> Self {
        Self {
            holder: Mutex::default(),
            released: Condvar::new(),
            waiters: Arc::new(Semaphore::new(MAX_TERMINAL_RELEASE_WAITERS)),
            #[cfg(test)]
            waiter_claimed: tokio::sync::Notify::new(),
        }
    }
}

impl OnlineTaskHolder {
    fn current(&self) -> Option<OfflineMaintenanceOperationId> {
        *self.holder.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn record(&self, operation: OfflineMaintenanceOperationId) {
        *self.holder.lock().unwrap_or_else(PoisonError::into_inner) = Some(operation);
    }

    /// Clears the record only while it still names `operation`: a task that
    /// took the slot after it was released keeps its own record.
    fn clear(&self, operation: OfflineMaintenanceOperationId) {
        let mut holder = self.holder.lock().unwrap_or_else(PoisonError::into_inner);
        if *holder == Some(operation) {
            *holder = None;
            drop(holder);
            self.released.notify_all();
        }
    }

    /// One of the bounded waiter permits, held for the whole wait; `None`
    /// when every permit is taken.
    fn claim_waiter(&self) -> Option<OwnedSemaphorePermit> {
        let permit = Arc::clone(&self.waiters).try_acquire_owned().ok()?;
        #[cfg(test)]
        self.waiter_claimed.notify_one();
        Some(permit)
    }

    /// Returns once every waiter permit is taken.
    #[cfg(test)]
    pub(super) async fn waiters_full(&self) {
        while self.waiters.available_permits() > 0 {
            self.waiter_claimed.notified().await;
        }
    }

    /// Returns once a slot writer has taken a waiter permit since the last
    /// call.
    #[cfg(test)]
    pub(super) async fn a_waiter_claimed(&self) {
        self.waiter_claimed.notified().await;
    }

    #[cfg(test)]
    pub(super) fn free_waiters(&self) -> usize {
        self.waiters.available_permits()
    }

    /// Waits until `operation` no longer holds the slot, for at most `limit`.
    pub(super) fn await_release(
        &self,
        operation: OfflineMaintenanceOperationId,
        limit: Duration,
    ) -> bool {
        let guard = self.holder.lock().unwrap_or_else(PoisonError::into_inner);
        let (guard, _) = self
            .released
            .wait_timeout_while(guard, limit, |holder| *holder == Some(operation))
            .unwrap_or_else(PoisonError::into_inner);
        *guard != Some(operation)
    }
}

/// The slot write held by one online backup, scrub or restore preparation.
/// Its fields drop in declaration order: the slot is released first and the
/// holder cleared after it, so a start woken by the release finds the slot
/// free.
pub(crate) struct OnlineTaskSlotGuard<'a> {
    slot: RwLockWriteGuard<'a, SourceOfflineStorageSlotV1>,
    _release: HolderRelease<'a>,
}

/// Clears this task's holder record, and wakes waiting starts, when dropped.
struct HolderRelease<'a>(&'a OnlineTaskHolder, OfflineMaintenanceOperationId);

impl Drop for HolderRelease<'_> {
    fn drop(&mut self) {
        self.0.clear(self.1);
        #[cfg(feature = "test-fixtures")]
        crate::maintenance_status_probe::observe(
            crate::maintenance_status_probe::MaintenanceStatusTestPoint::OnlineTaskReleased,
        );
    }
}

/// `terminal_release_wait_ms`, which only a fixture process may replace.
fn release_wait() -> Duration {
    #[cfg(feature = "test-fixtures")]
    if let Some(wait) = crate::maintenance_status_probe::terminal_release_wait() {
        return wait;
    }
    TERMINAL_RELEASE_WAIT
}

impl<'a> OnlineTaskSlotGuard<'a> {
    pub(super) fn new(
        slot: RwLockWriteGuard<'a, SourceOfflineStorageSlotV1>,
        holder: &'a OnlineTaskHolder,
        operation: OfflineMaintenanceOperationId,
    ) -> Self {
        holder.record(operation);
        Self {
            slot,
            _release: HolderRelease(holder, operation),
        }
    }
}

impl Deref for OnlineTaskSlotGuard<'_> {
    type Target = SourceOfflineStorageSlotV1;

    fn deref(&self) -> &Self::Target {
        &self.slot
    }
}

impl DerefMut for OnlineTaskSlotGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.slot
    }
}

/// Whether a published receipt is terminal.
fn is_terminal(found: &OfflineMaintenanceReceiptReadV1) -> bool {
    match found {
        OfflineMaintenanceReceiptReadV1::Maintenance(receipt) => {
            receipt.current_phase().is_terminal()
        }
        OfflineMaintenanceReceiptReadV1::Retire(receipt) => receipt.current_phase().is_terminal(),
        OfflineMaintenanceReceiptReadV1::Scrub(receipt) => receipt.current_phase().is_terminal(),
        OfflineMaintenanceReceiptReadV1::Archive(receipt) => receipt.current_phase().is_terminal(),
    }
}

/// Whether a published receipt belongs to the same kind of operation as
/// `start`. A receipt of another kind answers the start with the stable
/// mismatch (decision 7).
fn same_kind(
    start: &AuthorizedOfflineMaintenanceStart,
    found: &OfflineMaintenanceReceiptReadV1,
) -> bool {
    use AuthorizedOfflineMaintenanceStart as Start;
    use OfflineMaintenanceReceiptReadV1 as Found;
    use riffdb_types::OfflineMaintenanceOperationKind as Kind;
    match (start, found) {
        (Start::CreateBackup { .. }, Found::Maintenance(receipt)) => {
            receipt.operation_kind() == Kind::CreateBackup
        }
        (Start::RestoreBackup { .. }, Found::Maintenance(receipt)) => {
            receipt.operation_kind() == Kind::RestoreBackup
        }
        (Start::RetireBackup { .. }, Found::Retire(_))
        | (Start::StorageScrub { .. }, Found::Scrub(_))
        | (Start::RestoreArchivedBackup { .. }, Found::Archive(_)) => true,
        _ => false,
    }
}

/// Whether a repeat of `start` is answered from this published receipt alone:
/// a receipt of another kind (the stable mismatch), a terminal receipt, or the
/// operation this process is driving.
fn answers_repeat(
    controller: &MaintenanceController,
    start: &AuthorizedOfflineMaintenanceStart,
    found: &OfflineMaintenanceReceiptReadV1,
) -> bool {
    !same_kind(start, found)
        || is_terminal(found)
        || controller
            .lifecycle
            .is_active_operation(start_operation_id(start))
}

impl SharedMaintenanceStorage {
    /// The online task holding the slot, when its own published receipt is
    /// already terminal: what remains of its hold is its directory sync,
    /// lifecycle transition and release.
    pub(super) fn finished_online_task(&self) -> Option<OfflineMaintenanceOperationId> {
        let operation = self.online_task.current()?;
        match self.receipts.read_offline_maintenance_receipt(operation) {
            Ok(Some(found)) if is_terminal(&found) => Some(operation),
            _ => None,
        }
    }
}

/// The receipt already published for `operation`, made durable, for answering
/// a repeated start without the slot. `None` sends the start down the slot
/// path, which answers it as before: nothing is published yet, or the read or
/// the directory sync failed.
pub(super) fn published_for_repeat(
    controller: &MaintenanceController,
    operation: OfflineMaintenanceOperationId,
) -> Option<OfflineMaintenanceReceiptReadV1> {
    let receipts: &MaintenanceReceiptReader = controller.storage.receipts();
    let found = receipts
        .read_offline_maintenance_receipt(operation)
        .ok()
        .flatten()?;
    // The rename a status read can report may still await its directory sync;
    // an answer to a start reports only a durable receipt.
    receipts.sync_published_receipts().ok()?;
    Some(found)
}

fn start_operation_id(start: &AuthorizedOfflineMaintenanceStart) -> OfflineMaintenanceOperationId {
    match start {
        AuthorizedOfflineMaintenanceStart::CreateBackup { request, .. } => request.operation_id(),
        AuthorizedOfflineMaintenanceStart::RestoreBackup { request, .. } => request.operation_id(),
        AuthorizedOfflineMaintenanceStart::RestoreArchivedBackup { request, .. } => {
            request.operation_id()
        }
        AuthorizedOfflineMaintenanceStart::RetireBackup { request, .. } => request.operation_id(),
        AuthorizedOfflineMaintenanceStart::StorageScrub { request, .. } => request.operation_id(),
    }
}

fn migration_operation_id(
    start: &AuthorizedContractMigrationStart,
) -> ContractMigrationOperationId {
    match start {
        AuthorizedContractMigrationStart::Check { request, .. } => request.operation_id(),
        AuthorizedContractMigrationStart::Apply { request, .. } => request.operation_id(),
    }
}

/// One attempt at a start on a port-pool worker.
pub(crate) struct StartAttempt<Start> {
    pub(super) start: Start,
    pub(super) may_wait: bool,
}

/// What one attempt did: answered the start, or found the slot held by a
/// finished online task and handed the untouched start back to wait.
pub(crate) enum StartAttemptOutcome<Start, Answer> {
    Answered(Answer),
    AwaitRelease {
        holder: OfflineMaintenanceOperationId,
        start: Start,
    },
}

/// The retryable refusal a start returns when the finished task outlasts
/// the wait, or no fresh permit is free for the retry.
pub(crate) trait TerminalReleaseFailure: Send + 'static {
    fn unavailable() -> Self;
}

impl TerminalReleaseFailure for OfflineMaintenanceStartPortError {
    fn unavailable() -> Self {
        Self::Unavailable
    }
}

impl TerminalReleaseFailure for ContractMigrationStartPortError {
    fn unavailable() -> Self {
        Self::Unavailable
    }
}

impl TerminalReleaseFailure for PromotionReceiptLossAcknowledgementPortError {
    fn unavailable() -> Self {
        Self::Unavailable
    }
}

/// Runs one offline maintenance start attempt. It never waits: a start that
/// must wait for a finished holder is returned so the wait runs off the port
/// pool.
pub(super) fn attempt_start(
    controller: &MaintenanceController,
    attempt: OfflineStartAttempt,
) -> Result<OfflineStartAttemptOutcome, OfflineMaintenanceStartPortError> {
    let StartAttempt { start, may_wait } = attempt;
    if may_wait && let Some(holder) = controller.storage.finished_online_task() {
        // A repeat its published receipt answers never waits. Any other
        // start, including a repeat that only the slot path can resolve,
        // waits for the finished task's release.
        let answered_from_receipt = controller
            .storage
            .receipts()
            .read_offline_maintenance_receipt(start_operation_id(&start))
            .is_ok_and(|found| {
                found.is_some_and(|found| answers_repeat(controller, &start, &found))
            });
        if !answered_from_receipt {
            return Ok(StartAttemptOutcome::AwaitRelease { holder, start });
        }
    }
    super::admit_start(controller, start).map(StartAttemptOutcome::Answered)
}

/// Runs one contract migration start attempt under the same rules: a repeat
/// of a published migration never waits, and any other start that finds a
/// finished online task holding the slot is returned to wait for its release.
pub(super) fn attempt_migration_start(
    controller: &MaintenanceController,
    storage: &SharedRedbOperationalPorts,
    attempt: MigrationStartAttempt,
) -> Result<MigrationStartAttemptOutcome, ContractMigrationStartPortError> {
    let StartAttempt { start, may_wait } = attempt;
    if may_wait && let Some(holder) = controller.storage.finished_online_task() {
        let answered_from_receipt = controller
            .storage
            .receipts()
            .read_contract_migration_receipt(migration_operation_id(&start))
            .is_ok_and(|found| found.is_some());
        if !answered_from_receipt {
            return Ok(StartAttemptOutcome::AwaitRelease { holder, start });
        }
    }
    super::admit_contract_migration_start(controller, storage, start)
        .map(StartAttemptOutcome::Answered)
}

/// Runs one attempt of an administrative slot writer that no published
/// receipt answers, such as the promotion receipt-loss acknowledgement
/// (ADR-0389 Amendment 3). It never waits: a writer that finds the slot held
/// by a finished online task is handed back, untouched, to wait for its
/// release off the port pool. Any other writer runs `write`, which takes the
/// slot as before, so a holder whose receipt is not terminal still meets the
/// writer's own non-waiting attempt and its existing refusal.
pub(super) fn attempt_slot_writer<Request, Answer, Failure>(
    storage: &SharedMaintenanceStorage,
    attempt: StartAttempt<Request>,
    write: impl FnOnce(Request) -> Result<Answer, Failure>,
) -> Result<StartAttemptOutcome<Request, Answer>, Failure> {
    let StartAttempt { start, may_wait } = attempt;
    if may_wait && let Some(holder) = storage.finished_online_task() {
        return Ok(StartAttemptOutcome::AwaitRelease { holder, start });
    }
    write(start).map(StartAttemptOutcome::Answered)
}

pub(super) type StartAttemptExecutor<Start, Answer, Failure> =
    BlockingPortExecutor<StartAttempt<Start>, StartAttemptOutcome<Start, Answer>, Failure>;

pub(super) type OfflineStartAttempt = StartAttempt<AuthorizedOfflineMaintenanceStart>;
type OfflineStartAttemptOutcome =
    StartAttemptOutcome<AuthorizedOfflineMaintenanceStart, OfflineMaintenanceStartResult>;
pub(super) type OfflineStartExecutor = StartAttemptExecutor<
    AuthorizedOfflineMaintenanceStart,
    OfflineMaintenanceStartResult,
    OfflineMaintenanceStartPortError,
>;

pub(super) type AcknowledgementExecutor = StartAttemptExecutor<
    PromotionReceiptLossAcknowledgementMode,
    AcknowledgePromotionReceiptLossResult,
    PromotionReceiptLossAcknowledgementPortError,
>;

pub(super) type MigrationStartAttempt = StartAttempt<AuthorizedContractMigrationStart>;
type MigrationStartAttemptOutcome =
    StartAttemptOutcome<AuthorizedContractMigrationStart, ContractMigrationStartResult>;
pub(super) type MigrationStartExecutor = StartAttemptExecutor<
    AuthorizedContractMigrationStart,
    ContractMigrationStartResult,
    ContractMigrationStartPortError,
>;

/// The start permit: its first attempt runs on the reserved port-pool permit;
/// a wait for a finished holder runs on a blocking task while it holds one of
/// the bounded waiter permits; the one retry runs on a fresh port-pool permit
/// and never waits again.
pub(super) struct TerminalReleaseStartPermit<Start, Answer, Failure> {
    pub(super) first:
        BoxPortCapacityPermit<StartAttempt<Start>, StartAttemptOutcome<Start, Answer>, Failure>,
    pub(super) executor: StartAttemptExecutor<Start, Answer, Failure>,
    pub(super) storage: SharedMaintenanceStorage,
}

impl<Start, Answer, Failure> TerminalReleaseStartPermit<Start, Answer, Failure>
where
    Start: Send + 'static,
    Answer: Send + 'static,
    Failure: TerminalReleaseFailure,
{
    pub(super) fn boxed(self) -> BoxPortCapacityPermit<Start, Answer, Failure> {
        Box::new(self)
    }
}

impl<Start, Answer, Failure> PortCapacityPermit<Start, Answer, Failure>
    for TerminalReleaseStartPermit<Start, Answer, Failure>
where
    Start: Send + 'static,
    Answer: Send + 'static,
    Failure: TerminalReleaseFailure,
{
    fn submit(
        self: Box<Self>,
        start: Start,
    ) -> Result<PortReceipt<Answer, Failure>, PortAdmissionError> {
        let Self {
            first,
            executor,
            storage,
        } = *self;
        // The continuation runs on the runtime that serves the request.
        let runtime =
            tokio::runtime::Handle::try_current().map_err(|_| PortAdmissionError::Stopped)?;
        let first = first.submit(StartAttempt {
            start,
            may_wait: true,
        })?;
        let (completion, receipt) = port_completion_channel();
        let continuation = async move {
            let result = match first.await {
                Err(_stopped) => return,
                Ok(Err(failure)) => Err(failure),
                Ok(Ok(StartAttemptOutcome::Answered(answer))) => Ok(answer),
                Ok(Ok(StartAttemptOutcome::AwaitRelease { holder, start })) => {
                    let Some(waiter) = storage.online_task.claim_waiter() else {
                        // Every waiter permit is taken: refused at once, as a
                        // wait past its limit is.
                        completion.complete(Err(Failure::unavailable()));
                        return;
                    };
                    let waiting = storage.clone();
                    let released = tokio::task::spawn_blocking(move || {
                        let _waiter = waiter;
                        #[cfg(feature = "test-fixtures")]
                        crate::maintenance_status_probe::observe(
                            crate::maintenance_status_probe::MaintenanceStatusTestPoint::StartAwaitingTerminalRelease,
                        );
                        waiting
                            .online_task
                            .await_release(holder, release_wait())
                    })
                    .await
                    .unwrap_or(false);
                    if completion.is_closed() {
                        return;
                    }
                    if released {
                        match retry(&executor, start).await {
                            Ok(result) => result,
                            // The retry was submitted and its driver stopped:
                            // it may have run, so it ends without an answer,
                            // as a first attempt does.
                            Err(RetryLost) => return,
                        }
                    } else {
                        // Past the limit: the busy response arrives with
                        // WP-989; until then the retryable refusal.
                        Err(Failure::unavailable())
                    }
                }
            };
            completion.complete(result);
        };
        runtime.spawn(continuation);
        Ok(receipt)
    }
}

/// A retry whose driver stopped after it was submitted: the attempt may have
/// run, so no answer is given, as for a first attempt.
struct RetryLost;

/// The one retry after a release; it never waits again. Nothing has run when
/// no permit or submission is available, so that is the retryable refusal.
async fn retry<Start, Answer, Failure>(
    executor: &StartAttemptExecutor<Start, Answer, Failure>,
    start: Start,
) -> Result<Result<Answer, Failure>, RetryLost>
where
    Start: Send + 'static,
    Answer: Send + 'static,
    Failure: TerminalReleaseFailure,
{
    let Ok(permit) = executor.reserve_continuation() else {
        return Ok(Err(Failure::unavailable()));
    };
    let Ok(receipt) = permit.submit(StartAttempt {
        start,
        may_wait: false,
    }) else {
        return Ok(Err(Failure::unavailable()));
    };
    match receipt.await {
        Ok(Ok(StartAttemptOutcome::Answered(answer))) => Ok(Ok(answer)),
        Ok(Ok(StartAttemptOutcome::AwaitRelease { .. })) => Ok(Err(Failure::unavailable())),
        Ok(Err(failure)) => Ok(Err(failure)),
        Err(_stopped) => Err(RetryLost),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn operation(seed: u8) -> OfflineMaintenanceOperationId {
        OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1, [seed; 10])
            .expect("operation ID")
    }

    // Task A releases the slot write, task B takes it and records itself,
    // and only then does A's holder record drop. A's release must not erase
    // B's record, or a start meeting B would never wait for it.
    #[test]
    fn a_finished_holder_never_clears_the_next_holders_record() {
        let holder = OnlineTaskHolder::default();
        let (a, b) = (operation(1), operation(2));
        holder.record(a);
        let release_a = HolderRelease(&holder, a);
        holder.record(b);
        let release_b = HolderRelease(&holder, b);
        drop(release_a);
        assert_eq!(holder.current(), Some(b), "A's release erased B's record");
        drop(release_b);
        assert_eq!(holder.current(), None);
    }
}
