//! A start after a terminal status (ADR-0389 Amendment 2).
//!
//! A status read reports a terminal receipt as soon as it is renamed into
//! place, while the online task that wrote it still holds the maintenance slot
//! for its directory sync, lifecycle transition and release. A start sent in
//! that window must be admitted, not refused:
//!
//! - a repeat of an existing operation ID is answered from its published
//!   receipt before the slot is consulted (decision 8's first bullet);
//! - any other start that finds the slot held by an online task whose own
//!   receipt is already terminal waits for that task's release, on a blocking
//!   task and never on a port-pool worker, for at most
//!   [`TERMINAL_RELEASE_WAIT`]. A start against a holder whose receipt is not
//!   terminal never waits.

use std::ops::{Deref, DerefMut};
use std::sync::{Condvar, Mutex, PoisonError, RwLockWriteGuard};
use std::time::Duration;

use riffdb_service::{
    AuthorizedContractMigrationStart, AuthorizedOfflineMaintenanceStart, BoxPortCapacityPermit,
    ContractMigrationStartPortError, ContractMigrationStartResult,
    OfflineMaintenanceStartPortError, OfflineMaintenanceStartResult, PortAdmissionError,
    PortCapacityPermit, PortReceipt, port_completion_channel,
};
use riffdb_storage_redb::{
    MaintenanceReceiptReader, OfflineMaintenanceReceiptReadV1, SourceOfflineStorageSlotV1,
};
use riffdb_types::{ContractMigrationOperationId, OfflineMaintenanceOperationId};

use super::{MaintenanceController, SharedMaintenanceStorage};
use crate::port_driver::BlockingPortExecutor;
use crate::storage::SharedRedbOperationalPorts;

/// `terminal_release_wait_ms`: the longest a start waits for a finished online
/// task to release the slot (ADR-0389 Amendment 2, fixed at 2,000).
pub(crate) const TERMINAL_RELEASE_WAIT: Duration = Duration::from_millis(2_000);

/// The online maintenance task currently holding the slot write, if any.
#[derive(Debug, Default)]
pub(crate) struct OnlineTaskHolder {
    holder: Mutex<Option<OfflineMaintenanceOperationId>>,
    released: Condvar,
}

impl OnlineTaskHolder {
    fn current(&self) -> Option<OfflineMaintenanceOperationId> {
        *self.holder.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn set(&self, operation: Option<OfflineMaintenanceOperationId>) {
        *self.holder.lock().unwrap_or_else(PoisonError::into_inner) = operation;
        if operation.is_none() {
            self.released.notify_all();
        }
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

/// Clears the recorded holder, and wakes waiting starts, when dropped.
struct HolderRelease<'a>(&'a OnlineTaskHolder);

impl Drop for HolderRelease<'_> {
    fn drop(&mut self) {
        self.0.set(None);
    }
}

impl<'a> OnlineTaskSlotGuard<'a> {
    pub(super) fn new(
        slot: RwLockWriteGuard<'a, SourceOfflineStorageSlotV1>,
        holder: &'a OnlineTaskHolder,
        operation: OfflineMaintenanceOperationId,
    ) -> Self {
        holder.set(Some(operation));
        Self {
            slot,
            _release: HolderRelease(holder),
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

/// Whether a repeat of `operation` is answered from this published receipt
/// alone: a terminal receipt, or the operation this process is driving. An
/// archive restore's repeat stays on the slot path, whose owner re-replaces an
/// existing V3 receipt to settle an earlier uncertain replacement.
fn answers_repeat(
    controller: &MaintenanceController,
    operation: OfflineMaintenanceOperationId,
    found: &OfflineMaintenanceReceiptReadV1,
) -> bool {
    !matches!(found, OfflineMaintenanceReceiptReadV1::Archive(_))
        && (is_terminal(found) || controller.lifecycle.is_active_operation(operation))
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
    start: Start,
    may_wait: bool,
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

/// Runs one offline maintenance start attempt. It never waits: a start that
/// must wait for a finished holder is returned so the wait runs off the port
/// pool.
pub(super) fn attempt_start(
    controller: &MaintenanceController,
    attempt: OfflineStartAttempt,
) -> Result<OfflineStartAttemptOutcome, OfflineMaintenanceStartPortError> {
    let StartAttempt { start, may_wait } = attempt;
    if may_wait && let Some(holder) = controller.storage.finished_online_task() {
        let operation = start_operation_id(&start);
        // A repeat its published receipt answers never waits. Any other
        // start, including a repeat that only the slot path can resolve,
        // waits for the finished task's release.
        let answered_from_receipt = controller
            .storage
            .receipts()
            .read_offline_maintenance_receipt(operation)
            .is_ok_and(|found| {
                found.is_some_and(|found| answers_repeat(controller, operation, &found))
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

pub(super) type MigrationStartAttempt = StartAttempt<AuthorizedContractMigrationStart>;
type MigrationStartAttemptOutcome =
    StartAttemptOutcome<AuthorizedContractMigrationStart, ContractMigrationStartResult>;
pub(super) type MigrationStartExecutor = StartAttemptExecutor<
    AuthorizedContractMigrationStart,
    ContractMigrationStartResult,
    ContractMigrationStartPortError,
>;

/// The start permit: its first attempt runs on the reserved port-pool permit;
/// a wait for a finished holder runs on a blocking task; the one retry runs
/// on a fresh port-pool permit and never waits again.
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
                    let waiting = storage.clone();
                    let released = tokio::task::spawn_blocking(move || {
                        #[cfg(feature = "test-fixtures")]
                        crate::maintenance_status_probe::observe(
                            crate::maintenance_status_probe::MaintenanceStatusTestPoint::StartAwaitingTerminalRelease,
                        );
                        waiting
                            .online_task
                            .await_release(holder, TERMINAL_RELEASE_WAIT)
                    })
                    .await
                    .unwrap_or(false);
                    if completion.is_closed() {
                        return;
                    }
                    if released {
                        retry(&executor, start).await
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

/// The one retry after a release; it never waits again.
async fn retry<Start, Answer, Failure>(
    executor: &StartAttemptExecutor<Start, Answer, Failure>,
    start: Start,
) -> Result<Answer, Failure>
where
    Start: Send + 'static,
    Answer: Send + 'static,
    Failure: TerminalReleaseFailure,
{
    let permit = executor
        .reserve_continuation()
        .map_err(|_| Failure::unavailable())?;
    let receipt = permit
        .submit(StartAttempt {
            start,
            may_wait: false,
        })
        .map_err(|_| Failure::unavailable())?;
    match receipt.await {
        Ok(Ok(StartAttemptOutcome::Answered(answer))) => Ok(answer),
        Ok(Ok(StartAttemptOutcome::AwaitRelease { .. })) | Err(_) => Err(Failure::unavailable()),
        Ok(Err(failure)) => Err(failure),
    }
}
