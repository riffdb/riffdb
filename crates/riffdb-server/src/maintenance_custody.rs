//! Per-database exclusive `MaintenanceCustody` claim (`ADR-0389` decision 6).
//!
//! Custody serializes long-running maintenance tasks (online backup, online
//! scrub, online restore preparation, offline maintenance/loans) against
//! startup/generation build, recovery/restore retry, and role changes
//! (promotion, demotion, follower switchover repoint) while leaving the
//! maintenance slot lock free except for short receipt or cutover mutations.
//!
//! Fixed lock order: `MaintenanceCustody` -> `online_receipt_lock` -> `slot`.

use std::fmt;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::Duration;

use riffdb_service::{MaintenanceBusyV1, MaintenanceHolderKind};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// The most starts or administrative slot writers that may wait concurrently
/// for a finished online task to release custody (`ADR-0389` Amendments 2 & 3).
pub(crate) const MAX_TERMINAL_RELEASE_WAITERS: usize = 8;

/// Exclusive per-database maintenance custody claim (`ADR-0389` decision 6).
pub struct MaintenanceCustody {
    holder: Mutex<Option<MaintenanceBusyV1>>,
    released: Condvar,
    waiters: Arc<Semaphore>,
    #[cfg(test)]
    waiter_claimed: tokio::sync::Notify,
}

impl fmt::Debug for MaintenanceCustody {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("MaintenanceCustody([EXCLUSIVE_CLAIM])")
    }
}

impl Default for MaintenanceCustody {
    fn default() -> Self {
        Self::new_unshared()
    }
}

impl MaintenanceCustody {
    /// Creates an unclaimed custody coordinator wrapped in [`Arc`].
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::new_unshared())
    }

    fn new_unshared() -> Self {
        Self {
            holder: Mutex::new(None),
            released: Condvar::new(),
            waiters: Arc::new(Semaphore::new(MAX_TERMINAL_RELEASE_WAITERS)),
            #[cfg(test)]
            waiter_claimed: tokio::sync::Notify::new(),
        }
    }

    /// Returns the current custody holder, if any, without waiting.
    #[must_use]
    pub fn current(&self) -> Option<MaintenanceBusyV1> {
        *self.holder.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns whether `holder` conflicts with `Pause`, `Resume`, or `Abort`
    /// controls (`ADR-0389` decision 8).
    ///
    /// Controls conflict only with a role change, startup/recovery, or an
    /// offline loan/operation holding custody; under an online backup, scrub,
    /// or restore task's custody they proceed normally.
    #[must_use]
    pub const fn holder_conflicts_with_control(holder: MaintenanceBusyV1) -> bool {
        matches!(
            holder.holder(),
            MaintenanceHolderKind::Promotion
                | MaintenanceHolderKind::Demotion
                | MaintenanceHolderKind::StartupOrRecovery
                | MaintenanceHolderKind::OfflineMaintenance
        )
    }

    /// Non-waiting custody attempt used by start admission on port-pool
    /// workers (`ADR-0389` decision 6).
    ///
    /// Returns `Err(active_holder)` immediately when custody is already held.
    pub fn try_acquire(
        self: &Arc<Self>,
        holder: MaintenanceBusyV1,
    ) -> Result<MaintenanceCustodyGuard, MaintenanceBusyV1> {
        self.try_acquire_with_probe(holder, false)
    }

    /// Non-waiting custody attempt for an online backup, scrub, or restore
    /// task that emits `OnlineTaskReleased` on drop (`ADR-0389` Amendment 2).
    pub(crate) fn try_acquire_online_task(
        self: &Arc<Self>,
        holder: MaintenanceBusyV1,
    ) -> Result<MaintenanceCustodyGuard, MaintenanceBusyV1> {
        self.try_acquire_with_probe(holder, true)
    }

    fn try_acquire_with_probe(
        self: &Arc<Self>,
        holder: MaintenanceBusyV1,
        #[cfg_attr(not(feature = "test-fixtures"), allow(unused_variables))]
        emit_online_release_probe: bool,
    ) -> Result<MaintenanceCustodyGuard, MaintenanceBusyV1> {
        let mut guard = self.holder.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(active) = *guard {
            return Err(active);
        }
        *guard = Some(holder);
        drop(guard);
        Ok(MaintenanceCustodyGuard {
            custody: Arc::clone(self),
            holder,
            #[cfg(feature = "test-fixtures")]
            emit_online_release_probe,
        })
    }

    /// Waiting custody acquisition for role changes, startup, and recovery
    /// (`ADR-0389` decision 6).
    ///
    /// MUST be called only on a blocking task, never on a `BlockingPortDriver`
    /// port-pool worker.
    #[must_use]
    pub fn acquire_blocking(
        self: &Arc<Self>,
        holder: MaintenanceBusyV1,
    ) -> MaintenanceCustodyGuard {
        let mut guard = self.holder.lock().unwrap_or_else(PoisonError::into_inner);
        while guard.is_some() {
            guard = self
                .released
                .wait(guard)
                .unwrap_or_else(PoisonError::into_inner);
        }
        *guard = Some(holder);
        drop(guard);
        MaintenanceCustodyGuard {
            custody: Arc::clone(self),
            holder,
            #[cfg(feature = "test-fixtures")]
            emit_online_release_probe: false,
        }
    }

    /// Acquires custody off the async runtime by waiting on a dedicated
    /// blocking task (`ADR-0389` decision 6).
    pub(crate) async fn acquire_async(
        self: &Arc<Self>,
        holder: MaintenanceBusyV1,
    ) -> Result<MaintenanceCustodyGuard, ()> {
        let custody = Arc::clone(self);
        tokio::task::spawn_blocking(move || custody.acquire_blocking(holder))
            .await
            .map_err(|_| ())
    }

    /// Explored-schedule waiting acquisition (`MSC-009`).
    ///
    /// Invokes `yield_fn` while contended instead of blocking an OS thread on
    /// a standard `Condvar`, driving the exact same claim state and RAII
    /// release guard as production under explored schedulers such as Shuttle.
    #[must_use]
    pub fn acquire_with_yield(
        self: &Arc<Self>,
        holder: MaintenanceBusyV1,
        mut yield_fn: impl FnMut(),
    ) -> MaintenanceCustodyGuard {
        loop {
            match self.try_acquire(holder) {
                Ok(guard) => return guard,
                Err(_) => yield_fn(),
            }
        }
    }

    /// Waits for `holder` to release custody, for at most `limit`.
    /// Returns `true` once `holder` is no longer the current holder.
    pub(crate) fn await_release(&self, holder: MaintenanceBusyV1, limit: Duration) -> bool {
        let guard = self.holder.lock().unwrap_or_else(PoisonError::into_inner);
        let (guard, _) = self
            .released
            .wait_timeout_while(guard, limit, |current| *current == Some(holder))
            .unwrap_or_else(PoisonError::into_inner);
        *guard != Some(holder)
    }

    /// Claims one of the bounded terminal-release waiter permits; `None` when
    /// every permit is taken (`ADR-0389` Amendments 2 & 3).
    pub(crate) fn claim_waiter(&self) -> Option<OwnedSemaphorePermit> {
        let permit = Arc::clone(&self.waiters).try_acquire_owned().ok()?;
        #[cfg(test)]
        self.waiter_claimed.notify_one();
        Some(permit)
    }

    #[cfg(test)]
    pub(crate) async fn waiters_full(&self) {
        while self.waiters.available_permits() > 0 {
            self.waiter_claimed.notified().await;
        }
    }

    #[cfg(test)]
    pub(crate) async fn a_waiter_claimed(&self) {
        self.waiter_claimed.notified().await;
    }

    #[cfg(test)]
    pub(crate) fn free_waiters(&self) -> usize {
        self.waiters.available_permits()
    }

    fn release(&self, expected: MaintenanceBusyV1) {
        let mut guard = self.holder.lock().unwrap_or_else(PoisonError::into_inner);
        if *guard == Some(expected) {
            *guard = None;
            drop(guard);
            self.released.notify_all();
        }
    }
}

/// Owned RAII guard holding one database's [`MaintenanceCustody`] claim until
/// dropped.
pub struct MaintenanceCustodyGuard {
    custody: Arc<MaintenanceCustody>,
    holder: MaintenanceBusyV1,
    #[cfg(feature = "test-fixtures")]
    emit_online_release_probe: bool,
}

impl MaintenanceCustodyGuard {
    /// Returns the holder identity carried by this guard.
    #[must_use]
    pub const fn holder(&self) -> MaintenanceBusyV1 {
        self.holder
    }
}

impl fmt::Debug for MaintenanceCustodyGuard {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MaintenanceCustodyGuard")
            .field("holder", &self.holder.holder())
            .finish()
    }
}

impl Drop for MaintenanceCustodyGuard {
    fn drop(&mut self) {
        self.custody.release(self.holder);
        #[cfg(feature = "test-fixtures")]
        if self.emit_online_release_probe {
            crate::maintenance_status_probe::observe(
                crate::maintenance_status_probe::MaintenanceStatusTestPoint::OnlineTaskReleased,
            );
        }
    }
}
