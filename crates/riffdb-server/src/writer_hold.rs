//! Hold and resume for the writers outside the cutover hold gate
//! (`ADR-0380` decision 4).
//!
//! A worker brackets each turn that may commit with
//! [`WriterHold::begin_turn`] (or [`WriterHold::begin_turn_blocking`] on a
//! plain thread). While the hold is requested no turn starts, and
//! [`WriterHold::hold`] returns once the turns in progress have finished. A
//! held worker keeps every piece of its state; [`WriterHold::resume`] lets it
//! continue where it stopped, and [`WriterHold::close`] lets it observe its
//! shutdown instead of waiting. No lock is held across `.await`.

use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

use tokio::sync::Notify;

#[derive(Default)]
struct HoldState {
    held: bool,
    closed: bool,
    active: usize,
}

type Wake = Box<dyn Fn() + Send + Sync>;

/// One worker's hold point.
#[derive(Default)]
pub(crate) struct WriterHold {
    state: Mutex<HoldState>,
    changed: Condvar,
    notify: Notify,
    wake: Mutex<Option<Wake>>,
}

impl std::fmt::Debug for WriterHold {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.lock();
        formatter
            .debug_struct("WriterHold")
            .field("held", &state.held)
            .field("closed", &state.closed)
            .field("active", &state.active)
            .finish()
    }
}

/// A turn in progress; dropping it ends the turn.
pub(crate) struct WriterTurn {
    hold: Arc<WriterHold>,
}

impl Drop for WriterTurn {
    fn drop(&mut self) {
        let mut state = self.hold.lock();
        state.active = state.active.saturating_sub(1);
        drop(state);
        self.hold.signal();
    }
}

impl WriterHold {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Installs the callback that ends the worker's idle wait, so a held
    /// worker reaches its turn boundary at once rather than at its next poll.
    pub(crate) fn set_wake(&self, wake: impl Fn() + Send + Sync + 'static) {
        *self.wake.lock().unwrap_or_else(PoisonError::into_inner) = Some(Box::new(wake));
    }

    /// Starts a turn, waiting while the hold is requested. `None` once the
    /// hold is closed: the worker is shutting down.
    pub(crate) async fn begin_turn(self: &Arc<Self>) -> Option<WriterTurn> {
        loop {
            let notified = self.notify.notified();
            {
                let mut state = self.lock();
                if state.closed {
                    return None;
                }
                if !state.held {
                    state.active = state.active.saturating_add(1);
                    return Some(WriterTurn {
                        hold: Arc::clone(self),
                    });
                }
            }
            notified.await;
        }
    }

    /// [`Self::begin_turn`] for a worker on a plain thread.
    pub(crate) fn begin_turn_blocking(self: &Arc<Self>) -> Option<WriterTurn> {
        let mut state = self.lock();
        loop {
            if state.closed {
                return None;
            }
            if !state.held {
                state.active = state.active.saturating_add(1);
                return Some(WriterTurn {
                    hold: Arc::clone(self),
                });
            }
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Requests the hold and returns once no turn is in progress. A closed
    /// hold is already quiet.
    pub(crate) async fn hold(&self) {
        self.lock().held = true;
        if let Some(wake) = self
            .wake
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            wake();
        }
        loop {
            let notified = self.notify.notified();
            {
                let state = self.lock();
                if state.active == 0 || state.closed {
                    return;
                }
            }
            notified.await;
        }
    }

    /// Ends the hold; waiting turns start.
    pub(crate) fn resume(&self) {
        self.lock().held = false;
        self.signal();
    }

    /// Closes the hold for shutdown: waiting turns return `None`.
    pub(crate) fn close(&self) {
        self.lock().closed = true;
        self.signal();
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn is_held(&self) -> bool {
        self.lock().held
    }

    fn signal(&self) {
        self.changed.notify_all();
        self.notify.notify_waiters();
    }

    fn lock(&self) -> MutexGuard<'_, HoldState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The holds of one generation's writers outside the gate: the saga worker,
/// the outbox worker, the retention lane, columnar control and registration
/// maintenance.
#[derive(Clone, Debug, Default)]
pub(crate) struct GenerationWriterHolds {
    holds: Vec<Arc<WriterHold>>,
}

impl GenerationWriterHolds {
    pub(crate) fn new(holds: impl IntoIterator<Item = Arc<WriterHold>>) -> Self {
        Self {
            holds: holds.into_iter().collect(),
        }
    }

    /// Holds every writer and returns once none is in a turn.
    pub(crate) async fn hold(&self) {
        for hold in &self.holds {
            hold.hold().await;
        }
    }

    /// Resumes every writer.
    pub(crate) fn resume(&self) {
        for hold in &self.holds {
            hold.resume();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hold_waits_for_the_turn_in_progress_and_starts_no_other_until_resumed() {
        let hold = WriterHold::new();
        let turn = hold.begin_turn().await.expect("open");
        let held = Arc::new(AtomicBool::new(false));
        let waiter = {
            let hold = Arc::clone(&hold);
            let held = Arc::clone(&held);
            tokio::spawn(async move {
                hold.hold().await;
                held.store(true, Ordering::SeqCst);
            })
        };
        tokio::task::yield_now().await;
        assert!(
            !held.load(Ordering::SeqCst),
            "the hold returned with a turn in progress"
        );
        drop(turn);
        tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("the hold returns once the turn ends")
            .expect("join");
        let blocked = {
            let hold = Arc::clone(&hold);
            tokio::task::spawn_blocking(move || hold.begin_turn_blocking().is_some())
        };
        let next = {
            let hold = Arc::clone(&hold);
            tokio::spawn(async move { hold.begin_turn().await.is_some() })
        };
        tokio::task::yield_now().await;
        assert!(!next.is_finished() && !blocked.is_finished());
        hold.resume();
        assert!(next.await.expect("join"));
        assert!(blocked.await.expect("join"));
    }

    #[tokio::test]
    async fn closing_a_hold_releases_its_waiting_worker_without_a_turn() {
        let hold = WriterHold::new();
        hold.hold().await;
        let waiting = {
            let hold = Arc::clone(&hold);
            tokio::spawn(async move { hold.begin_turn().await.is_none() })
        };
        tokio::task::yield_now().await;
        hold.close();
        assert!(waiting.await.expect("join"));
        assert!(hold.begin_turn_blocking().is_none());
    }

    #[tokio::test]
    async fn the_hold_wakes_an_idle_worker() {
        let hold = WriterHold::new();
        let woken = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&woken);
        hold.set_wake(move || flag.store(true, Ordering::SeqCst));
        hold.hold().await;
        assert!(woken.load(Ordering::SeqCst));
        assert!(hold.is_held());
    }
}
