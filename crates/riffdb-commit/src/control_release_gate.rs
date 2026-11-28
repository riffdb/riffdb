//! The batched release gate of ADR-0387 decision 7 (annex 4.9, CPC-020).
//!
//! A linearizable read whose snapshot is taken, or a local-acknowledgement
//! write that is durable, is answered only after one confirmation round
//! called after it joined: the control plane's `ReadPolicy::ReadIndex`
//! linearizer, which answers once a heartbeat round broadcast after the call
//! is acknowledged by a majority of every voter configuration. Then the
//! request's own decision 5 release check (leadership, designation, vote
//! cell) is made again. No clock is read by the gate.
//!
//! Requests waiting together share one round: a round is called only after
//! every member of its batch joined, and a request that joins while a round
//! is in flight waits for the next one, which is called after it joined. At
//! most one round is in flight per gate, and at most `MAX_WAITERS` requests
//! wait; a request beyond that is refused, as is one whose round fails.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::oneshot;

use crate::control_authority::{AdmissionRefusal, AdmittedEpoch, ControlAdmission};

/// Requests one gate holds waiting at once.
pub const MAX_CONTROL_RELEASE_WAITERS: usize = 4_096;

/// One confirmation round: true once a heartbeat round broadcast after the
/// call was acknowledged by a majority of every voter configuration, false
/// on any failure or when it cannot complete within its own bound.
pub trait ControlConfirmationRound: Send + Sync {
    /// Runs one round, called after every member of its batch joined.
    fn confirm(&self) -> Pin<Box<dyn Future<Output = bool> + Send + '_>>;
}

/// Why a request was not released; the caller answers a read as
/// unavailable and a write as `OutcomeUnknown`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlReleaseRefusal {
    /// The round failed, the gate is full, or it stopped.
    Unconfirmed,
    /// The decision 5 recheck after the round failed.
    Admission(AdmissionRefusal),
}

#[derive(Default)]
struct GateState {
    /// The requests that joined since the last round was called.
    waiting: Vec<oneshot::Sender<bool>>,
    /// Whether a driver task runs rounds.
    driving: bool,
}

/// The batched release gate over one control plane's confirmation round.
pub struct ControlReleaseGate {
    round: Arc<dyn ControlConfirmationRound>,
    state: Mutex<GateState>,
}

impl std::fmt::Debug for ControlReleaseGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlReleaseGate").finish_non_exhaustive()
    }
}

impl ControlReleaseGate {
    /// A gate over `round`.
    #[must_use]
    pub fn new(round: Arc<dyn ControlConfirmationRound>) -> Arc<Self> {
        Arc::new(Self {
            round,
            state: Mutex::new(GateState::default()),
        })
    }

    /// Releases a request admitted at `admitted` under `admission`, called
    /// after its write is durable or its snapshot is taken: one shared round
    /// called after this call, then the decision 5 recheck.
    pub async fn release(
        self: &Arc<Self>,
        admission: &ControlAdmission,
        admitted: AdmittedEpoch,
    ) -> Result<(), ControlReleaseRefusal> {
        let (sender, receiver) = oneshot::channel();
        let spawn = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.waiting.len() >= MAX_CONTROL_RELEASE_WAITERS {
                return Err(ControlReleaseRefusal::Unconfirmed);
            }
            state.waiting.push(sender);
            !std::mem::replace(&mut state.driving, true)
        };
        if spawn {
            let Ok(runtime) = tokio::runtime::Handle::try_current() else {
                self.state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .driving = false;
                return Err(ControlReleaseRefusal::Unconfirmed);
            };
            runtime.spawn(Arc::clone(self).drive());
        }
        if !receiver.await.unwrap_or(false) {
            return Err(ControlReleaseRefusal::Unconfirmed);
        }
        admission
            .release(admitted)
            .map_err(ControlReleaseRefusal::Admission)
    }

    /// Runs rounds while requests wait; each round's batch is exactly the
    /// requests that joined before it was called.
    async fn drive(self: Arc<Self>) {
        let mut guard = DriveGuard {
            gate: &self,
            finished: false,
        };
        loop {
            let batch = {
                let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                let batch = std::mem::take(&mut state.waiting);
                if batch.is_empty() {
                    state.driving = false;
                    guard.finished = true;
                    return;
                }
                batch
            };
            let confirmed = self.round.confirm().await;
            for waiter in batch {
                let _ = waiter.send(confirmed);
            }
        }
    }
}

/// Ends a driver that did not finish normally: a round that panicked or a
/// driver task that was aborted. Its in-flight batch is dropped, which
/// answers every member unconfirmed; the requests that joined since are
/// answered the same way, and the gate drives again for the next request.
struct DriveGuard<'a> {
    gate: &'a ControlReleaseGate,
    finished: bool,
}

impl Drop for DriveGuard<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let mut state = self
            .gate
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.waiting.clear();
        state.driving = false;
    }
}

#[cfg(test)]
mod tests {
    // req: CPC-020
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::sync::Notify;

    use super::*;
    use crate::control_authority::{
        AdmissionAuthorityCell, AuthorityInstant, AuthorityWriter, ControlLeaseClock,
        ControlVoteCell,
    };
    use riffdb_types::LeadershipEpochV1;

    /// A round that counts its calls and waits for the test to answer it.
    struct Held {
        calls: AtomicUsize,
        started: Notify,
        answer: Mutex<Vec<oneshot::Sender<bool>>>,
    }

    impl ControlConfirmationRound for Held {
        fn confirm(&self) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let (sender, receiver) = oneshot::channel();
            self.answer
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(sender);
            self.started.notify_one();
            Box::pin(async move { receiver.await.unwrap_or(false) })
        }
    }

    impl Held {
        fn answer(&self, confirmed: bool) {
            let sender = self
                .answer
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop()
                .expect("a round in flight");
            sender.send(confirmed).unwrap();
        }
    }

    #[derive(Debug)]
    struct Fixed(AuthorityInstant);
    impl ControlLeaseClock for Fixed {
        fn now(&self) -> AuthorityInstant {
            self.0
        }
    }

    fn admission() -> (ControlAdmission, Arc<ControlVoteCell>, AuthorityWriter) {
        let epoch = LeadershipEpochV1::new(5).unwrap();
        let clock = Arc::new(Fixed(AuthorityInstant::from_nanos(1_000)));
        let authority = Arc::new(AdmissionAuthorityCell::closed());
        let writer = authority.try_claim_writer().unwrap();
        writer.open(epoch, AuthorityInstant::UNBOUNDED);
        let vote = Arc::new(ControlVoteCell::new());
        vote.publish(epoch);
        let admission = ControlAdmission::new(authority, Arc::clone(&vote), clock, Some(epoch));
        (admission, vote, writer)
    }

    /// Concurrent requests share one round, called after every member of
    /// its batch joined; a request joining while it is in flight waits for
    /// the next round; a failed round answers every member unconfirmed; and
    /// a recheck that fails after a confirmed round refuses.
    #[tokio::test]
    async fn concurrent_releases_share_one_round_and_fail_closed() {
        let held = Arc::new(Held {
            calls: AtomicUsize::new(0),
            started: Notify::new(),
            answer: Mutex::new(Vec::new()),
        });
        let gate = ControlReleaseGate::new(held.clone());
        let (admission, vote, _writer) = admission();
        let admission = Arc::new(admission);
        let admitted = admission.admit().unwrap();
        let first = {
            let (gate, admission) = (Arc::clone(&gate), Arc::clone(&admission));
            tokio::spawn(async move { gate.release(&admission, admitted).await })
        };
        held.started.notified().await;
        // Three join while the first round is in flight: they wait for the
        // next round, and share it.
        let joined = (0..3)
            .map(|_| {
                let (gate, admission) = (Arc::clone(&gate), Arc::clone(&admission));
                tokio::spawn(async move { gate.release(&admission, admitted).await })
            })
            .collect::<Vec<_>>();
        while gate
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .waiting
            .len()
            < 3
        {
            tokio::task::yield_now().await;
        }
        assert_eq!(held.calls.load(Ordering::SeqCst), 1);
        held.answer(true);
        assert_eq!(first.await.unwrap(), Ok(()));
        held.started.notified().await;
        assert_eq!(held.calls.load(Ordering::SeqCst), 2, "one round per batch");
        held.answer(false);
        for joined in joined {
            assert_eq!(
                joined.await.unwrap(),
                Err(ControlReleaseRefusal::Unconfirmed)
            );
        }
        // A confirmed round whose recheck finds the vote moved refuses.
        let late = {
            let (gate, admission) = (Arc::clone(&gate), Arc::clone(&admission));
            tokio::spawn(async move { gate.release(&admission, admitted).await })
        };
        held.started.notified().await;
        vote.publish(LeadershipEpochV1::new(6).unwrap());
        held.answer(true);
        assert_eq!(
            late.await.unwrap(),
            Err(ControlReleaseRefusal::Admission(
                AdmissionRefusal::VoteMoved
            ))
        );
        assert_eq!(held.calls.load(Ordering::SeqCst), 3);
    }

    /// A round that panics on its first call and confirms after.
    struct PanicsOnce(AtomicUsize);

    impl ControlConfirmationRound for PanicsOnce {
        fn confirm(&self) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
            let call = self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                assert!(call > 0, "the first round panics");
                true
            })
        }
    }

    /// A round that panics answers its batch unconfirmed and leaves the
    /// gate able to drive: the next request gets its own round and is
    /// released, rather than waiting forever behind a dead driver.
    #[tokio::test]
    async fn a_panicking_round_fails_its_batch_and_the_gate_drives_again() {
        let round = Arc::new(PanicsOnce(AtomicUsize::new(0)));
        let gate = ControlReleaseGate::new(round.clone());
        let (admission, _vote, _writer) = admission();
        let admitted = admission.admit().unwrap();
        assert_eq!(
            gate.release(&admission, admitted).await,
            Err(ControlReleaseRefusal::Unconfirmed)
        );
        let next = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            gate.release(&admission, admitted),
        )
        .await
        .expect("a request after a panicked round is driven");
        assert_eq!(next, Ok(()));
        assert_eq!(round.0.load(Ordering::SeqCst), 2);
    }
}
