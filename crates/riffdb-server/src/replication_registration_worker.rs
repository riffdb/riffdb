//! Bounded continuation of stored policy; never a second authoritative writer.
use crate::replication_publication::ReplicationPublishedSnapshots;
use riffdb_commit::{
    ControlPlaneExecutionAdmissionError, ControlPlaneExecutionErrorKind, ControlPlaneExecutor,
};
use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};
use tokio::sync::Notify;

const MAX_STEPS_PER_PASS: usize = 16;
const RETRY_DELAY: Duration = Duration::from_secs(1);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Eq, PartialEq)]
enum Step {
    Complete,
    RetryLater,
    PrimaryFenced,
}

fn maintenance_admission(error: ControlPlaneExecutionAdmissionError) -> Result<Step, ()> {
    match error {
        ControlPlaneExecutionAdmissionError::Draining => Ok(Step::RetryLater),
        ControlPlaneExecutionAdmissionError::PrimaryFenced => Ok(Step::PrimaryFenced),
        ControlPlaneExecutionAdmissionError::Fenced
        | ControlPlaneExecutionAdmissionError::Stopped => Err(()),
    }
}

struct Cancellation {
    stopped: AtomicBool,
    wake: Notify,
}
impl Cancellation {
    fn new() -> Self {
        Self {
            stopped: AtomicBool::new(false),
            wake: Notify::new(),
        }
    }
    fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        // One retained permit covers cancellation before the sole wait begins.
        self.wake.notify_one();
    }
    fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }
}

/// One graph-owned observer thread; stopped and joined before coordinator drain.
pub(crate) struct RunningRegistrationMaintenance {
    cancellation: Arc<Cancellation>,
    thread: Option<JoinHandle<()>>,
    hold: Arc<crate::writer_hold::WriterHold>,
}
impl RunningRegistrationMaintenance {
    /// `counting` is the store's shared read handle once its replication
    /// source counts acknowledgements in memory: the worker's hint then
    /// judges each follower's budget as health does (`ADR-0413` Amendment 1
    /// decision 5).
    pub(crate) fn start(
        publications: Option<ReplicationPublishedSnapshots>,
        counting: Option<riffdb_storage_redb::RedbSharedPorts>,
        executor: ControlPlaneExecutor,
    ) -> Self {
        let cancellation = Arc::new(Cancellation::new());
        let hold = crate::writer_hold::WriterHold::new();
        let thread = publications.and_then(|mut publications| {
            let stop = Arc::clone(&cancellation);
            let worker_hold = Arc::clone(&hold);
            let runtime = tokio::runtime::Handle::current();
            let result = crate::seam_ports_prod::spawn_worker_thread(
                "riffdb-registration",
                crate::PRODUCTION_THREAD_STACK_BYTES,
                Box::new(move || {
                    let result = runtime.block_on(pump(
                        || observe(&mut publications, counting.as_ref()),
                        || async {
                            // A held worker submits nothing; the turn spans
                            // the submission and its completion.
                            let Some(_turn) = worker_hold.begin_turn().await else {
                                return Ok(Step::Complete);
                            };
                            let Some(capacity) =
                                unless_cancelled(executor.reserve_capacity(), &stop).await
                            else {
                                return Ok(Step::Complete);
                            };
                            let receipt =
                                match capacity.map_err(|_| ())?.submit_replication_maintenance() {
                                    Ok(receipt) => receipt,
                                    Err(error) => return maintenance_admission(error),
                                };
                            // Accepted work drains even during shutdown. This observer
                            // cannot select a registration, policy, time or sequence.
                            match receipt.completion().await {
                                Ok(_) => Ok(Step::Complete),
                                Err(error)
                                    if matches!(
                                        error.kind(),
                                        ControlPlaneExecutionErrorKind::StorageUnavailable
                                            | ControlPlaneExecutionErrorKind::StorageCapacity(_)
                                    ) =>
                                {
                                    Ok(Step::RetryLater)
                                }
                                Err(_) => Err(()),
                            }
                        },
                        &stop,
                    ));
                    if result.is_err() && !stop.is_stopped() {
                        // No identities or storage sources enter telemetry. Do not
                        // infer an uncertain outcome; restart validates persisted policy.
                        crate::operational_logging::emit(
                            crate::operational_logging::OperationalEvent::WorkerUnavailable(
                                crate::operational_logging::Component::Replication,
                            ),
                        );
                    }
                }),
            );
            match result {
                Ok(thread) => Some(thread),
                Err(_) => {
                    crate::operational_logging::emit(
                        crate::operational_logging::OperationalEvent::WorkerUnavailable(
                            crate::operational_logging::Component::Replication,
                        ),
                    );
                    None
                }
            }
        });
        Self {
            cancellation,
            thread,
            hold,
        }
    }
    /// The worker's hold point outside the cutover gate (`ADR-0380`
    /// decision 4).
    pub(crate) fn writer_hold(&self) -> Arc<crate::writer_hold::WriterHold> {
        Arc::clone(&self.hold)
    }
    pub(crate) fn shutdown(&mut self) {
        self.cancellation.stop();
        self.hold.close();
        if let Some(thread) = self.thread.take()
            && thread.join().is_err()
        {
            crate::operational_logging::emit(
                crate::operational_logging::OperationalEvent::WorkerUnavailable(
                    crate::operational_logging::Component::Replication,
                ),
            );
        }
    }
}
impl Drop for RunningRegistrationMaintenance {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn observe(
    publications: &mut ReplicationPublishedSnapshots,
    counting: Option<&riffdb_storage_redb::RedbSharedPorts>,
) -> Result<bool, ()> {
    let Some(pin) = publications.latest().map_err(|_| ())? else {
        return Ok(false);
    };
    if let Some(shared) = counting {
        drop(pin);
        // A follower that acknowledged to this process is judged from its
        // in-memory point, so a lazily persisted hold trailing past its
        // budget submits no step for a caught-up follower. Still a hint:
        // the step revalidates under its barrier.
        return shared
            .observe_registration_maintenance_pending_v3()
            .map_err(|_| ());
    }
    let progress = pin.replication_source_progress_v3().map_err(|_| ())?;
    // The pin and watch guard are gone before coordinator capacity is reserved.
    // This hint is not authority: the coordinator revalidates under its barrier.
    Ok(progress.registration_maintenance_pending())
}

async fn unless_cancelled<T>(future: impl Future<Output = T>, stop: &Cancellation) -> Option<T> {
    if stop.is_stopped() {
        return None;
    }
    tokio::select! {
        biased;
        _ = stop.wake.notified() => None,
        result = future => Some(result),
    }
}

async fn pump<F: Future<Output = Result<Step, ()>>>(
    mut observe: impl FnMut() -> Result<bool, ()>,
    submit: impl Fn() -> F,
    stop: &Cancellation,
) -> Result<(), ()> {
    let mut consecutive_failures: u32 = 0;
    loop {
        let mut step_failed = false;
        for _ in 0..MAX_STEPS_PER_PASS {
            if stop.is_stopped() {
                return Ok(());
            }
            let pending = match observe() {
                Ok(pending) => pending,
                Err(()) => {
                    step_failed = true;
                    break;
                }
            };
            if !pending {
                consecutive_failures = 0;
                break;
            }
            match submit().await {
                Ok(Step::Complete) => {
                    consecutive_failures = 0;
                }
                Ok(Step::RetryLater) => {
                    consecutive_failures = 0;
                    break;
                }
                Ok(Step::PrimaryFenced) => return Ok(()),
                Err(()) => {
                    step_failed = true;
                    break;
                }
            }
        }
        let delay = if step_failed {
            if consecutive_failures == 0 && !stop.is_stopped() {
                crate::operational_logging::emit(
                    crate::operational_logging::OperationalEvent::WorkerUnavailable(
                        crate::operational_logging::Component::Replication,
                    ),
                );
            }
            let shift = consecutive_failures.min(6);
            consecutive_failures = consecutive_failures.saturating_add(1);
            RETRY_DELAY
                .checked_mul(1_u32 << shift)
                .unwrap_or(MAX_RETRY_DELAY)
                .min(MAX_RETRY_DELAY)
        } else {
            RETRY_DELAY
        };
        if unless_cancelled(riffdb_commit::seam_ports::sleep(delay), stop)
            .await
            .is_none()
        {
            return Ok(());
        }
    }
}

#[cfg(test)]
#[path = "replication_registration_worker_tests.rs"]
mod tests;
