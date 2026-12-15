//! One dedicated OS thread owns the control store (review D3).
//!
//! OpenRaft awaits its storage calls inside the consensus core, so a store
//! commit made inline would stall the core, heartbeat replies and vote
//! requests included, for as long as the fsync takes. Every store call is
//! instead queued, in order, to the `riffdb-control-store` thread. The queue
//! is a bounded FIFO, so the vote and append order the library's I/O ids
//! require is kept, and a full queue makes the submitting task wait rather
//! than block a runtime worker.
//!
//! Failure is sticky (review N2): once any job fails, or the thread ends, every
//! later `submit` and `call` errors. A job submitted without waiting, whose
//! own error nobody awaits, therefore still fails the next store call closed,
//! and the library treats that error as fatal.
//!
//! Appends are group-committed (WP-982 review F1): when the thread takes an
//! append, it also takes every append queued directly behind it, up to one
//! store batch, and makes them durable in one write, reporting each in queue
//! order. It stops at the first job that is not an append, so a vote queued
//! behind appends is served right after their one write and never ahead of
//! any of them: a vote waits for at most the append in progress and one
//! grouped write, however many appends were queued before it.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use riffdb_storage_api::StorageError;
use riffdb_storage_api::control_store::{
    ControlLogEntryV1, ControlStorePort, MAX_CONTROL_BATCH_ENTRIES_V1,
};
use tokio::sync::{mpsc, oneshot};

use super::types::io_error;

/// Store calls queued ahead of the worker.
pub(crate) const STORE_QUEUE_DEPTH: usize = 64;

/// A job's report to the store thread that it failed; the thread then marks
/// the worker failed.
pub(crate) struct JobFailed;

/// A store call that runs alone.
pub(crate) type StoreCall = Box<dyn FnOnce(&dyn ControlStorePort) -> Result<(), JobFailed> + Send>;

/// The report of one append once its group is durable, or has failed. It
/// must report a failure itself if it is dropped unreported.
pub(crate) trait AppendReport: Send {
    fn report(self: Box<Self>, result: io::Result<()>);
}

/// One queued store job.
pub(crate) enum StoreJob {
    /// Consecutive log entries, group-committed with the appends queued
    /// directly behind them.
    Append {
        records: Vec<ControlLogEntryV1>,
        report: Box<dyn AppendReport>,
    },
    /// Any other call, run alone in queue order.
    Call(StoreCall),
}

pub(crate) struct StoreWorker {
    jobs: mpsc::Sender<StoreJob>,
    failed: Arc<AtomicBool>,
}

fn stopped() -> io::Error {
    io::Error::other("control store worker stopped")
}

/// Marks the worker failed when the store thread ends for any reason, a
/// panicking job included.
struct MarkFailedOnExit(Arc<AtomicBool>);

impl Drop for MarkFailedOnExit {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl StoreWorker {
    /// Starts the thread. It ends, dropping the store, once every handle to
    /// the queue is gone; a panicking call ends it, and every later call
    /// fails, which the library treats as fatal. A job dropped unrun, by a
    /// panic or after a failure, must report its own failure on drop: a
    /// `call` through its closed reply, an append through `Flush`.
    pub(crate) fn spawn(
        store: Arc<dyn ControlStorePort>,
        rollback_counter: Arc<AtomicU64>,
    ) -> io::Result<Self> {
        let (jobs, mut queue) = mpsc::channel::<StoreJob>(STORE_QUEUE_DEPTH);
        let failed = Arc::new(AtomicBool::new(false));
        let exit = MarkFailedOnExit(Arc::clone(&failed));
        if riffdb_commit::seam_ports::runs_store_worker_as_task() {
            let sync_latency = riffdb_commit::seam_ports::control_store_sync_latency();
            drop(riffdb_commit::seam_ports::spawn(async move {
                let exit = exit;
                let mut next = None;
                loop {
                    let Some(job) = (match next.take() {
                        Some(job) => Some(job),
                        None => queue.recv().await,
                    }) else {
                        break;
                    };
                    if exit.0.load(Ordering::SeqCst) {
                        drop(job);
                        continue;
                    }
                    if !sync_latency.is_zero() {
                        riffdb_commit::seam_ports::sleep(sync_latency).await;
                    }
                    let ok = match job {
                        StoreJob::Call(call) => call(store.as_ref()).is_ok(),
                        StoreJob::Append { records, report } => {
                            let (ok, after) = append_group(
                                store.as_ref(),
                                &rollback_counter,
                                &mut queue,
                                records,
                                report,
                            );
                            next = after;
                            ok
                        }
                    };
                    if !ok {
                        exit.0.store(true, Ordering::SeqCst);
                    }
                }
            }));
        } else {
            riffdb_commit::seam_ports::spawn_store_worker(
                "riffdb-control-store",
                Box::new(move || {
                    let exit = exit;
                    let mut next = None;
                    while let Some(job) = next.take().or_else(|| queue.blocking_recv()) {
                        // A job queued before an earlier one failed is dropped
                        // unrun; dropping it reports its own failure.
                        if exit.0.load(Ordering::SeqCst) {
                            drop(job);
                            continue;
                        }
                        let ok = match job {
                            StoreJob::Call(call) => call(store.as_ref()).is_ok(),
                            StoreJob::Append { records, report } => {
                                let (ok, after) = append_group(
                                    store.as_ref(),
                                    &rollback_counter,
                                    &mut queue,
                                    records,
                                    report,
                                );
                                next = after;
                                ok
                            }
                        };
                        if !ok {
                            exit.0.store(true, Ordering::SeqCst);
                        }
                    }
                }),
            )?;
        }
        Ok(Self { jobs, failed })
    }

    /// Queues an append without waiting for it; `report` hears its outcome
    /// once the group it joins is durable. Errors once an earlier job has
    /// failed.
    pub(crate) async fn submit_append(
        &self,
        records: Vec<ControlLogEntryV1>,
        report: Box<dyn AppendReport>,
    ) -> io::Result<()> {
        self.ensure_running()?;
        self.jobs
            .send(StoreJob::Append { records, report })
            .await
            .map_err(|_| stopped())
    }

    /// Jobs queued and not yet taken by the store thread.
    #[cfg(test)]
    pub(crate) fn queued(&self) -> usize {
        STORE_QUEUE_DEPTH - self.jobs.capacity()
    }

    fn ensure_running(&self) -> io::Result<()> {
        if self.failed.load(Ordering::SeqCst) {
            Err(stopped())
        } else {
            Ok(())
        }
    }

    /// Queues `job` without waiting for it to run. Errors once an earlier
    /// job has failed.
    pub(crate) async fn submit(&self, call: StoreCall) -> io::Result<()> {
        self.ensure_running()?;
        self.jobs
            .send(StoreJob::Call(call))
            .await
            .map_err(|_| stopped())
    }

    /// Queues `operation` and waits for its result. Errors once an earlier
    /// job has failed, and if this one fails it fails every later call too.
    pub(crate) async fn call<T, F>(&self, operation: F) -> io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&dyn ControlStorePort) -> Result<T, StorageError> + Send + 'static,
    {
        let (reply, answer) = oneshot::channel();
        self.submit(Box::new(move |store| {
            let result = operation(store);
            let outcome = if result.is_ok() {
                Ok(())
            } else {
                Err(JobFailed)
            };
            let _ = reply.send(result);
            outcome
        }))
        .await?;
        answer.await.map_err(|_| stopped())?.map_err(io_error)
    }
}

/// Makes `first` and every append queued directly behind it durable in one
/// store write of at most one batch, then reports each in queue order.
/// Returns whether the write succeeded and the first job it did not take.
fn append_group(
    store: &dyn ControlStorePort,
    rollback_counter: &AtomicU64,
    queue: &mut mpsc::Receiver<StoreJob>,
    first: Vec<ControlLogEntryV1>,
    report: Box<dyn AppendReport>,
) -> (bool, Option<StoreJob>) {
    let mut records = first;
    let mut reports = vec![report];
    let mut after = None;
    // The group never exceeds one batch, so the drain is bounded too.
    while records.len() < MAX_CONTROL_BATCH_ENTRIES_V1 {
        match queue.try_recv() {
            Ok(StoreJob::Append {
                records: more,
                report,
            }) if records.len() + more.len() <= MAX_CONTROL_BATCH_ENTRIES_V1 => {
                records.extend(more);
                reports.push(report);
            }
            Ok(other) => {
                after = Some(other);
                break;
            }
            Err(_) => break,
        }
    }
    // A lone append larger than a batch is written batch by batch.
    let result = records
        .chunks(MAX_CONTROL_BATCH_ENTRIES_V1)
        .try_for_each(|batch| store.append(batch))
        .map_err(io_error);
    let ok = result.is_ok();
    if ok && let Ok(counter) = store.read_rollback_counter() {
        rollback_counter.fetch_max(counter, Ordering::SeqCst);
    }
    for report in reports {
        report.report(match &result {
            Ok(()) => Ok(()),
            Err(error) => Err(io::Error::new(error.kind(), error.to_string())),
        });
    }
    (ok, after)
}
