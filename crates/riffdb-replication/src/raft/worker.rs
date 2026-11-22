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

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use riffdb_storage_api::StorageError;
use riffdb_storage_api::control_store::ControlStorePort;
use tokio::sync::{mpsc, oneshot};

use super::types::io_error;

/// Store calls queued ahead of the worker.
pub(crate) const STORE_QUEUE_DEPTH: usize = 64;

/// A job's report to the store thread that it failed; the thread then marks
/// the worker failed.
pub(crate) struct JobFailed;

pub(crate) type StoreJob = Box<dyn FnOnce(&dyn ControlStorePort) -> Result<(), JobFailed> + Send>;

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
    pub(crate) fn spawn(store: Arc<dyn ControlStorePort>) -> io::Result<Self> {
        let (jobs, mut queue) = mpsc::channel::<StoreJob>(STORE_QUEUE_DEPTH);
        let failed = Arc::new(AtomicBool::new(false));
        let exit = MarkFailedOnExit(Arc::clone(&failed));
        std::thread::Builder::new()
            .name("riffdb-control-store".to_owned())
            .spawn(move || {
                let exit = exit;
                while let Some(job) = queue.blocking_recv() {
                    // A job queued before an earlier one failed is dropped
                    // unrun; dropping it reports its own failure.
                    if exit.0.load(Ordering::SeqCst) {
                        drop(job);
                        continue;
                    }
                    if job(store.as_ref()).is_err() {
                        exit.0.store(true, Ordering::SeqCst);
                    }
                }
            })?;
        Ok(Self { jobs, failed })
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
    pub(crate) async fn submit(&self, job: StoreJob) -> io::Result<()> {
        self.ensure_running()?;
        self.jobs.send(job).await.map_err(|_| stopped())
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
