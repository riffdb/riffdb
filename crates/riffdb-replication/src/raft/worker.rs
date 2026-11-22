//! One dedicated OS thread owns the control store (review D3).
//!
//! OpenRaft awaits its storage calls inside the consensus core, so a store
//! commit made inline would stall the core, heartbeat replies and vote
//! requests included, for as long as the fsync takes. Every store call is
//! instead queued, in order, to the `riffdb-control-store` thread. The queue
//! is a bounded FIFO, so the vote and append order the library's I/O ids
//! require is kept, and a full queue makes the submitting task wait rather
//! than block a runtime worker.

use std::io;
use std::sync::Arc;

use riffdb_storage_api::StorageError;
use riffdb_storage_api::control_store::ControlStorePort;
use tokio::sync::{mpsc, oneshot};

use super::types::io_error;

/// Store calls queued ahead of the worker.
pub(crate) const STORE_QUEUE_DEPTH: usize = 64;

pub(crate) type StoreJob = Box<dyn FnOnce(&dyn ControlStorePort) + Send>;

pub(crate) struct StoreWorker {
    jobs: mpsc::Sender<StoreJob>,
}

fn stopped() -> io::Error {
    io::Error::other("control store worker stopped")
}

impl StoreWorker {
    /// Starts the thread. It ends, dropping the store, once every handle to
    /// the queue is gone; a panicking call ends it, and every later call
    /// fails, which the library treats as fatal.
    pub(crate) fn spawn(store: Arc<dyn ControlStorePort>) -> io::Result<Self> {
        let (jobs, mut queue) = mpsc::channel::<StoreJob>(STORE_QUEUE_DEPTH);
        std::thread::Builder::new()
            .name("riffdb-control-store".to_owned())
            .spawn(move || {
                while let Some(job) = queue.blocking_recv() {
                    job(store.as_ref());
                }
            })?;
        Ok(Self { jobs })
    }

    /// Queues `job` without waiting for it to run.
    pub(crate) async fn submit(&self, job: StoreJob) -> io::Result<()> {
        self.jobs.send(job).await.map_err(|_| stopped())
    }

    /// Queues `operation` and waits for its result.
    pub(crate) async fn call<T, F>(&self, operation: F) -> io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&dyn ControlStorePort) -> Result<T, StorageError> + Send + 'static,
    {
        let (reply, answer) = oneshot::channel();
        self.submit(Box::new(move |store| {
            let _ = reply.send(operation(store));
        }))
        .await?;
        answer.await.map_err(|_| stopped())?.map_err(io_error)
    }
}
