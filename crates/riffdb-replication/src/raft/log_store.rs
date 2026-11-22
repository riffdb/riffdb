//! OpenRaft log and vote storage over the control store port.
//!
//! Every call runs on the store thread, in order (`worker`). Every write is
//! durable before this adapter returns or before the flush callback reports
//! it (CPC-003). An append is submitted without waiting: the store thread
//! reports it through the callback once it is durable. The vote cell is
//! published on the store thread right after the vote is durable, before
//! `save_vote` returns and so before the library can send the vote reply
//! (annex 4.1).
//!
//! `save_committed` is also submitted without waiting (review N2): the core
//! awaits it inline, and queued behind a slow append it would tie the core to
//! the disk. FIFO order still lands it before any state-machine write that
//! `apply` queues afterwards, and the worker's sticky failure fails the next
//! store call if it errors.

use std::fmt;
use std::io;
use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

use openraft::storage::{IOFlushed, RaftLogStorage};
use openraft::{LogState, RaftLogReader};
use riffdb_storage_api::control_store::{
    MAX_CONTROL_BATCH_ENTRIES_V1, MAX_CONTROL_RETAINED_ENTRIES_V1,
};

use super::shared::Shared;
use super::types::{
    ControlConfig, Entry, LogId, Vote, entry_from_record, entry_to_record, io_error,
    log_id_from_record, log_id_to_record, vote_from_record, vote_to_record,
};
use super::worker::JobFailed;

/// An append's flush report that cannot be lost (review N1). OpenRaft's
/// callback has no `Drop`, so a job dropped unrun, by a store panic or after
/// an earlier failure, would leave the core waiting on that I/O forever with
/// admission still open; this guard reports the failure instead.
struct Flush(Option<IOFlushed<ControlConfig>>);

impl Flush {
    fn report(mut self, result: io::Result<()>) {
        if let Some(callback) = self.0.take() {
            callback.io_completed(result);
        }
    }
}

impl Drop for Flush {
    fn drop(&mut self) {
        if let Some(callback) = self.0.take() {
            callback.io_completed(Err(io::Error::other("control store worker stopped")));
        }
    }
}

#[derive(Clone)]
pub(crate) struct LogStore {
    pub(crate) shared: Arc<Shared>,
}

fn bounds<RB: RangeBounds<u64>>(range: &RB) -> Option<(u64, u64)> {
    let start = match range.start_bound() {
        Bound::Included(start) => *start,
        Bound::Excluded(start) => start.checked_add(1)?,
        Bound::Unbounded => 0,
    };
    let end = match range.end_bound() {
        Bound::Included(end) => end.checked_add(1)?,
        Bound::Excluded(end) => *end,
        Bound::Unbounded => u64::MAX,
    };
    Some((start, end))
}

impl RaftLogReader<ControlConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + fmt::Debug + Send>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, io::Error> {
        let Some((mut start, end)) = bounds(&range) else {
            return Ok(Vec::new());
        };
        let mut entries = Vec::new();
        // The retained log is bounded, so the loop is too.
        while start < end && (entries.len() as u64) <= MAX_CONTROL_RETAINED_ENTRIES_V1 {
            let batch = self
                .shared
                .worker
                .call(move |store| store.read_entries(start, end))
                .await?;
            let Some(last) = batch.last() else {
                break;
            };
            start = last.log_id.index.saturating_add(1);
            for record in &batch {
                entries.push(entry_from_record(record)?);
            }
        }
        Ok(entries)
    }

    async fn read_vote(&mut self) -> Result<Option<Vote>, io::Error> {
        Ok(self
            .shared
            .worker
            .call(|store| store.read_vote())
            .await?
            .map(vote_from_record))
    }
}

impl RaftLogStorage<ControlConfig> for LogStore {
    type LogReader = LogStore;

    async fn get_log_state(&mut self) -> Result<LogState<ControlConfig>, io::Error> {
        let state = self.shared.worker.call(|store| store.log_state()).await?;
        Ok(LogState {
            last_purged_log_id: state.last_purged.map(log_id_from_record),
            last_log_id: state.last.map(log_id_from_record),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> Result<(), io::Error> {
        let record = vote_to_record(vote);
        let shared = Arc::clone(&self.shared);
        self.shared
            .worker
            .call(move |store| {
                store.save_vote(&record)?;
                shared.vote_saved(record.term);
                Ok(())
            })
            .await
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> Result<(), io::Error> {
        let committed = committed.as_ref().map(log_id_to_record);
        self.shared
            .worker
            .submit(Box::new(move |store| {
                store.save_committed(committed).map_err(|_| JobFailed)
            }))
            .await
    }

    async fn read_committed(&mut self) -> Result<Option<LogId>, io::Error> {
        Ok(self
            .shared
            .worker
            .call(|store| store.read_committed())
            .await?
            .map(log_id_from_record))
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<ControlConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = Entry> + Send,
        I::IntoIter: Send,
    {
        let records = entries
            .into_iter()
            .map(|entry| entry_to_record(&entry))
            .collect::<io::Result<Vec<_>>>()?;
        let flush = Flush(Some(callback));
        self.shared
            .worker
            .submit(Box::new(move |store| {
                let result = records
                    .chunks(MAX_CONTROL_BATCH_ENTRIES_V1)
                    .try_for_each(|batch| store.append(batch))
                    .map_err(io_error);
                let outcome = if result.is_ok() {
                    Ok(())
                } else {
                    Err(JobFailed)
                };
                flush.report(result);
                outcome
            }))
            .await
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> Result<(), io::Error> {
        let last_kept = last_log_id.as_ref().map(log_id_to_record);
        self.shared
            .worker
            .call(move |store| store.truncate_after(last_kept))
            .await
    }

    async fn purge(&mut self, log_id: LogId) -> Result<(), io::Error> {
        let through = log_id_to_record(&log_id);
        self.shared
            .worker
            .call(move |store| store.purge_through(through))
            .await
    }
}
