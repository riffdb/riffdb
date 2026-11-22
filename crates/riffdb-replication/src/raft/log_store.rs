//! OpenRaft log and vote storage over the control store port.
//!
//! Every write is durable in the port before this adapter returns or invokes
//! the flush callback (CPC-003). The vote cell is published inside
//! `save_vote`, after the vote is durable and before the library can send the
//! vote reply (annex 4.1).

use std::fmt;
use std::io;
use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

use openraft::storage::{IOFlushed, RaftLogStorage};
use openraft::{LogState, RaftLogReader};
use riffdb_storage_api::control_store::MAX_CONTROL_RETAINED_ENTRIES_V1;

use super::shared::Shared;
use super::types::{
    ControlConfig, Entry, LogId, Vote, entry_from_record, entry_to_record, io_error,
    log_id_from_record, log_id_to_record, vote_from_record, vote_to_record,
};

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
                .store
                .read_entries(start, end)
                .map_err(io_error)?;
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
            .store
            .read_vote()
            .map_err(io_error)?
            .map(vote_from_record))
    }
}

impl RaftLogStorage<ControlConfig> for LogStore {
    type LogReader = LogStore;

    async fn get_log_state(&mut self) -> Result<LogState<ControlConfig>, io::Error> {
        let state = self.shared.store.log_state().map_err(io_error)?;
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
        self.shared.store.save_vote(&record).map_err(io_error)?;
        self.shared.vote_saved(record.term);
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> Result<(), io::Error> {
        self.shared
            .store
            .save_committed(committed.as_ref().map(log_id_to_record))
            .map_err(io_error)
    }

    async fn read_committed(&mut self) -> Result<Option<LogId>, io::Error> {
        Ok(self
            .shared
            .store
            .read_committed()
            .map_err(io_error)?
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
        for batch in records.chunks(riffdb_storage_api::control_store::MAX_CONTROL_BATCH_ENTRIES_V1)
        {
            self.shared.store.append(batch).map_err(io_error)?;
        }
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> Result<(), io::Error> {
        self.shared
            .store
            .truncate_after(last_log_id.as_ref().map(log_id_to_record))
            .map_err(io_error)
    }

    async fn purge(&mut self, log_id: LogId) -> Result<(), io::Error> {
        self.shared
            .store
            .purge_through(log_id_to_record(&log_id))
            .map_err(io_error)
    }
}
