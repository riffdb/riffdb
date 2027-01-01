//! ADR-0420 Amendments 5 to 7: the fold of a direct commit's deferred rows
//! and a Standard checkpoint's locator rows, and their re-derivation when a
//! store opens.

use super::*;
use crate::deferred_rows::{DeferredTable, RunBuilder, Snapshot};

#[cfg(test)]
thread_local! {
    /// Opens on this thread start no background fold; a deterministic test
    /// folds explicitly.
    pub(crate) static SUPPRESS_BACKGROUND_FOLD: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

impl SharedRedb {
    /// Folds the oldest runs of the published map, at most one batch, into
    /// redb in one transaction that advances the `META` fold watermark, and
    /// publishes the map without them with its root (Amendment 5 item 2).
    /// Returns whether anything was folded.
    pub(crate) fn fold_deferred_rows_once(&self) -> Result<bool, StorageError> {
        let _lease = self.mutation_gate.acquire()?;
        self.fold_deferred_rows_once_under_lease()
    }

    /// As [`Self::fold_deferred_rows_once`] for a caller that holds the
    /// mutation lease.
    pub(crate) fn fold_deferred_rows_once_under_lease(&self) -> Result<bool, StorageError> {
        if self.write_fenced.load(Ordering::Acquire) {
            return Err(self.fenced_write_refusal());
        }
        // Under the lease the published map is the current root's.
        let published = self.deferred_rows.current()?;
        let Some(plan) = published.fold_plan(self.deferred_rows.limits.fold_batch_entries()) else {
            return Ok(false);
        };
        let mut transaction = self.database.begin_write().map_err(transaction_error)?;
        transaction.set_two_phase_commit(self.application_commit_profile.uses_two_phase());
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if let Err(error) = crate::deferred_rows::apply_changes(&transaction, &plan.changes)
            .and_then(|()| crate::deferred_rows::write_watermark(&transaction, plan.watermark))
        {
            drop(transaction.abort());
            if error.kind() == StorageErrorKind::CorruptData {
                self.fence_writes(None);
            }
            return Err(error);
        }
        self.deferred_rows.stage(plan.remaining)?;
        let committed = self.commit_with_source_footprint(
            transaction,
            crate::source_continuation::SourceContinuationFootprint::unknown()
                .with_already_published_entities(),
        );
        let unconsumed = self.deferred_rows.take_staged();
        committed?;
        if unconsumed?.is_some() {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        self.deferred_rows.note_fold(plan.committed_entries);
        if let Err(error) = self.refresh_durable_read_frontier() {
            self.fence_writes(error.capacity_refusal());
            return Err(error);
        }
        Ok(true)
    }

    /// Folds every deferred row (a graceful close, or a handle that does not
    /// defer). Bounded: the map never exceeds the writer-wait trigger.
    pub(crate) fn fold_all_deferred_rows(&self) -> Result<(), StorageError> {
        while self.fold_deferred_rows_once()? {}
        Ok(())
    }

    /// As [`Self::fold_all_deferred_rows`] under the caller's mutation lease.
    pub(crate) fn fold_all_deferred_rows_under_lease(&self) -> Result<(), StorageError> {
        while self.fold_deferred_rows_once_under_lease()? {}
        Ok(())
    }

    /// Folds deferred rows through `through` on a Standard source handle while
    /// holding the mutation lease and with no async checkpoint in flight or
    /// unpublished journal prefix pending, rebasing any active composite
    /// publication onto the folded checkpoint root.
    pub(crate) fn fold_standard_deferred_through(
        self: &Arc<Self>,
        through: u64,
    ) -> Result<bool, StorageError> {
        if self.write_fenced.load(Ordering::Acquire) {
            return Err(self.fenced_write_refusal());
        }
        if self.deferred_rows.enabled() || !self.deferred_rows.checkpoints_defer() {
            return Ok(false);
        }
        if self.async_checkpoint_in_flight()? {
            return Ok(false);
        }
        let published = self.deferred_rows.current()?;
        if published.is_empty() || published.watermark().is_none_or(|w| w >= through) {
            return Ok(false);
        }
        let entries_before = published.entries();
        let mut stage = crate::deferred_rows::Stage::new(published, &self.deferred_rows.limits);
        let mut transaction = self.database.begin_write().map_err(transaction_error)?;
        transaction.set_two_phase_commit(self.application_commit_profile.uses_two_phase());
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if let Err(error) = stage.fold_through(&transaction, through) {
            drop(transaction.abort());
            if error.kind() == StorageErrorKind::CorruptData {
                self.fence_writes(None);
            }
            return Err(error);
        }
        let entries_after = stage.base_entries();
        let Some(snapshot) = stage.finish() else {
            drop(transaction.abort());
            return Ok(false);
        };
        self.deferred_rows.stage(snapshot)?;
        let committed = self.commit_with_source_footprint(
            transaction,
            crate::source_continuation::SourceContinuationFootprint::unknown()
                .with_already_published_entities(),
        );
        let unconsumed = self.deferred_rows.take_staged();
        committed?;
        if unconsumed?.is_some() {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        self.deferred_rows
            .note_fold(entries_before.saturating_sub(entries_after));
        let root = self.capture_checkpoint_root()?;
        let current = self
            .composite_publication
            .read()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?
            .as_ref()
            .map(crate::composite_view::RedbCompositePublication::capture)
            .transpose()?;
        if let Some(current) = current {
            let successor = riffdb_types::OwnedCapacitySharedV1::new(
                current.with_folded_checkpoint_root(root.clone())?,
            );
            let mut private = self
                .private_composite_frontier
                .lock()
                .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?;
            if private
                .as_ref()
                .is_none_or(|private| !private.same_allocation(&current))
            {
                self.fence_writes(None);
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            let publication = self
                .composite_publication
                .read()
                .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?;
            publication
                .as_ref()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
                .publish_rebased(&current, successor.clone())?;
            *private = Some(successor);
        }
        let mut frontier = self
            .durable_read_frontier
            .write()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?;
        if frontier.is_some() {
            *frontier = Some(root);
        }
        Ok(true)
    }

    /// Amendment 5 item 3: derives the rows of every segment and standalone
    /// intent past the fold watermark into the map, from `COMMITS`, `OUTBOX`
    /// and the current `OUTBOX_STATUS`. The suffix is bounded by the fold's
    /// writer-wait trigger, so this does no history-proportional work.
    pub(crate) fn recover_deferred_rows(&self) -> Result<(), StorageError> {
        let read = self.database.begin_read().map_err(transaction_error)?;
        let meta = match read.open_table(META) {
            Ok(meta) => meta,
            // An uninitialized store has deferred nothing.
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(()),
            Err(error) => return Err(table_error(error)),
        };
        let Some(watermark) = crate::deferred_rows::read_watermark(&meta)? else {
            return Ok(());
        };
        drop(meta);
        let Some(first) = watermark.checked_add(1).and_then(CommitSequence::new) else {
            return Ok(());
        };
        let max_run = self.deferred_rows.limits.max_run_entries();
        let commits = read.open_table(COMMITS).map_err(table_error)?;
        let statuses = read.open_table(OUTBOX_STATUS).map_err(table_error)?;
        let pending = |run: &mut RunBuilder, event_key: &[u8]| -> Result<(), StorageError> {
            let status = statuses.get(event_key).map_err(precommit_storage_error)?;
            if let Some(state) =
                crate::outbox_pending::state_for_status(status.as_ref().map(|row| row.value()))?
            {
                run.put_arc(
                    DeferredTable::OutboxPending,
                    crate::outbox_pending::encode_arc_key(state, event_key),
                    &crate::outbox_pending::VALUE,
                )?;
            }
            Ok(())
        };
        let mut snapshot = Snapshot::default().with_watermark(Some(watermark));
        let mut run = RunBuilder::default();
        let mut run_rows = 0_usize;
        let start = crate::keys::encode_application_sequence_key(first);
        for entry in commits
            .range(start.as_slice()..)
            .map_err(precommit_storage_error)?
        {
            let (_, value) = entry.map_err(precommit_storage_error)?;
            let resolved = crate::history_stub::resolve_commits_value(value.value())?;
            let Some(segment) = crate::command_locators::decode_commits_segment(&resolved)? else {
                continue;
            };
            let rows = crate::command_locators::segment_rows(&segment)?;
            let pending_kind = crate::command_locators::kind_tag(
                riffdb_storage_api::CommandDerivedIndexKindV1::PendingOutbox,
            );
            run.reserve(DeferredTable::CommandLocators, rows.len());
            for (key, value) in &rows {
                run.put_arc(DeferredTable::CommandLocators, Arc::clone(key), value)?;
                if key.first() == Some(&pending_kind) {
                    pending(&mut run, &key[1..])?;
                }
            }
            run.note_segment(segment.last_commit_sequence().get());
            run_rows = run_rows.saturating_add(rows.len().saturating_mul(2));
            if run_rows >= max_run / 2 {
                snapshot = snapshot.with_run(std::mem::take(&mut run).finish(), max_run);
                run_rows = 0;
            }
        }
        let intents = read
            .open_table(crate::layout::OUTBOX)
            .map_err(table_error)?;
        let lower = crate::keys::encode_event_key(riffdb_types::EventId::new(first, 0));
        for entry in intents
            .range(lower.as_slice()..)
            .map_err(precommit_storage_error)?
        {
            let (key, _) = entry.map_err(precommit_storage_error)?;
            pending(&mut run, key.value())?;
        }
        snapshot = snapshot.with_run(run.finish(), max_run);
        drop((commits, statuses, intents, read));
        self.publish_deferred_rows_without_commit(snapshot)?;
        self.refresh_durable_read_frontier()
    }

    /// Opens the deferred-rows lifecycle of this handle: re-derives the
    /// suffix, then a Hardened source handle defers and folds in the
    /// background, a Standard source handle's checkpoints defer and fold
    /// (Amendment 7), a private validation handle
    /// only reads, and any other handle (offline, follower) folds the suffix
    /// now, since its writers write rows in their own transactions.
    pub(crate) fn open_deferred_rows(self: &Arc<Self>) -> Result<(), StorageError> {
        if self.is_source_mode() && self.application_commit_profile != RedbCommitProfile::Hardened {
            self.deferred_rows.limits.use_standard();
        }
        self.recover_deferred_rows()?;
        // A private validation handle never writes: it reads the map.
        if self.open_mode.is_private_validation() {
            return Ok(());
        }
        if !self.is_source_mode() {
            return self.fold_all_deferred_rows();
        }
        // Amendment 7: a Standard checkpoint folds the map in its own
        // transaction, so no fold thread commits beside the checkpoint's.
        if self.application_commit_profile != RedbCommitProfile::Hardened {
            self.deferred_rows.defer_checkpoints();
            return Ok(());
        }
        self.deferred_rows.enable();
        #[cfg(test)]
        if SUPPRESS_BACKGROUND_FOLD.with(std::cell::Cell::get) {
            return Ok(());
        }
        crate::deferred_rows::spawn_fold_thread(self)?;
        // A recovered suffix past the start trigger folds now.
        if self.deferred_rows.needs_fold()? {
            self.deferred_rows.request_fold();
        }
        Ok(())
    }
}
