//! Immediate stage-local write transactions for private online contract
//! migration stages (`ADR-0352`, `MIG-021`).

use super::*;

impl RedbOperationalPorts {
    pub(crate) fn is_source_mode(&self) -> bool {
        self.shared.open_mode.is_source()
    }

    /// Opens an immediate, stage-local write transaction on a private contract
    /// migration stage without allocating a `Changelog V3` transaction sequence
    /// or appending a `HISTORY` receipt (`ADR-0352`, `MIG-021`).
    pub(crate) fn begin_stage_local_write(&self) -> Result<StageLocalWriteAccess, StorageError> {
        self.begin_stage_local_write_with_durability(true)
    }

    /// Opens a stage-local write transaction on an unpublished private contract
    /// migration stage with caller-selected durability. Intermediate backfill
    /// batches on a private stage may commit with `durable = false`
    /// (`Durability::None`) between periodic durable checkpoints (`durable =
    /// true`); `redb`'s copy-on-write B-tree rolls back any unsynced suffix
    /// atomically to the last durable batch cursor on crash.
    pub(crate) fn begin_stage_local_write_with_durability(
        &self,
        durable: bool,
    ) -> Result<StageLocalWriteAccess, StorageError> {
        let lease = self.shared.mutation_gate.acquire()?;
        if self.shared.write_fenced.load(Ordering::Acquire) {
            return Err(self.shared.fenced_write_refusal());
        }
        if self.shared.open_mode.is_source() {
            self.shared.publish_pending_journal_prefix()?;
        }
        let mut transaction = self
            .shared
            .database
            .begin_write()
            .map_err(transaction_error)?;
        if durable {
            transaction
                .set_two_phase_commit(self.shared.application_commit_profile.uses_two_phase());
            transaction
                .set_durability(Durability::Immediate)
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        } else {
            transaction.set_two_phase_commit(false);
            transaction
                .set_durability(Durability::None)
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        }
        Ok(StageLocalWriteAccess {
            shared: Arc::clone(&self.shared),
            _lease: lease,
            transaction: Some(StageLocalWriteTransaction(transaction)),
        })
    }
}

/// Store-owned stage-local write transaction wrapper (`ADR-0352`, `MIG-021`).
pub(crate) struct StageLocalWriteTransaction(WriteTransaction);

impl StageLocalWriteTransaction {
    pub(crate) fn raw_write(&self) -> &WriteTransaction {
        &self.0
    }

    pub(crate) fn open_table<K: redb::Key + 'static, V: redb::Value + 'static>(
        &self,
        definition: TableDefinition<'_, K, V>,
    ) -> Result<redb::Table<'_, K, V>, redb::TableError> {
        self.0.open_table(definition)
    }

    pub(crate) fn read_checkpoint_roots(
        &self,
    ) -> Result<Option<riffdb_storage_api::ChangelogHistoryStateV3>, StorageError> {
        crate::changelog_v3_roots::read_checkpoint_roots_for_write(&self.0)
    }
}

/// Exclusive stage-local redb write transaction that commits without advancing
/// `NextChangelogTransaction` or writing `HISTORY` receipts (`ADR-0352`).
pub(crate) struct StageLocalWriteAccess {
    shared: Arc<SharedRedb>,
    _lease: ExclusiveLease,
    transaction: Option<StageLocalWriteTransaction>,
}

impl StageLocalWriteAccess {
    pub(crate) fn transaction(&self) -> Result<&StageLocalWriteTransaction, StorageError> {
        self.transaction
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
    }

    /// Aborts the transaction; nothing it staged becomes durable.
    pub(crate) fn abort(mut self) -> Result<(), StorageError> {
        if let Some(StageLocalWriteTransaction(transaction)) = self.transaction.take() {
            transaction.abort().map_err(precommit_storage_error)?;
        }
        Ok(())
    }

    pub(crate) fn commit_for(mut self, operation: RedbTestOperation) -> Result<(), StorageError> {
        let StageLocalWriteTransaction(transaction) = self
            .transaction
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        self.shared.before_test_commit(operation)?;
        if let Err(error) = self.shared.commit_with_source_footprint(
            transaction,
            crate::source_continuation::SourceContinuationFootprint::unknown(),
        ) {
            self.shared.fence_writes(error.capacity_refusal());
            return Err(error);
        }
        self.shared.after_test_commit(operation)?;
        self.shared.refresh_durable_read_frontier()
    }
}

impl RedbFollowerStore {
    pub(crate) fn into_follower_migration_stage_ports(self) -> RedbOperationalPorts {
        RedbOperationalPorts {
            shared: self.0.shared,
        }
    }
}

impl RedbFollowerApplier {
    /// Returns the configured filesystem `.redb` path of this follower applier (`MIG-023`).
    #[must_use]
    pub fn database_path(&self) -> &Path {
        &self.shared.path
    }
}
