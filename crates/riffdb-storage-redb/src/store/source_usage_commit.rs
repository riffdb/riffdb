//! Actual physical root publication and private Source usage custody.
#![cfg_attr(not(feature = "projection-source-driver"), allow(dead_code))]
use super::*;

#[cfg(not(test))]
static PROCESS_DURABLE_ROOT_PUBLICATION_FLOOR: AtomicU64 = AtomicU64::new(0);

enum SourceCommitCustody<'guard, 'engine> {
    SourceAbsent,
    Unaccounted(crate::source_usage_domain::SourceUsagePublication<'engine>),
    Prepared(crate::source_usage_domain::SourceUsagePhysicalCommitBorrow<'guard, 'engine>),
}
impl SourceCommitCustody<'_, '_> {
    fn require_for_shared(&self, shared: &SharedRedb) -> Result<(), StorageError> {
        match self {
            Self::SourceAbsent => Ok(()),
            Self::Unaccounted(publication) => publication.require_for_shared(shared),
            Self::Prepared(borrowed) => borrowed.require_for_shared(shared),
        }
    }
    #[cfg(feature = "test-fixtures")]
    fn source_changed(&self) -> bool {
        match self {
            Self::SourceAbsent => false,
            Self::Unaccounted(publication) => {
                // Retain the owned publication through the entire physical turn.
                let _ = publication;
                true
            }
            Self::Prepared(borrowed) => {
                let _ = borrowed;
                true
            }
        }
    }
}

impl SharedRedb {
    pub(crate) fn commit_with_source_footprint(
        &self,
        transaction: WriteTransaction,
        footprint: crate::source_continuation::SourceContinuationFootprint,
    ) -> Result<(), StorageError> {
        // Closed legacy/raw producer inventory: these writers do not mutate
        // Source44..47/114. Fresh retains its separately prepared exact guard.
        // Complete typed receipts/follower Source mutations use the distinct
        // method below; unknown continuation is not Source absence evidence.
        self.commit_with_source_usage_footprint(
            transaction,
            footprint,
            crate::source_usage_footprint::SourceUsageFootprint::fixed_source_absent(),
        )
    }

    pub(crate) fn commit_with_source_usage_footprint(
        &self,
        transaction: WriteTransaction,
        footprint: crate::source_continuation::SourceContinuationFootprint,
        source_usage: crate::source_usage_footprint::SourceUsageFootprint,
    ) -> Result<(), StorageError> {
        // Ordinary complete receipts retain the existing unaccounted fence.
        // The actual prepared producer uses its distinct typed seam below.
        let custody = if source_usage.changed() {
            SourceCommitCustody::Unaccounted(
                self.database
                    .source_usage_domain()
                    .begin_unaccounted_publication()?,
            )
        } else {
            SourceCommitCustody::SourceAbsent
        };
        self.commit_with_source_custody(transaction, footprint, custody)
    }

    pub(crate) fn commit_with_prepared_source_usage(
        &self,
        transaction: WriteTransaction,
        footprint: crate::source_continuation::SourceContinuationFootprint,
        prepared: crate::source_usage_domain::SourceUsagePhysicalCommitBorrow<'_, '_>,
    ) -> Result<(), StorageError> {
        prepared.require_for_shared(self)?;
        // The underlying prepared mutation remains owned by the native producer
        // through finish_publication, composite refresh and exact read-back.
        self.commit_with_source_custody(
            transaction,
            footprint,
            SourceCommitCustody::Prepared(prepared),
        )
    }

    fn commit_with_source_custody(
        &self,
        transaction: WriteTransaction,
        footprint: crate::source_continuation::SourceContinuationFootprint,
        custody: SourceCommitCustody<'_, '_>,
    ) -> Result<(), StorageError> {
        custody.require_for_shared(self)?;
        if !footprint.entities_untouched() {
            self.entity_mutation_tracker.invalidate_fail_closed();
        }
        // ADR-0420 Amendment 6: the deferred-rows map this thread staged for
        // this commit; installed with its root, dropped on any failure.
        let deferred = self.deferred_rows.take_staged()?;
        #[cfg(feature = "test-fixtures")]
        if custody.source_changed()
            && let Some(controller) = &self.test_controller
        {
            controller.checkpoint_test_pause(
                crate::hooks::RedbCheckpointTestPoint::BeforeSourceUsagePublication,
            );
        }
        // This binding preserves every owned guard/borrow through all exits.
        let _source_commit_custody = custody;
        if footprint.carries_hold_advance() {
            // `ADR-0413` Amendment 2 decision 4: one move, recorded for the
            // owner's rebase only when nothing else in the commit moved it.
            self.hold_advance_offers.move_epoch(
                &self.source_continuation_epoch,
                footprint.rebasable_hold_advance(),
            );
        } else if !footprint.is_append_only() {
            self.invalidate_source_continuation();
        }
        if self.durable_commit_epoch.load(Ordering::Acquire) == u64::MAX {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::SequenceExhausted));
        }
        let publication = self.durable_root_publication.load(Ordering::Acquire);
        if !publication.is_multiple_of(2) {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let base_publication = {
            #[cfg(not(test))]
            {
                publication.max(PROCESS_DURABLE_ROOT_PUBLICATION_FLOOR.load(Ordering::Acquire))
            }
            #[cfg(test)]
            {
                publication
            }
        };
        let Some(stable_successor) = base_publication.checked_add(2) else {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::SequenceExhausted));
        };
        let in_progress = stable_successor - 1;
        if self
            .durable_root_publication
            .compare_exchange(
                publication,
                in_progress,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        // A `test-fixtures` build may fail this commit as a full device
        // reports it (`ADR-0420` decision 8); no other build can.
        #[cfg(feature = "test-fixtures")]
        let injected = crate::capacity_fixture::exhausted_commit_error();
        #[cfg(not(feature = "test-fixtures"))]
        let injected: Option<redb::CommitError> = None;
        let committed = match injected {
            Some(full) => {
                drop(transaction.abort());
                Err(full)
            }
            None => transaction.commit(),
        };
        #[cfg(test)]
        if committed.is_ok()
            && let Some(controller) = &self.test_controller
        {
            controller.wait_after_engine_commit_before_root_publication();
        }
        let installed = match (&committed, deferred) {
            (Ok(()), Some(deferred)) => self.deferred_rows.install(deferred),
            _ => Ok(()),
        };
        let publication_wait = self.durable_root_publication_wait.lock();
        #[cfg(not(test))]
        PROCESS_DURABLE_ROOT_PUBLICATION_FLOOR.fetch_max(stable_successor, Ordering::AcqRel);
        self.durable_root_publication
            .store(stable_successor, Ordering::Release);
        self.durable_root_publication_changed.notify_all();
        let publication_wait_poisoned = match publication_wait {
            Ok(guard) => {
                drop(guard);
                false
            }
            Err(poisoned) => {
                drop(poisoned.into_inner());
                self.fence_writes(None);
                true
            }
        };
        if let Err(error) = committed {
            self.invalidate_source_continuation();
            let error = commit_error(error);
            self.fence_writes(error.capacity_refusal());
            return Err(error);
        }
        if publication_wait_poisoned || installed.is_err() {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::CommitStatusUnknown));
        }
        if self
            .durable_commit_epoch
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                current.checked_add(1)
            })
            .is_err()
        {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::SequenceExhausted));
        }
        Ok(())
    }
}

impl SharedRedb {
    /// Publishes `deferred` as the map of the current root under a fresh even
    /// epoch, with no engine commit: an open's re-derived suffix (ADR-0420
    /// Amendment 5 item 3). Every root captured earlier is retired by the
    /// epoch change, so none is read again without the map.
    pub(crate) fn publish_deferred_rows_without_commit(
        &self,
        deferred: crate::deferred_rows::Snapshot,
    ) -> Result<(), StorageError> {
        let publication = self.durable_root_publication.load(Ordering::Acquire);
        if !publication.is_multiple_of(2) {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        #[cfg(not(test))]
        let base_publication =
            publication.max(PROCESS_DURABLE_ROOT_PUBLICATION_FLOOR.load(Ordering::Acquire));
        #[cfg(test)]
        let base_publication = publication;
        let stable_successor = base_publication
            .checked_add(2)
            .ok_or_else(|| storage_error(StorageErrorKind::SequenceExhausted))?;
        self.durable_root_publication
            .compare_exchange(
                publication,
                stable_successor - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let installed = self.deferred_rows.install(deferred);
        let publication_wait = self.durable_root_publication_wait.lock();
        #[cfg(not(test))]
        PROCESS_DURABLE_ROOT_PUBLICATION_FLOOR.fetch_max(stable_successor, Ordering::AcqRel);
        self.durable_root_publication
            .store(stable_successor, Ordering::Release);
        self.durable_root_publication_changed.notify_all();
        if publication_wait.is_err() || installed.is_err() {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::CommitStatusUnknown));
        }
        drop(publication_wait);
        self.retire_current_read_root();
        Ok(())
    }
}

// Structural native fixture writes use the same exact retirement-aware Source
// grant. The gate itself stays private; no production admission API is widened.
#[cfg(test)]
impl SharedRedb {
    pub(crate) fn acquire_source_usage_fixture_lease(
        &self,
    ) -> Result<ExclusiveLease, StorageError> {
        if !self.is_source_mode() || self.write_fenced.load(Ordering::Acquire) {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        self.mutation_gate
            .acquire_source()?
            .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))
    }
}
