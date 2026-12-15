//! Same-process materialization of already validated journal checkpoint batches.
//! Receipt integration must retain this existing single durable transaction and
//! its exact retained mutation proofs; it must not reconstruct from latest rows.

use redb::{Durability, ReadableTable};
use riffdb_storage_api::{
    AuthoritativeNamespaceV1 as N, AuthoritativeTransactionBindingV3, ChangelogAttributionV3,
    CompositeTableV1, StorageError, StorageErrorKind,
};
use riffdb_types::DualFrontier;

use super::{JournalCheckpointBatch, SharedRedb, journal_io_error};
use crate::changelog_v3_write::{PreparedHistoryAdvance, value_error};
use crate::error::{storage_error, transaction_error};

#[cfg(test)]
#[path = "store_journal_checkpoint_tests.rs"]
mod tests;

impl SharedRedb {
    pub(super) fn materialize_checkpoint_batch(
        &self,
        batch: &JournalCheckpointBatch,
    ) -> Result<(), StorageError> {
        #[cfg(feature = "test-fixtures")]
        if let Some(controller) = &self.test_controller {
            controller.checkpoint_test_pause(
                crate::hooks::RedbCheckpointTestPoint::BeforeMaterialization,
            );
        }
        self.register_history_resolver(batch.database_id);
        let mut transaction = self.database.begin_write().map_err(transaction_error)?;
        transaction.set_two_phase_commit(true);
        transaction.set_quick_repair(true);
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let v3 = crate::changelog_v3_journal::has_write_recovery_roots(&transaction)?;
        let mut footprint = if v3 {
            crate::source_continuation::SourceContinuationFootprint::fresh()
        } else {
            crate::source_continuation::SourceContinuationFootprint::unknown()
        };
        let mut last_sequence = batch.checkpoint_sequence;
        let mut last_administration_sequence = batch.checkpoint_administration_sequence;
        let mut last_hash = batch.checkpoint_hash;
        let mut transition_count = 0_usize;
        let mut command_count = 0_usize;
        let mut audit_count = 0_usize;
        let mut encoded_bytes = 0_usize;
        // Segments written with the writer's rows and decoded ones (Amendment 3).
        let mut segment_rows_by_source = [0_usize; 2];
        // ADR-0420 decision 2: the batch's segment locator rows, inserted in
        // key order once per batch rather than segment by segment, or, on a
        // deferring Standard store, staged in the map for the fold
        // (Amendment 7 item 1).
        let mut locator_rows = Vec::new();
        let mut direct_locator_tail = batch.checkpoint_sequence;
        let mut deferral = self.checkpoint_deferral(&transaction)?;
        // The batch is one redb transaction: no state between two of its frames
        // is durable or visible. The physical roots, including the terminal
        // receipt the history index resolves, are therefore validated in full
        // once before the first frame and once after the last. Between them the
        // history state is the successor the previous frame staged here, and
        // `prepare_chained` re-checks every stored root row against it.
        let mut chain = if v3 {
            Some(
                crate::changelog_v3_roots::read_checkpoint_roots_for_write(&transaction)?
                    .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?,
            )
        } else {
            None
        };
        for frame in &batch.frames {
            let source_proof = frame.source_reclamation.as_deref();
            if (frame.encoded.kind() == crate::journal::JournalFrameKind::SourceReclamation)
                != source_proof.is_some()
            {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            let mut source_successor = None;
            if frame.database_id != batch.database_id
                || frame.predecessor_sequence != last_sequence
                || frame.predecessor_administration_sequence != last_administration_sequence
                || frame.previous_hash != last_hash
                || frame.encoded.frame_hash() != frame.frame_hash
                || frame.encoded.transition_count() != frame.transition_count
                || frame.encoded.command_count() != frame.command_count
                || frame.encoded.audit_count() != frame.audit_count
                || frame.encoded.covered_sequence() != frame.covered_sequence
                || frame.encoded.covered_administration_sequence()
                    != frame.covered_administration_sequence
            {
                let _ = transaction.abort();
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            let advance = if let Some(history) = chain {
                let binding = AuthoritativeTransactionBindingV3 {
                    database_id: frame.database_id,
                    history_incarnation: history.lineage().history_incarnation(),
                    predecessor: Some(history.tail().sequence()),
                    sequence: history
                        .expected_allocator()
                        .allocate_one()
                        .map_err(value_error)?
                        .0,
                    predecessor_frontier: DualFrontier::new(
                        frame.predecessor_sequence,
                        frame.predecessor_administration_sequence,
                    ),
                    covered_frontier: DualFrontier::new(
                        frame.covered_sequence,
                        frame.covered_administration_sequence,
                    ),
                    prior_history_hash: history.tail().history_hash(),
                };
                let source = match frame.encoded.kind() {
                    crate::journal::JournalFrameKind::Command => {
                        ChangelogAttributionV3::JournaledApplicationGroup
                    }
                    crate::journal::JournalFrameKind::ServiceAudit => {
                        ChangelogAttributionV3::JournaledServiceAudit
                    }
                    crate::journal::JournalFrameKind::SourceReclamation => {
                        riffdb_storage_api::ChangelogAttributionV3::HistoryReclamation
                    }
                    crate::journal::JournalFrameKind::SagaTransition => {
                        ChangelogAttributionV3::ApplicationInstallationCampaign
                    }
                    crate::journal::JournalFrameKind::OutboxTransition => {
                        ChangelogAttributionV3::OutboxTransition
                    }
                    crate::journal::JournalFrameKind::EventConsumerTransition => {
                        ChangelogAttributionV3::EventConsumerTransition
                    }
                    crate::journal::JournalFrameKind::RetentionPrune => {
                        ChangelogAttributionV3::RetentionPrune
                    }
                    crate::journal::JournalFrameKind::ReceivedReceipts => {
                        return Err(storage_error(StorageErrorKind::CorruptData));
                    }
                };
                if frame.changelog_binding != Some(binding) {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                if let Some(proof) = source_proof {
                    crate::changelog_source_reclamation_journal::verify(&transaction, proof)?;
                    // Submission invalidated the old epoch. Materialization installs
                    // this same acknowledged cut, not another source publication.
                }
                let advance = if frame.encoded.records_changelog() {
                    let summary =
                        crate::changelog_v3::summary_from_validated_mutations_for_catalog(
                            binding,
                            source,
                            &frame.mutations,
                            history.lineage().catalog_digest(),
                        )
                        .map_err(value_error)?;
                    PreparedHistoryAdvance::prepare_chained_summary(
                        &transaction,
                        history,
                        &summary,
                    )?
                } else {
                    let receipt =
                        crate::changelog_v3::receipt_from_validated_mutations_for_catalog(
                            binding,
                            source,
                            &frame.mutations,
                            history.lineage().catalog_digest(),
                        )
                        .map_err(value_error)?;
                    PreparedHistoryAdvance::prepare_chained(&transaction, history, &receipt)?
                };
                if source_proof.is_some() {
                    source_successor = Some(advance.successor());
                }
                Some(advance)
            } else {
                if frame.changelog_binding.is_some() {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                None
            };
            footprint.combine(
                crate::source_continuation::SourceContinuationFootprint::composite_checked(
                    last_administration_sequence,
                    &frame.mutations,
                    |mutation| {
                        let table = transaction
                            .open_table(crate::layout::AUDIT)
                            .map_err(crate::error::table_error)?;
                        Ok(table
                            .get(mutation.key())
                            .map_err(crate::error::precommit_storage_error)?
                            .map(|row| row.value().to_vec()))
                    },
                    |sequence| {
                        let table = transaction
                            .open_table(crate::layout::COMMITS)
                            .map_err(crate::error::table_error)?;
                        let key = crate::keys::encode_application_sequence_key(sequence);
                        let mut rows = table
                            .range((
                                std::ops::Bound::Unbounded,
                                std::ops::Bound::Included(key.as_slice()),
                            ))
                            .map_err(crate::error::precommit_storage_error)?;
                        rows.next_back()
                            .transpose()
                            .map_err(crate::error::precommit_storage_error)
                            .map(|row| {
                                row.map(|(key, value)| {
                                    (key.value().to_vec(), value.value().to_vec())
                                })
                            })
                    },
                )?,
            );
            for (index, mutation) in frame.mutations.iter().enumerate() {
                if mutation.table() == CompositeTableV1::Meta
                    && Some(mutation.key())
                        == N::NextChangelogTransaction
                            .metadata_key()
                            .map(str::as_bytes)
                {
                    if advance.is_none() {
                        return Err(storage_error(StorageErrorKind::CorruptData));
                    }
                    // The shared receipt fold proved this one checked allocation.
                    // Only the non-recursive history writer may stage it.
                    continue;
                }
                // A command segment is written as a history stub naming the
                // retained frame (ADR-0263 Amendment 3); every other row as is.
                if let Some((stub, staged_rows)) = segment_stub(frame, index, mutation)? {
                    // ADR-0420 decision 2: the segment's locator rows are
                    // written in this transaction. A segment this writer
                    // built carries the rows it derived from its manifest;
                    // any other is decoded from the frame's canonical bytes.
                    segment_rows_by_source[usize::from(staged_rows.is_none())] += 1;
                    let rows = match staged_rows {
                        Some(rows) => crate::journal::SegmentRowsSource::Derived(rows),
                        None => crate::journal::SegmentRowsSource::Canonical(
                            mutation
                                .value()
                                .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?,
                        ),
                    };
                    crate::journal::apply_commits_stub_buffering_rows(
                        &transaction,
                        mutation.key(),
                        &stub,
                        rows,
                        &mut locator_rows,
                    )
                    .map_err(journal_io_error)?;
                } else {
                    // A mutation of the locator table itself (a prune's
                    // explicit deletes) sees every row staged before it.
                    // Under deferral every earlier row is folded first, so
                    // the mutation meets no row the map still holds
                    // (Amendment 5 item 4).
                    if mutation.table() == CompositeTableV1::CommandLocators {
                        if let Some(stage) = deferral.as_mut() {
                            stage.fold_through(&transaction, u64::MAX)?;
                        }
                        if !locator_rows.is_empty() {
                            insert_sorted_locator_rows(&transaction, &mut locator_rows)?;
                            direct_locator_tail = last_sequence;
                        }
                        if let (Some(stage), Some(covered)) = (deferral.as_mut(), last_sequence)
                            && stage.watermark().is_some_and(|w| w < covered.get())
                        {
                            stage.advance_to(&transaction, covered.get())?;
                        }
                    }
                    crate::journal::apply_validated_composite_mutation(&transaction, mutation)
                        .map_err(journal_io_error)?;
                }
            }
            if let Some(advance) = advance {
                chain = Some(advance.successor());
                if frame.encoded.records_changelog() {
                    let stub = frame_locator(frame).receipt_stub()?;
                    advance.stage_within_batch(&transaction, Some(&stub))?;
                } else {
                    // Only a frame that records its binding can re-derive its
                    // receipt, so any other keeps the receipt bytes.
                    advance.stage_within_batch(&transaction, None)?;
                }
            }
            if let Some(proof) = source_proof {
                let successor =
                    source_successor.ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
                crate::changelog_source_reclamation_journal::stage(&transaction, proof, successor)?;
                // A source cut changes the retained floor as well as advancing
                // the receipt. Carry that exact staged state into the next
                // frame, retaining the cut's complete physical root validation.
                let retained = successor
                    .with_minimum_resume(
                        proof.retained().minimum_resume(),
                        proof.retained().minimum_resume_epoch(),
                    )
                    .map_err(value_error)?;
                if crate::changelog_v3_roots::read_checkpoint_roots_for_write(&transaction)?
                    != Some(retained)
                {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                chain = Some(retained);
            }
            transition_count = transition_count
                .checked_add(usize::from(frame.transition_count))
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            command_count = command_count
                .checked_add(usize::from(frame.command_count))
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            audit_count = audit_count
                .checked_add(usize::from(frame.audit_count))
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            encoded_bytes = encoded_bytes
                .checked_add(frame.encoded.as_bytes().len())
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            last_sequence = frame.covered_sequence;
            last_administration_sequence = frame.covered_administration_sequence;
            last_hash = frame.frame_hash;
        }
        match deferral.as_mut() {
            // Amendment 7 item 2: at the start bound or byte trigger the map
            // folds in this transaction with this batch's rows, all sorted,
            // and the watermark covers the batch.
            Some(stage)
                if !locator_rows.is_empty()
                    && (stage.base_entries().saturating_add(locator_rows.len())
                        >= self.deferred_rows.limits.fold_start_entries()
                        || stage.base_bytes().saturating_add(
                            crate::deferred_rows::locator_rows_accounted_bytes(&locator_rows),
                        ) >= self.deferred_rows.limits.writer_wait_bytes()) =>
            {
                stage.fold_through(&transaction, u64::MAX)?;
                insert_sorted_locator_rows(&transaction, &mut locator_rows)?;
                let last = batch
                    .last_sequence
                    .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
                stage.advance_to(&transaction, last.get())?;
            }
            Some(stage) if !locator_rows.is_empty() => stage_locator_rows(
                &transaction,
                stage,
                direct_locator_tail,
                batch.last_sequence,
                &locator_rows,
            )?,
            Some(stage) => {
                insert_sorted_locator_rows(&transaction, &mut locator_rows)?;
                if stage.base_entries() == 0
                    && let Some(last) = batch.last_sequence
                    && stage.watermark().is_some_and(|w| w < last.get())
                {
                    stage.advance_to(&transaction, last.get())?;
                }
            }
            None => insert_sorted_locator_rows(&transaction, &mut locator_rows)?,
        }
        if last_sequence != batch.last_sequence
            || last_administration_sequence != batch.last_administration_sequence
            || last_hash != batch.last_hash
            || transition_count != batch.transition_count
            || command_count != batch.command_count
            || audit_count != batch.audit_count
            || encoded_bytes != batch.encoded_bytes
        {
            let _ = transaction.abort();
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        // Bind the actual physical post-images of the whole batch, including
        // the terminal receipt resolved through the history index.
        if v3 && crate::changelog_v3_roots::read_checkpoint_roots_for_write(&transaction)? != chain
        {
            let _ = transaction.abort();
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        // ADR-0413 Amendment 2: this transaction already materializes the
        // suffix, so it carries the due follower hold advances after its last
        // frame. A hold row is retained history, not an append: its commit
        // moves the qualification epoch once.
        let carried = if v3 {
            self.stage_carried_hold_advances(&transaction)?
        } else {
            crate::store::CarriedHoldAdvances::none()
        };
        footprint.combine(self.carried_hold_footprint(&carried));
        if let Some(max_seq) = batch.last_sequence
            && let Err(error) = crate::derived::checkpoint::flush_shared_to_primary_write(
                self,
                &transaction,
                max_seq,
                false,
            )
        {
            let _ = transaction.abort();
            return Err(error);
        }
        #[cfg(test)]
        crate::changelog_v3_journal::recovery_crash_edge("checkpoint-staged");
        #[cfg(feature = "test-fixtures")]
        if let Some(controller) = &self.test_controller {
            controller.checkpoint_test_pause(
                crate::hooks::RedbCheckpointTestPoint::BeforeCheckpointCommit,
            );
            controller.before_commit(crate::hooks::RedbTestOperation::JournalCheckpoint)?;
        }
        // This changes backend write selection only. redb still finalizes all
        // checksums and performs every growth and final Immediate sync.
        let _rewrite = self
            .checkpoint_rewrite
            .enter()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        crate::journal::transition_kill::reach_checkpoint(
            crate::journal::transition_kill::TransitionKillStep::DuringCheckpointCommit,
            batch.frames.iter().map(|frame| frame.frame_hash),
        );
        #[cfg(feature = "test-fixtures")]
        let fused_consumer_epoch_before = batch
            .frames
            .iter()
            .any(|frame| {
                frame.encoded.kind() == crate::journal::JournalFrameKind::EventConsumerTransition
                    && frame.audit_count == 2
            })
            .then(|| {
                self.source_continuation_epoch
                    .load(std::sync::atomic::Ordering::Acquire)
            });
        // The map this batch changed is installed only with its root
        // (Amendment 6 item 1); none outlives the commit.
        if let Some(snapshot) = deferral.and_then(crate::deferred_rows::Stage::finish) {
            self.deferred_rows.stage(snapshot)?;
        }
        let committed = self.commit_with_source_footprint(transaction, footprint);
        let unconsumed = self.deferred_rows.take_staged();
        committed?;
        if unconsumed?.is_some() {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        #[cfg(feature = "test-fixtures")]
        if let Some(epoch_before) = fused_consumer_epoch_before
            && !footprint.carries_hold_advance()
            && self
                .source_continuation_epoch
                .load(std::sync::atomic::Ordering::Acquire)
                != epoch_before
        {
            crate::store::changelog_source_control::transaction::qualification_evidence::observe_fused_consumer_materialization_epoch_move();
        }
        crate::journal::transition_kill::reach_checkpoint(
            crate::journal::transition_kill::TransitionKillStep::AfterCheckpointCommit,
            batch.frames.iter().map(|frame| frame.frame_hash),
        );
        for outcome in carried.committed_now(&self.hold_advance_offers) {
            crate::source_turn_evidence::hold_advance(&outcome.hold, "checkpoint");
        }
        crate::derivation_evidence::checkpoint_segments(
            segment_rows_by_source[0],
            segment_rows_by_source[1],
        );
        #[cfg(test)]
        crate::changelog_v3_journal::recovery_crash_edge("checkpoint-committed");
        Ok(())
    }

    pub(crate) fn pin_online_backup_checkpoint_root(
        self: &std::sync::Arc<Self>,
    ) -> Result<
        (
            std::path::PathBuf,
            crate::checkpoint_root::CheckpointRootOwner,
        ),
        StorageError,
    > {
        let _lease = self.mutation_gate.acquire()?;
        if self.write_fenced.load(std::sync::atomic::Ordering::Acquire) {
            return Err(self.fenced_write_refusal());
        }
        self.publish_pending_journal_prefix()?;
        self.checkpoint_published_journal_suffix_for_barrier()?;
        let root = self.capture_checkpoint_root()?;
        Ok((self.path.clone(), root))
    }
}

/// A segment's history stub, with the locator rows its writer derived when
/// this process staged it.
type SegmentStub<'frame> = (
    Vec<u8>,
    Option<&'frame [crate::command_locators::LocatorRow]>,
);

/// The history stub for a command segment the frame inserts, with the
/// locator rows its writer derived when this process staged it, or `None` for
/// any other mutation (and for a COMMITS change that is not a fresh insert,
/// which keeps its exact bytes).
fn segment_stub<'frame>(
    frame: &'frame super::ValidatedCheckpointFrame,
    index: usize,
    mutation: &riffdb_storage_api::CompositeMutationV1,
) -> Result<Option<SegmentStub<'frame>>, StorageError> {
    let (riffdb_storage_api::CompositeTableV1::Commits, Some(value), None) =
        (mutation.table(), mutation.value(), mutation.expected_hash())
    else {
        return Ok(None);
    };
    // The writer recorded the summary of each segment it built; any other
    // fresh COMMITS value is decoded to learn whether it is one.
    match frame
        .segment_summaries
        .iter()
        .find(|(staged, _, _)| *staged == index)
    {
        Some((_, summary, rows)) => {
            // A summary names its segment by the COMMITS key it is stored under.
            if summary
                .first_commit_sequence
                .map(crate::keys::encode_application_sequence_key)
                .is_none_or(|key| key.as_slice() != mutation.key())
            {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            frame_locator(frame)
                .summary_stub(*summary)
                .map(|stub| Some((stub, Some(&rows[..]))))
        }
        None => Ok(frame_locator(frame)
            .segment_stub(value)?
            .map(|stub| (stub, None))),
    }
}

fn frame_locator(frame: &super::ValidatedCheckpointFrame) -> crate::history_stub::StubLocator {
    crate::history_stub::StubLocator {
        database_id: frame.database_id,
        generation: frame.extent_generation,
        placement: frame.placement,
    }
}

impl SharedRedb {
    /// Amendment 7: a Standard direct transaction's fold of every deferred
    /// row, in `transaction`, before it writes anything; `None` when the
    /// handle's checkpoints do not defer or the map is empty.
    pub(crate) fn fold_for_standard_direct(
        &self,
        transaction: &redb::WriteTransaction,
    ) -> Result<Option<crate::deferred_rows::Stage>, StorageError> {
        if self.deferred_rows.enabled() || !self.deferred_rows.checkpoints_defer() {
            return Ok(None);
        }
        // Under the lease, with no checkpoint running, the published map
        // is the current root's. Track any active watermark even when the map
        // is currently empty so newly materialized segments advance it.
        let published = self.deferred_rows.current()?;
        if published.is_empty() && published.watermark().is_none() {
            return Ok(None);
        }
        let mut stage = crate::deferred_rows::Stage::new(published, &self.deferred_rows.limits);
        stage.fold_through(transaction, u64::MAX)?;
        Ok(Some(stage))
    }

    /// The deferral a Standard checkpoint batch stages its locator rows in
    /// (Amendment 7). A map holding pending-outbox rows (re-derived at open)
    /// is folded in this transaction first, since the batch writes its
    /// pending-outbox rows itself; so is one past the writer-wait bytes.
    fn checkpoint_deferral(
        &self,
        transaction: &redb::WriteTransaction,
    ) -> Result<Option<crate::deferred_rows::Stage>, StorageError> {
        if !self.deferred_rows.checkpoints_defer() {
            return Ok(None);
        }
        // Under the lease the published map is the current root's.
        let published = self.deferred_rows.current()?;
        let fold_first = published.holds(crate::deferred_rows::DeferredTable::OutboxPending)
            || published.bytes() >= self.deferred_rows.limits.writer_wait_bytes();
        let mut stage = crate::deferred_rows::Stage::new(published, &self.deferred_rows.limits);
        if fold_first {
            stage.fold_through(transaction, u64::MAX)?;
        }
        Ok(Some(stage))
    }
}

/// Stages a batch's locator rows as one run of the map, covering the batch's
/// last sequence. The first deferral writes the watermark below the batch.
fn stage_locator_rows(
    transaction: &redb::WriteTransaction,
    stage: &mut crate::deferred_rows::Stage,
    predecessor: Option<riffdb_types::CommitSequence>,
    last: Option<riffdb_types::CommitSequence>,
    rows: &[crate::command_locators::LocatorRow],
) -> Result<(), StorageError> {
    let last = last.ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    match stage.watermark() {
        None => {
            let start = predecessor.map_or(0, riffdb_types::CommitSequence::get);
            crate::deferred_rows::write_watermark(transaction, start)?;
            stage.start_at(start);
        }
        Some(watermark) if last.get() <= watermark => {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        Some(_) => {}
    }
    let run = stage.run_mut();
    run.reserve(
        crate::deferred_rows::DeferredTable::CommandLocators,
        rows.len(),
    );
    for (key, value) in rows {
        run.put_arc(
            crate::deferred_rows::DeferredTable::CommandLocators,
            std::sync::Arc::clone(key),
            value,
        )?;
    }
    run.note_segment(last.get());
    Ok(())
}

/// Inserts the buffered locator rows in key order and empties the buffer, so
/// one batch dirties each touched leaf in one sweep of the table.
fn insert_sorted_locator_rows(
    transaction: &redb::WriteTransaction,
    rows: &mut Vec<crate::command_locators::LocatorRow>,
) -> Result<(), StorageError> {
    if rows.is_empty() {
        return Ok(());
    }
    rows.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    let result = crate::command_locators::insert_segment_rows(transaction, rows);
    rows.clear();
    result
}
