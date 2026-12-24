//! Exact physical Immediate receipt application. Operation owners must first
//! validate their command/audit/control records and source attribution. This
//! boundary owns expected-state application and atomic history publication, not
//! application authorization, startup validation, or a follower apply permit.
#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "WP-772 direct operation owners and startup activation are being integrated"
    )
)]

use std::collections::BTreeSet;

use redb::{
    Database, Durability, Key, ReadableTable, TableDefinition, TableHandle, WriteTransaction,
};
use riffdb_storage_api::{
    AuthoritativeMutationV3, AuthoritativeNamespaceV1 as N, AuthoritativeTransactionBindingV3,
    AuthoritativeTransactionV3, ChangelogAttributionV3, ChangelogHistoryStateV3, ChangelogV3Error,
    MAX_CHANGELOG_FRAME_BYTES, StorageError, StorageErrorKind,
    proto_codec::{encode_changelog_history_state_v3, encode_changelog_transaction_allocator_v3},
};

use crate::{
    changelog_v3_activation::HISTORY,
    changelog_v3_capture::{CapturedTable, MutationCapture},
    changelog_v3_roots::{decode_physical_frontier, read_checkpoint_roots_for_write},
    error::{codec_error, precommit_storage_error, storage_error, table_error, transaction_error},
    layout::{META, META_ADMINISTRATION_SEQUENCE, META_APPLICATION_SEQUENCE},
    store::{RedbCommitProfile, SharedRedb},
};

/// Owns the transaction after its exact receipt and all mutations have been
/// staged. No raw transaction or writable table is returned to a caller, so
/// subsequent unreceipted writes cannot be added before commit. Dropping aborts.
pub(crate) struct PreparedImmediateReceipt {
    transaction: WriteTransaction,
    footprint: crate::source_continuation::SourceContinuationFootprint,
    source_usage: crate::source_usage_footprint::SourceUsageFootprint,
    /// ADR-0420 Amendment 6: the deferred-rows map to publish with this root.
    deferred: Option<crate::deferred_rows::Snapshot>,
}

impl PreparedImmediateReceipt {
    /// Applies a validated operation's complete net mutation plan in a fresh
    /// transaction owned from creation to commit. No earlier unreceipted writes
    /// can enter it. Every expected state is checked before applying any row.
    /// The caller retains the operation's existing exclusive/drained write gate.
    /// Journal checkpointing and lineage/control-only ceremonies have separate
    /// owners and cannot be smuggled through this direct mutation boundary.
    pub(crate) fn apply(
        database: &Database,
        profile: RedbCommitProfile,
        receipt: &AuthoritativeTransactionV3,
    ) -> Result<Self, StorageError> {
        require_direct_attribution(receipt.attribution())?;
        let mut transaction = database.begin_write().map_err(transaction_error)?;
        transaction.set_two_phase_commit(profile.uses_two_phase());
        let history = read_checkpoint_roots_for_write(&transaction)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let footprint = crate::source_continuation::SourceContinuationFootprint::captured(
            history,
            receipt.mutations(),
        );
        let source_usage =
            crate::source_usage_footprint::SourceUsageFootprint::captured(receipt.mutations());
        let advance = PreparedHistoryAdvance::prepare(&transaction, receipt)?;
        let tables = table_inventory(&transaction)?;
        for mutation in receipt.mutations() {
            if !tables.contains(mutation.namespace().table()) {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            check_predecessor(&transaction, mutation)?;
        }
        // Preserve the caller's existing commit profile. No extra commit,
        // journal flush, or acknowledgement dependency is introduced.
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        for mutation in receipt.mutations() {
            apply_mutation(&transaction, mutation)?;
        }
        #[cfg(test)]
        crash_edge("mutations");
        advance.stage(&transaction)?;
        Ok(Self {
            transaction,
            footprint,
            source_usage,
            deferred: None,
        })
    }

    /// Commits through the existing durable-root publication/fault owner.
    /// Command locators are rows of this same transaction (ADR-0420), so no
    /// commit depends on any in-memory directory's readiness.
    pub(crate) fn commit(self, shared: &SharedRedb) -> Result<(), StorageError> {
        // ADR-0420 Amendment 6: a staged map is installed only with this
        // commit's root; whatever the outcome, none outlives this call.
        if let Some(deferred) = self.deferred {
            shared.deferred_rows.stage(deferred)?;
        }
        let committed = shared.commit_with_source_usage_footprint(
            self.transaction,
            self.footprint,
            self.source_usage,
        );
        let unconsumed = shared.deferred_rows.take_staged();
        committed?;
        if unconsumed?.is_some() {
            shared.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        #[cfg(test)]
        crash_edge("committed");
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn commit_for_test(self) -> Result<(), StorageError> {
        self.transaction
            .commit()
            .map_err(crate::error::commit_error)?;
        crash_edge("committed");
        Ok(())
    }
}

pub(crate) fn require_direct_attribution(
    source: ChangelogAttributionV3,
) -> Result<(), StorageError> {
    use ChangelogAttributionV3 as A;
    if matches!(
        source,
        A::JournaledApplicationGroup
            | A::JournaledServiceAudit
            | A::V3Activation
            | A::V3Rotation
            | A::FollowerApply
            | A::Promotion
            | A::RestoreAnchor
            | A::CleanClose
            | A::DirtyActivation
            | A::HistoryReclamation
            | A::ReplicationSourceHold
            | A::PrimaryFence
            | A::PromotionRetirement
            | A::EpochStep
    ) {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }
    Ok(())
}

/// Owns one existing-profile engine transaction from its fresh root through
/// capture and sealing. No raw write transaction/table escapes, and finishing
/// never opens a replacement transaction. Operation semantics and the existing
/// exclusive/drained gate remain the caller's responsibility.
pub(crate) struct CapturedImmediateWrite {
    transaction: WriteTransaction,
    history: Option<ChangelogHistoryStateV3>,
    capture: MutationCapture,
    tables: BTreeSet<&'static str>,
    source: ChangelogAttributionV3,
    footprint: crate::source_continuation::SourceContinuationFootprint,
    /// ADR-0420 Amendments 5 and 6: when set, this direct transaction defers
    /// its locator and pending-outbox rows to the deferred-rows map.
    deferred: Option<std::cell::RefCell<crate::deferred_rows::Stage>>,
    /// ADR-0420 Amendment 7: a Standard direct transaction's already-folded
    /// map stage. Unlike `deferred`, this transaction writes its own derived
    /// rows directly to redb and advances the fold watermark to its head at
    /// `finish`.
    drained_fold: Option<crate::deferred_rows::Stage>,
    /// Whether this transaction has written, or handed out for writing, any
    /// `COMMAND_LOCATORS` row: a fold, a prune's deletes, an explicit
    /// mutation. Until then its locator table is its begin root's.
    locators_written: std::cell::Cell<bool>,
}

impl CapturedImmediateWrite {
    pub(crate) fn begin(
        database: &Database,
        profile: RedbCommitProfile,
        source: ChangelogAttributionV3,
    ) -> Result<Self, StorageError> {
        require_direct_attribution(source)?;
        let mut transaction = database.begin_write().map_err(transaction_error)?;
        transaction.set_two_phase_commit(profile.uses_two_phase());
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let captured = Self::from_captured_source(
            transaction,
            source,
            crate::source_continuation::SourceContinuationFootprint::fresh(),
        )?;
        if captured.history.is_none() {
            return Err(storage_error(StorageErrorKind::IncompatibleFormat));
        }
        Ok(captured)
    }

    /// Takes the caller's existing Immediate transaction AFTER its published
    /// journal suffix has been materialized in that same transaction. Capture
    /// begins at that exact predecessor; draining cannot become a second direct
    /// receipt. No transaction, profile change or commit is introduced here.
    pub(crate) fn from_drained(
        transaction: WriteTransaction,
        source: ChangelogAttributionV3,
    ) -> Result<Self, StorageError> {
        Self::from_checked_drain(
            transaction,
            source,
            crate::source_continuation::SourceContinuationFootprint::unknown(),
        )
    }

    pub(crate) fn from_checked_drain(
        transaction: WriteTransaction,
        source: ChangelogAttributionV3,
        footprint: crate::source_continuation::SourceContinuationFootprint,
    ) -> Result<Self, StorageError> {
        Self::from_captured_source(transaction, source, footprint)
    }

    fn from_captured_source(
        transaction: WriteTransaction,
        source: ChangelogAttributionV3,
        footprint: crate::source_continuation::SourceContinuationFootprint,
    ) -> Result<Self, StorageError> {
        require_direct_attribution(source)?;
        // Transitional routing matches the existing journal owner. Any V3
        // control requires strict roots; final startup activation must make
        // current-registry root erasure unconditionally fatal before this lane.
        let history = if crate::changelog_v3_journal::has_write_recovery_roots(&transaction)? {
            Some(
                read_checkpoint_roots_for_write(&transaction)?
                    .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?,
            )
        } else {
            None
        };
        if let Some(history) = history {
            history
                .expected_allocator()
                .allocate_one()
                .map_err(value_error)?;
        }
        let tables = table_inventory(&transaction)?;
        Ok(Self {
            transaction,
            history,
            capture: match history {
                Some(history) => {
                    MutationCapture::for_active_catalog(history.lineage().catalog_digest())?
                }
                None => MutationCapture::for_inactive_legacy(),
            },
            tables,
            source,
            footprint,
            deferred: None,
            drained_fold: None,
            locators_written: std::cell::Cell::new(false),
        })
    }

    /// Defers this transaction's locator and pending-outbox rows to the
    /// deferred-rows map, from `base`, the map published with the root this
    /// transaction began from (ADR-0420 Amendments 5 and 6).
    pub(crate) fn defer_derived_rows(&mut self, stage: crate::deferred_rows::Stage) {
        self.deferred = Some(std::cell::RefCell::new(stage));
    }

    /// Installs the already-folded map stage of a Standard direct transaction
    /// without deferring this transaction's own derived rows.
    pub(crate) fn install_drained_fold(&mut self, stage: crate::deferred_rows::Stage) {
        self.locators_written.set(true);
        self.drained_fold = Some(stage);
    }

    pub(crate) fn note_locators_written(&self) {
        self.locators_written.set(true);
    }

    fn deferral(
        &self,
    ) -> Result<Option<std::cell::RefMut<'_, crate::deferred_rows::Stage>>, StorageError> {
        self.deferred
            .as_ref()
            .map(|stage| {
                stage
                    .try_borrow_mut()
                    .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))
            })
            .transpose()
    }

    /// Merges a range of this transaction's `table` with the deferred rows
    /// it and the map hold; any other table's range is returned unchanged.
    pub(crate) fn merge_deferred_range<I>(
        &self,
        table: crate::journal::JournalTable,
        start: &[u8],
        end: Option<&[u8]>,
        reverse: bool,
        rows: I,
        max_rows: usize,
    ) -> Result<Vec<crate::deferred_rows::Row>, StorageError>
    where
        I: Iterator<Item = Result<crate::deferred_rows::Row, StorageError>>,
    {
        let corrupt = || storage_error(StorageErrorKind::CorruptData);
        match self.deferral()? {
            Some(stage) => stage
                .merge(table, start, end, reverse, rows, corrupt)
                .take(max_rows)
                .collect(),
            None => rows.take(max_rows).collect(),
        }
    }

    /// A prune step covers only sequences at or below the fold watermark
    /// (Amendment 5 item 4): it first folds, in this transaction, every
    /// deferred row up to `through`.
    pub(crate) fn fold_deferred_through(&self, through: u64) -> Result<(), StorageError> {
        if let Some(mut stage) = self.deferral()? {
            self.locators_written.set(true);
            stage.fold_through(&self.transaction, through)?;
        }
        Ok(())
    }

    /// A segment's derived rows: staged when this transaction defers and the
    /// segment lies above the watermark, otherwise written here.
    fn derive_segment_rows(
        &self,
        first_sequence: u64,
        last_sequence: u64,
        rows: &[crate::command_locators::LocatorRow],
    ) -> Result<(), StorageError> {
        use crate::deferred_rows::DeferredTable;
        let Some(mut stage) = self.deferral()? else {
            let event_keys = crate::outbox_pending::segment_event_keys(rows);
            crate::command_locators::insert_segment_rows(&self.transaction, rows)?;
            return crate::outbox_pending::insert_pending(&self.transaction, &event_keys);
        };
        match stage.watermark() {
            None => {
                let start = first_sequence
                    .checked_sub(1)
                    .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
                crate::deferred_rows::write_watermark(&self.transaction, start)?;
                stage.start_at(start);
            }
            Some(watermark) if first_sequence <= watermark => {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            Some(_) => {}
        }
        let pending_kind = crate::command_locators::kind_tag(
            riffdb_storage_api::CommandDerivedIndexKindV1::PendingOutbox,
        );
        let run = stage.run_mut();
        run.reserve(DeferredTable::CommandLocators, rows.len());
        for (key, value) in rows {
            run.put_arc(
                DeferredTable::CommandLocators,
                std::sync::Arc::clone(key),
                value,
            )?;
            if key.first() == Some(&pending_kind) {
                run.put_arc(
                    DeferredTable::OutboxPending,
                    crate::outbox_pending::encode_arc_key(
                        crate::outbox_pending::STATE_PENDING,
                        &key[1..],
                    ),
                    &crate::outbox_pending::VALUE,
                )?;
            }
        }
        run.note_segment(last_sequence);
        Ok(())
    }

    /// Fresh standalone intents enter state 1: staged above the watermark,
    /// otherwise written here (ADR-0420 Amendment 1).
    pub(crate) fn derive_pending_intents(
        &self,
        event_keys: &[Vec<u8>],
    ) -> Result<(), StorageError> {
        use crate::deferred_rows::DeferredTable;
        let mut stage = self.deferral()?;
        let mut direct = Vec::new();
        for event_key in event_keys {
            let sequence = crate::keys::decode_event_key(event_key)
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))?
                .commit_sequence()
                .get();
            match stage.as_mut() {
                Some(stage)
                    if stage
                        .watermark()
                        .is_some_and(|watermark| sequence > watermark) =>
                {
                    stage.run_mut().put_arc(
                        DeferredTable::OutboxPending,
                        crate::outbox_pending::encode_arc_key(
                            crate::outbox_pending::STATE_PENDING,
                            event_key,
                        ),
                        &crate::outbox_pending::VALUE,
                    )?;
                }
                _ => direct.push(event_key.clone()),
            }
        }
        drop(stage);
        crate::outbox_pending::insert_pending(&self.transaction, &direct)
    }

    /// One materialized status put moves its event's pending-outbox row
    /// (ADR-0420 Amendment 1): in the map when the event lies above the
    /// watermark, whose row the map then holds, otherwise in redb.
    pub(crate) fn derive_status_change(
        &self,
        event_key: &[u8],
        prior: Option<&[u8]>,
        next: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        use crate::deferred_rows::DeferredTable;
        let sequence = crate::keys::decode_event_key(event_key)
            .map_err(|_| storage_error(StorageErrorKind::CorruptData))?
            .commit_sequence()
            .get();
        let mut stage = self.deferral()?;
        let Some(stage) = stage.as_mut().filter(|stage| {
            stage
                .watermark()
                .is_some_and(|watermark| sequence > watermark)
        }) else {
            return crate::outbox_pending::apply_status_change(
                &self.transaction,
                event_key,
                prior,
                next,
            );
        };
        let (delete, put) = crate::outbox_pending::status_change(prior, next)?;
        if let Some(state) = delete {
            let key = crate::outbox_pending::encode_arc_key(state, event_key);
            let present = match stage.point(DeferredTable::OutboxPending, &key) {
                Some(change) => change.is_some(),
                None => self
                    .transaction
                    .open_table(crate::layout::OUTBOX_PENDING)
                    .map_err(table_error)?
                    .get(key.as_ref())
                    .map_err(precommit_storage_error)?
                    .is_some(),
            };
            if !present {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            stage
                .run_mut()
                .tombstone_arc(DeferredTable::OutboxPending, key);
        }
        if let Some(state) = put {
            stage.run_mut().put_arc(
                DeferredTable::OutboxPending,
                crate::outbox_pending::encode_arc_key(state, event_key),
                &crate::outbox_pending::VALUE,
            )?;
        }
        Ok(())
    }

    /// ADR-0420 locator and pending-outbox rows are engine-derived and never
    /// captured into a receipt, so their writes bypass capture on this same
    /// transaction.
    pub(crate) fn command_locator_transaction(&self) -> &WriteTransaction {
        self.locators_written.set(true);
        &self.transaction
    }

    /// The change this deferring transaction's own rows hold for locator `key`,
    /// when its locator table and stage `base` are still exactly its begin
    /// root's: `Some(change)`, to merge over the begin root's read (which
    /// already merges `base`). `None` when the caller must read through this
    /// transaction instead.
    pub(crate) fn locator_change_over_begin_root(
        &self,
        key: &[u8],
    ) -> Result<Option<Option<crate::deferred_rows::Change>>, StorageError> {
        if self.locators_written.get() {
            return Ok(None);
        }
        Ok(self.deferral()?.map(|stage| {
            stage.staged_point(crate::deferred_rows::DeferredTable::CommandLocators, key)
        }))
    }

    pub(crate) fn open_table<K: Key + 'static>(
        &self,
        definition: TableDefinition<K, &'static [u8]>,
    ) -> Result<CapturedTable<'_, '_, K>, StorageError> {
        self.capture.ensure_healthy()?;
        if !self.tables.contains(definition.name()) {
            return Err(self.capture.refuse(StorageErrorKind::CorruptData));
        }
        let table = self
            .transaction
            .open_table(definition)
            .map_err(|error| self.capture.refuse(table_error(error).kind()))?;
        Ok(self.capture.table(table))
    }

    pub(crate) fn finish(self) -> Result<PreparedImmediateReceipt, StorageError> {
        let mutations = self.capture.finish()?;
        let source_usage =
            crate::source_usage_footprint::SourceUsageFootprint::captured(&mutations);
        let mut footprint = self.footprint;
        footprint.combine(self.history.map_or(
            crate::source_continuation::SourceContinuationFootprint::unknown(),
            |history| {
                crate::source_continuation::SourceContinuationFootprint::captured(
                    history, &mutations,
                )
            },
        ));
        if !mutations.is_empty() {
            let (receipt, history) =
                seal_receipt(&self.transaction, self.history, self.source, mutations)?;
            #[cfg(test)]
            crash_edge("mutations");
            PreparedHistoryAdvance::from_captured_predecessor(
                &self.transaction,
                history,
                &receipt,
            )?
            .stage(&self.transaction)?;
        }
        let deferred = match (self.deferred, self.drained_fold) {
            (Some(stage), _) => stage.into_inner().finish(),
            (None, Some(mut stage)) => {
                let head =
                    crate::deferred_rows::write_transaction_materialized_head(&self.transaction)?;
                if stage.watermark().is_some_and(|w| w < head) {
                    stage.advance_to(&self.transaction, head)?;
                }
                stage.finish()
            }
            (None, None) => None,
        };
        Ok(PreparedImmediateReceipt {
            transaction: self.transaction,
            footprint,
            source_usage,
            deferred,
        })
    }

    /// Seals the exact receipt `finish` would commit and stages its history
    /// advance, so every root check runs, then aborts the transaction
    /// (`ADR-0380` decision 7). Returns the receipt and the history it
    /// reaches; nothing becomes durable.
    pub(crate) fn compose_and_abort(
        self,
    ) -> Result<(AuthoritativeTransactionV3, ChangelogHistoryStateV3), StorageError> {
        let mutations = self.capture.finish()?;
        if mutations.is_empty() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let (receipt, history) =
            seal_receipt(&self.transaction, self.history, self.source, mutations)?;
        let advance = PreparedHistoryAdvance::from_captured_predecessor(
            &self.transaction,
            history,
            &receipt,
        )?;
        let successor = advance.successor();
        advance.stage(&self.transaction)?;
        self.transaction.abort().map_err(precommit_storage_error)?;
        Ok((receipt, successor))
    }

    pub(crate) fn abort(self) -> Result<(), redb::StorageError> {
        self.transaction.abort()
    }

    pub(crate) fn read_command_value(
        &self,
        table: crate::journal::JournalTable,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, crate::journal::JournalIoError> {
        let base = crate::journal::read_write_value(&self.transaction, table, key)?;
        let Some(deferred) = crate::deferred_rows::DeferredTable::of(table) else {
            return Ok(base);
        };
        let stage = self
            .deferral()
            .map_err(|_| crate::journal::JournalIoError::Corrupt)?;
        match stage {
            Some(stage) => crate::deferred_rows::merge_point(stage.point(deferred, key), base)
                .map_err(|_| crate::journal::JournalIoError::Corrupt),
            None => Ok(base),
        }
    }

    /// Reuses the existing journal mutation validator for direct command
    /// operations, recording its exact transaction-current before image first.
    /// A failure poisons capture so an ignored error cannot commit a prefix.
    pub(crate) fn apply_journal_mutation(
        &self,
        mutation: &crate::journal::JournalMutation,
    ) -> Result<(), StorageError> {
        use crate::journal::JournalTable;
        if mutation.table() == JournalTable::CommandLocators {
            self.locators_written.set(true);
        }
        self.capture_journal_mutation(mutation)?;
        let deferring = self.deferred.is_some()
            && matches!(
                mutation.table(),
                JournalTable::Commits | JournalTable::Outbox | JournalTable::OutboxStatus
            );
        if !deferring {
            crate::journal::apply_mutation(&self.transaction, mutation)
                .map_err(|_| self.capture.refuse(StorageErrorKind::CorruptData))?;
            if mutation.table() == JournalTable::Commits && mutation.value().is_some() {
                self.locators_written.set(true);
                crate::derivation_evidence::direct_segment(false);
            }
            return Ok(());
        }
        let derive = || -> Result<(), StorageError> {
            let prior = crate::journal::read_write_value(
                &self.transaction,
                mutation.table(),
                mutation.key(),
            )
            .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
            crate::journal::apply_mutation_underived(&self.transaction, mutation)
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
            match (mutation.table(), prior.is_some(), mutation.value()) {
                (JournalTable::Commits, false, Some(value)) => {
                    let resolved = crate::history_stub::resolve_commits_value(value)?;
                    if let Some(segment) =
                        crate::command_locators::decode_commits_segment(&resolved)?
                    {
                        let rows = crate::command_locators::segment_rows(&segment)?;
                        self.derive_segment_rows(
                            segment.first_commit_sequence().get(),
                            segment.last_commit_sequence().get(),
                            &rows,
                        )?;
                    }
                    crate::derivation_evidence::direct_segment(false);
                    Ok(())
                }
                (JournalTable::Outbox, false, Some(_)) => {
                    self.derive_pending_intents(&[mutation.key().to_vec()])
                }
                (JournalTable::OutboxStatus, _, next) => {
                    self.derive_status_change(mutation.key(), prior.as_deref(), next)
                }
                _ => Ok(()),
            }
        };
        derive().map_err(|error| self.capture.refuse(error.kind()))
    }

    /// As [`Self::apply_journal_mutation`] for a command segment this
    /// transaction's writer built, with the locator rows it derived from the
    /// segment's manifest instead of decoding the segment again. A deferring
    /// transaction stages them (ADR-0420 Amendment 5 item 1).
    pub(crate) fn apply_command_segment(
        &self,
        mutation: &crate::journal::JournalMutation,
        rows: &[crate::command_locators::LocatorRow],
        sequences: (u64, u64),
    ) -> Result<(), StorageError> {
        self.capture_journal_mutation(mutation)?;
        if self.deferred.is_none() {
            crate::journal::apply_commits_put_with_rows(&self.transaction, mutation, rows)
                .map_err(|_| self.capture.refuse(StorageErrorKind::CorruptData))?;
            self.locators_written.set(true);
            crate::derivation_evidence::direct_segment(true);
            return Ok(());
        }
        if mutation.table() != crate::journal::JournalTable::Commits || mutation.value().is_none() {
            return Err(self.capture.refuse(StorageErrorKind::CorruptData));
        }
        let derive = || -> Result<(), StorageError> {
            let prior = crate::journal::read_write_value(
                &self.transaction,
                mutation.table(),
                mutation.key(),
            )
            .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
            crate::journal::apply_mutation_underived(&self.transaction, mutation)
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
            if prior.is_none() {
                self.derive_segment_rows(sequences.0, sequences.1, rows)?;
            }
            crate::derivation_evidence::direct_segment(true);
            Ok(())
        };
        derive().map_err(|error| self.capture.refuse(error.kind()))
    }

    /// Records the mutation's exact transaction-current before image.
    fn capture_journal_mutation(
        &self,
        mutation: &crate::journal::JournalMutation,
    ) -> Result<(), StorageError> {
        // Borrow before-images from the engine; capture checks bounds before
        // retaining any bytes. Do not allocate a copy of an untrusted row.
        let capture = || -> Result<(), StorageError> {
            if mutation.table() == crate::journal::JournalTable::Meta {
                let key = std::str::from_utf8(mutation.key())
                    .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
                let table = self.transaction.open_table(META).map_err(table_error)?;
                let before = table.get(key).map_err(precommit_storage_error)?;
                self.capture
                    .record(
                        mutation.table().label(),
                        mutation.key(),
                        before.as_ref().map(|row| row.value()),
                        mutation.value(),
                    )
                    .map_err(precommit_storage_error)
            } else {
                let definition = crate::journal::byte_table_definition(mutation.table())
                    .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
                if !self.tables.contains(definition.name()) {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                let table = self
                    .transaction
                    .open_table(definition)
                    .map_err(table_error)?;
                let before = table.get(mutation.key()).map_err(precommit_storage_error)?;
                self.capture
                    .record(
                        mutation.table().label(),
                        mutation.key(),
                        before.as_ref().map(|row| row.value()),
                        mutation.value(),
                    )
                    .map_err(precommit_storage_error)
            }
        };
        capture().map_err(|error| self.capture.refuse(error.kind()))
    }
}

fn seal_receipt(
    transaction: &WriteTransaction,
    history: Option<ChangelogHistoryStateV3>,
    source: ChangelogAttributionV3,
    mutations: Vec<AuthoritativeMutationV3>,
) -> Result<(AuthoritativeTransactionV3, ChangelogHistoryStateV3), StorageError> {
    let history = history.ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
    let frontier = {
        let meta = transaction.open_table(META).map_err(table_error)?;
        let application = meta
            .get(META_APPLICATION_SEQUENCE)
            .map_err(precommit_storage_error)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let administration = meta
            .get(META_ADMINISTRATION_SEQUENCE)
            .map_err(precommit_storage_error)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        decode_physical_frontier(application.value(), administration.value())?
    };
    let binding = AuthoritativeTransactionBindingV3 {
        database_id: history.lineage().database_id(),
        history_incarnation: history.lineage().history_incarnation(),
        predecessor: Some(history.tail().sequence()),
        sequence: history
            .expected_allocator()
            .allocate_one()
            .map_err(value_error)?
            .0,
        predecessor_frontier: history.tail().frontier(),
        covered_frontier: frontier,
        prior_history_hash: history.tail().history_hash(),
    };
    let receipt = AuthoritativeTransactionV3::new_for_catalog(
        binding,
        source,
        mutations,
        history.lineage().catalog_digest(),
    )
    .map_err(value_error)?;
    Ok((receipt, history))
}

/// Shared non-recursive history writes within an existing Immediate transaction.
/// This is not an operation permit and never commits: its caller must validate
/// and apply the exact source first, and abort the transaction on any failure.
pub(crate) struct PreparedHistoryAdvance {
    successor: ChangelogHistoryStateV3,
    encoded: Option<Vec<u8>>,
    encoded_history: Vec<u8>,
    encoded_allocator: Vec<u8>,
}

impl PreparedHistoryAdvance {
    pub(crate) fn prepare(
        transaction: &WriteTransaction,
        receipt: &AuthoritativeTransactionV3,
    ) -> Result<Self, StorageError> {
        let history = read_checkpoint_roots_for_write(transaction)?
            .ok_or_else(|| storage_error(StorageErrorKind::IncompatibleFormat))?;
        Self::from_captured_predecessor(transaction, history, receipt)
    }

    pub(crate) fn prepare_drained(
        transaction: &WriteTransaction,
        receipt: &AuthoritativeTransactionV3,
    ) -> Result<Self, StorageError> {
        let history = read_checkpoint_roots_for_write(transaction)?
            .ok_or_else(|| storage_error(StorageErrorKind::IncompatibleFormat))?;
        Self::from_predecessor(transaction, history, receipt, true, true)
    }

    pub(crate) fn prepare_drained_stub(
        transaction: &WriteTransaction,
        receipt: &AuthoritativeTransactionV3,
    ) -> Result<Self, StorageError> {
        let history = read_checkpoint_roots_for_write(transaction)?
            .ok_or_else(|| storage_error(StorageErrorKind::IncompatibleFormat))?;
        Self::from_predecessor(transaction, history, receipt, false, true)
    }

    /// [`Self::prepare`] for the next frame of one multi-frame checkpoint
    /// transaction, whose predecessor state is the successor the previous
    /// frame staged in this same transaction rather than a fresh root read.
    ///
    /// The caller must have fully validated the roots before the batch's first
    /// frame and must fully validate them again after its last
    /// ([`read_checkpoint_roots_for_write`]); no intermediate state is durable
    /// or visible. Per frame this still refuses a stored history or allocator
    /// row that differs from `history`, a receipt the admission roots refuse,
    /// a mismatched allocation, an occupied history slot, and a physical
    /// application/administration frontier that differs from the chain tail.
    pub(crate) fn prepare_chained(
        transaction: &WriteTransaction,
        history: ChangelogHistoryStateV3,
        receipt: &AuthoritativeTransactionV3,
    ) -> Result<Self, StorageError> {
        Self::prepare_chained_with_encoding(transaction, history, receipt, true, false)
    }

    pub(crate) fn prepare_drained_chained(
        transaction: &WriteTransaction,
        history: ChangelogHistoryStateV3,
        receipt: &AuthoritativeTransactionV3,
    ) -> Result<Self, StorageError> {
        Self::prepare_chained_with_encoding(transaction, history, receipt, true, true)
    }

    /// Chained preparation for a retained journal frame that persists a stub
    /// rather than canonical receipt bytes. Keep the same per-frame root checks.
    pub(crate) fn prepare_drained_stub_chained(
        transaction: &WriteTransaction,
        history: ChangelogHistoryStateV3,
        receipt: &AuthoritativeTransactionV3,
    ) -> Result<Self, StorageError> {
        Self::prepare_chained_with_encoding(transaction, history, receipt, false, true)
    }

    fn prepare_chained_with_encoding(
        transaction: &WriteTransaction,
        history: ChangelogHistoryStateV3,
        receipt: &AuthoritativeTransactionV3,
        encode_receipt: bool,
        drained_journal: bool,
    ) -> Result<Self, StorageError> {
        {
            let meta = transaction.open_table(META).map_err(table_error)?;
            let read = |key: &str| -> Result<Vec<u8>, StorageError> {
                let value = meta
                    .get(key)
                    .map_err(precommit_storage_error)?
                    .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
                // The same fixed-root envelope ceiling as the full root read.
                if value.value().len() > 512 {
                    return Err(storage_error(StorageErrorKind::LimitExceeded));
                }
                Ok(value.value().to_vec())
            };
            let frontier = decode_physical_frontier(
                &read(META_APPLICATION_SEQUENCE)?,
                &read(META_ADMINISTRATION_SEQUENCE)?,
            )?;
            if history.tail().frontier() != frontier {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
        }
        Self::from_predecessor(
            transaction,
            history,
            receipt,
            encode_receipt,
            drained_journal,
        )
    }

    pub(crate) fn prepare_drained_chained_summary(
        transaction: &WriteTransaction,
        history: ChangelogHistoryStateV3,
        summary: &crate::changelog_v3::ValidatedReceiptSummaryV3,
    ) -> Result<Self, StorageError> {
        Self::validate_chained_physical_frontier(transaction, history)?;
        {
            let meta = transaction.open_table(META).map_err(table_error)?;
            crate::primary_admission_roots::validate_drained_journal_receipt_summary(
                &meta, history, summary,
            )?;
            for (namespace, expected) in [
                (
                    N::ChangelogHistoryState,
                    encode_changelog_history_state_v3(history).map_err(codec_error)?,
                ),
                (
                    N::NextChangelogTransaction,
                    encode_changelog_transaction_allocator_v3(history.expected_allocator())
                        .map_err(codec_error)?,
                ),
            ] {
                let observed = meta
                    .get(metadata_key(namespace)?)
                    .map_err(precommit_storage_error)?
                    .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
                if observed.value() != expected.as_bytes() {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
            }
        }
        let (assigned, allocator) = history
            .expected_allocator()
            .allocate_one()
            .map_err(value_error)?;
        if assigned != summary.binding().sequence {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        let successor = summary.advance_history(history).map_err(value_error)?;
        let encoded_history = encode_changelog_history_state_v3(successor)
            .map_err(codec_error)?
            .into_bytes();
        let encoded_allocator = encode_changelog_transaction_allocator_v3(allocator)
            .map_err(codec_error)?
            .into_bytes();
        if transaction
            .open_table(HISTORY)
            .map_err(table_error)?
            .get(assigned.get().to_be_bytes().as_slice())
            .map_err(precommit_storage_error)?
            .is_some()
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        Ok(Self {
            successor,
            encoded: None,
            encoded_history,
            encoded_allocator,
        })
    }

    fn validate_chained_physical_frontier(
        transaction: &WriteTransaction,
        history: ChangelogHistoryStateV3,
    ) -> Result<(), StorageError> {
        let meta = transaction.open_table(META).map_err(table_error)?;
        let read = |key: &str| -> Result<Vec<u8>, StorageError> {
            let value = meta
                .get(key)
                .map_err(precommit_storage_error)?
                .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
            // The same fixed-root envelope ceiling as the full root read.
            if value.value().len() > 512 {
                return Err(storage_error(StorageErrorKind::LimitExceeded));
            }
            Ok(value.value().to_vec())
        };
        let frontier = decode_physical_frontier(
            &read(META_APPLICATION_SEQUENCE)?,
            &read(META_ADMINISTRATION_SEQUENCE)?,
        )?;
        if history.tail().frontier() != frontier {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        Ok(())
    }

    /// The history state this advance stages.
    pub(crate) fn successor(&self) -> ChangelogHistoryStateV3 {
        self.successor
    }

    // Private to this owner. CapturedImmediateWrite validated these roots before
    // its first tracked mutation and cannot change any control row. Application
    // and administration metadata may now contain their tracked post-images;
    // full physical roots are checked again after the exact receipt is staged.
    fn from_captured_predecessor(
        transaction: &WriteTransaction,
        history: ChangelogHistoryStateV3,
        receipt: &AuthoritativeTransactionV3,
    ) -> Result<Self, StorageError> {
        Self::from_predecessor(transaction, history, receipt, true, false)
    }

    fn from_predecessor(
        transaction: &WriteTransaction,
        history: ChangelogHistoryStateV3,
        receipt: &AuthoritativeTransactionV3,
        encode_receipt: bool,
        drained_journal: bool,
    ) -> Result<Self, StorageError> {
        {
            let meta = transaction.open_table(META).map_err(table_error)?;
            if drained_journal {
                crate::primary_admission_roots::validate_drained_journal_receipt(
                    &meta, history, receipt,
                )?;
            } else {
                crate::primary_admission_roots::validate_write_receipt(&meta, history, receipt)?;
            }
            for (namespace, expected) in [
                (
                    N::ChangelogHistoryState,
                    encode_changelog_history_state_v3(history).map_err(codec_error)?,
                ),
                (
                    N::NextChangelogTransaction,
                    encode_changelog_transaction_allocator_v3(history.expected_allocator())
                        .map_err(codec_error)?,
                ),
            ] {
                let observed = meta
                    .get(metadata_key(namespace)?)
                    .map_err(precommit_storage_error)?
                    .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
                if observed.value() != expected.as_bytes() {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
            }
        }
        let (assigned, allocator) = history
            .expected_allocator()
            .allocate_one()
            .map_err(value_error)?;
        if assigned != receipt.binding().sequence {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        let (successor, encoded) = if encode_receipt {
            let (successor, encoded) = history.advance_and_encode(receipt).map_err(value_error)?;
            (successor, Some(encoded))
        } else {
            (history.advance(receipt).map_err(value_error)?, None)
        };
        let encoded_history = encode_changelog_history_state_v3(successor)
            .map_err(codec_error)?
            .into_bytes();
        let encoded_allocator = encode_changelog_transaction_allocator_v3(allocator)
            .map_err(codec_error)?
            .into_bytes();
        if transaction
            .open_table(HISTORY)
            .map_err(table_error)?
            .get(assigned.get().to_be_bytes().as_slice())
            .map_err(precommit_storage_error)?
            .is_some()
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        Ok(Self {
            successor,
            encoded,
            encoded_history,
            encoded_allocator,
        })
    }

    pub(crate) fn stage(self, transaction: &WriteTransaction) -> Result<(), StorageError> {
        self.stage_as(transaction, None, true)
    }

    /// Stages the advance with a history stub (ADR-0263 Amendment 3) in place
    /// of the receipt bytes, for a receipt a retained journal frame re-derives.
    pub(crate) fn stage_stub(
        self,
        transaction: &WriteTransaction,
        stub: &[u8],
    ) -> Result<(), StorageError> {
        self.stage_as(transaction, Some(stub), true)
    }

    /// Stages one frame of a multi-frame checkpoint transaction without the
    /// per-frame physical root re-read. Only for an advance produced by
    /// [`Self::prepare_chained`], [`Self::prepare_drained_chained`],
    /// [`Self::prepare_drained_stub_chained`],
    /// [`Self::prepare_drained_chained_summary`] or
    /// [`Self::prepare`] inside a batch whose
    /// owner fully re-reads the roots after its final frame and aborts the
    /// transaction on any mismatch; `stub` is as for [`Self::stage_stub`].
    pub(crate) fn stage_within_batch(
        self,
        transaction: &WriteTransaction,
        stub: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        self.stage_as(transaction, stub, false)
    }

    fn stage_as(
        self,
        transaction: &WriteTransaction,
        stub: Option<&[u8]>,
        verify_roots: bool,
    ) -> Result<(), StorageError> {
        let receipt = stub
            .or(self.encoded.as_deref())
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        Self::stage_encoded_controls(
            transaction,
            self.successor,
            receipt,
            &self.encoded_allocator,
            &self.encoded_history,
            verify_roots,
        )
    }

    // Sole physical history staging body, shared by the old operation owner and
    // Source's already-admitted/preencoded complete fixed recipe. No encoding,
    // hashing, allocation grant, sequence assignment or publication occurs here.
    fn stage_encoded_controls(
        transaction: &WriteTransaction,
        successor: ChangelogHistoryStateV3,
        receipt: &[u8],
        encoded_allocator: &[u8],
        encoded_history: &[u8],
        verify_roots: bool,
    ) -> Result<(), StorageError> {
        let history_key = successor.tail().sequence().get().to_be_bytes();
        let points =
            source_fixed_history_points(&history_key, receipt, encoded_allocator, encoded_history);
        let (receipt_key, receipt_value) = points.receipt_row();
        transaction
            .open_table(points.receipt_table())
            .map_err(table_error)?
            .insert(receipt_key, receipt_value)
            .map_err(precommit_storage_error)?;
        #[cfg(test)]
        crash_edge("receipt");
        {
            let mut meta = transaction
                .open_table(points.metadata_table())
                .map_err(table_error)?;
            // Resolve each key at its original staging position. Errors,
            // receipt/root crash edges, and physical mutation order stay put.
            let (key, value) = points.allocator_row()?;
            meta.insert(key, value).map_err(precommit_storage_error)?;
            let (key, value) = points.history_row()?;
            meta.insert(key, value).map_err(precommit_storage_error)?;
        }
        #[cfg(test)]
        crash_edge("roots");
        // Bind the actual physical post-images, not just the declared frontier.
        // A batch owner performs this once after its final frame instead.
        if verify_roots && read_checkpoint_roots_for_write(transaction)? != Some(successor) {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        Ok(())
    }
}

#[cfg(test)]
fn crash_edge(edge: &str) {
    if std::env::var("RIFFDB_V3_DIRECT_EDGE").ok().as_deref() == Some(edge) {
        std::process::exit(93);
    }
}

fn metadata_key(namespace: N) -> Result<&'static str, StorageError> {
    namespace
        .metadata_key()
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
}

pub(crate) fn value_error(error: ChangelogV3Error) -> StorageError {
    storage_error(match error {
        ChangelogV3Error::LimitExceeded => StorageErrorKind::LimitExceeded,
        ChangelogV3Error::SequenceExhausted => StorageErrorKind::SequenceExhausted,
        _ => StorageErrorKind::CorruptData,
    })
}

/// The engine reads the inventory and predecessor checks need, from either a
/// read transaction (an owner deciding refusals before any write) or the write
/// transaction that then applies them. Both open the same tables.
pub(crate) trait EngineTables {
    type Meta<'a>: ReadableTable<&'static str, &'static [u8]>
    where
        Self: 'a;
    type Bytes<'a>: ReadableTable<&'static [u8], &'static [u8]>
    where
        Self: 'a;
    fn meta_table(&self) -> Result<Self::Meta<'_>, StorageError>;
    fn bytes_table(
        &self,
        definition: TableDefinition<'_, &'static [u8], &'static [u8]>,
    ) -> Result<Self::Bytes<'_>, StorageError>;
    fn has_multimap_tables(&self) -> Result<bool, StorageError>;
    /// Visits table names in engine order until `visit` returns an error.
    fn visit_table_names(
        &self,
        visit: &mut dyn FnMut(usize, &str) -> Result<(), StorageError>,
    ) -> Result<(), StorageError>;
}

macro_rules! engine_tables {
    ($transaction:ty, $meta:ty, $bytes:ty) => {
        impl EngineTables for $transaction {
            type Meta<'a> = $meta;
            type Bytes<'a> = $bytes;
            fn meta_table(&self) -> Result<Self::Meta<'_>, StorageError> {
                self.open_table(META).map_err(table_error)
            }
            fn bytes_table(
                &self,
                definition: TableDefinition<'_, &'static [u8], &'static [u8]>,
            ) -> Result<Self::Bytes<'_>, StorageError> {
                self.open_table(definition).map_err(table_error)
            }
            fn has_multimap_tables(&self) -> Result<bool, StorageError> {
                Ok(self
                    .list_multimap_tables()
                    .map_err(precommit_storage_error)?
                    .next()
                    .is_some())
            }
            fn visit_table_names(
                &self,
                visit: &mut dyn FnMut(usize, &str) -> Result<(), StorageError>,
            ) -> Result<(), StorageError> {
                for (count, table) in self
                    .list_tables()
                    .map_err(precommit_storage_error)?
                    .enumerate()
                {
                    visit(count, table.name())?;
                }
                Ok(())
            }
        }
    };
}
engine_tables!(
    WriteTransaction,
    redb::Table<'a, &'static str, &'static [u8]>,
    redb::Table<'a, &'static [u8], &'static [u8]>
);
engine_tables!(
    redb::ReadTransaction,
    redb::ReadOnlyTable<&'static str, &'static [u8]>,
    redb::ReadOnlyTable<&'static [u8], &'static [u8]>
);

pub(crate) fn table_inventory(
    transaction: &impl EngineTables,
) -> Result<BTreeSet<&'static str>, StorageError> {
    if transaction.has_multimap_tables()? {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    let mut tables = BTreeSet::new();
    let maximum = riffdb_storage_api::AuthoritativeStateCatalogV3
        .namespaces()
        .count();
    transaction.visit_table_names(&mut |count, name| {
        // ADR-0420: the engine-derived tables are the only ones beside the
        // namespaces.
        if count >= maximum + crate::layout::ENGINE_DERIVED_TABLES.len() {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        // ADR-0420 locator and pending-outbox rows are engine-derived,
        // outside the catalog.
        if let Some(derived) = crate::layout::ENGINE_DERIVED_TABLES
            .into_iter()
            .find(|derived| *derived == name)
        {
            tables.insert(derived);
            return Ok(());
        }
        let namespace = riffdb_storage_api::AuthoritativeStateCatalogV3
            .namespaces()
            .find(|namespace| namespace.table() == name)
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        if namespace.is_retired_locator_table() {
            return Ok(());
        }
        if !crate::catalog_dispatch::primary_physical_namespace(namespace) {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        tables.insert(namespace.table());
        Ok(())
    })?;
    // A probe must not create META on an empty/inactive write transaction.
    // Catalog absence admits only frozen legacy physical names, not V3 source
    // authority. Strict root/layout checks remain activation's separate owner.
    let declared = if tables.contains(META.name()) {
        let meta = transaction.meta_table()?;
        crate::catalog_dispatch::declared_catalog(&meta)?
    } else {
        None
    };
    // Every store this release opens declares catalog V3 (ADR-0399).
    let selected = declared.ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    for table in &tables {
        if crate::layout::is_engine_derived_table(table) {
            continue;
        }
        if !crate::catalog_dispatch::namespaces(selected)?
            .filter(|namespace| crate::catalog_dispatch::primary_physical_namespace(*namespace))
            .any(|namespace| namespace.table() == *table)
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
    }
    Ok(tables)
}

pub(crate) fn check_predecessor(
    transaction: &impl EngineTables,
    mutation: &AuthoritativeMutationV3,
) -> Result<(), StorageError> {
    if mutation.namespace().is_retired_locator_table() {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    let check = |before: Option<&[u8]>| {
        if before.is_some_and(|bytes| bytes.len() > MAX_CHANGELOG_FRAME_BYTES) {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        if !mutation.matches_prior(before) {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        Ok(())
    };
    if let Some(key) = mutation.namespace().metadata_key() {
        let table = transaction.meta_table()?;
        let before = table.get(key).map_err(precommit_storage_error)?;
        check(before.as_ref().map(|row| row.value()))
    } else {
        let definition: TableDefinition<&[u8], &[u8]> =
            TableDefinition::new(mutation.namespace().table());
        let table = transaction.bytes_table(definition)?;
        let before = table.get(mutation.key()).map_err(precommit_storage_error)?;
        match before.as_ref().map(|row| row.value()) {
            // A predecessor binds a history stub's resolved segment (ADR-0263 C3).
            Some(stored) if mutation.namespace() == N::Commits => {
                check(Some(&crate::history_stub::resolve_commits_value(stored)?))
            }
            before => check(before),
        }
    }
}

// Readonly physical input for numerical planning. The sole mutation mapper
// below consumes this SAME view; no second namespace/key transformation exists.
// It carries no write grant, receipt completion or Source authority.
#[derive(Clone, Copy)]
pub(crate) enum FixedPhysicalKey<'a> {
    Bytes(&'a [u8]),
    Str(&'a str),
}
#[derive(Clone, Copy)]
pub(crate) struct FixedPhysicalPoint<'a> {
    pub(crate) table: &'static str,
    pub(crate) key: FixedPhysicalKey<'a>,
    pub(crate) value: Option<&'a [u8]>,
}
pub(crate) fn physical_mutation_view(
    mutation: &AuthoritativeMutationV3,
) -> Result<FixedPhysicalPoint<'_>, StorageError> {
    if mutation.namespace().is_retired_locator_table() {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    let (table, key) = if let Some(key) = mutation.namespace().metadata_key() {
        (META.name(), FixedPhysicalKey::Str(key))
    } else {
        (
            mutation.namespace().table(),
            FixedPhysicalKey::Bytes(mutation.key()),
        )
    };
    Ok(FixedPhysicalPoint {
        table,
        key,
        value: mutation.value(),
    })
}
// One readonly representation shared by numerical planning and the sole
// stage_encoded_controls body. Typed rows preserve its original table/key
// types; the scalar/image slices borrow the exact immutable prepared recipe.
pub(crate) struct SourceHistoryPhysicalPoints<'a> {
    key: &'a [u8; 8],
    receipt: &'a [u8],
    allocator: &'a [u8],
    history: &'a [u8],
}
pub(crate) fn source_fixed_history_points<'a>(
    history_key: &'a [u8; 8],
    receipt: &'a [u8],
    allocator: &'a [u8],
    history: &'a [u8],
) -> SourceHistoryPhysicalPoints<'a> {
    SourceHistoryPhysicalPoints {
        key: history_key,
        receipt,
        allocator,
        history,
    }
}
impl<'a> SourceHistoryPhysicalPoints<'a> {
    fn receipt_table(&self) -> TableDefinition<'static, &'static [u8], &'static [u8]> {
        HISTORY
    }
    fn metadata_table(&self) -> TableDefinition<'static, &'static str, &'static [u8]> {
        META
    }
    fn receipt_row(&self) -> (&'a [u8], &'a [u8]) {
        (self.key.as_slice(), self.receipt)
    }
    fn allocator_row(&self) -> Result<(&'static str, &'a [u8]), StorageError> {
        Ok((metadata_key(N::NextChangelogTransaction)?, self.allocator))
    }
    fn history_row(&self) -> Result<(&'static str, &'a [u8]), StorageError> {
        Ok((metadata_key(N::ChangelogHistoryState)?, self.history))
    }
}

pub(crate) fn apply_mutation(
    transaction: &WriteTransaction,
    mutation: &AuthoritativeMutationV3,
) -> Result<(), StorageError> {
    let physical = physical_mutation_view(mutation)?;
    match physical.key {
        FixedPhysicalKey::Str(key) => {
            let mut table = transaction.open_table(META).map_err(table_error)?;
            if let Some(value) = physical.value {
                table.insert(key, value).map_err(precommit_storage_error)?;
            } else {
                table.remove(key).map_err(precommit_storage_error)?;
            }
        }
        FixedPhysicalKey::Bytes(key) => {
            if physical.table == crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS.name() {
                crate::saga::invalidate_all_saga_coordinators();
            }
            let definition: TableDefinition<&[u8], &[u8]> = TableDefinition::new(physical.table);
            let mut table = transaction.open_table(definition).map_err(table_error)?;
            let prior = if let Some(value) = physical.value {
                table
                    .insert(key, value)
                    .map_err(precommit_storage_error)?
                    .map(|prior| prior.value().to_vec())
            } else {
                table
                    .remove(key)
                    .map_err(precommit_storage_error)?
                    .map(|prior| prior.value().to_vec())
            };
            drop(table);
            if physical.table == crate::layout::COMMITS.name() {
                apply_commits_locators(transaction, prior.as_deref(), physical.value)?;
            } else if physical.table == crate::layout::OUTBOX.name() {
                apply_intent_pending(transaction, key, prior.is_some(), physical.value)?;
            } else if physical.table == crate::layout::OUTBOX_STATUS.name() {
                // ADR-0420 Amendment 1: once its intent is held, a received
                // status put replaces the row its prior status names, which
                // must exist (a missing one is corruption, never repaired).
                crate::outbox_pending::apply_received_status(
                    transaction,
                    key,
                    prior.as_deref(),
                    physical.value,
                )?;
            }
        }
    }
    Ok(())
}

/// Inserts every row of one verified bootstrap page into an empty target
/// namespace table, failing closed on any duplicate key or invalid wire row.
/// Opens the target byte table once per page instead of twice per row while
/// preserving the exact predecessor and secondary-index semantics of
/// `check_predecessor` + `apply_mutation`.
pub(crate) fn apply_bootstrap_page(
    transaction: &WriteTransaction,
    page: &riffdb_storage_api::ReplicationBootstrapPageV3,
) -> Result<(), StorageError> {
    if page.rows().is_empty() {
        return Ok(());
    }
    let namespace = page.namespace();
    if namespace.is_retired_locator_table() {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    if namespace.metadata_key().is_some() {
        for row in page.rows() {
            let mutation =
                AuthoritativeMutationV3::put(row.namespace(), row.key(), None, row.value())
                    .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
            check_predecessor(transaction, &mutation)?;
            apply_mutation(transaction, &mutation)?;
        }
        return Ok(());
    }
    let table_name = namespace.table();
    if table_name == crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS.name() {
        crate::saga::invalidate_all_saga_coordinators();
    }
    if namespace.class() != riffdb_storage_api::ReplicationAuthorityClassV1::ReplicatedAuthoritative
    {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    let definition: TableDefinition<&[u8], &[u8]> = TableDefinition::new(table_name);
    {
        let mut table = transaction.open_table(definition).map_err(table_error)?;
        for row in page.rows() {
            if row.namespace() != namespace {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            let key = row.key();
            let value = row.value();
            if key.is_empty()
                || 44_usize
                    .checked_add(key.len())
                    .and_then(|bytes| bytes.checked_add(value.len()))
                    .is_none_or(|bytes| bytes > riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES)
            {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            if table
                .insert(key, value)
                .map_err(precommit_storage_error)?
                .is_some()
            {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
        }
    }
    if table_name == crate::layout::COMMITS.name() {
        let mut locator_rows = Vec::new();
        let mut event_keys = Vec::new();
        for row in page.rows() {
            if let Some(rows) = crate::command_locators::commits_value_rows(row.value())? {
                event_keys.extend(crate::outbox_pending::segment_event_keys(&rows));
                locator_rows.extend(rows);
            }
        }
        if !locator_rows.is_empty() {
            crate::command_locators::insert_segment_rows(transaction, &locator_rows)?;
        }
        if !event_keys.is_empty() {
            crate::outbox_pending::insert_from_status(transaction, &event_keys)?;
        }
    } else if table_name == crate::layout::OUTBOX.name() {
        for row in page.rows() {
            apply_intent_pending(transaction, row.key(), false, Some(row.value()))?;
        }
    } else if table_name == crate::layout::OUTBOX_STATUS.name() {
        for row in page.rows() {
            crate::outbox_pending::apply_received_status(
                transaction,
                row.key(),
                None,
                Some(row.value()),
            )?;
        }
    }
    Ok(())
}

/// A received COMMITS change keeps the ADR-0420 locator rows of exactly the
/// segments the table holds: a receipt never carries locator rows, so the
/// receiving engine derives them, in this transaction, from the segment it
/// inserts and from the before-image it removes. Replacing a row with the
/// same segment (a stub for its bytes) leaves its rows unchanged.
fn apply_commits_locators(
    transaction: &WriteTransaction,
    prior: Option<&[u8]>,
    value: Option<&[u8]>,
) -> Result<(), StorageError> {
    let before = prior
        .map(crate::command_locators::commits_value_rows)
        .transpose()?
        .flatten();
    let after = value
        .map(crate::command_locators::commits_value_rows)
        .transpose()?
        .flatten();
    if before == after {
        return Ok(());
    }
    // ADR-0420 Amendment 1: a removed segment's events lose whatever
    // pending-outbox row remains (a received prune), and an inserted
    // segment's events take the row their current status names, since a
    // received segment replacement can follow its events' statuses.
    if let Some(rows) = before {
        crate::command_locators::delete_segment_rows(transaction, &rows)?;
        crate::outbox_pending::remove_events(
            transaction,
            &crate::outbox_pending::segment_event_keys(&rows),
        )?;
    }
    if let Some(rows) = after {
        crate::command_locators::insert_segment_rows(transaction, &rows)?;
        crate::outbox_pending::insert_from_status(
            transaction,
            &crate::outbox_pending::segment_event_keys(&rows),
        )?;
    }
    Ok(())
}

/// A received standalone `OUTBOX` intent keeps its event's pending-outbox row
/// as a received segment does (ADR-0420 Amendment 1): an insert into an
/// absent row derives it from the event's status, a delete removes it.
fn apply_intent_pending(
    transaction: &WriteTransaction,
    key: &[u8],
    prior_present: bool,
    value: Option<&[u8]>,
) -> Result<(), StorageError> {
    match (prior_present, value) {
        (false, Some(_)) => crate::outbox_pending::insert_from_status(transaction, &[key.to_vec()]),
        (true, None) => crate::outbox_pending::remove_events(transaction, &[key.to_vec()]),
        _ => Ok(()),
    }
}
