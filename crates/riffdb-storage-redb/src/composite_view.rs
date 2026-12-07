//! Redb checkpoint roots bound to ADR-0104's immutable state overlay.
//!
//! WP-487 deliberately does not install these values as the production read
//! frontier. WP-488 owns publication after a known journal fence.

use std::sync::{OnceLock, RwLock};

#[path = "composite_provider_read.rs"]
mod provider_read;

use redb::TableDefinition;
#[cfg(test)]
use riffdb_storage_api::CompositeFrameV1;
use riffdb_storage_api::{
    BoundedCompositePage, CompositeCheckpointV1, CompositeMutationStage, CompositeOverlayBuilder,
    CompositeTableV1, CompositeViewBase, FrozenCompositeOverlay, StorageError, StorageErrorKind,
    StorageValueError,
};
use riffdb_types::{AdministrationSequence, CommitSequence, DatabaseId, SchemaHash};

use crate::checkpoint_root::CheckpointRoot;
use crate::codec::{
    IdempotencyRecordV1, decode_administration_audit_record_v1,
    decode_administration_sequence_allocator_v1, decode_application_sequence_allocator_v1,
    decode_database_identity_v1, decode_durable_event_v1, decode_entity_record_v1,
    decode_event_route_v1, decode_history_incarnation_v1, decode_idempotency_record_v1,
    decode_index_entry_v2, decode_index_epoch_v1, decode_pending_admission_v1,
    decode_provenance_record_v1, decode_record_registry_digest,
    decode_service_audit_request_index_v1, decode_vector_evidence_index_v1,
    decode_vector_evidence_v1, decode_vector_health_observation_v1, decode_vector_observation_v1,
};
use crate::error::{precommit_storage_error, storage_error, table_error};
#[cfg(test)]
use crate::journal::JournalFrame;
use crate::keys::{
    decode_application_sequence_key, decode_audit_by_request_key, decode_audit_key,
    decode_entity_key, decode_event_key, decode_event_route_key, decode_idempotency_key,
    decode_index_entry_key, decode_partition_index_key, decode_provenance_key,
    decode_vector_evidence_index_key, decode_vector_evidence_key,
    decode_vector_health_observation_key, decode_vector_observation_key,
};
use crate::layout::{META_DATABASE_ID, META_HISTORY_INCARNATION, META_RECORD_REGISTRY};
#[cfg(test)]
use crate::store::RedbOperationalPorts;
use crate::store::{read_administration_tail, read_commit_tail};

/// Unpublished builder that proves one overlay against one frozen redb root.
pub(crate) struct RedbCompositeViewBuilder {
    changelog: crate::changelog_v3_cursor::ChangelogSuffix,
    root: crate::checkpoint_root::CheckpointRootOwner,
    overlay: CompositeOverlayBuilder,
}

impl RedbCompositeViewBuilder {
    /// Captures one operational root and proves its checkpoint identity.
    #[cfg(test)]
    pub(crate) fn capture(
        ports: &RedbOperationalPorts,
        checkpoint_frame_hash: [u8; 32],
    ) -> Result<Self, StorageError> {
        let root = ports.begin_read()?.into_shared()?;
        Self::from_root(root, checkpoint_frame_hash)
    }

    pub(crate) fn from_root(
        root: crate::checkpoint_root::CheckpointRootOwner,
        checkpoint_frame_hash: [u8; 32],
    ) -> Result<Self, StorageError> {
        let checkpoint = checkpoint_identity(&root, checkpoint_frame_hash)?;
        Ok(Self {
            changelog: crate::changelog_v3_cursor::ChangelogSuffix::from_checkpoint(&root)?,
            root,
            overlay: CompositeOverlayBuilder::new(checkpoint),
        })
    }

    /// Applies one already-decoded journal frame after proving exact canonical
    /// table bytes and predecessor state against this root plus prior frames.
    #[cfg(test)]
    pub(crate) fn apply_frame(&mut self, frame: &JournalFrame) -> Result<(), StorageError> {
        let composite = frame.composite().map_err(corrupt_value)?;
        if frame.kind() == crate::journal::JournalFrameKind::RetentionPrune {
            let predecessor = self.overlay.clone().freeze();
            let mut stage = CompositeMutationStage::new(&predecessor);
            for mutation in frame.mutations() {
                apply_canonical_prune_mutation(
                    &mut stage,
                    &self.root,
                    mutation.composite().map_err(corrupt_value)?,
                )?;
            }
            let successor = stage.seal_frame(&composite).map_err(corrupt_value)?;
            self.overlay = CompositeOverlayBuilder::from_published(&successor);
            Ok(())
        } else {
            self.apply_composite_frame(&composite)
        }
    }

    /// Forks a captured published view into sole-writer private state without
    /// copying its complete suffix map.
    #[cfg(test)]
    pub(crate) fn from_published(
        published: &riffdb_types::OwnedCapacitySharedV1<RedbCompositeReadView>,
    ) -> Result<Self, StorageError> {
        Ok(Self {
            changelog: published.changelog.clone(),
            root: published.root.clone(),
            overlay: CompositeOverlayBuilder::from_published(&published.overlay),
        })
    }

    #[cfg(test)]
    fn apply_composite_frame(&mut self, frame: &CompositeFrameV1) -> Result<(), StorageError> {
        self.overlay
            .apply_frame(frame, &RedbCheckpointBase { root: &self.root })
            .map_err(corrupt_value)
    }

    /// Freezes one checkpoint-plus-suffix identity without publishing it.
    pub(crate) fn freeze(self) -> RedbCompositeReadView {
        RedbCompositeReadView {
            changelog: self.changelog,
            root: self.root,
            overlay: self.overlay.freeze(),
            snapshot_head: OnceLock::new(),
            provider: riffdb_types::exact_provider_budget_v1::SharedPhysicalOwnershipCell::new(),
            decoded_cache: OnceLock::new(),
            #[cfg(test)]
            destruction_observer: OnceLock::new(),
        }
    }
}

/// One immutable redb checkpoint and exact validated overlay.
pub(crate) struct RedbCompositeReadView {
    changelog: crate::changelog_v3_cursor::ChangelogSuffix,
    root: crate::checkpoint_root::CheckpointRootOwner,
    overlay: FrozenCompositeOverlay,
    /// The snapshot-visible application frontier of THIS view, derived once.
    ///
    /// Empty in every constructor below, so a successor can never inherit its
    /// predecessor's frontier: each one is a distinct published state.
    snapshot_head: OnceLock<Option<CommitSequence>>,
    // Actual shared view metadata remains charged until its final owner drops.
    provider: riffdb_types::exact_provider_budget_v1::SharedPhysicalOwnershipCell,
    decoded_cache: OnceLock<crate::checkpoint_root::SnapshotDecodedCache>,
    // Test-only numerical witness, never a semantic graph owner or authority.
    // Its inline cell is included in DESCRIPTOR_BYTES's actual Self layout;
    // the external AtomicBool belongs to the test, like its barriers.
    #[cfg(test)]
    destruction_observer: OnceLock<CompositeDestructionObserver>,
}

/// Redb-rooted private mutation stage for one command subgroup.
pub(crate) struct RedbCompositeMutationStage {
    changelog: crate::changelog_v3_cursor::ChangelogSuffix,
    root: crate::checkpoint_root::CheckpointRootOwner,
    stage: CompositeMutationStage,
    /// Staged command segments by mutation index, with the summary their
    /// history stub carries (ADR-0263 Decision 4) and the locator rows the
    /// writer derived from them (ADR-0420 decision 2).
    segments: Vec<StagedSegment>,
}

/// The locator rows the writer derived from one segment it built, shared with
/// that segment's checkpoint so materialization writes them without decoding
/// the segment again.
pub(crate) type StagedLocatorRows = std::sync::Arc<[crate::command_locators::LocatorRow]>;

/// One staged command segment: its mutation index, stub summary and rows.
pub(crate) type StagedSegment = (
    usize,
    crate::history_stub::SegmentSummary,
    StagedLocatorRows,
);

impl RedbCompositeMutationStage {
    pub(crate) fn staged_mutations(&self) -> &[riffdb_storage_api::CompositeMutationV1] {
        self.stage.staged_mutations()
    }

    pub(crate) fn from_published(
        published: &riffdb_types::OwnedCapacitySharedV1<RedbCompositeReadView>,
    ) -> Result<Self, StorageError> {
        Ok(Self {
            changelog: published.changelog.clone(),
            root: published.root.clone(),
            stage: CompositeMutationStage::new(&published.overlay),
            segments: Vec::new(),
        })
    }

    /// Records that the mutation just staged inserted the command segment
    /// `summary` describes, whose locator rows are `rows`.
    pub(crate) fn note_staged_segment(
        &mut self,
        summary: crate::history_stub::SegmentSummary,
        rows: StagedLocatorRows,
    ) {
        if let Some(index) = self.stage.mutation_count().checked_sub(1) {
            self.segments.push((index, summary, rows));
        }
    }

    pub(crate) fn take_segments(&mut self) -> Vec<StagedSegment> {
        std::mem::take(&mut self.segments)
    }

    pub(crate) fn restore_segments(&mut self, segments: Vec<StagedSegment>) {
        self.segments = segments;
    }

    /// Replaces each staged command segment in the private overlay with its
    /// history stub at `locator`, the frame this stage seals into. The
    /// uncheckpointed overlay then charges a locator, not the segment, and
    /// readers resolve it from the retained frame (ADR-0263 Decision 4).
    /// Returns each staged segment's summary by mutation index.
    pub(crate) fn represent_segments(
        &mut self,
        locator: crate::history_stub::StubLocator,
    ) -> Result<Vec<StagedSegment>, StorageError> {
        let segments = std::mem::take(&mut self.segments);
        for (index, summary, _) in &segments {
            let stub = locator.summary_stub(*summary)?;
            self.stage
                .represent_staged(*index, &stub)
                .map_err(corrupt_value)?;
        }
        Ok(segments)
    }

    pub(crate) fn apply(
        &mut self,
        mutation: &crate::journal::JournalMutation,
    ) -> Result<(), StorageError> {
        let composite = mutation.composite().map_err(corrupt_value)?;
        let prior_status = self.prior_status(mutation)?;
        self.stage
            .apply(composite, &RedbCheckpointBase { root: &self.root })
            .map_err(corrupt_value)?;
        // ADR-0420 decision 3: replaying a frame re-derives the locator puts
        // of each command segment it freshly inserts.
        if let (crate::journal::JournalTable::Commits, Some(value), None) =
            (mutation.table(), mutation.value(), mutation.expected_hash())
            && let Some(rows) = crate::command_locators::canonical_segment_rows(value)?
        {
            self.stage_locator_rows(&rows)?;
        }
        self.stage_outbox_derivation(mutation, prior_status.as_deref())
    }

    /// The current status row a staged `OUTBOX_STATUS` mutation replaces,
    /// read before it is applied; `None` for any other table.
    fn prior_status(
        &self,
        mutation: &crate::journal::JournalMutation,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        if mutation.table() != crate::journal::JournalTable::OutboxStatus {
            return Ok(None);
        }
        self.resolve_point(CompositeTableV1::OutboxStatus, mutation.key())
    }

    /// Stages one segment's derived locator rows as overlay puts the sealed
    /// frame never carries (ADR-0420 decision 3), and the state-1
    /// pending-outbox row of each of its events (Amendment 1 decision 3).
    pub(crate) fn stage_locator_rows(
        &mut self,
        rows: &[crate::command_locators::LocatorRow],
    ) -> Result<(), StorageError> {
        // One batch per derived table: admitted once and inserted in key order.
        let puts = rows
            .iter()
            .map(|(key, value)| (key.as_ref(), &value[..]))
            .collect::<Vec<_>>();
        self.stage
            .stage_derived_puts(CompositeTableV1::CommandLocators, &puts)
            .map_err(corrupt_value)?;
        let pending_kind = crate::command_locators::kind_tag(
            riffdb_storage_api::CommandDerivedIndexKindV1::PendingOutbox,
        );
        let pending_keys = rows
            .iter()
            .filter(|(key, _)| key.first() == Some(&pending_kind))
            .map(|(key, _)| {
                crate::outbox_pending::encode_key(crate::outbox_pending::STATE_PENDING, &key[1..])
            })
            .collect::<Vec<_>>();
        if !pending_keys.is_empty() {
            let pending_puts = pending_keys
                .iter()
                .map(|key| (key.as_slice(), crate::outbox_pending::VALUE.as_slice()))
                .collect::<Vec<_>>();
            self.stage
                .stage_derived_puts(CompositeTableV1::OutboxPending, &pending_puts)
                .map_err(corrupt_value)?;
        }
        Ok(())
    }

    /// Stages the pending-outbox rows a just-applied intent or status
    /// mutation implies, exactly as materialization derives them (ADR-0420
    /// Amendment 1 decision 3): a fresh standalone intent puts state 1, and a
    /// status put moves its event's row from the state `prior_status` names
    /// to the new one. Status deletes (prunes) imply nothing.
    fn stage_outbox_derivation(
        &mut self,
        mutation: &crate::journal::JournalMutation,
        prior_status: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        match (mutation.table(), mutation.value(), mutation.expected_hash()) {
            (crate::journal::JournalTable::Outbox, Some(_), None) => {
                self.stage_pending_put(crate::outbox_pending::STATE_PENDING, mutation.key())
            }
            (crate::journal::JournalTable::OutboxStatus, Some(value), _) => {
                let (delete, put) =
                    crate::outbox_pending::status_change(prior_status, Some(value))?;
                if let Some(state) = delete {
                    let key = crate::outbox_pending::encode_key(state, mutation.key());
                    let current = self
                        .resolve_point(CompositeTableV1::OutboxPending, &key)?
                        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
                    crate::outbox_pending::decode_value(&current)?;
                    let delete = riffdb_storage_api::CompositeMutationV1::delete_matching(
                        CompositeTableV1::OutboxPending,
                        key,
                        &current,
                    )
                    .map_err(corrupt_value)?;
                    self.stage
                        .stage_derived_delete(delete, &current)
                        .map_err(corrupt_value)?;
                }
                if let Some(state) = put {
                    self.stage_pending_put(state, mutation.key())?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn stage_pending_put(&mut self, state: u8, event_key: &[u8]) -> Result<(), StorageError> {
        let key = crate::outbox_pending::encode_key(state, event_key);
        self.stage
            .stage_derived_puts(
                CompositeTableV1::OutboxPending,
                &[(key.as_slice(), crate::outbox_pending::VALUE.as_slice())],
            )
            .map_err(corrupt_value)
    }

    /// Validates a prune against the actual pinned view, resolving command
    /// history stubs before checking the frame's canonical before-image hash.
    /// The stage retains that canonical mutation for its receipt and checkpoint;
    /// it never substitutes a physical stub digest into a durable frame.
    pub(crate) fn apply_prune(
        &mut self,
        mutation: &crate::journal::JournalMutation,
    ) -> Result<(), StorageError> {
        apply_canonical_prune_mutation(
            &mut self.stage,
            &self.root,
            mutation.composite().map_err(corrupt_value)?,
        )
    }

    /// Applies a mutation against bytes read from this exact private stage by
    /// the sole writer immediately before mutation construction.
    pub(crate) fn apply_with_observed_current(
        &mut self,
        mutation: &crate::journal::JournalMutation,
        observed_current: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        let composite = mutation.composite().map_err(corrupt_value)?;
        self.stage
            .apply_with_observed_current(
                composite,
                observed_current,
                &RedbCheckpointBase { root: &self.root },
            )
            .map_err(corrupt_value)?;
        self.stage_outbox_derivation(mutation, observed_current)
    }

    /// Consumes canonical record bytes and exact current bytes already proven
    /// by the storage-owned typed staging path.
    pub(crate) fn apply_with_proven_current(
        &mut self,
        mutation: &crate::journal::JournalMutation,
        proven_current: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        let composite = mutation.composite().map_err(corrupt_value)?;
        self.stage
            .apply_with_proven_current(composite, proven_current)
            .map_err(corrupt_value)?;
        self.stage_outbox_derivation(mutation, proven_current)
    }

    pub(crate) fn resolve_point(
        &self,
        table: CompositeTableV1,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StorageError> {
        self.stage
            .resolve_point(&RedbCheckpointBase { root: &self.root }, table, key)
            .map_err(corrupt_value)
    }

    /// Reads one capability from the immutable root paired with this private
    /// application overlay. Capability rows are not journal tables, and the
    /// global mutation gate prevents administration from changing them while
    /// the owning command epoch is open.
    pub(crate) fn read_capability_bytes(
        &self,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let table = self
            .root
            .capability_table()
            .map_err(crate::error::table_error)?;
        table
            .get(key)
            .map_err(crate::error::precommit_storage_error)
            .map(|value| value.map(|value| value.value().to_vec()))
    }

    pub(crate) fn root_transaction(&self) -> &redb::ReadTransaction {
        self.root.transaction()
    }

    pub(crate) fn mutation_count(&self) -> usize {
        self.stage.mutation_count()
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn seal_encoded_frame(
        self,
        kind: riffdb_storage_api::CompositeFrameKindV1,
        database_id: DatabaseId,
        predecessor_application: Option<CommitSequence>,
        covered_application: Option<CommitSequence>,
        predecessor_administration: Option<AdministrationSequence>,
        covered_administration: Option<AdministrationSequence>,
        transition_count: u16,
        encoded_bytes: usize,
        previous_hash: [u8; 32],
        frame_hash: [u8; 32],
    ) -> Result<RedbCompositeReadView, StorageError> {
        let overlay = self
            .stage
            .seal_encoded_frame(
                kind,
                database_id,
                predecessor_application,
                covered_application,
                predecessor_administration,
                covered_administration,
                transition_count,
                encoded_bytes,
                previous_hash,
                frame_hash,
            )
            .map_err(corrupt_value)?;
        Ok(RedbCompositeReadView {
            changelog: self.changelog,
            root: self.root,
            overlay,
            snapshot_head: OnceLock::new(),
            provider: riffdb_types::exact_provider_budget_v1::SharedPhysicalOwnershipCell::new(),
            decoded_cache: OnceLock::new(),
            #[cfg(test)]
            destruction_observer: OnceLock::new(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn seal_encoded_frame_with_mutations(
        self,
        kind: riffdb_storage_api::CompositeFrameKindV1,
        database_id: DatabaseId,
        predecessor_application: Option<CommitSequence>,
        covered_application: Option<CommitSequence>,
        predecessor_administration: Option<AdministrationSequence>,
        covered_administration: Option<AdministrationSequence>,
        transition_count: u16,
        encoded_bytes: usize,
        previous_hash: [u8; 32],
        frame_hash: [u8; 32],
    ) -> Result<
        (
            RedbCompositeReadView,
            Vec<riffdb_storage_api::CompositeMutationV1>,
        ),
        StorageError,
    > {
        let (overlay, mutations) = self
            .stage
            .seal_encoded_frame_with_mutations(
                kind,
                database_id,
                predecessor_application,
                covered_application,
                predecessor_administration,
                covered_administration,
                transition_count,
                encoded_bytes,
                previous_hash,
                frame_hash,
            )
            .map_err(corrupt_value)?;
        Ok((
            RedbCompositeReadView {
                changelog: self.changelog,
                root: self.root,
                overlay,
                snapshot_head: OnceLock::new(),
                provider: riffdb_types::exact_provider_budget_v1::SharedPhysicalOwnershipCell::new(
                ),
                decoded_cache: OnceLock::new(),
                #[cfg(test)]
                destruction_observer: OnceLock::new(),
            },
            mutations,
        ))
    }

    pub(crate) fn read_checkpoint_bytes(
        &self,
        definition: TableDefinition<'static, &'static [u8], &'static [u8]>,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StorageError> {
        self.root
            .open_table(definition)
            .map_err(table_error)?
            .get(key)
            .map_err(precommit_storage_error)
            .map(|value| value.map(|value| value.value().to_vec()))
    }

    pub(crate) fn merge_bounded(
        &self,
        table: CompositeTableV1,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
        max_rows: usize,
        max_inspected: usize,
    ) -> Result<BoundedCompositePage, StorageError> {
        let base = self
            .root
            .journal_byte_table(journal_table(table))
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .map_err(table_error)?;
        let end = end_exclusive
            .map(std::ops::Bound::Excluded)
            .unwrap_or(std::ops::Bound::Unbounded);
        let rows = base
            .range::<&[u8]>((std::ops::Bound::Included(start_inclusive), end))
            .map_err(precommit_storage_error)?
            .map(|row| {
                row.map(|(key, value)| {
                    (
                        key.value().to_vec().into_boxed_slice(),
                        value.value().to_vec().into_boxed_slice(),
                    )
                })
                .map_err(invalid_shape)
            });
        // ADR-0420 Amendment 6: the checkpoint's deferred-rows map.
        let rows = crate::deferred_rows::merge_range(
            self.root.deferred_rows(),
            journal_table(table),
            start_inclusive,
            end_exclusive,
            false,
            rows,
            || StorageValueError::InvalidShape,
        );
        self.stage
            .merge_bounded(
                table,
                rows,
                start_inclusive,
                end_exclusive,
                max_rows,
                max_inspected.saturating_add(
                    self.stage
                        .table_tombstone_count(table)
                        .max(riffdb_storage_api::MAX_COMPOSITE_OVERLAY_TRANSITIONS),
                ),
            )
            .map_err(corrupt_value)
    }

    pub(crate) fn merge_bounded_reverse(
        &self,
        table: CompositeTableV1,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
        max_rows: usize,
        max_inspected: usize,
    ) -> Result<BoundedCompositePage, StorageError> {
        let base = self
            .root
            .journal_byte_table(journal_table(table))
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .map_err(table_error)?;
        let end = end_exclusive
            .map(std::ops::Bound::Excluded)
            .unwrap_or(std::ops::Bound::Unbounded);
        let rows = base
            .range::<&[u8]>((std::ops::Bound::Included(start_inclusive), end))
            .map_err(precommit_storage_error)?
            .rev()
            .map(|row| {
                row.map(|(key, value)| {
                    (
                        key.value().to_vec().into_boxed_slice(),
                        value.value().to_vec().into_boxed_slice(),
                    )
                })
                .map_err(invalid_shape)
            });
        let rows = crate::deferred_rows::merge_range(
            self.root.deferred_rows(),
            journal_table(table),
            start_inclusive,
            end_exclusive,
            true,
            rows,
            || StorageValueError::InvalidShape,
        );
        self.stage
            .merge_bounded_reverse(
                table,
                rows,
                start_inclusive,
                end_exclusive,
                max_rows,
                max_inspected.saturating_add(
                    self.stage
                        .table_tombstone_count(table)
                        .max(riffdb_storage_api::MAX_COMPOSITE_OVERLAY_TRANSITIONS),
                ),
            )
            .map_err(corrupt_value)
    }
}

/// One atomic publication cell for a checkpoint-plus-overlay read view.
///
/// Publication compares the exact captured predecessor object, not merely its
/// numeric frontier. A late fence can therefore never replace a newer view.
pub(crate) struct RedbCompositePublication {
    current: RwLock<riffdb_types::OwnedCapacitySharedV1<RedbCompositeReadView>>,
}

impl RedbCompositePublication {
    pub(crate) fn new(initial: RedbCompositeReadView) -> Self {
        Self {
            current: RwLock::new(riffdb_types::OwnedCapacitySharedV1::new(initial)),
        }
    }

    pub(crate) fn capture(
        &self,
    ) -> Result<riffdb_types::OwnedCapacitySharedV1<RedbCompositeReadView>, StorageError> {
        self.current
            .read()
            .map(|current| (current).clone())
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))
    }

    pub(crate) fn source_identity(
        &self,
    ) -> Result<crate::source_validation_pin::SourceIdentity, StorageError> {
        self.current
            .read()
            .map(
                |current| crate::source_validation_pin::SourceIdentity::Composite {
                    checkpoint: current.checkpoint_root().identity(),
                    frame_hash: current.overlay().terminal_frame_hash(),
                },
            )
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))
    }

    pub(crate) fn overlay_charged_bytes(&self) -> Result<usize, StorageError> {
        self.current
            .read()
            .map(|current| current.overlay.charged_bytes())
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))
    }

    pub(crate) fn publish_successor(
        &self,
        expected: &riffdb_types::OwnedCapacitySharedV1<RedbCompositeReadView>,
        successor: riffdb_types::OwnedCapacitySharedV1<RedbCompositeReadView>,
    ) -> Result<riffdb_types::OwnedCapacitySharedV1<RedbCompositeReadView>, StorageError> {
        let mut current = self
            .current
            .write()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?;
        if !current.same_allocation(expected)
            || !successor.root.same_allocation(&expected.root)
            || successor.overlay.checkpoint() != expected.overlay.checkpoint()
            || successor.overlay.transition_count() <= expected.overlay.transition_count()
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        *current = (successor).clone();
        Ok(successor)
    }

    /// Replaces only the physical checkpoint beneath an identical logical
    /// published frontier after asynchronous materialization succeeds.
    pub(crate) fn publish_rebased(
        &self,
        expected: &riffdb_types::OwnedCapacitySharedV1<RedbCompositeReadView>,
        successor: riffdb_types::OwnedCapacitySharedV1<RedbCompositeReadView>,
    ) -> Result<riffdb_types::OwnedCapacitySharedV1<RedbCompositeReadView>, StorageError> {
        let mut current = self
            .current
            .write()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?;
        if !current.same_allocation(expected)
            || successor.root.same_allocation(&expected.root)
            || successor.overlay.published_application() != expected.overlay.published_application()
            || successor.overlay.published_administration()
                != expected.overlay.published_administration()
            || successor.overlay.terminal_frame_hash() != expected.overlay.terminal_frame_hash()
            || successor.overlay.checkpoint().application_frontier()
                < expected.overlay.checkpoint().application_frontier()
            || successor.overlay.checkpoint().administration_frontier()
                < expected.overlay.checkpoint().administration_frontier()
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        *current = (successor).clone();
        Ok(successor)
    }
}

/// Private rebase preparation owns only its newly constructed contents. The
/// completed checkpoint keeps its move-only descriptor until this entire
/// fallible preparation succeeds; cancellation never consumes that reservation.
pub(crate) struct PreparedRedbCompositeRebase {
    changelog: crate::changelog_v3_cursor::ChangelogSuffix,
    root: crate::checkpoint_root::CheckpointRootOwner,
    overlay: FrozenCompositeOverlay,
}

impl PreparedRedbCompositeRebase {
    #[cfg(feature = "test-fixtures")]
    pub(crate) fn from_parts_for_test(
        changelog: crate::changelog_v3_cursor::ChangelogSuffix,
        root: crate::checkpoint_root::CheckpointRootOwner,
        overlay: FrozenCompositeOverlay,
    ) -> Self {
        Self {
            changelog,
            root,
            overlay,
        }
    }

    pub(crate) fn finish(self) -> RedbCompositeReadView {
        RedbCompositeReadView {
            changelog: self.changelog,
            root: self.root,
            overlay: self.overlay,
            snapshot_head: OnceLock::new(),
            provider: riffdb_types::exact_provider_budget_v1::SharedPhysicalOwnershipCell::new(),
            decoded_cache: OnceLock::new(),
            #[cfg(test)]
            destruction_observer: OnceLock::new(),
        }
    }
}

#[cfg(test)]
struct CompositeDestructionObserver(std::sync::Arc<std::sync::atomic::AtomicBool>);
#[cfg(test)]
impl Drop for CompositeDestructionObserver {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::Release);
    }
}

impl RedbCompositeReadView {
    #[cfg(test)]
    pub(crate) fn destruction_observer_for_test(
        &self,
    ) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
        self.destruction_observer
            .get_or_init(|| {
                CompositeDestructionObserver(std::sync::Arc::new(
                    std::sync::atomic::AtomicBool::new(false),
                ))
            })
            .0
            .clone()
    }

    pub(crate) fn provider_metadata_needed(
        &self,
        budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    ) -> Result<u64, StorageError> {
        self.provider
            .provider_ownership_needed(self.provider_metadata_bound()?, budget)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))
    }
    pub(crate) fn prepare_provider_metadata_from(
        &self,
        work: &mut riffdb_types::exact_provider_budget_v1::Reservation,
        budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    ) -> Result<
        riffdb_types::exact_provider_budget_v1::PreparedSharedPhysicalOwnership<'_>,
        StorageError,
    > {
        self.provider
            .prepare_provider_ownership_from(self.provider_metadata_bound()?, work, budget)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))
    }
    /// The view's and one mutation stage's fixed inline metadata.
    pub(crate) const DESCRIPTOR_BYTES: usize =
        std::mem::size_of::<Self>() + std::mem::size_of::<RedbCompositeMutationStage>() + 128;

    fn provider_metadata_bound(&self) -> Result<u64, StorageError> {
        u64::try_from(Self::DESCRIPTOR_BYTES + 128)
            .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))
    }
    /// Cached native ownership retained by a provider pin, excluding locator
    /// generations which have their own shared provider accounting owners.
    #[cfg(test)]
    pub(crate) fn retained_provider_nonlocator_bound(&self) -> Result<u64, StorageError> {
        let bytes = self
            .root
            .retained_history_custody_bound()
            .checked_add(Self::DESCRIPTOR_BYTES)
            .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
        u64::try_from(bytes).map_err(|_| storage_error(StorageErrorKind::LimitExceeded))
    }

    pub(crate) fn changelog_suffix(&self) -> &crate::changelog_v3_cursor::ChangelogSuffix {
        &self.changelog
    }

    pub(crate) fn append_changelog_source(
        &mut self,
        successor: Option<(
            riffdb_storage_api::AuthoritativeTransactionBindingV3,
            riffdb_storage_api::ChangelogHistoryStateV3,
        )>,
        attribution: riffdb_storage_api::ChangelogAttributionV3,
        mutations: crate::changelog_v3_cursor::SharedSourceMutations,
        encoded_bytes: usize,
    ) -> Result<(), StorageError> {
        self.changelog
            .append(successor, attribution, mutations, encoded_bytes)
    }

    pub(crate) fn apply_source_cut(
        &mut self,
        proof: &crate::journal::SourceReclamationProof,
    ) -> Result<(), StorageError> {
        self.changelog.apply_source_cut(proof)
    }

    pub(crate) fn checkpoint_root(&self) -> &CheckpointRoot {
        &self.root
    }

    pub(crate) fn checkpoint_root_shared(&self) -> crate::checkpoint_root::CheckpointRootOwner {
        (self.root).clone()
    }

    pub(crate) fn checkpoint_root_pin(&self) -> &crate::checkpoint_root::CheckpointRootOwner {
        &self.root
    }

    pub(crate) fn overlay(&self) -> &FrozenCompositeOverlay {
        &self.overlay
    }

    /// Resolves the snapshot-visible application frontier once per view.
    ///
    /// `derive` is the complete uncached derivation, including the cross-check
    /// that the overlay's published application frontier equals the allocator's
    /// predecessor. Both inputs are fixed for this view's whole life — the
    /// overlay is frozen and the checkpoint root is one immutable snapshot — so
    /// deriving once and reusing the answer is exactly equivalent to deriving
    /// it per access, and the cross-check still runs against the same state it
    /// guards. A published successor is a different view with its own empty
    /// cell, so an advancing frontier is never masked.
    ///
    /// A failure is not cached, so a corrupt allocator, or a checkpoint that
    /// disagrees with its overlay, can never be converted into a frontier.
    /// Provider copying may use only an already validated frontier on this
    /// immutable root; it cannot start an unadmitted metadata decode.
    pub(crate) fn cached_provider_snapshot_head_v1(&self) -> Option<Option<CommitSequence>> {
        self.snapshot_head.get().copied()
    }

    pub(crate) fn decoded_cache(&self) -> &crate::checkpoint_root::SnapshotDecodedCache {
        self.decoded_cache
            .get_or_init(crate::checkpoint_root::SnapshotDecodedCache::default)
    }

    pub(crate) fn snapshot_head<E>(
        &self,
        derive: impl FnOnce() -> Result<Option<CommitSequence>, E>,
    ) -> Result<Option<CommitSequence>, E> {
        crate::checkpoint_root::derive_once(&self.snapshot_head, derive)
    }

    /// Re-roots the exact published successor after `covered` has become the
    /// durable redb checkpoint, retaining only concurrent newer final states.
    pub(crate) fn prepare_rebase_after(
        &self,
        covered: &Self,
        root: crate::checkpoint_root::CheckpointRootOwner,
        checkpoint_frame_hash: [u8; 32],
    ) -> Result<PreparedRedbCompositeRebase, StorageError> {
        let checkpoint = checkpoint_identity(&root, checkpoint_frame_hash)?;
        let overlay = self
            .overlay
            .rebase_after(&covered.overlay, checkpoint)
            .map_err(corrupt_value)?;
        let changelog = self.changelog.rebase_after(&covered.changelog, &root)?;
        Ok(PreparedRedbCompositeRebase {
            changelog,
            root,
            overlay,
        })
    }

    /// Replaces only the underlying checkpoint root after a Standard deferred-row
    /// fold commits without changing any frontier, suffix or changelog state.
    pub(crate) fn with_folded_checkpoint_root(
        &self,
        root: crate::checkpoint_root::CheckpointRootOwner,
    ) -> Result<Self, StorageError> {
        let identity = checkpoint_identity(&root, self.overlay.checkpoint().terminal_frame_hash())?;
        if &identity != self.overlay.checkpoint() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        Ok(PreparedRedbCompositeRebase {
            changelog: self.changelog.clone(),
            root,
            overlay: self.overlay.clone(),
        }
        .finish())
    }

    pub(crate) fn resolve_point(
        &self,
        table: CompositeTableV1,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StorageError> {
        self.overlay
            .resolve_point(&RedbCheckpointBase { root: &self.root }, table, key)
            .map_err(corrupt_value)
    }

    /// Merges one bounded byte-table range through this exact captured view.
    pub(crate) fn merge_bounded(
        &self,
        table: CompositeTableV1,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
        max_rows: usize,
        max_inspected: usize,
    ) -> Result<BoundedCompositePage, StorageError> {
        let base = self
            .root
            .journal_byte_table(journal_table(table))
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .map_err(table_error)?;
        let end = end_exclusive
            .map(std::ops::Bound::Excluded)
            .unwrap_or(std::ops::Bound::Unbounded);
        let rows = base
            .range::<&[u8]>((std::ops::Bound::Included(start_inclusive), end))
            .map_err(precommit_storage_error)?
            .map(|row| {
                row.map(|(key, value)| {
                    (
                        key.value().to_vec().into_boxed_slice(),
                        value.value().to_vec().into_boxed_slice(),
                    )
                })
                .map_err(invalid_shape)
            });
        // ADR-0420 Amendment 6: the checkpoint's deferred-rows map.
        let rows = crate::deferred_rows::merge_range(
            self.root.deferred_rows(),
            journal_table(table),
            start_inclusive,
            end_exclusive,
            false,
            rows,
            || StorageValueError::InvalidShape,
        );
        self.overlay
            .merge_bounded(
                table,
                rows,
                start_inclusive,
                end_exclusive,
                max_rows,
                max_inspected,
            )
            .map_err(corrupt_value)
    }

    /// Merges one bounded byte-table range in descending key order through
    /// this exact captured view.
    pub(crate) fn merge_bounded_reverse(
        &self,
        table: CompositeTableV1,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
        max_rows: usize,
        max_inspected: usize,
    ) -> Result<BoundedCompositePage, StorageError> {
        let base = self
            .root
            .journal_byte_table(journal_table(table))
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .map_err(table_error)?;
        let end = end_exclusive
            .map(std::ops::Bound::Excluded)
            .unwrap_or(std::ops::Bound::Unbounded);
        let rows = base
            .range::<&[u8]>((std::ops::Bound::Included(start_inclusive), end))
            .map_err(precommit_storage_error)?
            .rev()
            .map(|row| {
                row.map(|(key, value)| {
                    (
                        key.value().to_vec().into_boxed_slice(),
                        value.value().to_vec().into_boxed_slice(),
                    )
                })
                .map_err(invalid_shape)
            });
        let rows = crate::deferred_rows::merge_range(
            self.root.deferred_rows(),
            journal_table(table),
            start_inclusive,
            end_exclusive,
            true,
            rows,
            || StorageValueError::InvalidShape,
        );
        self.overlay
            .merge_bounded_reverse(
                table,
                rows,
                start_inclusive,
                end_exclusive,
                max_rows,
                max_inspected,
            )
            .map_err(corrupt_value)
    }
}

fn apply_canonical_prune_mutation(
    stage: &mut CompositeMutationStage,
    root: &CheckpointRoot,
    mutation: riffdb_storage_api::CompositeMutationV1,
) -> Result<(), StorageError> {
    let base = RedbCheckpointBase { root };
    base.validate_entry(mutation.table(), mutation.key(), mutation.value())
        .map_err(corrupt_value)?;
    let current = stage
        .resolve_point(&base, mutation.table(), mutation.key())
        .map_err(corrupt_value)?;
    let canonical = if mutation.table() == CompositeTableV1::Commits {
        if mutation.value().is_some() {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        current
            .as_deref()
            .map(crate::history_stub::resolve_commits_value)
            .transpose()?
    } else {
        current.as_deref().map(std::borrow::Cow::Borrowed)
    };
    // This storage-owned path observed the current value from this exact stage
    // and validated its stored encoding above. The shared stage independently
    // checks the supplied canonical bytes against the mutation's expected hash.
    stage
        .apply_with_proven_current(mutation, canonical.as_deref())
        .map_err(corrupt_value)
}

struct RedbCheckpointBase<'root> {
    root: &'root CheckpointRoot,
}

impl CompositeViewBase for RedbCheckpointBase<'_> {
    fn read_base(
        &self,
        table: CompositeTableV1,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StorageValueError> {
        self.root
            .read_value(journal_table(table), key)
            .map_err(|_| StorageValueError::InvalidShape)
    }

    fn validate_entry(
        &self,
        table: CompositeTableV1,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<(), StorageValueError> {
        validate_canonical_entry(table, key, value)
    }
}

fn checkpoint_identity(
    root: &CheckpointRoot,
    checkpoint_frame_hash: [u8; 32],
) -> Result<CompositeCheckpointV1, StorageError> {
    let meta = root.meta_table().map_err(table_error)?;
    let database_bytes = required_meta(meta, META_DATABASE_ID)?;
    let history_bytes = required_meta(meta, META_HISTORY_INCARNATION)?;
    let registry_bytes = required_meta(meta, META_RECORD_REGISTRY)?;
    let database_id = decode_database_identity_v1(&database_bytes)?.into_parts().0;
    let history_incarnation = decode_history_incarnation_v1(&history_bytes)?
        .into_parts()
        .0;
    let registry_digest: SchemaHash = decode_record_registry_digest(&registry_bytes)?
        .into_parts()
        .0;
    let application_frontier = read_commit_tail(root)?;
    let administration_frontier = read_administration_tail(root)?;
    CompositeCheckpointV1::new(
        database_id,
        history_incarnation,
        registry_digest,
        application_frontier,
        administration_frontier,
        checkpoint_frame_hash,
    )
    .map_err(corrupt_value)
}

fn required_meta(
    meta: &redb::ReadOnlyTable<&'static str, &'static [u8]>,
    key: &str,
) -> Result<Vec<u8>, StorageError> {
    meta.get(key)
        .map_err(precommit_storage_error)?
        .map(|value| value.value().to_vec())
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))
}

fn validate_canonical_entry(
    table: CompositeTableV1,
    key: &[u8],
    value: Option<&[u8]>,
) -> Result<(), StorageValueError> {
    match table {
        CompositeTableV1::Meta => {
            let key = std::str::from_utf8(key).map_err(invalid_shape)?;
            if key == crate::layout::META_VALIDATED_PREFIX_CHECKPOINT {
                return if value.is_none() {
                    Ok(())
                } else {
                    Err(StorageValueError::InvalidShape)
                };
            }
            let value = value.ok_or(StorageValueError::InvalidShape)?;
            match key {
                crate::layout::META_RETENTION_WATERMARK => {
                    riffdb_storage_api::decode_retention_watermark_v1(value)
                        .map_err(invalid_shape)?;
                }
                crate::layout::META_APPLICATION_SEQUENCE => {
                    decode_application_sequence_allocator_v1(value).map_err(invalid_shape)?;
                }
                crate::layout::META_ADMINISTRATION_SEQUENCE => {
                    decode_administration_sequence_allocator_v1(value).map_err(invalid_shape)?;
                }
                key if Some(key)
                    == riffdb_storage_api::AuthoritativeNamespaceV1::NextChangelogTransaction
                        .metadata_key() =>
                {
                    riffdb_storage_api::proto_codec::decode_changelog_transaction_allocator_v3(
                        value,
                    )
                    .map_err(invalid_shape)?;
                }
                _ => return Err(StorageValueError::InvalidShape),
            }
        }
        CompositeTableV1::HistoryTombstones => {
            let sequence = decode_application_sequence_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let row = riffdb_storage_api::decode_history_tombstone_v1(value)
                    .map_err(invalid_shape)?;
                if row.value().first_sequence() != sequence.get() {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
        CompositeTableV1::ApplicationInstallationCampaigns => {
            let value = value.ok_or(StorageValueError::InvalidShape)?;
            if crate::saga::decode_saga_row_if_present(key, value)
                .map_err(invalid_shape)?
                .is_none()
            {
                return Err(StorageValueError::InvalidShape);
            }
        }
        CompositeTableV1::EventConsumers => {
            let identity = crate::keys::decode_event_consumer_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let row = riffdb_storage_api::proto_codec::decode_event_consumer_v1(value)
                    .map_err(invalid_shape)?;
                if row.value().identity().identity_hash() != identity {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
        CompositeTableV1::EventConsumerDeliveries => {
            let (identity, event) =
                crate::keys::decode_event_consumer_delivery_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let row = riffdb_storage_api::proto_codec::decode_event_consumer_delivery_v1(value)
                    .map_err(invalid_shape)?;
                if row.value().consumer_identity_hash() != identity
                    || row.value().event_id() != event
                {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
        CompositeTableV1::OutboxStatus => {
            let event = decode_event_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let row =
                    riffdb_storage_api::decode_outbox_status_v1(value).map_err(invalid_shape)?;
                if row.value().event_id() != event {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
        CompositeTableV1::Entities => {
            let physical = decode_entity_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let decoded = decode_entity_record_v1(value).map_err(invalid_shape)?;
                if decoded.value().target().key() != &physical {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
        CompositeTableV1::SecondaryIndexes => {
            let physical = decode_index_entry_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let decoded = decode_index_entry_v2(value).map_err(invalid_shape)?;
                if decoded.value().key() != &physical {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
        CompositeTableV1::IndexEpochs => {
            let physical = decode_partition_index_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let decoded = decode_index_epoch_v1(value).map_err(invalid_shape)?;
                if decoded.value().target() != &physical {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
        // ADR-0165 locator rows: the key must decode as its own kind and the
        // value must decode as a command locator. Anything else is closed here
        // rather than reaching a reader that could report absence.
        // ADR-0420 rows: the key must name a closed kind and the value must be
        // the exact versioned record for that kind.
        CompositeTableV1::CommandLocators => {
            let kind = crate::command_locators::decode_key_kind(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                crate::command_locators::decode_value(kind, value).map_err(invalid_shape)?;
            }
        }
        // ADR-0420 Amendment 1 rows: a closed state byte and exact event key,
        // and the one versioned value.
        CompositeTableV1::OutboxPending => {
            crate::outbox_pending::decode_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                crate::outbox_pending::decode_value(value).map_err(invalid_shape)?;
            }
        }
        CompositeTableV1::IdempotencyLocators => {
            crate::keys::decode_idempotency_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                crate::codec::decode_command_locator_v1(value).map_err(invalid_shape)?;
            }
        }
        CompositeTableV1::ProvenanceLocators => {
            crate::keys::decode_provenance_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                crate::codec::decode_command_locator_v1(value).map_err(invalid_shape)?;
            }
        }
        CompositeTableV1::AuditByRequestLocators => {
            crate::keys::decode_audit_by_request_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                crate::codec::decode_command_locator_v1(value).map_err(invalid_shape)?;
            }
        }
        CompositeTableV1::Idempotency => {
            let physical = decode_idempotency_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let decoded = decode_idempotency_record_v1(value).map_err(invalid_shape)?;
                let matches = match decoded.value() {
                    IdempotencyRecordV1::StoredOutcome(outcome) => {
                        outcome.identity().storage_key().ok().as_ref() == Some(&physical)
                    }
                    IdempotencyRecordV1::ExecutionFailed(failure) => {
                        failure.pending().identity().storage_key().ok().as_ref() == Some(&physical)
                    }
                    IdempotencyRecordV1::CommandLocator(_) => true,
                };
                if !matches {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
        CompositeTableV1::IdempotencyPending => {
            let physical = decode_idempotency_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let decoded = decode_pending_admission_v1(value).map_err(invalid_shape)?;
                if decoded.value().identity().storage_key().ok().as_ref() != Some(&physical) {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
        CompositeTableV1::Events => {
            let physical = decode_event_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let decoded = decode_durable_event_v1(value).map_err(invalid_shape)?;
                if decoded.value().event_id() != physical {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
        CompositeTableV1::EventRoutes => {
            let (_, event_id) = decode_event_route_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let decoded = decode_event_route_v1(value).map_err(invalid_shape)?;
                if decoded.value().event_id() != event_id {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
        CompositeTableV1::Outbox => {
            let physical = decode_event_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let decoded = riffdb_storage_api::decode_outbox_event_reference(value)
                    .map_err(invalid_shape)?;
                if decoded.value().event_id() != physical {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
        CompositeTableV1::Provenance => {
            let physical = decode_provenance_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                match riffdb_storage_api::decode_command_locator_v1(value) {
                    Ok(_) => {}
                    Err(error)
                        if error.kind()
                            == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType =>
                    {
                        let decoded = decode_provenance_record_v1(value).map_err(invalid_shape)?;
                        if decoded.value().provenance_id() != physical {
                            return Err(StorageValueError::IdentityMismatch);
                        }
                    }
                    Err(_) => return Err(StorageValueError::InvalidShape),
                }
            }
        }
        CompositeTableV1::Commits => {
            let physical = decode_application_sequence_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let decoded =
                    riffdb_storage_api::decode_command_segment_v1(value).map_err(invalid_shape)?;
                if decoded.value().first_commit_sequence() != physical {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
        CompositeTableV1::Audit => {
            decode_audit_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                match riffdb_storage_api::decode_command_audit_locator_v1(value) {
                    Ok(_) => {}
                    Err(error)
                        if error.kind()
                            == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType =>
                    {
                        decode_administration_audit_record_v1(value).map_err(invalid_shape)?;
                    }
                    Err(_) => return Err(StorageValueError::InvalidShape),
                }
            }
        }
        CompositeTableV1::AuditByRequest => {
            let physical = decode_audit_by_request_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let decoded =
                    decode_service_audit_request_index_v1(value).map_err(invalid_shape)?;
                if (
                    decoded.value().request_id(),
                    decoded.value().administration_sequence(),
                ) != physical
                {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
        CompositeTableV1::EntityChainHeads => {
            let physical = decode_entity_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let decoded = riffdb_storage_api::decode_entity_chain_head_v1(value)
                    .map_err(invalid_shape)?;
                if decoded.value().target().key() != &physical {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
        CompositeTableV1::VectorEvidence => {
            let (entity_key, field) = decode_vector_evidence_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let decoded = decode_vector_evidence_v1(value).map_err(invalid_shape)?;
                if decoded.value().target().key() != &entity_key
                    || decoded.value().vector_field() != field
                {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
        CompositeTableV1::VectorObservations => {
            if let Ok(lineage) = decode_vector_health_observation_key(key) {
                if let Some(value) = value {
                    let decoded =
                        decode_vector_health_observation_v1(value).map_err(invalid_shape)?;
                    if decoded.value().lineage() != &lineage {
                        return Err(StorageValueError::IdentityMismatch);
                    }
                }
            } else {
                let physical = decode_vector_observation_key(key).map_err(invalid_shape)?;
                if let Some(value) = value {
                    let decoded = decode_vector_observation_v1(value).map_err(invalid_shape)?;
                    if decoded.value().target() != &physical {
                        return Err(StorageValueError::IdentityMismatch);
                    }
                }
            }
        }
        CompositeTableV1::VectorEvidenceIndex => {
            let (target, entity_key) =
                decode_vector_evidence_index_key(key).map_err(invalid_shape)?;
            if let Some(value) = value {
                let decoded = decode_vector_evidence_index_v1(value).map_err(invalid_shape)?;
                if decoded.value().target() != &target
                    || decoded.value().entity_key() != &entity_key
                {
                    return Err(StorageValueError::IdentityMismatch);
                }
            }
        }
    }
    Ok(())
}

const fn journal_table(table: CompositeTableV1) -> crate::journal::JournalTable {
    match table {
        CompositeTableV1::HistoryTombstones => crate::journal::JournalTable::HistoryTombstones,
        CompositeTableV1::OutboxStatus => crate::journal::JournalTable::OutboxStatus,
        CompositeTableV1::EventConsumers => crate::journal::JournalTable::EventConsumers,
        CompositeTableV1::EventConsumerDeliveries => {
            crate::journal::JournalTable::EventConsumerDeliveries
        }
        CompositeTableV1::CommandLocators => crate::journal::JournalTable::CommandLocators,
        CompositeTableV1::OutboxPending => crate::journal::JournalTable::OutboxPending,
        CompositeTableV1::ApplicationInstallationCampaigns => {
            crate::journal::JournalTable::ApplicationInstallationCampaigns
        }
        CompositeTableV1::Meta => crate::journal::JournalTable::Meta,
        CompositeTableV1::Entities => crate::journal::JournalTable::Entities,
        CompositeTableV1::SecondaryIndexes => crate::journal::JournalTable::SecondaryIndexes,
        CompositeTableV1::IndexEpochs => crate::journal::JournalTable::IndexEpochs,
        CompositeTableV1::Idempotency => crate::journal::JournalTable::Idempotency,
        CompositeTableV1::IdempotencyLocators => crate::journal::JournalTable::IdempotencyLocators,
        CompositeTableV1::ProvenanceLocators => crate::journal::JournalTable::ProvenanceLocators,
        CompositeTableV1::AuditByRequestLocators => {
            crate::journal::JournalTable::AuditByRequestLocators
        }
        CompositeTableV1::IdempotencyPending => crate::journal::JournalTable::IdempotencyPending,
        CompositeTableV1::Events => crate::journal::JournalTable::Events,
        CompositeTableV1::EventRoutes => crate::journal::JournalTable::EventRoutes,
        CompositeTableV1::Outbox => crate::journal::JournalTable::Outbox,
        CompositeTableV1::Provenance => crate::journal::JournalTable::Provenance,
        CompositeTableV1::Commits => crate::journal::JournalTable::Commits,
        CompositeTableV1::Audit => crate::journal::JournalTable::Audit,
        CompositeTableV1::AuditByRequest => crate::journal::JournalTable::AuditByRequest,
        CompositeTableV1::EntityChainHeads => crate::journal::JournalTable::EntityChainHeads,
        CompositeTableV1::VectorEvidence => crate::journal::JournalTable::VectorEvidence,
        CompositeTableV1::VectorObservations => crate::journal::JournalTable::VectorObservations,
        CompositeTableV1::VectorEvidenceIndex => crate::journal::JournalTable::VectorEvidenceIndex,
    }
}

fn corrupt_value(_: StorageValueError) -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}

fn invalid_shape<E>(_: E) -> StorageValueError {
    StorageValueError::InvalidShape
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use redb::{Durability, ReadableDatabase};
    use riffdb_storage_api::{
        AdministrationSequenceAllocator, CompositeFrameKindV1, CompositeMutationV1,
        StoredServiceAuditRequestIndexV1,
    };
    use riffdb_types::{AdministrationSequence, DatabaseId, RequestId};

    use super::*;
    use crate::codec::{
        encode_administration_sequence_allocator_v1, encode_service_audit_request_index_v1,
    };
    use crate::keys::encode_audit_by_request_key;
    use crate::layout::{AUDIT_BY_REQUEST, META, META_ADMINISTRATION_SEQUENCE};
    use crate::store::{RedbOperationalPorts, RedbStore};

    /// Whole-directory scope: the database and every side file it grows
    /// (journal, checkpoint, spare, durable-format marker, …) live in one
    /// [`crate::test_path::ScopedDirectory`] removed on drop — pass, fail, or
    /// panic — so cleanup never depends on a hand-maintained file list. This
    /// retires the stale `target/wp487-composite-view` marker-leak class.
    struct TestDatabasePath(
        PathBuf,
        // Held only so `Drop` removes the whole scope.
        #[expect(
            dead_code,
            reason = "RAII guard keeps scoped test directory alive until Drop"
        )]
        crate::test_path::ScopedDirectory,
    );

    impl TestDatabasePath {
        fn new(label: &str) -> Self {
            let scope = crate::test_path::ScopedDirectory::new(label);
            Self(scope.join("db.redb"), scope)
        }
    }

    fn database_id() -> DatabaseId {
        DatabaseId::from_unix_milliseconds_and_random(1, [8; 10]).expect("database")
    }

    fn operational(label: &str) -> (TestDatabasePath, RedbStore, RedbOperationalPorts) {
        let path = TestDatabasePath::new(label);
        let mut store = RedbStore::open(&path.0).expect("open");
        store
            .initialize_database(database_id())
            .expect("initialize");
        let ports = RedbOperationalPorts {
            shared: Arc::clone(&store.shared),
        };
        (path, store, ports)
    }

    /// The administration frontier the creation recipe left: 0 on catalog
    /// V2, the catalog origin's sequence 1 on catalog V3.
    fn admin_head(store: &RedbStore) -> u64 {
        let read = store.shared.database.begin_read().expect("read root");
        let meta = read.open_table(META).expect("meta");
        let value = meta
            .get(META_ADMINISTRATION_SEQUENCE)
            .expect("get")
            .expect("allocator");
        match *crate::codec::decode_administration_sequence_allocator_v1(value.value())
            .expect("decode allocator")
            .value()
        {
            AdministrationSequenceAllocator::Next(next) => next.get() - 1,
            AdministrationSequenceAllocator::Exhausted => panic!("fresh allocator"),
        }
    }

    /// The `k`th administration sequence after the creation recipe's head.
    fn admin(head: u64, k: u64) -> Option<AdministrationSequence> {
        AdministrationSequence::new(head + k)
    }

    /// The allocator after `k` administration records past the head.
    fn admin_allocator(head: u64, k: u64) -> Vec<u8> {
        allocator_bytes(AdministrationSequenceAllocator::next(
            AdministrationSequence::new(head + k + 1).expect("sequence"),
        ))
    }

    fn allocator_bytes(value: AdministrationSequenceAllocator) -> Vec<u8> {
        encode_administration_sequence_allocator_v1(value)
            .expect("encode allocator")
            .into_bytes()
    }

    fn request_id(millis: u64) -> RequestId {
        RequestId::from_unix_milliseconds_and_random(millis, [5; 10]).expect("request")
    }

    /// Point reads and range reads must land on the same physical redb table.
    ///
    /// Both now index one per-snapshot handle cache through
    /// `journal_table(..)`, where the range path previously carried its own
    /// `CompositeTableV1 -> TableDefinition` map. Two maps that disagreed for
    /// one variant would have made a range read scan a different table than
    /// the point read for the same logical table — and report absence for rows
    /// that are durably present. The physical names are pinned as literals so
    /// this fails on divergence rather than restating whatever the code says.
    #[test]
    fn every_composite_table_resolves_to_its_pinned_physical_table() {
        use redb::TableHandle;

        for (table, expected) in [
            (
                CompositeTableV1::HistoryTombstones,
                Some("history_tombstones"),
            ),
            (CompositeTableV1::OutboxStatus, Some("outbox_status")),
            (CompositeTableV1::EventConsumers, Some("event_consumers")),
            (
                CompositeTableV1::EventConsumerDeliveries,
                Some("event_consumer_deliveries"),
            ),
            (
                CompositeTableV1::ApplicationInstallationCampaigns,
                Some("application_installation_campaigns"),
            ),
            (CompositeTableV1::Meta, None),
            (CompositeTableV1::Entities, Some("entities")),
            (
                CompositeTableV1::SecondaryIndexes,
                Some("secondary_indexes"),
            ),
            (CompositeTableV1::IndexEpochs, Some("index_epochs")),
            (CompositeTableV1::Idempotency, Some("idempotency")),
            (
                CompositeTableV1::IdempotencyLocators,
                Some("idempotency_locators"),
            ),
            (
                CompositeTableV1::ProvenanceLocators,
                Some("provenance_locators"),
            ),
            (
                CompositeTableV1::AuditByRequestLocators,
                Some("audit_by_request_locators"),
            ),
            (
                CompositeTableV1::IdempotencyPending,
                Some("idempotency_pending"),
            ),
            (CompositeTableV1::Events, Some("events")),
            (CompositeTableV1::EventRoutes, Some("event_routes")),
            (CompositeTableV1::Outbox, Some("outbox")),
            (CompositeTableV1::Provenance, Some("provenance")),
            (CompositeTableV1::Commits, Some("commits")),
            (CompositeTableV1::Audit, Some("audit")),
            (CompositeTableV1::AuditByRequest, Some("audit_by_request")),
            (
                CompositeTableV1::EntityChainHeads,
                Some("entity_chain_heads"),
            ),
            (CompositeTableV1::VectorEvidence, Some("vector_evidence")),
            (
                CompositeTableV1::VectorObservations,
                Some("vector_observations"),
            ),
            (
                CompositeTableV1::VectorEvidenceIndex,
                Some("vector_evidence_index"),
            ),
            (CompositeTableV1::CommandLocators, Some("command_locators")),
            (CompositeTableV1::OutboxPending, Some("outbox_pending")),
        ] {
            let resolved = crate::journal::byte_table_definition(journal_table(table))
                .map(|definition| definition.name().to_owned());
            assert_eq!(
                resolved.as_deref(),
                expected,
                "{table:?} resolves to the wrong physical table"
            );
        }

        // Every variant is pinned above, so no table can silently acquire a
        // mapping without also acquiring a pin.
        assert_eq!(CompositeTableV1::ALL.len(), 27);
    }

    /// The cached frontier belongs to one published view, so a successor that
    /// advances the frontier reports its own value rather than inheriting the
    /// predecessor's. A view that inherited one would report a durably
    /// committed frontier as absent.
    #[test]
    fn a_composite_successor_derives_its_own_frontier() {
        use riffdb_storage_api::ApplicationSequenceAllocator;
        use riffdb_types::CommitSequence;

        use crate::codec::encode_application_sequence_allocator_v1;
        use crate::layout::META_APPLICATION_SEQUENCE;
        use crate::store::RedbReadAccess;

        let (_path, store, ports) = operational("composite-frontier");
        let head = admin_head(&store);
        let initial =
            encode_application_sequence_allocator_v1(ApplicationSequenceAllocator::initial())
                .expect("initial allocator")
                .as_bytes()
                .to_vec();
        let advanced =
            encode_application_sequence_allocator_v1(ApplicationSequenceAllocator::Next(
                CommitSequence::first().checked_next().expect("second"),
            ))
            .expect("advanced allocator")
            .as_bytes()
            .to_vec();

        let predecessor = riffdb_types::OwnedCapacitySharedV1::new(
            RedbCompositeViewBuilder::capture(&ports, [0; 32])
                .expect("capture")
                .freeze(),
        );
        let access = RedbReadAccess::Composite((predecessor).clone());
        assert_eq!(
            crate::reads::read_snapshot_head(&access).expect("predecessor frontier"),
            None
        );
        // Second read takes the cached path and must agree with the first.
        assert_eq!(
            crate::reads::read_snapshot_head(&access).expect("cached frontier"),
            None
        );

        let mut builder = RedbCompositeViewBuilder::capture(&ports, [0; 32]).expect("capture");
        let frame = CompositeFrameV1::new(
            CompositeFrameKindV1::Command,
            database_id(),
            None,
            Some(CommitSequence::first()),
            admin(head, 0),
            admin(head, 0),
            1,
            256,
            [0; 32],
            [1; 32],
            vec![
                CompositeMutationV1::replace(
                    CompositeTableV1::Meta,
                    META_APPLICATION_SEQUENCE.as_bytes(),
                    &initial,
                    advanced.as_slice(),
                )
                .expect("mutation"),
            ],
        )
        .expect("frame");
        builder.apply_composite_frame(&frame).expect("apply");
        let successor = riffdb_types::OwnedCapacitySharedV1::new(builder.freeze());

        assert_eq!(
            crate::reads::read_snapshot_head(&RedbReadAccess::Composite(successor))
                .expect("successor frontier"),
            Some(CommitSequence::first()),
            "a successor must derive the frontier it published, not its predecessor's"
        );
    }

    #[test]
    fn redb_root_plus_overlay_resolves_without_mutating_checkpoint() {
        let (_path, store, ports) = operational("point");
        let head = admin_head(&store);
        let initial = admin_allocator(head, 0);
        let next = admin_allocator(head, 1);
        let mut builder = RedbCompositeViewBuilder::capture(&ports, [0; 32]).expect("capture");
        let frame = CompositeFrameV1::new(
            CompositeFrameKindV1::ServiceAudit,
            database_id(),
            None,
            None,
            admin(head, 0),
            admin(head, 1),
            1,
            256,
            [0; 32],
            [1; 32],
            vec![
                CompositeMutationV1::replace(
                    CompositeTableV1::Meta,
                    META_ADMINISTRATION_SEQUENCE.as_bytes(),
                    &initial,
                    next.as_slice(),
                )
                .expect("mutation"),
            ],
        )
        .expect("frame");
        builder.apply_composite_frame(&frame).expect("apply");
        let view = builder.freeze();

        assert_eq!(
            view.resolve_point(
                CompositeTableV1::Meta,
                META_ADMINISTRATION_SEQUENCE.as_bytes()
            )
            .expect("resolve"),
            Some(next)
        );
        let read = store.shared.database.begin_read().expect("read root");
        let meta = read.open_table(META).expect("meta");
        assert_eq!(
            meta.get(META_ADMINISTRATION_SEQUENCE)
                .expect("get")
                .expect("allocator")
                .value(),
            initial
        );
    }

    #[test]
    fn captured_root_does_not_drift_when_redb_advances() {
        let (_path, store, ports) = operational("snapshot");
        let head = admin_head(&store);
        let initial = admin_allocator(head, 0);
        let view = RedbCompositeViewBuilder::capture(&ports, [0; 32])
            .expect("capture")
            .freeze();

        let mut write = store.shared.database.begin_write().expect("write");
        write.set_two_phase_commit(false);
        write
            .set_durability(Durability::Immediate)
            .expect("durability");
        let changed = admin_allocator(head, 1);
        {
            let mut meta = write.open_table(META).expect("meta");
            meta.insert(META_ADMINISTRATION_SEQUENCE, changed.as_slice())
                .expect("insert");
        }
        write.commit().expect("commit");

        assert_eq!(
            view.resolve_point(
                CompositeTableV1::Meta,
                META_ADMINISTRATION_SEQUENCE.as_bytes()
            )
            .expect("resolve"),
            Some(initial)
        );
    }

    #[test]
    fn canonical_validation_fails_before_overlay_publication() {
        let (_path, _store, ports) = operational("canonical");
        let initial = allocator_bytes(AdministrationSequenceAllocator::initial());
        let mut builder = RedbCompositeViewBuilder::capture(&ports, [0; 32]).expect("capture");
        let frame = CompositeFrameV1::new(
            CompositeFrameKindV1::ServiceAudit,
            database_id(),
            None,
            None,
            None,
            Some(AdministrationSequence::first()),
            1,
            128,
            [0; 32],
            [1; 32],
            vec![
                CompositeMutationV1::replace(
                    CompositeTableV1::Meta,
                    META_ADMINISTRATION_SEQUENCE.as_bytes(),
                    &initial,
                    b"not-a-canonical-envelope".as_slice(),
                )
                .expect("mutation"),
            ],
        )
        .expect("frame");
        assert_eq!(
            builder
                .apply_composite_frame(&frame)
                .expect_err("corruption")
                .kind(),
            StorageErrorKind::CorruptData
        );
        assert_eq!(builder.overlay.freeze().transition_count(), 0);
    }

    // req: OQ-040
    #[test]
    fn bounded_redb_range_merges_overlay_rows_in_physical_order() {
        let (_path, store, ports) = operational("range");
        let head = admin_head(&store);
        let first = request_id(1);
        let middle = request_id(2);
        let last = request_id(3);
        let first_sequence = admin(head, 2).expect("sequence");
        let middle_sequence = admin(head, 1).expect("sequence");
        let last_sequence = admin(head, 3).expect("sequence");
        let mut write = store.shared.database.begin_write().expect("write");
        write.set_two_phase_commit(false);
        write
            .set_durability(Durability::Immediate)
            .expect("durability");
        {
            let mut rows = write.open_table(AUDIT_BY_REQUEST).expect("table");
            for (request, sequence) in [(first, first_sequence), (last, last_sequence)] {
                let key = encode_audit_by_request_key(request, sequence);
                let value = encode_service_audit_request_index_v1(
                    StoredServiceAuditRequestIndexV1::new(request, sequence),
                )
                .expect("encode");
                rows.insert(key.as_slice(), value.as_bytes())
                    .expect("insert");
            }
        }
        write.commit().expect("commit");

        let mut builder = RedbCompositeViewBuilder::capture(&ports, [0; 32]).expect("capture");
        let middle_key = encode_audit_by_request_key(middle, middle_sequence);
        let middle_value = encode_service_audit_request_index_v1(
            StoredServiceAuditRequestIndexV1::new(middle, middle_sequence),
        )
        .expect("encode");
        let frame = CompositeFrameV1::new(
            CompositeFrameKindV1::ServiceAudit,
            database_id(),
            None,
            None,
            admin(head, 0),
            admin(head, 1),
            1,
            256,
            [0; 32],
            [1; 32],
            vec![
                CompositeMutationV1::put(
                    CompositeTableV1::AuditByRequest,
                    middle_key.as_slice(),
                    middle_value.as_bytes(),
                )
                .expect("mutation"),
            ],
        )
        .expect("frame");
        builder.apply_composite_frame(&frame).expect("apply");
        let view = builder.freeze();
        let page = view
            .merge_bounded(CompositeTableV1::AuditByRequest, &[0], Some(&[0xff]), 3, 3)
            .expect("merge");
        let budget = riffdb_types::exact_provider_budget_v1::ProviderBudget::new();
        let admitted = view
            .resolve_provider_range_v1(
                CompositeTableV1::AuditByRequest,
                (&[0], &[0xff]),
                3,
                &budget,
            )
            .unwrap();
        assert_eq!(admitted.len(), page.rows().len());
        for (actual, expected) in admitted.iter().zip(page.rows()) {
            assert_eq!(actual.0.as_ref(), expected.0.as_ref());
            assert_eq!(actual.1.as_ref(), expected.1.as_ref());
        }
        let captured = admitted[1].clone();
        drop(admitted);
        assert_eq!(captured.1.as_ref(), middle_value.as_bytes());
        assert!(budget.observation().unwrap().owned_bytes > 0);
        drop(captured);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        let copied_point = view
            .resolve_provider_value_v1(CompositeTableV1::AuditByRequest, &middle_key, &budget)
            .unwrap()
            .unwrap();
        assert_eq!(copied_point.as_slice(), middle_value.as_bytes());
        drop(copied_point);
        let one = view
            .resolve_provider_range_v1(
                CompositeTableV1::AuditByRequest,
                (&[0], &[0xff]),
                1,
                &budget,
            )
            .unwrap();
        let one_charge = budget.observation().unwrap().owned_bytes;
        drop(one);
        let fixed = budget.observation().unwrap().fixed_owner_bytes;
        let occupied = budget
            .reserve(
                riffdb_types::exact_provider_budget_v1::EXACT_PROVIDER_BUDGET_BYTES
                    - fixed
                    - one_charge,
            )
            .unwrap();
        assert_eq!(
            view.resolve_provider_range_v1(
                CompositeTableV1::AuditByRequest,
                (&[0], &[0xff]),
                3,
                &budget
            )
            .err()
            .unwrap()
            .kind(),
            StorageErrorKind::Unavailable
        );
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reservations, 1);
        drop(occupied);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
        let keys: Vec<&[u8]> = page.rows().iter().map(|(key, _)| key.as_ref()).collect();
        let first_key = encode_audit_by_request_key(first, first_sequence);
        let last_key = encode_audit_by_request_key(last, last_sequence);
        assert_eq!(
            keys,
            vec![
                first_key.as_slice(),
                middle_key.as_slice(),
                last_key.as_slice(),
            ]
        );
        let first_value = encode_service_audit_request_index_v1(
            StoredServiceAuditRequestIndexV1::new(first, first_sequence),
        )
        .unwrap();
        let frame = CompositeFrameV1::new(
            CompositeFrameKindV1::ServiceAudit,
            database_id(),
            None,
            None,
            admin(head, 1),
            admin(head, 2),
            1,
            256,
            [1; 32],
            [2; 32],
            vec![
                CompositeMutationV1::delete_matching(
                    CompositeTableV1::AuditByRequest,
                    first_key.as_slice(),
                    first_value.as_bytes(),
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let view = riffdb_types::OwnedCapacitySharedV1::new(view);
        let mut successor = RedbCompositeViewBuilder::from_published(&view).unwrap();
        successor.apply_composite_frame(&frame).unwrap();
        let successor = successor.freeze();
        let surviving = successor
            .resolve_provider_range_v1(
                CompositeTableV1::AuditByRequest,
                (&[0], &[0xff]),
                3,
                &budget,
            )
            .unwrap();
        assert_eq!(surviving.len(), 2);
        assert_eq!(surviving[0].0.as_ref(), middle_key.as_slice());
        assert_eq!(surviving[1].0.as_ref(), last_key.as_slice());
        assert!(
            successor
                .resolve_provider_value_v1(CompositeTableV1::AuditByRequest, &first_key, &budget)
                .unwrap()
                .is_none()
        );
        let predecessor = view
            .resolve_provider_range_v1(
                CompositeTableV1::AuditByRequest,
                (&[0], &[0xff]),
                3,
                &budget,
            )
            .unwrap();
        assert_eq!(predecessor.len(), 3);
        assert_eq!(predecessor[0].0.as_ref(), first_key.as_slice());
        drop(predecessor);
        drop(surviving);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
    }

    /// ADR-0384 decision 2: a catalog fact is written only by its creation
    /// recipe, never by a composite mutation. The exact origin row a Fresh V3
    /// recipe writes is refused as a composite Audit value at any key, and a
    /// frame carrying it is refused by the operational store this leg creates:
    /// catalog V2 on the default leg, catalog V3 on the V3 leg.
    #[test]
    fn composite_audit_refuses_a_catalog_fact_row_on_every_catalog() {
        let origin = {
            let scope = crate::test_path::ScopedDirectory::new("composite-origin-source");
            let mut source = RedbStore::open(scope.join("db.redb")).expect("open");
            assert!(matches!(
                source
                    .initialize_projection_source_fixture(database_id())
                    .expect("fresh V3 fixture"),
                riffdb_storage_api::DatabaseInitializationResult::Installed(_)
            ));
            let read = source.shared.database.begin_read().expect("read");
            let audit = read.open_table(crate::layout::AUDIT).expect("audit");
            let first = crate::keys::encode_audit_key(AdministrationSequence::first());
            let row = audit
                .get(first.as_slice())
                .expect("get")
                .expect("origin row");
            assert!(crate::codec::is_catalog_fact_audit_row(row.value()));
            row.value().to_vec()
        };

        let (_path, store, ports) = operational("composite-catalog-fact");
        {
            let read = store.shared.database.begin_read().expect("read");
            let meta = read.open_table(META).expect("meta");
            let history = meta
                .get(
                    riffdb_storage_api::AuthoritativeNamespaceV1::ChangelogHistoryState
                        .metadata_key()
                        .expect("history key"),
                )
                .expect("get")
                .expect("history");
            let history =
                riffdb_storage_api::proto_codec::decode_changelog_history_state_v3(history.value())
                    .expect("decode history");
            assert_eq!(
                history.value().lineage().catalog_digest(),
                riffdb_storage_api::AuthoritativeStateCatalogV3.digest()
            );
        }
        let head = admin_head(&store);
        for sequence in [
            AdministrationSequence::first(),
            admin(head, 1).expect("next"),
        ] {
            let key = crate::keys::encode_audit_key(sequence);
            assert!(
                matches!(
                    validate_canonical_entry(CompositeTableV1::Audit, &key, Some(&origin)),
                    Err(StorageValueError::InvalidShape)
                ),
                "a catalog fact passed composite Audit validation at {sequence:?}"
            );
        }

        let mut builder = RedbCompositeViewBuilder::capture(&ports, [0; 32]).expect("capture");
        let key = crate::keys::encode_audit_key(admin(head, 1).expect("next"));
        let frame = CompositeFrameV1::new(
            CompositeFrameKindV1::ServiceAudit,
            database_id(),
            None,
            None,
            admin(head, 0),
            admin(head, 1),
            1,
            256,
            [0; 32],
            [1; 32],
            vec![
                CompositeMutationV1::put(
                    CompositeTableV1::Audit,
                    key.as_slice(),
                    origin.as_slice(),
                )
                .expect("mutation"),
            ],
        )
        .expect("frame");
        let refused = builder.apply_composite_frame(&frame).expect_err("refused");
        assert_eq!(refused.kind(), StorageErrorKind::CorruptData);
    }

    #[test]
    fn publication_withholds_private_successor_and_rejects_stale_fence() {
        let (_path, store, ports) = operational("publication");
        let head = admin_head(&store);
        let initial = admin_allocator(head, 0);
        let next = admin_allocator(head, 1);
        let publication = RedbCompositePublication::new(
            RedbCompositeViewBuilder::capture(&ports, [0; 32])
                .expect("capture")
                .freeze(),
        );
        let captured = publication.capture().expect("published predecessor");
        let mut private = RedbCompositeViewBuilder::from_published(&captured).unwrap();
        let frame = CompositeFrameV1::new(
            CompositeFrameKindV1::ServiceAudit,
            database_id(),
            None,
            None,
            admin(head, 0),
            admin(head, 1),
            1,
            256,
            [0; 32],
            [1; 32],
            vec![
                CompositeMutationV1::replace(
                    CompositeTableV1::Meta,
                    META_ADMINISTRATION_SEQUENCE.as_bytes(),
                    &initial,
                    next.as_slice(),
                )
                .expect("mutation"),
            ],
        )
        .expect("frame");
        private.apply_composite_frame(&frame).expect("apply");

        assert_eq!(
            publication
                .capture()
                .expect("still predecessor")
                .resolve_point(
                    CompositeTableV1::Meta,
                    META_ADMINISTRATION_SEQUENCE.as_bytes(),
                )
                .expect("resolve"),
            Some(initial)
        );
        let published = publication
            .publish_successor(
                &captured,
                riffdb_types::OwnedCapacitySharedV1::new(private.freeze()),
            )
            .expect("publish after fence");
        assert_eq!(
            published
                .resolve_point(
                    CompositeTableV1::Meta,
                    META_ADMINISTRATION_SEQUENCE.as_bytes(),
                )
                .expect("resolve"),
            Some(next)
        );

        let stale_successor = riffdb_types::OwnedCapacitySharedV1::new(
            RedbCompositeViewBuilder::from_published(&captured)
                .unwrap()
                .freeze(),
        );
        let stale = publication.publish_successor(&captured, stale_successor);
        assert!(matches!(
            stale,
            Err(error) if error.kind() == StorageErrorKind::InvariantViolation
        ));
    }
}

#[cfg(test)]
#[path = "composite_view/prune_tests.rs"]
mod prune_tests;
