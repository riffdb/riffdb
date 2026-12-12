//! Owned authoritative reads over short redb read transactions.

use redb::ReadableTable as _;
use redb::{ReadOnlyTable, ReadableTableMetadata};
use riffdb_storage_api::{
    ApplicationSequenceAllocator, AuthoritativeEntityPartitionScanPage,
    AuthoritativeEntityPartitionScanRequest, AuthoritativeIndexScanPage,
    AuthoritativeIndexScanRequest, AuthoritativePointReader, AuthoritativeScanReader,
    CommandDerivedIndexKindV1, CommandDerivedMemberV1, CommitScanPageV1, CommitScanRequest,
    EncodedContentCharge, EncodedPageItem, EntityObservation, EntityObservationPosition,
    EntityTarget, EventRouteScanRequestV1, EventRouteScanV1, EventRouteUpperFenceV1,
    FilteredAuthoritativeIndexScanPage, FilteredAuthoritativeIndexScanRequest,
    FilteredAuthoritativeScanReader, IdempotencyIdentity, IndexEpochPosition,
    IndexPartitionFilterScope, IndexRangeEntry, MAX_COMMIT_SCAN_PAGE_BYTES,
    MAX_INDEX_SCAN_INSPECTED_BYTES, MAX_INDEX_SCAN_INSPECTED_ENTRIES, MAX_SCAN_PAGE_BYTES,
    PartitionEventRouteReader, PartitionIndexTarget, ReadSnapshot, ReadSnapshotBuilder,
    SnapshotObservationDecider, SnapshotPolicyEvidence, SnapshotReader, SnapshotRequest,
    SnapshotRowVisibility, StorageError, StorageErrorKind, StorageValueError, StoredCommitRecordV1,
    StoredDurableEventV1, StoredEntityRecordV1, StoredOutcomeV1, StoredProvenanceRecordV1,
};
use riffdb_types::{CommitSequence, EventId, FrontierPosition, ProvenanceId};

use crate::codec::{
    IdempotencyRecordV1, decode_application_sequence_allocator_v1, decode_command_locator_v1,
    decode_durable_event_v1, decode_entity_record_v1, decode_idempotency_record_v1,
    decode_index_entry_v2, decode_index_epoch_v1, decode_provenance_record_v1,
    encode_event_route_v1,
};
#[cfg(test)]
use crate::command_authority::command_authority_head;
use crate::command_authority::{
    command_member_at_access, commit_at_access, commits_in_physical_row_access,
};
use crate::error::{precommit_storage_error, storage_error, table_error};
use crate::journal::JournalTable;
#[cfg(test)]
use crate::keys::encode_event_route_key;
use crate::keys::{
    decode_application_sequence_key, decode_index_entry_key, encode_application_sequence_key,
    encode_entity_key, encode_event_key, encode_idempotency_key, encode_partition_index_key,
    encode_provenance_key,
};
use crate::layout::META_APPLICATION_SEQUENCE;
#[cfg(test)]
use crate::layout::{EVENTS, META};
use crate::store::{RedbOperationalPorts, RedbReadAccess};

#[cfg(test)]
thread_local! {
    static SNAPSHOT_MAX_RANGE_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

type BytesTable = ReadOnlyTable<&'static [u8], &'static [u8]>;

impl SnapshotReader for RedbOperationalPorts {
    fn read_snapshot(&self, request: SnapshotRequest) -> Result<ReadSnapshot, StorageError> {
        let mut snapshots = self.read_snapshot_group(vec![request])?;
        snapshots
            .pop()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
    }

    fn read_snapshot_group(
        &self,
        requests: Vec<SnapshotRequest>,
    ) -> Result<Vec<ReadSnapshot>, StorageError> {
        self.read_decided_snapshot_group(
            requests
                .into_iter()
                .map(|request| (request, None))
                .collect(),
        )
    }

    fn read_decided_snapshot_group(
        &self,
        requests: Vec<(
            SnapshotRequest,
            Option<&mut dyn riffdb_storage_api::SnapshotObservationDecider>,
        )>,
    ) -> Result<Vec<ReadSnapshot>, StorageError> {
        if requests.is_empty() || requests.len() > riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS
        {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        let transaction = self.begin_composite_read()?;
        let observed_through = transaction.application_frontier()?;
        requests
            .into_iter()
            .map(|(request, decider)| {
                let selection = request
                    .indexed_selection()
                    .is_some_and(|selection| !selection.is_candidate_window());
                let snapshot = read_decided_snapshot_from_access(
                    request,
                    observed_through,
                    &transaction,
                    decider,
                )?;
                if selection {
                    self.shared.observe_indexed_selection(
                        snapshot
                            .ranges()
                            .iter()
                            .map(|range| range.entries().len())
                            .sum(),
                    );
                }
                Ok(snapshot)
            })
            .collect()
    }
}

/// Row-policy evidence read in one published read view.
struct ReadViewPolicyEvidence<'a>(&'a RedbReadAccess);

impl SnapshotPolicyEvidence for ReadViewPolicyEvidence<'_> {
    fn read_policy_evidence(
        &mut self,
        request: &riffdb_storage_api::TransactionCurrentPolicyRequestV1,
    ) -> Result<riffdb_storage_api::TransactionCurrentPolicyStateV1, StorageError> {
        crate::application::policy_state_from_read_access(self.0, request)
    }
}

/// Retains one entity observation, deciding a present binding or root
/// validation row through `decider` in the caller's read view (ADR-0424
/// Amendment 1).
pub(crate) fn push_decided_entity(
    snapshot: &mut ReadSnapshotBuilder<'_>,
    position: EntityObservationPosition,
    observation: EntityObservation,
    decider: &mut Option<&mut dyn SnapshotObservationDecider>,
    evidence: &mut dyn SnapshotPolicyEvidence,
) -> Result<(), StorageError> {
    let hidden = match (decider, &observation, position) {
        (
            Some(decider),
            EntityObservation::Present(record),
            EntityObservationPosition::Binding(_) | EntityObservationPosition::RootValidation(_),
        ) => decider.decide(position, record, evidence)? == SnapshotRowVisibility::Hidden,
        _ => false,
    };
    match (position, hidden) {
        (EntityObservationPosition::Binding(_), false) => snapshot.push_binding(observation),
        (EntityObservationPosition::Binding(_), true) => snapshot.push_hidden_binding(observation),
        (EntityObservationPosition::RootValidation(_), false) => {
            snapshot.push_root_validation(observation)
        }
        (EntityObservationPosition::RootValidation(_), true) => {
            snapshot.push_hidden_root_validation(observation)
        }
        (EntityObservationPosition::CascadePredecessor(_), _) => {
            snapshot.push_cascade_predecessor(observation)
        }
    }
    .map_err(materialization_value)
}

fn decode_selection_index_entry(
    physical_key: &[u8],
    encoded: &[u8],
    expected_partition: &riffdb_types::PartitionKey,
) -> Result<riffdb_storage_api::StoredIndexEntryV2, StorageError> {
    let key = decode_index_entry_key(physical_key).map_err(|_| corrupt())?;
    let decoded = decode_and_verify_index_entry(&key, encoded)?;
    if decoded.value().partition_key() != expected_partition {
        return Err(corrupt());
    }
    Ok(decoded.into_parts().0)
}

/// Materializes the covering values of a selected index entry.
pub(crate) fn materialize_selection_entry(
    row: riffdb_storage_api::StoredIndexEntryV2,
) -> Result<IndexRangeEntry, StorageError> {
    let key = row.key().clone();
    IndexRangeEntry::new(key.index_id(), key, row.into_covered_values()).map_err(corrupt_value)
}

fn read_indexed_selection_snapshot_from_access(
    request: SnapshotRequest,
    observed_through: Option<CommitSequence>,
    access: &RedbReadAccess,
    mut decider: Option<&mut dyn SnapshotObservationDecider>,
    evidence: &mut dyn SnapshotPolicyEvidence,
) -> Result<ReadSnapshot, StorageError> {
    let selection = request.indexed_selection().ok_or_else(corrupt)?.clone();
    let target = selection.range().clone();
    let prefix = target.prefix().as_bytes();
    let upper = exclusive_prefix_end(prefix).ok_or_else(corrupt)?;
    let epoch = read_epoch_position_access(access, target.generation_target())?;
    let expected_partition = target.generation_target().partition_key();
    let filtered = decider
        .as_ref()
        .is_some_and(|decider| decider.filters_indexed_selection());

    let ceiling = decider.as_ref().map_or(
        riffdb_storage_api::MAX_SELECTION_POLICY_INSPECTIONS_V1,
        |decider| decider.remaining_selection_hidden_work(),
    );

    if selection.is_candidate_window() {
        let resolved = request
            .resolve_candidate_window()
            .map_err(materialization_value)?;
        let entry_limit = riffdb_storage_api::MAX_MUTATE_ANY_CANDIDATE_WINDOW_V1;
        let mut admitted = Vec::new();
        let mut passed_over = Vec::new();
        let mut hidden = 0usize;
        let mut start = prefix.to_vec();
        while admitted.len() < entry_limit
            && hidden < ceiling
            && start.as_slice() < upper.as_slice()
        {
            let read_limit = if filtered {
                (ceiling - hidden).min(entry_limit)
            } else {
                entry_limit - admitted.len()
            };
            let entries =
                access.read_range(JournalTable::SecondaryIndexes, &start, &upper, read_limit)?;
            let count = entries.len();
            let last_key = entries.last().map(|(key, _)| key.to_vec());
            for (physical_key, encoded) in entries {
                let cand_entry =
                    decode_selection_index_entry(&physical_key, &encoded, expected_partition)?;
                if filtered {
                    let cand_target = selection
                        .selected_target_from_index_key(cand_entry.key())
                        .map_err(corrupt_value)?;
                    let obs = read_entity_observation_access(access, &cand_target)?;
                    let EntityObservation::Present(record) = &obs else {
                        return Err(corrupt());
                    };
                    let decider_ref = decider.as_mut().ok_or_else(corrupt)?;
                    if decider_ref.decide_selection_candidate(record, true, evidence)?
                        == SnapshotRowVisibility::Visible
                    {
                        let entry = materialize_selection_entry(cand_entry)?;
                        selection
                            .validate_record(&entry, &obs)
                            .map_err(corrupt_value)?;
                        admitted.push(entry);
                    } else {
                        hidden += 1;
                        passed_over.push((cand_target, record.entity_version()));
                    }
                } else {
                    admitted.push(materialize_selection_entry(cand_entry)?);
                }
                if admitted.len() == entry_limit || hidden == ceiling {
                    break;
                }
            }
            if count < read_limit || admitted.len() == entry_limit || hidden == ceiling {
                break;
            }
            start = last_key.ok_or_else(corrupt)?;
            start.push(0);
        }
        if hidden == ceiling {
            admitted.clear();
        }
        if let Some(decider) = decider.as_mut() {
            decider.charge_selection_hidden_work(hidden);
            if !admitted.is_empty() {
                passed_over.clear();
                decider.discard_passed_over_selection_candidates();
            }
            decider.begin(&resolved, evidence)?;
        }
        let mut snapshot =
            ReadSnapshotBuilder::new(&resolved, observed_through).map_err(materialization_value)?;
        if filtered {
            selection
                .reserve_protected_dependencies(&mut snapshot)
                .map_err(materialization_value)?;
        }
        for (target, version) in passed_over {
            snapshot
                .push_passed_over_selection_candidate(target, version)
                .map_err(materialization_value)?;
        }
        let mut range = snapshot
            .begin_range(target, epoch)
            .map_err(materialization_value)?;
        for entry in admitted {
            range.push_entry(entry).map_err(materialization_value)?;
        }
        range.finish().map_err(materialization_value)?;
        if let Some(decider) = decider.as_mut() {
            decider.finish(evidence)?;
        }
        return snapshot.finish().map_err(materialization_value);
    }

    let mut preloaded_selected: Option<EntityObservation> = None;
    let mut passed_over: Vec<(EntityTarget, riffdb_types::EntityVersion)> = Vec::new();
    let empty = decider
        .as_mut()
        .and_then(|decider| decider.reuse_empty_selection(&target, epoch, observed_through));
    let entry = if let Some(hidden) = empty {
        passed_over = hidden;
        None
    } else if ceiling == 0 {
        None
    } else if let Some(pinned) = selection.pinned_candidate() {
        let entries = access.read_range(
            JournalTable::SecondaryIndexes,
            pinned.key().as_bytes(),
            &upper,
            1,
        )?;
        let mut found = entries
            .into_iter()
            .next()
            .map(|(physical_key, encoded)| {
                decode_selection_index_entry(&physical_key, &encoded, expected_partition)
            })
            .transpose()?;
        found = found.filter(|entry| entry.key() == pinned.key());
        if found.is_some() && filtered {
            let cand_target = selection.selected_target(pinned).map_err(corrupt_value)?;
            let obs = read_entity_observation_access(access, &cand_target)?;
            let EntityObservation::Present(record) = &obs else {
                return Err(corrupt());
            };
            let decider_ref = decider.as_mut().ok_or_else(corrupt)?;
            if decider_ref.decide_selection_candidate(record, true, evidence)?
                == SnapshotRowVisibility::Visible
            {
                preloaded_selected = Some(obs);
            } else {
                decider_ref.charge_selection_hidden_work(1);
                passed_over.push((cand_target, record.entity_version()));
                found = None;
            }
        }
        let found = found.map(materialize_selection_entry).transpose()?;
        let found = found.filter(|entry| entry == pinned);
        if let (Some(found), Some(obs)) = (&found, &preloaded_selected) {
            selection
                .validate_record(found, obs)
                .map_err(corrupt_value)?;
        }
        found
    } else if filtered {
        let mut selected = None;
        let mut hidden = 0usize;
        let mut start = prefix.to_vec();
        let mut first_batch = true;
        while hidden < ceiling && start.as_slice() < upper.as_slice() {
            let read_limit = if first_batch {
                first_batch = false;
                1
            } else {
                (ceiling - hidden).min(16)
            };
            let entries =
                access.read_range(JournalTable::SecondaryIndexes, &start, &upper, read_limit)?;
            let count = entries.len();
            let last_key = entries.last().map(|(key, _)| key.to_vec());
            for (physical_key, encoded) in entries {
                let cand_entry =
                    decode_selection_index_entry(&physical_key, &encoded, expected_partition)?;
                let cand_target = selection
                    .selected_target_from_index_key(cand_entry.key())
                    .map_err(corrupt_value)?;
                let obs = read_entity_observation_access(access, &cand_target)?;
                let EntityObservation::Present(record) = &obs else {
                    return Err(corrupt());
                };
                let version = record.entity_version();
                let decider_ref = decider.as_mut().ok_or_else(corrupt)?;
                if decider_ref.decide_selection_candidate(record, true, evidence)?
                    == SnapshotRowVisibility::Visible
                {
                    let entry = materialize_selection_entry(cand_entry)?;
                    selection
                        .validate_record(&entry, &obs)
                        .map_err(corrupt_value)?;
                    selected = Some(entry);
                    preloaded_selected = Some(obs);
                    break;
                }
                hidden += 1;
                drop(obs);
                passed_over.push((cand_target, version));
                if hidden == ceiling {
                    break;
                }
            }
            if selected.is_some() || count < read_limit || hidden == ceiling {
                break;
            }
            start = last_key.ok_or_else(corrupt)?;
            start.push(0);
        }
        decider
            .as_mut()
            .ok_or_else(corrupt)?
            .charge_selection_hidden_work(hidden);
        if selected.is_some() && !selection.retains_passed_over_on_selection() {
            passed_over.clear();
            decider
                .as_mut()
                .ok_or_else(corrupt)?
                .discard_passed_over_selection_candidates();
        }
        selected
    } else {
        let entries = access.read_range(JournalTable::SecondaryIndexes, prefix, &upper, 1)?;
        entries
            .into_iter()
            .next()
            .map(|(physical_key, encoded)| {
                decode_selection_index_entry(&physical_key, &encoded, expected_partition)
            })
            .transpose()?
            .map(materialize_selection_entry)
            .transpose()?
    };

    let resolved = request
        .resolve_indexed_selection(entry.as_ref())
        .map_err(materialization_value)?;
    let range_target = resolved
        .range_targets()
        .first()
        .cloned()
        .unwrap_or_else(|| target.clone());
    let range_epoch = if range_target.is_point_validated() {
        IndexEpochPosition::BeforeFirst
    } else {
        epoch
    };
    if let Some(decider) = decider.as_mut() {
        decider.begin(&resolved, evidence)?;
    }
    let mut snapshot =
        ReadSnapshotBuilder::new(&resolved, observed_through).map_err(materialization_value)?;
    if filtered {
        selection
            .reserve_protected_dependencies(&mut snapshot)
            .map_err(materialization_value)?;
    }
    for (index, target) in resolved.binding_targets().iter().enumerate() {
        let observation = match preloaded_selected.take() {
            Some(obs) if obs.target() == target => obs,
            other => {
                preloaded_selected = other;
                read_entity_observation_access(access, target)?
            }
        };
        push_decided_entity(
            &mut snapshot,
            EntityObservationPosition::Binding(index),
            observation,
            &mut decider,
            evidence,
        )?;
    }
    for (index, target) in resolved.root_validation_targets().iter().enumerate() {
        push_decided_entity(
            &mut snapshot,
            EntityObservationPosition::RootValidation(index),
            read_entity_observation_access(access, target)?,
            &mut decider,
            evidence,
        )?;
    }
    for (hidden_target, hidden_version) in passed_over {
        snapshot
            .push_passed_over_selection_candidate(hidden_target, hidden_version)
            .map_err(materialization_value)?;
    }
    let mut range = snapshot
        .begin_range(range_target, range_epoch)
        .map_err(materialization_value)?;
    if let Some(entry) = entry {
        range.push_entry(entry).map_err(materialization_value)?;
    }
    range.finish().map_err(materialization_value)?;
    if let Some(decider) = decider.as_mut() {
        decider.finish(evidence)?;
    }
    let snapshot = snapshot.finish().map_err(materialization_value)?;
    selection.selected_key(&snapshot).map_err(corrupt_value)?;
    Ok(snapshot)
}

pub(crate) fn read_snapshot_from_access(
    request: SnapshotRequest,
    observed_through: Option<CommitSequence>,
    access: &RedbReadAccess,
) -> Result<ReadSnapshot, StorageError> {
    read_decided_snapshot_from_access(request, observed_through, access, None)
}

/// Reads one snapshot, deciding its present rows through `decider` inside
/// `access`'s read view; the decider's evidence is read in the same view.
pub(crate) fn read_decided_snapshot_from_access(
    request: SnapshotRequest,
    observed_through: Option<CommitSequence>,
    access: &RedbReadAccess,
    mut decider: Option<&mut dyn SnapshotObservationDecider>,
) -> Result<ReadSnapshot, StorageError> {
    let mut evidence = ReadViewPolicyEvidence(access);
    if request.indexed_selection().is_some() {
        return read_indexed_selection_snapshot_from_access(
            request,
            observed_through,
            access,
            decider,
            &mut evidence,
        );
    }
    if let Some(decider) = decider.as_mut() {
        decider.begin(&request, &mut evidence)?;
    }
    let mut snapshot =
        ReadSnapshotBuilder::new(&request, observed_through).map_err(materialization_value)?;
    for (index, target) in request.binding_targets().iter().enumerate() {
        push_decided_entity(
            &mut snapshot,
            EntityObservationPosition::Binding(index),
            read_entity_observation_access(access, target)?,
            &mut decider,
            &mut evidence,
        )?;
    }
    for (index, target) in request.root_validation_targets().iter().enumerate() {
        push_decided_entity(
            &mut snapshot,
            EntityObservationPosition::RootValidation(index),
            read_entity_observation_access(access, target)?,
            &mut decider,
            &mut evidence,
        )?;
    }
    while let Some(target) = snapshot.next_cascade_target() {
        let observation = read_entity_observation_access(access, target)?;
        snapshot.push_decided_cascade_predecessor(
            decider.as_deref_mut(),
            &mut evidence,
            observation,
            materialization_value,
        )?;
    }
    for (position, target) in request.range_targets().iter().enumerate() {
        let epoch = read_epoch_position_access(access, target.generation_target())?;
        let range = snapshot
            .begin_range(target.clone(), epoch)
            .map_err(materialization_value)?;
        // A hidden delete binding's check reads no entries: its range is
        // answered empty with its real epoch, as for a missing key.
        if decider
            .as_ref()
            .is_some_and(|decider| !decider.reads_range_entries(target))
        {
            range.finish().map_err(materialization_value)?;
            continue;
        }
        let mut range = range;
        let prefix = target.prefix().as_bytes();
        let upper = exclusive_prefix_end(prefix).ok_or_else(corrupt)?;
        let entry_limit = request
            .range_entry_limit(position)
            .ok_or_else(|| materialization_value(StorageValueError::IdentityMismatch))?;
        let mut retained = 0usize;
        let mut inspected = 0usize;
        let mut completed_prefix = false;
        let mut start = prefix.to_vec();
        let scan_limit = MAX_INDEX_SCAN_INSPECTED_ENTRIES.saturating_add(1);
        'batches: while inspected < scan_limit {
            let read_limit = entry_limit
                .saturating_sub(retained)
                .saturating_add(1)
                .min(scan_limit - inspected);
            #[cfg(test)]
            SNAPSHOT_MAX_RANGE_READ.set(SNAPSHOT_MAX_RANGE_READ.get().max(read_limit));
            let entries =
                access.read_range(JournalTable::SecondaryIndexes, &start, &upper, read_limit)?;
            let count = entries.len();
            inspected += count;
            let last_key = entries.last().map(|(key, _)| key.to_vec());
            for (physical_key, encoded) in entries {
                let key = decode_index_entry_key(&physical_key).map_err(|_| corrupt())?;
                let decoded = decode_and_verify_index_entry(&key, &encoded)?;
                if decoded.value().partition_key() != target.generation_target().partition_key() {
                    continue;
                }
                if retained == entry_limit {
                    completed_prefix = true;
                    break 'batches;
                }
                let row = IndexRangeEntry::new(
                    key.index_id(),
                    key,
                    decoded.value().covered_values().clone(),
                )
                .map_err(corrupt_value)?;
                range.push_entry(row).map_err(materialization_value)?;
                retained += 1;
            }
            if count < read_limit {
                completed_prefix = true;
                break;
            }
            start = last_key.ok_or_else(corrupt)?;
            start.push(0);
        }
        // Fail closed rather than silently returning a truncated index range
        // when foreign-partition entries exhaust the inspection bound (F-135).
        if !completed_prefix {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        range.finish().map_err(materialization_value)?;
    }
    if let Some(decider) = decider.as_mut() {
        decider.finish(&mut evidence)?;
    }
    snapshot.finish().map_err(materialization_value)
}

impl AuthoritativePointReader for RedbOperationalPorts {
    fn read_entity(
        &self,
        target: &EntityTarget,
    ) -> Result<Option<StoredEntityRecordV1>, StorageError> {
        let transaction = self.begin_composite_read()?;
        read_entity_record_access(&transaction, target)
    }

    fn read_stored_outcome(
        &self,
        identity: &IdempotencyIdentity,
    ) -> Result<Option<StoredOutcomeV1>, StorageError> {
        let key = identity
            .storage_key()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let encoded_key = encode_idempotency_key(&key);
        if let Some((located, locator)) =
            self.command_derived_member(CommandDerivedIndexKindV1::Idempotency, encoded_key)?
        {
            if locator.member != CommandDerivedMemberV1::Command || locator.member_ordinal != 0 {
                return Err(corrupt());
            }
            let command = located.command();
            if command.base().outcome().identity() != identity {
                return Err(corrupt());
            }
            return Ok(Some(command.base().outcome().clone()));
        }
        let transaction = self.begin_composite_read()?;
        let Some(encoded) = transaction.read_value(JournalTable::Idempotency, encoded_key)? else {
            return Ok(None);
        };
        let decoded = decode_idempotency_record_v1(&encoded)?;
        match decoded.into_parts().0 {
            IdempotencyRecordV1::StoredOutcome(outcome) if outcome.identity() == identity => {
                Ok(Some(outcome))
            }
            IdempotencyRecordV1::ExecutionFailed(failure)
                if failure.pending().identity() == identity =>
            {
                Ok(None)
            }
            IdempotencyRecordV1::StoredOutcome(_) | IdempotencyRecordV1::ExecutionFailed(_) => {
                Err(corrupt())
            }
            IdempotencyRecordV1::CommandLocator(locator) => {
                let capsule = command_member_at_access(&transaction, locator.commit_sequence())?
                    .ok_or_else(corrupt)?
                    .into_base();
                if capsule.commit_sequence() != locator.commit_sequence()
                    || capsule.outcome().identity() != identity
                {
                    return Err(corrupt());
                }
                Ok(Some(capsule.outcome().clone()))
            }
        }
    }

    fn read_commit(
        &self,
        sequence: CommitSequence,
    ) -> Result<Option<StoredCommitRecordV1>, StorageError> {
        self.read_commit_with(sequence, None)
    }

    fn read_provenance(
        &self,
        provenance_id: ProvenanceId,
    ) -> Result<Option<StoredProvenanceRecordV1>, StorageError> {
        self.read_provenance_inner(provenance_id)
    }

    fn read_durable_event(
        &self,
        event_id: EventId,
    ) -> Result<Option<StoredDurableEventV1>, StorageError> {
        self.read_durable_event_with(event_id, None)
    }
}

impl RedbOperationalPorts {
    /// [`AuthoritativePointReader::read_commit`] through `segments`, which a
    /// caller reading many commits of the same command segments holds for one
    /// bounded request. Every result and refusal is the one without it.
    #[doc(hidden)]
    pub fn read_commit_remembering(
        &self,
        sequence: CommitSequence,
        segments: &crate::RedbSegmentMemo,
    ) -> Result<Option<StoredCommitRecordV1>, StorageError> {
        self.read_commit_with(sequence, Some(&segments.0))
    }

    /// [`AuthoritativePointReader::read_durable_event`] through `segments`,
    /// as [`Self::read_commit_remembering`].
    #[doc(hidden)]
    pub fn read_durable_event_remembering(
        &self,
        event_id: EventId,
        segments: &crate::RedbSegmentMemo,
    ) -> Result<Option<StoredDurableEventV1>, StorageError> {
        self.read_durable_event_with(event_id, Some(&segments.0))
    }

    fn read_commit_with(
        &self,
        sequence: CommitSequence,
        segments: Option<&crate::command_authority::SegmentMemo>,
    ) -> Result<Option<StoredCommitRecordV1>, StorageError> {
        let transaction = self.begin_composite_read()?;
        // A sequence directly addresses one bounded authority row. It does not
        // depend on a complete population locator proof: damaged unrelated
        // history must not prevent reading this captured healthy sequence.
        // Verified at open and raised by each online retention step before
        // its deletion becomes visible, so loading it after capturing the
        // snapshot classifies an absent pruned row as HistoryPruned.
        let watermark = self.shared.retention_watermark();
        let record = match segments {
            Some(segments) => crate::command_authority::commit_at_access_remembering(
                &transaction,
                sequence,
                segments,
            )?,
            None => commit_at_access(&transaction, sequence)?,
        };
        let Some(record) = record else {
            if crate::retention::sequence_covered_by_watermark(sequence.get(), watermark) {
                return Err(storage_error(StorageErrorKind::HistoryPruned));
            }
            return Ok(None);
        };
        Ok(Some(record))
    }

    fn read_provenance_inner(
        &self,
        provenance_id: ProvenanceId,
    ) -> Result<Option<StoredProvenanceRecordV1>, StorageError> {
        let encoded_key = encode_provenance_key(provenance_id);
        if let Some((located, locator)) = self.command_derived_member(
            CommandDerivedIndexKindV1::Provenance,
            encoded_key.as_slice(),
        )? {
            if locator.member != CommandDerivedMemberV1::Command || locator.member_ordinal != 0 {
                return Err(corrupt());
            }
            let command = located.command();
            let record = command.base().provenance();
            if record.provenance_id() != provenance_id {
                return Err(corrupt());
            }
            return Ok(Some(record.clone()));
        }
        let transaction = self.begin_composite_read()?;
        let Some(encoded) =
            transaction.read_value(JournalTable::Provenance, encoded_key.as_slice())?
        else {
            return Ok(None);
        };
        let record = match decode_command_locator_v1(&encoded) {
            Ok(locator) => {
                let locator = locator.into_parts().0;
                let capsule = command_member_at_access(&transaction, locator.commit_sequence())?
                    .ok_or_else(corrupt)?
                    .into_base();
                if capsule.commit_sequence() != locator.commit_sequence() {
                    return Err(corrupt());
                }
                capsule.provenance().clone()
            }
            Err(_) => decode_provenance_record_v1(&encoded)?.into_parts().0,
        };
        if record.provenance_id() != provenance_id {
            return Err(corrupt());
        }
        Ok(Some(record))
    }

    fn read_durable_event_with(
        &self,
        event_id: EventId,
        segments: Option<&crate::command_authority::SegmentMemo>,
    ) -> Result<Option<StoredDurableEventV1>, StorageError> {
        let transaction = self.begin_composite_read()?;
        // Verified at open and raised by online retention (see read_commit).
        let watermark = self.shared.retention_watermark();
        // Event ids carry their owning sequence. Resolve its one captured
        // authority row directly, independently of unrelated locator failures.
        let member = match segments {
            Some(segments) => crate::command_authority::command_member_at_access_remembering(
                &transaction,
                event_id.commit_sequence(),
                segments,
            )?,
            None => command_member_at_access(&transaction, event_id.commit_sequence())?,
        };
        if let Some(crate::command_authority::CommandAuthorityMember::CapsuleV2(capsule)) = member {
            if capsule.base().commit_sequence() != event_id.commit_sequence() {
                return Err(corrupt());
            }
            let ordinal = usize::try_from(event_id.event_ordinal()).map_err(|_| corrupt())?;
            let event = capsule.events().get(ordinal).ok_or_else(corrupt)?;
            if event.event_id() != event_id {
                return Err(corrupt());
            }
            return Ok(Some(event.clone()));
        }
        let encoded_key = encode_event_key(event_id);
        let Some(encoded) = transaction.read_value(JournalTable::Events, &encoded_key)? else {
            // Modern segment-owned events were resolved above, including
            // ordinal/identity refusal. Historical rows own physical EVENTS;
            // absence here cannot be manufactured by a cold population index.
            if crate::retention::sequence_covered_by_watermark(
                event_id.commit_sequence().get(),
                watermark,
            ) {
                return Err(storage_error(StorageErrorKind::HistoryPruned));
            }
            return Ok(None);
        };
        let event = decode_durable_event_v1(&encoded)?.into_parts().0;
        if event.event_id() != event_id {
            return Err(corrupt());
        }
        Ok(Some(event))
    }
}

impl PartitionEventRouteReader for RedbOperationalPorts {
    fn scan_partition_event_routes(
        &self,
        request: EventRouteScanRequestV1,
    ) -> Result<EventRouteScanV1, StorageError> {
        let is_pruned = |watermark: u64| {
            watermark > 0
                && (request
                    .after()
                    .is_none_or(|after| after.commit_sequence().get() < watermark)
                    || request.inclusive_upper().is_some_and(|upper| {
                        crate::retention::sequence_covered_by_watermark(
                            upper.commit_sequence().get(),
                            watermark,
                        )
                    }))
        };
        let watermark = self.shared.retention_watermark();
        if is_pruned(watermark) {
            return Err(StorageError::new(StorageErrorKind::HistoryPruned, None));
        }
        let wanted = usize::from(request.limit().get().get());
        let (inclusive_upper, routes, mut has_more) = self.partition_event_route_page(
            request.partition_hash(),
            request.after(),
            request.inclusive_upper(),
            wanted.saturating_add(1),
        )?;
        let watermark_after = self.shared.retention_watermark();
        if watermark_after > watermark && is_pruned(watermark_after) {
            return Err(StorageError::new(StorageErrorKind::HistoryPruned, None));
        }
        let EventRouteUpperFenceV1::Inclusive(upper) = inclusive_upper else {
            return EventRouteScanV1::exact_end(request, inclusive_upper, Vec::new())
                .map_err(materialization_value);
        };
        let mut items = Vec::with_capacity(wanted);
        let mut encoded_bytes = 0usize;
        for route in routes {
            if items.len() == wanted {
                has_more = true;
                break;
            }
            let encoded = encode_event_route_v1(route)?;
            let charge = EncodedContentCharge::new(encoded.as_bytes().len()).ok_or_else(corrupt)?;
            let next_bytes = encoded_bytes
                .checked_add(charge.get())
                .ok_or_else(corrupt)?;
            if next_bytes > MAX_SCAN_PAGE_BYTES {
                has_more = true;
                break;
            }
            encoded_bytes = next_bytes;
            items.push(EncodedPageItem::new(route, charge));
        }

        if has_more {
            EventRouteScanV1::page(request, upper, items).map_err(materialization_value)
        } else {
            EventRouteScanV1::exact_end(request, inclusive_upper, items)
                .map_err(materialization_value)
        }
    }
}

impl AuthoritativeScanReader for RedbOperationalPorts {
    fn scan_entity_partition(
        &self,
        request: AuthoritativeEntityPartitionScanRequest,
    ) -> Result<AuthoritativeEntityPartitionScanPage, StorageError> {
        let transaction = self.begin_composite_read()?;
        let application_head = transaction.application_frontier()?.map_or(
            FrontierPosition::BeforeFirst,
            FrontierPosition::AppliedThrough,
        );
        let upper = exclusive_prefix_end(request.prefix()).ok_or_else(corrupt)?;
        let start = request
            .after()
            .map_or(request.prefix(), riffdb_types::EntityKey::as_bytes);
        let scan = transaction.read_range(
            JournalTable::Entities,
            start,
            &upper,
            usize::from(request.limit().get()).saturating_add(2),
        )?;
        let wanted = usize::from(request.limit().get());
        let mut records = Vec::with_capacity(wanted);
        let mut encoded_bytes = 0usize;
        let mut has_more = false;
        for (physical_key, encoded) in scan {
            if request
                .after()
                .is_some_and(|after| physical_key.as_ref() == after.as_bytes())
            {
                continue;
            }
            if records.len() == wanted {
                has_more = true;
                break;
            }
            let record = decode_entity_record_v1(&encoded)?;
            if record.value().target().key().as_bytes() != physical_key.as_ref() {
                return Err(corrupt());
            }
            // Cut off cleanly before exceeding MAX_SCAN_PAGE_BYTES so large
            // entities page instead of failing page construction (F-136).
            let next_bytes = encoded_bytes
                .checked_add(record.encoded_content_charge().get())
                .ok_or_else(corrupt)?;
            if next_bytes > riffdb_storage_api::MAX_SCAN_PAGE_BYTES {
                if records.is_empty() {
                    return Err(storage_error(StorageErrorKind::LimitExceeded));
                }
                has_more = true;
                break;
            }
            encoded_bytes = next_bytes;
            records.push(record);
        }
        AuthoritativeEntityPartitionScanPage::new(&request, application_head, records, has_more)
            .map_err(corrupt_value)
    }

    fn scan_index(
        &self,
        request: AuthoritativeIndexScanRequest,
    ) -> Result<AuthoritativeIndexScanPage, StorageError> {
        let transaction = self.begin_composite_read()?;
        let epoch = read_epoch_position_access(&transaction, request.target().generation_target())?;
        let prefix = request.target().prefix().as_bytes();
        let upper = exclusive_prefix_end(prefix).ok_or_else(corrupt)?;
        let start = request.after().map_or(prefix, |after| after.as_bytes());
        let scan = transaction.read_range(
            JournalTable::SecondaryIndexes,
            start,
            &upper,
            MAX_INDEX_SCAN_INSPECTED_ENTRIES.saturating_add(1),
        )?;
        let wanted = usize::from(request.limit().get());
        let mut entries = Vec::with_capacity(wanted);
        let mut encoded_bytes = 0usize;
        let mut has_more = false;

        for (candidate_index, (physical_key, encoded)) in scan.into_iter().enumerate() {
            if request
                .after()
                .is_some_and(|after| physical_key.as_ref() == after.as_bytes())
            {
                continue;
            }
            if candidate_index == MAX_INDEX_SCAN_INSPECTED_ENTRIES {
                has_more = true;
                break;
            }
            let key = decode_index_entry_key(&physical_key).map_err(|_| corrupt())?;
            let decoded = decode_and_verify_index_entry(&key, &encoded)?;
            if decoded.value().partition_key()
                != request.target().generation_target().partition_key()
            {
                continue;
            }
            if entries.len() == wanted {
                has_more = true;
                break;
            }
            let (stored, charge) = decoded.into_parts();
            let next_bytes = encoded_bytes
                .checked_add(charge.get())
                .ok_or_else(corrupt)?;
            if next_bytes > MAX_SCAN_PAGE_BYTES {
                if entries.is_empty() {
                    return Err(storage_error(StorageErrorKind::LimitExceeded));
                }
                has_more = true;
                break;
            }
            let row = IndexRangeEntry::new(key.index_id(), key, stored.into_covered_values())
                .map_err(corrupt_value)?;
            entries.push(EncodedPageItem::new(row, charge));
            encoded_bytes = next_bytes;
        }

        if has_more {
            let next_after = entries.last().ok_or_else(corrupt)?.value().key().clone();
            AuthoritativeIndexScanPage::page(&request, epoch, entries, next_after)
                .map_err(corrupt_value)
        } else {
            AuthoritativeIndexScanPage::exact_end(&request, epoch, entries).map_err(corrupt_value)
        }
    }

    fn scan_commits(&self, request: CommitScanRequest) -> Result<CommitScanPageV1, StorageError> {
        let transaction = self.begin_composite_read()?;
        let inclusive_upper = match request.inclusive_upper() {
            Some(sequence) => FrontierPosition::AppliedThrough(sequence),
            None => transaction.application_frontier()?.map_or(
                FrontierPosition::BeforeFirst,
                FrontierPosition::AppliedThrough,
            ),
        };
        let Some(first_expected) = request
            .after()
            .map_or(Some(CommitSequence::first()), CommitSequence::checked_next)
        else {
            return CommitScanPageV1::exact_end(request, inclusive_upper, Vec::new())
                .map_err(corrupt_value);
        };
        let FrontierPosition::AppliedThrough(upper) = inclusive_upper else {
            return CommitScanPageV1::exact_end(request, inclusive_upper, Vec::new())
                .map_err(corrupt_value);
        };
        if first_expected > upper {
            return CommitScanPageV1::exact_end(request, inclusive_upper, Vec::new())
                .map_err(corrupt_value);
        }
        if crate::retention::sequence_covered_by_watermark(
            first_expected.get(),
            crate::retention::watermark_at_access(&transaction)?,
        ) {
            return Err(storage_error(StorageErrorKind::HistoryPruned));
        }
        let first_key = encode_application_sequence_key(CommitSequence::first());
        let mut first_end = encode_application_sequence_key(first_expected).to_vec();
        first_end.push(0);
        let start = transaction
            .read_range_reverse(JournalTable::Commits, &first_key, &first_end, 1)?
            .into_iter()
            .next()
            .map(|(key, _)| key)
            .ok_or_else(corrupt)?;
        let mut end = encode_application_sequence_key(upper).to_vec();
        end.push(0);
        let scan = transaction.read_range(
            JournalTable::Commits,
            &start,
            &end,
            MAX_INDEX_SCAN_INSPECTED_ENTRIES.saturating_add(1),
        )?;
        let wanted = usize::from(request.limit().get());
        let mut records = Vec::with_capacity(wanted);
        let mut encoded_bytes = 0usize;
        let mut has_more = false;
        let mut expected = Some(first_expected);
        let mut expected_physical = None;

        'rows: for (row_index, (physical_key, encoded)) in scan.into_iter().enumerate() {
            let physical_sequence =
                decode_application_sequence_key(&physical_key).map_err(|_| corrupt())?;
            if row_index == MAX_INDEX_SCAN_INSPECTED_ENTRIES {
                // Allow an exact full page of MAX_INDEX_SCAN_INSPECTED_ENTRIES
                // single-commit rows to return `has_more` instead of failing
                // LimitExceeded on the 501st probe row (F-141).
                if records.len() == wanted {
                    has_more = physical_sequence <= upper;
                    break 'rows;
                }
                return Err(storage_error(StorageErrorKind::LimitExceeded));
            }
            if expected_physical.is_some_and(|value| value != physical_sequence) {
                return Err(corrupt());
            }
            let logical =
                commits_in_physical_row_access(&transaction, &encoded, physical_sequence)?;
            let last_physical = logical
                .last()
                .ok_or_else(corrupt)?
                .value()
                .commit_sequence();
            expected_physical = last_physical.checked_next();

            for decoded in logical {
                let sequence = decoded.value().commit_sequence();
                if sequence < first_expected {
                    continue;
                }
                if sequence > upper {
                    break 'rows;
                }
                if Some(sequence) != expected {
                    return Err(corrupt());
                }
                if records.len() == wanted {
                    has_more = true;
                    break 'rows;
                }
                let next_bytes = encoded_bytes
                    .checked_add(decoded.encoded_content_charge().get())
                    .ok_or_else(corrupt)?;
                if next_bytes > MAX_COMMIT_SCAN_PAGE_BYTES {
                    if records.is_empty() {
                        return Err(storage_error(StorageErrorKind::LimitExceeded));
                    }
                    has_more = true;
                    break 'rows;
                }
                encoded_bytes = next_bytes;
                records.push(decoded);
                expected = sequence.checked_next();
            }
        }

        if !has_more && expected.is_some_and(|sequence| sequence <= upper) {
            return Err(corrupt());
        }

        if has_more {
            let next_after = records
                .last()
                .ok_or_else(corrupt)?
                .value()
                .commit_sequence();
            CommitScanPageV1::page(request, inclusive_upper, records, next_after)
                .map_err(corrupt_value)
        } else {
            CommitScanPageV1::exact_end(request, inclusive_upper, records).map_err(corrupt_value)
        }
    }
}

impl FilteredAuthoritativeScanReader for RedbOperationalPorts {
    fn scan_index_filtered(
        &self,
        request: FilteredAuthoritativeIndexScanRequest,
    ) -> Result<FilteredAuthoritativeIndexScanPage, StorageError> {
        let transaction = self.begin_composite_read()?;
        scan_index_filtered_in(&transaction, request)
    }
}

impl RedbOperationalPorts {
    /// Reads one entity and the application head of the one snapshot it was
    /// read from, so a linearizable read can wait for exactly the head it
    /// observed (ADR-0387 annex 4.9).
    pub fn read_entity_at_snapshot_head(
        &self,
        target: &EntityTarget,
    ) -> Result<(Option<StoredEntityRecordV1>, Option<CommitSequence>), StorageError> {
        let transaction = self.begin_composite_read()?;
        let record = read_entity_record_access(&transaction, target)?;
        Ok((record, transaction.application_frontier()?))
    }

    /// Scans one filtered index page and returns the application head of the
    /// one snapshot it was read from (ADR-0387 annex 4.9).
    pub fn scan_index_filtered_at_snapshot_head(
        &self,
        request: FilteredAuthoritativeIndexScanRequest,
    ) -> Result<(FilteredAuthoritativeIndexScanPage, Option<CommitSequence>), StorageError> {
        let transaction = self.begin_composite_read()?;
        let page = scan_index_filtered_in(&transaction, request)?;
        Ok((page, transaction.application_frontier()?))
    }
}

fn scan_index_filtered_in(
    transaction: &crate::store::RedbReadAccess,
    request: FilteredAuthoritativeIndexScanRequest,
) -> Result<FilteredAuthoritativeIndexScanPage, StorageError> {
    if request.partition_filter().is_none() {
        return FilteredAuthoritativeIndexScanPage::exact_end(
            &request,
            IndexEpochPosition::BeforeFirst,
            Vec::new(),
        )
        .map_err(corrupt_value);
    }
    let partition = match request.partition_filter().scope() {
        IndexPartitionFilterScope::Explicit(keys) if keys.len() == 1 => &keys[0],
        IndexPartitionFilterScope::All
        | IndexPartitionFilterScope::None
        | IndexPartitionFilterScope::Explicit(_) => {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
    };
    let epoch = read_epoch_position_access(
        transaction,
        &PartitionIndexTarget::new(partition.clone(), request.target().prefix().index_id()),
    )?;

    let prefix = request.target().prefix().as_bytes();
    let upper = exclusive_prefix_end(prefix).ok_or_else(corrupt)?;
    let start = request.after().map_or(prefix, |after| after.as_bytes());
    let scan = transaction.read_range(
        JournalTable::SecondaryIndexes,
        start,
        &upper,
        MAX_INDEX_SCAN_INSPECTED_ENTRIES.saturating_add(1),
    )?;
    let returned_limit = usize::from(request.limit().get());
    let mut returned = Vec::with_capacity(returned_limit);
    let mut returned_bytes = 0usize;
    let mut inspected_bytes = 0usize;
    let mut scanned_through = None;
    let mut exact_end = true;

    for (candidate_index, (physical_key, encoded)) in scan.into_iter().enumerate() {
        if request
            .after()
            .is_some_and(|after| physical_key.as_ref() == after.as_bytes())
        {
            continue;
        }
        if returned.len() == returned_limit || candidate_index == MAX_INDEX_SCAN_INSPECTED_ENTRIES {
            exact_end = false;
            break;
        }

        let key = decode_index_entry_key(&physical_key).map_err(|_| corrupt())?;
        let decoded = decode_and_verify_index_entry(&key, &encoded)?;
        let charge = decoded.encoded_content_charge();
        let next_inspected_bytes = inspected_bytes
            .checked_add(charge.get())
            .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
        if next_inspected_bytes > MAX_INDEX_SCAN_INSPECTED_BYTES {
            if scanned_through.is_none() {
                return Err(corrupt());
            }
            exact_end = false;
            break;
        }

        let is_eligible = request.partition_filter().allows(
            decoded.value().schema_binding(),
            decoded.value().partition_key(),
        );
        let next_returned_bytes = returned_bytes
            .checked_add(charge.get())
            .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
        if is_eligible && next_returned_bytes > MAX_SCAN_PAGE_BYTES {
            if scanned_through.is_none() {
                return Err(corrupt());
            }
            exact_end = false;
            break;
        }

        inspected_bytes = next_inspected_bytes;
        scanned_through = Some(key);
        if is_eligible {
            returned_bytes = next_returned_bytes;
            returned.push(decoded);
        }
    }

    if exact_end {
        FilteredAuthoritativeIndexScanPage::exact_end(&request, epoch, returned)
            .map_err(corrupt_value)
    } else {
        let scanned_through =
            scanned_through.ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        FilteredAuthoritativeIndexScanPage::page(&request, epoch, returned, scanned_through)
            .map_err(corrupt_value)
    }
}

/// Decodes a canonical index envelope and binds it to its physical key before
/// any partition filtering. Callers retain their own continuation, partition,
/// lineage and byte-budget order: those differ between the reader contracts.
pub(crate) fn decode_and_verify_index_entry(
    key: &riffdb_types::IndexEntryKey,
    encoded: &[u8],
) -> Result<EncodedPageItem<riffdb_storage_api::StoredIndexEntryV2>, StorageError> {
    let decoded = decode_index_entry_v2(encoded)?;
    if decoded.value().key() != key {
        return Err(corrupt());
    }
    Ok(decoded)
}

fn read_entity_observation_access(
    access: &RedbReadAccess,
    target: &EntityTarget,
) -> Result<EntityObservation, StorageError> {
    Ok(read_entity_record_access(access, target)?.map_or_else(
        || EntityObservation::Absent(target.clone()),
        EntityObservation::Present,
    ))
}

pub(crate) fn read_entity_record_access(
    access: &RedbReadAccess,
    target: &EntityTarget,
) -> Result<Option<StoredEntityRecordV1>, StorageError> {
    #[cfg(feature = "test-fixtures")]
    crate::owned_snapshot::consume_transient_io_entity_read(target)?;
    access.decoded_cache().read_entity(target, || {
        let Some(encoded) =
            access.read_value(JournalTable::Entities, encode_entity_key(target.key()))?
        else {
            return Ok(None);
        };
        let record = decode_entity_record_v1(&encoded)?.into_parts().0;
        if record.target() != target {
            return Err(corrupt());
        }
        Ok(Some(record))
    })
}

pub(crate) fn read_entity_record(
    table: &BytesTable,
    target: &EntityTarget,
) -> Result<Option<StoredEntityRecordV1>, StorageError> {
    let Some(encoded) = table
        .get(encode_entity_key(target.key()))
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    let record = decode_entity_record_v1(encoded.value())?.into_parts().0;
    if record.target() != target {
        return Err(corrupt());
    }
    Ok(Some(record))
}

pub(crate) fn read_epoch_position_access(
    access: &RedbReadAccess,
    target: &PartitionIndexTarget,
) -> Result<IndexEpochPosition, StorageError> {
    let key = encode_partition_index_key(target);
    let Some(encoded) = access.read_value(JournalTable::IndexEpochs, &key)? else {
        return Ok(IndexEpochPosition::BeforeFirst);
    };
    let epoch = decode_index_epoch_v1(&encoded)?.into_parts().0;
    if epoch.target() != target {
        return Err(corrupt());
    }
    Ok(IndexEpochPosition::Value(epoch.epoch()))
}

pub(crate) fn exclusive_prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    let position = upper.iter().rposition(|byte| *byte != u8::MAX)?;
    upper[position] = upper[position].saturating_add(1);
    upper.truncate(position + 1);
    Some(upper)
}

#[cfg(test)]
pub(crate) fn read_commit_head(
    transaction: &redb::ReadTransaction,
    table: &BytesTable,
) -> Result<Option<CommitSequence>, StorageError> {
    let events = transaction.open_table(EVENTS).map_err(table_error)?;
    command_authority_head(table, &events)
}

/// Reads the snapshot-visible application frontier without decoding retained
/// command history. The allocator is advanced in the same authoritative redb
/// transaction as every entity/index post-image and command segment, so its
/// predecessor is the exact frontier of this read transaction.
///
/// Every input below is fixed for the life of the read view it is derived
/// against, so each variant derives this once per view and reuses it. The cache
/// belongs to the view rather than to the caller, so it is dropped with the
/// state it describes and a published successor always starts empty.
pub(crate) fn read_snapshot_head(
    access: &RedbReadAccess,
) -> Result<Option<CommitSequence>, StorageError> {
    match access {
        RedbReadAccess::Current(root) | RedbReadAccess::Durable(root) => {
            root.snapshot_head(|| derive_snapshot_head(access))
        }
        RedbReadAccess::Composite(view) => view.snapshot_head(|| derive_snapshot_head(access)),
    }
}

/// The complete uncached derivation, including the authority-presence check.
fn derive_snapshot_head(access: &RedbReadAccess) -> Result<Option<CommitSequence>, StorageError> {
    let encoded = access
        .read_value(JournalTable::Meta, META_APPLICATION_SEQUENCE.as_bytes())?
        .ok_or_else(corrupt)?;
    let allocator = *decode_application_sequence_allocator_v1(&encoded)?.value();
    let head = snapshot_head_from_allocator(allocator);
    match access {
        RedbReadAccess::Composite(view) => {
            if view.overlay().published_application() != head {
                return Err(corrupt());
            }
        }
        RedbReadAccess::Current(root) | RedbReadAccess::Durable(root) => {
            verify_snapshot_authority_presence(root, head)?;
        }
    }
    Ok(head)
}

pub(crate) const fn snapshot_head_from_allocator(
    allocator: ApplicationSequenceAllocator,
) -> Option<CommitSequence> {
    match allocator {
        ApplicationSequenceAllocator::Next(next) if next.get() == 1 => None,
        ApplicationSequenceAllocator::Next(next) => CommitSequence::new(next.get() - 1),
        ApplicationSequenceAllocator::Exhausted => CommitSequence::new(u64::MAX),
    }
}

/// Checks only whether the same snapshot contains a physical command-authority
/// witness. It deliberately does not read a retained segment value: complete
/// segment validation belongs to startup, recovery, history, and retention.
/// A fully pruned history is witnessed by its exact retention watermark.
fn verify_snapshot_authority_presence(
    root: &crate::checkpoint_root::CheckpointRoot,
    head: Option<CommitSequence>,
) -> Result<(), StorageError> {
    let commits = root
        .journal_byte_table(JournalTable::Commits)
        .ok_or_else(corrupt)?
        .map_err(table_error)?;
    if !commits.is_empty().map_err(precommit_storage_error)? {
        return if head.is_some() {
            Ok(())
        } else {
            Err(corrupt())
        };
    }

    let watermark =
        crate::retention::load_watermark(root)?.map(|watermark| watermark.watermark_sequence());
    match (head, watermark) {
        (None, None | Some(0)) => Ok(()),
        (Some(head), Some(watermark)) if head.get() == watermark => Ok(()),
        _ => Err(corrupt()),
    }
}

fn materialization_value(error: StorageValueError) -> StorageError {
    match error {
        StorageValueError::LimitExceeded | StorageValueError::SizeOverflow => {
            storage_error(StorageErrorKind::LimitExceeded)
        }
        StorageValueError::Empty
        | StorageValueError::NonCanonicalOrder
        | StorageValueError::Duplicate
        | StorageValueError::IdentityMismatch
        | StorageValueError::InvalidShape => corrupt(),
    }
}

fn corrupt_value(_: StorageValueError) -> StorageError {
    corrupt()
}

const fn corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;
    use std::path::PathBuf;

    use riffdb_storage_api::{
        AuthoritativeIndexScanPage, DeclaredOutcome, DurabilityMode, DurableKeySchemaBindingV1,
        EventRoutePageLimit, ExecutablePlanRef, IdempotencyIdentity, IdempotencyKeyDigest,
        IndexPartitionFilter, IndexPartitionFilterScope, IndexRangePrefixBuilder, IndexRangeTarget,
        PartitionIndexTarget, ReadDependencies, StorageScanLimit, StoredCommitRecordV1,
        StoredDurableEventV1, StoredEventRouteV1, StoredIndexEntryV2, StoredIndexEpochV1,
        StoredReadDependenciesV1, StoredRetentionWatermarkV1, derive_event_hash_v1,
        proto_codec::encode_retention_watermark_v1,
    };
    use riffdb_types::{
        ActorId, ActorKind, AdmittedActorContext, AggregateTypeId, CanonicalInputHash,
        CanonicalRecord, CommandId, ContractBundleHash, ContractLineage, ContractVersion,
        DatabaseId, DigestKeyId, EntityKeyBuilder, EntityTypeId, EntityVersion, Environment,
        EventTypeId, IndexEntryKeyBuilder, IndexEpoch, IndexId, LogicalTime, OutcomeId,
        PartitionKeyBuilder, PlanHash, ProvenanceId, RequestId, SchemaHash, TenantScope, Timestamp,
        hash_partition_key,
    };

    use super::*;
    use crate::codec::{
        encode_application_sequence_allocator_v1, encode_commit_record_v1, encode_durable_event_v1,
        encode_entity_record_v1, encode_event_route_v1, encode_index_entry_v2,
        encode_index_epoch_v1,
    };
    use crate::layout::{
        COMMITS, ENTITIES, EVENT_ROUTES, EVENTS, INDEX_EPOCHS, META_RETENTION_WATERMARK,
        SECONDARY_INDEXES,
    };
    use crate::store::RedbStore;

    /// Whole-directory scope: the database and every side file it grows live
    /// in one [`crate::test_path::ScopedDirectory`] removed on drop — pass,
    /// fail, or panic.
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
        DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x11; 10])
            .expect("database ID")
    }

    fn uuid_bytes(fill: u8) -> [u8; 16] {
        let mut bytes = [fill; 16];
        bytes[6] = 0x70 | (fill & 0x0f);
        bytes[8] = 0x80 | (fill & 0x3f);
        bytes
    }

    fn operational(label: &str) -> (TestDatabasePath, RedbOperationalPorts) {
        let path = TestDatabasePath::new(label);
        let mut store = RedbStore::open(&path.0).expect("open store");
        store
            .initialize_database(database_id())
            .expect("initialize store");
        // Use the existing checked activation path: directly assembling ports
        // would bypass the captured locator capability's Pending -> Complete
        // transition and make the first fixture write legitimately unavailable.
        let ports = store
            .into_contract_migration_ports()
            .expect("activate empty source");
        (path, ports)
    }

    // req: OQ-040
    #[test]
    fn provider_encoded_entity_reads_admit_the_copy_and_keep_the_captured_root() {
        use riffdb_storage_api::OwnedSnapshotReader;
        use riffdb_types::exact_provider_budget_v1::{EXACT_PROVIDER_BUDGET_BYTES, ProviderBudget};
        let (_path, ports) = operational("provider-admitted-point");
        let target = entity_target(19);
        let first = StoredEntityRecordV1::new(
            target.clone(),
            EntityVersion::new(1).unwrap(),
            ContractVersion::new(1).unwrap(),
            binding(),
            CanonicalRecord::new(Vec::new()).unwrap(),
        )
        .unwrap();
        let first_bytes = encode_entity_record_v1(&first).unwrap();
        let write = ports.shared.database.begin_write().unwrap();
        write
            .open_table(ENTITIES)
            .unwrap()
            .insert(target.key().as_bytes(), first_bytes.as_bytes())
            .unwrap();
        write.commit().unwrap();
        ports.shared.rebuild_test_source_indexes().unwrap();
        let pinned = ports.open_owned_snapshot().unwrap();
        let request = riffdb_storage_api::AuthoritativeEntityPartitionScanRequest::new(
            target.entity_type_id(),
            target.key().as_bytes()[..7].to_vec(),
            None,
            StorageScanLimit::new(1).unwrap(),
        )
        .unwrap();
        let range_budget = ProviderBudget::new();
        let page = pinned
            .read_provider_entity_partition_bytes_v1(&request, &range_budget)
            .unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].0.as_ref(), target.key().as_bytes());
        assert_eq!(page[0].1.as_ref(), first_bytes.as_bytes());
        drop(page);
        assert_eq!(range_budget.observation().unwrap().owned_bytes, 0);
        let semantic_budget = ProviderBudget::new();
        let semantic_request = riffdb_storage_api::AuthoritativeEntityPartitionScanRequest::new(
            target.entity_type_id(),
            target.key().as_bytes()[..7].to_vec(),
            None,
            StorageScanLimit::new(1).unwrap(),
        )
        .unwrap();
        let expected_page = riffdb_storage_api::AuthoritativeScanReader::scan_entity_partition(
            &pinned,
            semantic_request.clone(),
        )
        .unwrap();
        let semantic_page = pinned
            .read_provider_entity_partition_records_v1(&semantic_request, &semantic_budget)
            .unwrap();
        assert!(*semantic_page == expected_page);
        let captured_record = semantic_page.records()[0].value().clone();
        drop(semantic_page);
        assert!(semantic_budget.observation().unwrap().owned_bytes > 0);
        drop(captured_record);
        assert_eq!(semantic_budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(semantic_budget.observation().unwrap().reserved_bytes, 0);
        let second = StoredEntityRecordV1::new(
            target.clone(),
            EntityVersion::new(2).unwrap(),
            ContractVersion::new(1).unwrap(),
            binding(),
            CanonicalRecord::new(Vec::new()).unwrap(),
        )
        .unwrap();
        let second_bytes = encode_entity_record_v1(&second).unwrap();
        let write = ports.shared.database.begin_write().unwrap();
        write
            .open_table(ENTITIES)
            .unwrap()
            .insert(target.key().as_bytes(), second_bytes.as_bytes())
            .unwrap();
        write.commit().unwrap();
        ports.shared.rebuild_test_source_indexes().unwrap();
        let budget = ProviderBudget::new();
        let bytes = pinned
            .read_provider_entity_bytes_v1(&target, &budget)
            .unwrap()
            .unwrap();
        assert_eq!(bytes.as_slice(), first_bytes.as_bytes());
        let held = bytes.clone();
        drop(bytes);
        assert!(budget.observation().unwrap().owned_bytes > 0);
        drop(held);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        let record_budget = riffdb_types::exact_provider_budget_v1::ProviderBudget::new();
        let decoded = pinned
            .read_provider_entity_record_v1(&target, &record_budget)
            .unwrap()
            .unwrap();
        assert_eq!(decoded.entity_version().get(), 1);
        assert_eq!(decoded.target(), &target);
        let record_capture = (*decoded).clone();
        drop(decoded);
        assert!(record_budget.observation().unwrap().owned_bytes > 0);
        drop(record_capture);
        assert_eq!(record_budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(record_budget.observation().unwrap().reserved_bytes, 0);

        let used = budget.observation().unwrap().fixed_owner_bytes;
        let occupied = budget.reserve(EXACT_PROVIDER_BUDGET_BYTES - used).unwrap();
        assert_eq!(
            pinned
                .read_provider_entity_bytes_v1(&target, &budget)
                .err()
                .unwrap()
                .kind(),
            StorageErrorKind::Unavailable
        );
        assert!(
            pinned
                .read_provider_entity_bytes_v1(&entity_target(99), &budget)
                .unwrap()
                .is_none()
        );
        drop(occupied);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }

    fn plan() -> ExecutablePlanRef {
        ExecutablePlanRef::new(
            ContractLineage::new("budget").expect("lineage"),
            ContractVersion::new(1).expect("version"),
            ContractBundleHash::from_bytes([0x22; 32]),
            CommandId::new(1).expect("command ID"),
            PlanHash::from_bytes([0x33; 32]),
        )
    }

    // req: OQ-040
    #[test]
    fn admitted_provider_page_refusal_releases_a_partially_decoded_batch() {
        use riffdb_storage_api::OwnedSnapshotReader;
        use riffdb_types::exact_provider_budget_v1::{EXACT_PROVIDER_BUDGET_BYTES, ProviderBudget};
        let (_path, ports) = operational("provider-admitted-page-refusal");
        let first_target = entity_target(19);
        let second_target = entity_target(20);
        let write = ports.shared.database.begin_write().unwrap();
        {
            let mut table = write.open_table(ENTITIES).unwrap();
            for target in [&first_target, &second_target] {
                let record = StoredEntityRecordV1::new(
                    target.clone(),
                    EntityVersion::new(1).unwrap(),
                    ContractVersion::new(1).unwrap(),
                    binding(),
                    CanonicalRecord::new(vec![]).unwrap(),
                )
                .unwrap();
                let encoded = encode_entity_record_v1(&record).unwrap();
                table
                    .insert(target.key().as_bytes(), encoded.as_bytes())
                    .unwrap();
            }
        }
        write.commit().unwrap();
        ports.shared.rebuild_test_source_indexes().unwrap();
        let pinned = ports.open_owned_snapshot().unwrap();
        let request = riffdb_storage_api::AuthoritativeEntityPartitionScanRequest::new(
            first_target.entity_type_id(),
            first_target.key().as_bytes()[..7].to_vec(),
            None,
            StorageScanLimit::new(2).unwrap(),
        )
        .unwrap();
        let expected = riffdb_storage_api::AuthoritativeScanReader::scan_entity_partition(
            &pinned,
            request.clone(),
        )
        .unwrap();
        assert_eq!(expected.records().len(), 2);
        let budget = ProviderBudget::new();
        let occupied = budget
            .reserve(
                EXACT_PROVIDER_BUDGET_BYTES
                    - budget.observation().unwrap().fixed_owner_bytes
                    - 220 * 1024,
            )
            .unwrap();
        assert!(
            matches!(pinned.read_provider_entity_partition_records_v1(&request, &budget), Err(error) if error.kind() == StorageErrorKind::Unavailable)
        );
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reservations, 1);
        // Encoded rows/page and the first wire/semantic original were built,
        // then their final owners were destroyed on later admission refusal.
        assert!(budget.observation().unwrap().released_allocations >= 6);
        drop(occupied);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
        let actual = pinned
            .read_provider_entity_partition_records_v1(&request, &budget)
            .unwrap();
        assert!(*actual == expected);
        drop(actual);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
    }

    // req: OQ-040
    #[test]
    fn admitted_provider_point_rejects_a_substituted_physical_key() {
        use riffdb_storage_api::OwnedSnapshotReader;
        use riffdb_types::exact_provider_budget_v1::ProviderBudget;
        let (_path, ports) = operational("provider-admitted-substituted-point");
        let physical = entity_target(19);
        let stored = StoredEntityRecordV1::new(
            entity_target(20),
            EntityVersion::new(1).unwrap(),
            ContractVersion::new(1).unwrap(),
            binding(),
            CanonicalRecord::new(vec![]).unwrap(),
        )
        .unwrap();
        let encoded = encode_entity_record_v1(&stored).unwrap();
        let write = ports.shared.database.begin_write().unwrap();
        write
            .open_table(ENTITIES)
            .unwrap()
            .insert(physical.key().as_bytes(), encoded.as_bytes())
            .unwrap();
        write.commit().unwrap();
        ports.shared.rebuild_test_source_indexes().unwrap();
        let pinned = ports.open_owned_snapshot().unwrap();
        let budget = ProviderBudget::new();
        assert!(
            matches!(pinned.read_provider_entity_record_v1(&physical, &budget), Err(error) if error.kind() == StorageErrorKind::CorruptData)
        );
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }

    fn entity_target(entity: u64) -> EntityTarget {
        let entity_type = EntityTypeId::new(7).expect("entity type");
        let mut key = EntityKeyBuilder::new(entity_type);
        key.push_u64(entity).expect("entity component");
        EntityTarget::new(entity_type, key.finish().expect("entity key")).expect("target")
    }

    fn idempotency_identity() -> IdempotencyIdentity {
        IdempotencyIdentity::new(
            database_id(),
            Environment::new("test").expect("environment"),
            TenantScope::Global,
            ActorId::new("operator").expect("actor"),
            ContractLineage::new("budget").expect("lineage"),
            CommandId::new(1).expect("command ID"),
            IdempotencyKeyDigest::from_hmac_bytes(DigestKeyId::new(1).expect("key ID"), [0x44; 32]),
        )
    }

    fn binding() -> DurableKeySchemaBindingV1 {
        DurableKeySchemaBindingV1::new(
            ContractLineage::new("budget").expect("lineage"),
            ContractVersion::new(1).expect("version"),
            ContractBundleHash::from_bytes([0x22; 32]),
        )
    }

    fn filtered_binding(lineage: &str) -> DurableKeySchemaBindingV1 {
        DurableKeySchemaBindingV1::new(
            ContractLineage::new(lineage).expect("lineage"),
            ContractVersion::new(1).expect("version"),
            ContractBundleHash::from_bytes([0x22; 32]),
        )
    }

    fn filtered_range() -> IndexRangeTarget {
        filtered_range_for(1)
    }

    fn filtered_range_for(partition: u64) -> IndexRangeTarget {
        let mut prefix = IndexRangePrefixBuilder::new(IndexId::new(7).expect("index"));
        prefix.push_u64(19).expect("prefix component");
        IndexRangeTarget::new(filtered_partition(partition), prefix.finish())
    }

    fn filtered_index_key(value: u64) -> riffdb_types::IndexEntryKey {
        let mut entity = EntityKeyBuilder::new(EntityTypeId::new(1).expect("entity type"));
        entity.push_u64(value).expect("entity component");
        let mut index = IndexEntryKeyBuilder::new(IndexId::new(7).expect("index"));
        index.push_u64(19).expect("index component");
        index
            .finish(entity.finish().expect("entity key"))
            .expect("index key")
    }

    fn filtered_partition(value: u64) -> riffdb_types::PartitionKey {
        let mut partition = PartitionKeyBuilder::new(AggregateTypeId::new(1).expect("aggregate"));
        partition.push_u64(value).expect("partition component");
        partition.finish().expect("partition")
    }

    fn filtered_row(value: u64, partition: u64, lineage: &str) -> StoredIndexEntryV2 {
        StoredIndexEntryV2::new(
            filtered_index_key(value),
            riffdb_storage_api::DurableIndexSchemaBindingV1::new(
                ContractLineage::new(lineage).expect("lineage"),
                EntityTypeId::new(1).expect("entity type"),
                IndexId::new(7).expect("index"),
                riffdb_storage_api::IndexLayoutEpoch::new(
                    std::num::NonZeroU64::new(1).expect("nonzero"),
                ),
            ),
            CanonicalRecord::new(Vec::new()).expect("covered values"),
            filtered_partition(partition),
        )
        .expect("V2 row")
    }

    fn filtered_request(
        partition: u64,
        after: Option<riffdb_types::IndexEntryKey>,
        limit: u16,
    ) -> FilteredAuthoritativeIndexScanRequest {
        let filter = IndexPartitionFilter::new(
            ContractLineage::new("application-test").expect("lineage"),
            IndexPartitionFilterScope::Explicit(vec![filtered_partition(partition)]),
        )
        .expect("filter");
        FilteredAuthoritativeIndexScanRequest::new(
            filtered_range_for(partition),
            filter,
            after,
            StorageScanLimit::new(limit).expect("limit"),
        )
        .expect("request")
    }

    fn seed_filtered_rows(ports: &RedbOperationalPorts, rows: Vec<StoredIndexEntryV2>) {
        let target = filtered_range();
        let generations = rows
            .iter()
            .map(|row| {
                PartitionIndexTarget::new(row.partition_key().clone(), target.prefix().index_id())
            })
            .collect::<std::collections::BTreeSet<_>>();
        let access = ports.begin_write().expect("begin filtered seed");
        {
            let mut table = access
                .transaction()
                .expect("seed transaction")
                .open_table(SECONDARY_INDEXES)
                .expect("index table");
            for row in rows {
                let encoded = encode_index_entry_v2(&row).expect("encode V2 row");
                assert!(
                    table
                        .insert(row.key().as_bytes(), encoded.as_bytes())
                        .expect("insert V2 row")
                        .is_none()
                );
            }
        }
        {
            let mut table = access
                .transaction()
                .expect("seed transaction")
                .open_table(INDEX_EPOCHS)
                .expect("epoch table");
            for generation in generations {
                let stored_epoch = StoredIndexEpochV1::new(
                    generation.clone(),
                    filtered_binding("application-test"),
                    IndexEpoch::first(),
                );
                let encoded_epoch =
                    encode_index_epoch_v1(&stored_epoch).expect("encode index epoch");
                let key = encode_partition_index_key(&generation);
                assert!(
                    table
                        .insert(key.as_slice(), encoded_epoch.as_bytes())
                        .expect("insert index generation")
                        .is_none()
                );
            }
        }
        access.commit().expect("commit filtered seed");
    }

    fn stored_commit(sequence: CommitSequence) -> StoredCommitRecordV1 {
        let actor = AdmittedActorContext::new(
            ActorId::new("maintainer").expect("actor"),
            ActorKind::Human,
            TenantScope::Global,
            None,
        );
        let mut partition = PartitionKeyBuilder::new(AggregateTypeId::first());
        partition.push_u64(1).expect("partition component");
        let partition_hash =
            hash_partition_key(partition.finish().expect("partition key").as_bytes());
        let sequence_byte = u8::try_from(sequence.get()).expect("small test sequence");
        StoredCommitRecordV1::new(
            sequence,
            RequestId::from_bytes(uuid_bytes(sequence_byte.wrapping_add(0x20)))
                .expect("request ID"),
            plan(),
            CanonicalInputHash::from_bytes([sequence_byte; 32]),
            actor,
            LogicalTime::new(Timestamp::new(i64::from(sequence_byte), 0).expect("timestamp")),
            partition_hash,
            Vec::new(),
            StoredReadDependenciesV1::from_live(
                &ReadDependencies::new(Vec::new()).expect("empty dependencies"),
            )
            .expect("stored dependencies"),
            Vec::new(),
            Vec::new(),
            DeclaredOutcome::new(
                OutcomeId::first(),
                CanonicalRecord::new(Vec::new()).expect("outcome fields"),
            )
            .expect("outcome"),
            ProvenanceId::from_bytes(uuid_bytes(sequence_byte.wrapping_add(0x40)))
                .expect("provenance ID"),
            Vec::new(),
            DurabilityMode::Sync,
        )
        .expect("stored commit")
    }

    fn seed_commit(ports: &RedbOperationalPorts, sequence: CommitSequence) {
        let encoded = encode_commit_record_v1(&stored_commit(sequence)).expect("encode commit");
        let next = sequence.checked_next().map_or(
            ApplicationSequenceAllocator::Exhausted,
            ApplicationSequenceAllocator::Next,
        );
        let encoded_allocator =
            encode_application_sequence_allocator_v1(next).expect("encode allocator");
        let key = encode_application_sequence_key(sequence);
        let access = ports.begin_write().expect("begin commit seed");
        {
            let mut table = access
                .transaction()
                .expect("seed transaction")
                .open_table(COMMITS)
                .expect("commit table");
            assert!(
                table
                    .insert(key.as_slice(), encoded.as_bytes())
                    .expect("insert commit")
                    .is_none()
            );
        }
        {
            let mut meta = access
                .transaction()
                .expect("seed transaction")
                .open_table(META)
                .expect("meta table");
            assert!(
                meta.insert(META_APPLICATION_SEQUENCE, encoded_allocator.as_bytes())
                    .expect("advance allocator")
                    .is_some()
            );
        }
        access.commit().expect("commit seed");
    }

    fn replace_application_allocator(
        ports: &RedbOperationalPorts,
        allocator: ApplicationSequenceAllocator,
    ) {
        let encoded =
            encode_application_sequence_allocator_v1(allocator).expect("encode allocator");
        let access = ports.begin_write().expect("begin allocator update");
        {
            let mut meta = access
                .transaction()
                .expect("allocator transaction")
                .open_table(META)
                .expect("meta table");
            assert!(
                meta.insert(META_APPLICATION_SEQUENCE, encoded.as_bytes())
                    .expect("replace allocator")
                    .is_some()
            );
        }
        access.commit().expect("commit allocator update");
    }

    fn event_partition_hash() -> riffdb_types::PartitionKeyHash {
        let mut partition = PartitionKeyBuilder::new(AggregateTypeId::first());
        partition.push_u64(77).expect("partition component");
        hash_partition_key(partition.finish().expect("partition key").as_bytes())
    }

    fn seed_event_route(ports: &RedbOperationalPorts, sequence: CommitSequence) {
        let event_id = EventId::new(sequence, 0);
        let event_type_id = EventTypeId::new(7).expect("event type");
        let payload = CanonicalRecord::new(vec![(
            riffdb_types::FieldId::first(),
            riffdb_types::CanonicalValue::U64(sequence.get()),
        )])
        .expect("event payload");
        let event_hash =
            derive_event_hash_v1(event_id, event_type_id, &payload).expect("derive event hash");
        let event = StoredDurableEventV1::new(event_id, event_type_id, payload, event_hash)
            .expect("durable event");
        let route = StoredEventRouteV1::new(event_id, event_type_id, event_hash);
        let encoded_event = encode_durable_event_v1(&event).expect("encode event");
        let encoded_route = encode_event_route_v1(route).expect("encode event route");
        let event_key = encode_event_key(event_id);
        let route_key = encode_event_route_key(event_partition_hash(), event_id);
        let access = ports.begin_write().expect("begin event-route seed");
        {
            let mut events = access
                .transaction()
                .expect("seed transaction")
                .open_table(EVENTS)
                .expect("event table");
            assert!(
                events
                    .insert(event_key.as_slice(), encoded_event.as_bytes())
                    .expect("insert event")
                    .is_none()
            );
        }
        {
            let mut routes = access
                .transaction()
                .expect("seed transaction")
                .open_table(EVENT_ROUTES)
                .expect("event-route table");
            assert!(
                routes
                    .insert(route_key.as_slice(), encoded_route.as_bytes())
                    .expect("insert event route")
                    .is_none()
            );
        }
        access.commit().expect("commit event-route seed");
        ports
            .shared
            .rebuild_test_source_indexes()
            .expect("publish event-route fixture membership");
    }

    #[test]
    fn empty_reads_return_absence_and_exact_end() {
        let (_path, ports) = operational("empty");
        let target = entity_target(1);
        assert_eq!(ports.read_entity(&target).expect("entity read"), None);
        assert_eq!(
            ports
                .read_stored_outcome(&idempotency_identity())
                .expect("outcome read"),
            None
        );
        assert_eq!(
            ports
                .read_commit(CommitSequence::first())
                .expect("commit read"),
            None
        );

        let snapshot = ports
            .read_snapshot(
                SnapshotRequest::new(plan(), vec![target.clone()], Vec::new(), Vec::new())
                    .expect("snapshot request"),
            )
            .expect("snapshot");
        assert_eq!(snapshot.bindings(), &[EntityObservation::Absent(target)]);
        assert_eq!(snapshot.observed_through(), None);

        let commits = ports
            .scan_commits(CommitScanRequest::initial(
                StorageScanLimit::new(10).expect("limit"),
            ))
            .expect("commit scan");
        assert!(matches!(
            commits,
            CommitScanPageV1::ExactEnd {
                records,
                inclusive_upper: FrontierPosition::BeforeFirst,
            } if records.is_empty()
        ));
    }

    fn current_root(access: &RedbReadAccess) -> crate::checkpoint_root::CheckpointRootOwner {
        match access {
            RedbReadAccess::Current(root) => root.clone(),
            RedbReadAccess::Durable(_) | RedbReadAccess::Composite(_) => {
                panic!("a handle with no durable frontier serves `Current` reads")
            }
        }
    }

    /// Two reads with nothing committed between them are entitled to the same
    /// snapshot, and a commit ends that entitlement for every later read.
    #[test]
    fn frontier_free_reads_reuse_one_snapshot_until_a_commit() {
        let (_path, ports) = operational("current-root-reuse");
        let before = ports.begin_read().expect("first frontier-free read");
        let first = current_root(&before);
        let second = current_root(&ports.begin_read().expect("second frontier-free read"));
        assert!(
            first.same_allocation(&second),
            "two reads entitled to one snapshot must not open two transactions"
        );
        assert_eq!(
            read_snapshot_head(&before).expect("empty frontier"),
            None,
            "the reused snapshot must still derive its own frontier"
        );

        let head = CommitSequence::first();
        seed_commit(&ports, head);

        let after = ports.begin_read().expect("post-commit read");
        assert!(
            !first.same_allocation(&current_root(&after)),
            "a durable commit must retire the snapshot captured before it"
        );
        assert_eq!(
            read_snapshot_head(&after).expect("advanced frontier"),
            Some(head),
            "a read begun after a durable commit must observe it"
        );
    }

    /// The reused snapshot is released the moment a durable frontier takes over
    /// selection, rather than pinning pages no reader can ever be handed again.
    #[test]
    fn installing_a_durable_frontier_retires_the_reused_snapshot() {
        let (_path, ports) = operational("current-root-retire");
        let held = ports.begin_read().expect("frontier-free read");
        let root = current_root(&held);
        assert!(ports.shared.holds_reusable_read_root());

        let epoch = ports.begin_deferred_epoch().expect("durability epoch");
        assert!(
            !ports.shared.holds_reusable_read_root(),
            "a durable frontier must release the root no reader can select again"
        );
        assert!(matches!(
            ports.begin_read().expect("durable read"),
            RedbReadAccess::Durable(_)
        ));
        drop(epoch);
        drop(root);
    }

    #[test]
    fn snapshot_frontier_allocator_mapping_is_closed_and_exact() {
        let second = CommitSequence::first().checked_next().expect("second");
        assert_eq!(
            snapshot_head_from_allocator(ApplicationSequenceAllocator::initial()),
            None
        );
        assert_eq!(
            snapshot_head_from_allocator(ApplicationSequenceAllocator::Next(second)),
            Some(CommitSequence::first())
        );
        assert_eq!(
            snapshot_head_from_allocator(ApplicationSequenceAllocator::Exhausted),
            CommitSequence::new(u64::MAX)
        );
    }

    #[test]
    fn snapshot_frontier_rejects_allocator_authority_presence_mismatch() {
        let (_path, ports) = operational("snapshot-frontier-presence");
        let second = CommitSequence::first().checked_next().expect("second");
        replace_application_allocator(&ports, ApplicationSequenceAllocator::Next(second));
        let access = ports.begin_read().expect("read transaction");
        assert!(matches!(
            read_snapshot_head(&access),
            Err(error) if error.kind() == StorageErrorKind::CorruptData
        ));
    }

    #[test]
    fn snapshot_frontier_does_not_decode_retained_command_history() {
        let (_path, ports) = operational("snapshot-frontier-constant");
        let first = CommitSequence::first();
        let access = ports.begin_write().expect("begin malformed history seed");
        {
            let mut commits = access
                .transaction()
                .expect("history transaction")
                .open_table(COMMITS)
                .expect("commit table");
            assert!(
                commits
                    .insert(
                        encode_application_sequence_key(first).as_slice(),
                        &[0x5a_u8; 4096][..],
                    )
                    .expect("insert opaque retained history")
                    .is_none()
            );
        }
        access.commit().expect("commit malformed history seed");
        replace_application_allocator(
            &ports,
            ApplicationSequenceAllocator::Next(first.checked_next().expect("second")),
        );

        let access = ports.begin_read().expect("read transaction");
        assert_eq!(
            read_snapshot_head(&access).expect("constant-time frontier"),
            Some(first)
        );
        let transaction = match &access {
            RedbReadAccess::Current(transaction) => transaction,
            RedbReadAccess::Durable(transaction) => transaction,
            RedbReadAccess::Composite(_) => panic!("test does not publish a composite view"),
        };
        let commits = transaction.open_table(COMMITS).expect("commit table");
        assert!(matches!(
            read_commit_head(transaction, &commits),
            Err(error) if error.kind() == StorageErrorKind::CorruptData
        ));
    }

    #[test]
    fn snapshot_frontier_accepts_exact_fully_pruned_authority_witness() {
        let (_path, ports) = operational("snapshot-frontier-pruned");
        let first = CommitSequence::first();
        replace_application_allocator(
            &ports,
            ApplicationSequenceAllocator::Next(first.checked_next().expect("second")),
        );
        let watermark = StoredRetentionWatermarkV1::new(
            first.get(),
            riffdb_storage_api::HISTORY_INCARNATION_INITIAL,
            Some(SchemaHash::from_bytes([0x42; 32])),
        )
        .expect("watermark");
        let encoded = encode_retention_watermark_v1(&watermark).expect("encode watermark");
        let access = ports.begin_write().expect("begin watermark seed");
        {
            let mut meta = access
                .transaction()
                .expect("watermark transaction")
                .open_table(META)
                .expect("meta table");
            meta.insert(META_RETENTION_WATERMARK, encoded.as_bytes())
                .expect("insert watermark");
        }
        access.commit().expect("commit watermark seed");

        let access = ports.begin_read().expect("read transaction");
        assert_eq!(
            read_snapshot_head(&access).expect("pruned frontier"),
            Some(first)
        );
    }

    #[test]
    fn commit_continuation_reuses_the_initial_frozen_head() {
        let (_path, ports) = operational("commit-fence");
        let first = CommitSequence::first();
        let second = first.checked_next().expect("second sequence");
        let third = second.checked_next().expect("third sequence");
        seed_commit(&ports, first);
        seed_commit(&ports, second);

        let limit = StorageScanLimit::new(1).expect("limit");
        let initial = ports
            .scan_commits(CommitScanRequest::initial(limit))
            .expect("initial commit page");
        assert_eq!(
            initial.inclusive_upper(),
            FrontierPosition::AppliedThrough(second)
        );
        let CommitScanPageV1::Page { next_after, .. } = initial else {
            panic!("the initial frozen range requires a continuation");
        };
        assert_eq!(next_after, first);

        seed_commit(&ports, third);
        let continuation = ports
            .scan_commits(
                CommitScanRequest::continuing(next_after, second, limit)
                    .expect("continuation request"),
            )
            .expect("continued commit page");
        assert_eq!(
            continuation.inclusive_upper(),
            FrontierPosition::AppliedThrough(second)
        );
        assert!(matches!(
            continuation,
            CommitScanPageV1::ExactEnd { records, .. }
                if records.len() == 1 && records[0].value().commit_sequence() == second
        ));

        let fresh = ports
            .scan_commits(CommitScanRequest::initial(
                StorageScanLimit::new(3).expect("fresh limit"),
            ))
            .expect("fresh commit page");
        assert_eq!(
            fresh.inclusive_upper(),
            FrontierPosition::AppliedThrough(third)
        );
        assert!(matches!(
            fresh,
            CommitScanPageV1::ExactEnd { records, .. } if records.len() == 3
        ));
    }

    #[test]
    fn event_route_continuation_reuses_the_initial_frozen_partition_head() {
        let (_path, ports) = operational("event-route-fence");
        let first = CommitSequence::first();
        let second = first.checked_next().expect("second sequence");
        let third = second.checked_next().expect("third sequence");
        seed_event_route(&ports, first);
        seed_event_route(&ports, second);

        let limit = EventRoutePageLimit::new(NonZeroU16::MIN).expect("route limit");
        let initial = ports
            .scan_partition_event_routes(EventRouteScanRequestV1::initial(
                event_partition_hash(),
                None,
                limit,
            ))
            .expect("initial route page");
        assert_eq!(
            initial.inclusive_upper(),
            EventRouteUpperFenceV1::Inclusive(EventId::new(second, 0))
        );
        let continuation = initial.continuation().expect("route continuation");
        assert_eq!(continuation.after(), EventId::new(first, 0));

        seed_event_route(&ports, third);
        let continued = ports
            .scan_partition_event_routes(EventRouteScanRequestV1::continuing(continuation, limit))
            .expect("continued route page");
        assert_eq!(
            continued.inclusive_upper(),
            EventRouteUpperFenceV1::Inclusive(EventId::new(second, 0))
        );
        assert!(matches!(
            continued,
            EventRouteScanV1::ExactEnd { items, .. }
                if items.len() == 1 && items[0].value().event_id() == EventId::new(second, 0)
        ));

        let fresh = ports
            .scan_partition_event_routes(EventRouteScanRequestV1::initial(
                event_partition_hash(),
                None,
                EventRoutePageLimit::new(NonZeroU16::new(3).expect("nonzero"))
                    .expect("fresh limit"),
            ))
            .expect("fresh route page");
        assert_eq!(
            fresh.inclusive_upper(),
            EventRouteUpperFenceV1::Inclusive(EventId::new(third, 0))
        );
        assert!(matches!(
            fresh,
            EventRouteScanV1::ExactEnd { items, .. } if items.len() == 3
        ));
    }

    // req: OQ-040, PRJ-004
    #[test]
    fn admitted_policy_ranges_preserve_snapshot_order_continuation_and_lifetime() {
        use riffdb_storage_api::{
            OwnedSnapshotReader, ProviderPolicySourceReaderV1, SnapshotFenceReader,
            SnapshotIndexDirectionV1, SnapshotIndexRangeRequestV1,
        };
        use riffdb_types::exact_provider_budget_v1::{EXACT_PROVIDER_BUDGET_BYTES, ProviderBudget};
        let (_path, ports) = operational("provider-policy-range");
        let write = ports.shared.database.begin_write().unwrap();
        {
            let mut table = write.open_table(SECONDARY_INDEXES).unwrap();
            for i in 1..=6 {
                let record = filtered_row(i, 1, "budget");
                let record = StoredIndexEntryV2::new(
                    record.key().clone(),
                    record.schema_binding().clone(),
                    CanonicalRecord::new(vec![(
                        riffdb_types::FieldId::new(1).unwrap(),
                        riffdb_types::CanonicalValue::string("unrelated cover").unwrap(),
                    )])
                    .unwrap(),
                    record.partition_key().clone(),
                )
                .unwrap();
                let encoded = encode_index_entry_v2(&record).unwrap();
                table
                    .insert(record.key().as_bytes(), encoded.as_bytes())
                    .unwrap();
            }
        }
        write.commit().unwrap();
        ports.shared.rebuild_test_source_indexes().unwrap();
        let pinned = ports.open_owned_snapshot().unwrap();
        let budget = ProviderBudget::new();
        let lower = filtered_index_key(1).as_bytes().to_vec();
        let upper = filtered_index_key(6).as_bytes().to_vec();
        let mut after = None;
        let mut keys = Vec::new();
        loop {
            let request = SnapshotIndexRangeRequestV1::new(
                lower.clone(),
                true,
                upper.clone(),
                true,
                SnapshotIndexDirectionV1::Forward,
                after,
                StorageScanLimit::new(2).unwrap(),
            )
            .unwrap();
            let ordinary = pinned.scan_snapshot_index_range(request.clone()).unwrap();
            let occupied = budget
                .reserve(
                    EXACT_PROVIDER_BUDGET_BYTES - budget.observation().unwrap().fixed_owner_bytes,
                )
                .unwrap();
            assert!(
                matches!(pinned.read_provider_policy_index_range_v1(&request, &budget),
                Err(error) if error.kind() == StorageErrorKind::Unavailable)
            );
            assert_eq!(budget.observation().unwrap().owned_bytes, 0);
            drop(occupied);
            let page = pinned
                .read_provider_policy_index_range_v1(&request, &budget)
                .unwrap();
            assert_eq!(page.next_after(), ordinary.next_after());
            assert_eq!(page.entries().len(), ordinary.entries().len());
            for (metadata, complete) in page.entries().iter().zip(ordinary.entries()) {
                assert_eq!(metadata.value().key(), complete.value().key());
                assert_eq!(
                    metadata.value().partition_key(),
                    complete.value().partition_key()
                );
                assert_eq!(
                    metadata.encoded_content_charge(),
                    complete.encoded_content_charge()
                );
                assert!(!complete.value().test_has_materialized_cover());
            }
            keys.extend(
                page.entries()
                    .iter()
                    .map(|entry| entry.value().key().clone()),
            );
            after = page.next_after().map(|key| key.as_bytes().to_vec());
            let clone = page.clone();
            drop(page);
            assert!(budget.observation().unwrap().owned_bytes > 0);
            drop(clone);
            assert_eq!(budget.observation().unwrap().owned_bytes, 0);
            assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
            if after.is_none() {
                break;
            }
        }
        assert_eq!(keys, (1..=6).map(filtered_index_key).collect::<Vec<_>>());
        let bad_physical = filtered_index_key(3);
        let substituted = filtered_row(4, 2, "budget");
        let encoded = encode_index_entry_v2(&substituted).unwrap();
        let write = ports.begin_write().unwrap();
        write
            .transaction()
            .unwrap()
            .open_table(SECONDARY_INDEXES)
            .unwrap()
            .insert(bad_physical.as_bytes(), encoded.as_bytes())
            .unwrap();
        write.commit().unwrap();
        ports.shared.rebuild_test_source_indexes().unwrap();
        let request = SnapshotIndexRangeRequestV1::new(
            lower,
            true,
            upper,
            true,
            SnapshotIndexDirectionV1::Forward,
            None,
            StorageScanLimit::new(6).unwrap(),
        )
        .unwrap();
        assert_eq!(
            pinned
                .read_provider_policy_index_range_v1(&request, &budget)
                .unwrap()
                .entries()
                .len(),
            6
        );
        let fresh = ports.open_owned_snapshot().unwrap();
        assert!(
            matches!(fresh.read_provider_policy_index_range_v1(&request, &budget),
            Err(error) if error.kind() == StorageErrorKind::CorruptData)
        );
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }

    // req: OQ-040
    #[test]
    fn admitted_provider_index_pages_preserve_partition_continuation_and_epoch() {
        use riffdb_storage_api::OwnedSnapshotReader;
        use riffdb_types::exact_provider_budget_v1::{EXACT_PROVIDER_BUDGET_BYTES, ProviderBudget};
        let (_path, ports) = operational("provider-admitted-index-page");
        let target = filtered_range();
        let write = ports.shared.database.begin_write().unwrap();
        {
            let mut table = write.open_table(SECONDARY_INDEXES).unwrap();
            for i in 1..=6 {
                let record = filtered_row(i, if i % 2 == 0 { 1 } else { 2 }, "budget");
                let encoded = encode_index_entry_v2(&record).unwrap();
                table
                    .insert(record.key().as_bytes(), encoded.as_bytes())
                    .unwrap();
            }
            let epoch = StoredIndexEpochV1::new(
                target.generation_target().clone(),
                binding(),
                IndexEpoch::first(),
            );
            let encoded = encode_index_epoch_v1(&epoch).unwrap();
            write
                .open_table(INDEX_EPOCHS)
                .unwrap()
                .insert(
                    encode_partition_index_key(target.generation_target()).as_slice(),
                    encoded.as_bytes(),
                )
                .unwrap();
        }
        write.commit().unwrap();
        ports.shared.rebuild_test_source_indexes().unwrap();
        let pinned = ports.open_owned_snapshot().unwrap();
        let budget = ProviderBudget::new();
        let mut after = None;
        loop {
            let request = AuthoritativeIndexScanRequest::new(
                target.clone(),
                after,
                StorageScanLimit::new(2).unwrap(),
            )
            .unwrap();
            let expected = pinned.scan_index(request.clone()).unwrap();
            let occupied = budget
                .reserve(
                    EXACT_PROVIDER_BUDGET_BYTES - budget.observation().unwrap().fixed_owner_bytes,
                )
                .unwrap();
            assert!(
                matches!(pinned.read_provider_index_page_v1(&request, &budget),
                Err(error) if error.kind() == StorageErrorKind::Unavailable)
            );
            assert_eq!(budget.observation().unwrap().owned_bytes, 0);
            assert_eq!(budget.observation().unwrap().reservations, 1);
            drop(occupied);
            let page = pinned
                .read_provider_index_page_v1(&request, &budget)
                .unwrap();
            assert!(*page == expected);
            assert_eq!(page.epoch(), IndexEpochPosition::Value(IndexEpoch::first()));
            let capture = page.clone();
            drop(page);
            assert!(budget.observation().unwrap().owned_bytes > 0);
            drop(capture);
            assert_eq!(budget.observation().unwrap().owned_bytes, 0);
            assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
            match expected {
                AuthoritativeIndexScanPage::Page { next_after, .. } => after = Some(next_after),
                AuthoritativeIndexScanPage::ExactEnd { entries, .. } => {
                    assert_eq!(entries.len(), 1);
                    break;
                }
            }
        }
    }

    #[test]
    fn index_scan_preserves_exact_envelope_charge() {
        let (_path, ports) = operational("index");
        let index_id = IndexId::new(3).expect("index ID");
        let mut index_key = IndexEntryKeyBuilder::new(index_id);
        index_key.push_u64(9).expect("index component");
        let key = index_key
            .finish(entity_target(1).key().clone())
            .expect("index key");
        let mut partition = PartitionKeyBuilder::new(AggregateTypeId::first());
        partition.push_u64(1).expect("partition component");
        let partition = partition.finish().expect("partition key");
        let target = IndexRangeTarget::new(
            partition.clone(),
            IndexRangePrefixBuilder::new(index_id).finish(),
        );
        let stored = StoredIndexEntryV2::new(
            key.clone(),
            riffdb_storage_api::DurableIndexSchemaBindingV1::new(
                binding().lineage().clone(),
                entity_target(1).entity_type_id(),
                index_id,
                riffdb_storage_api::IndexLayoutEpoch::new(
                    std::num::NonZeroU64::new(1).expect("nonzero"),
                ),
            ),
            CanonicalRecord::new(Vec::new()).expect("covered values"),
            partition.clone(),
        )
        .expect("stored index entry");
        let encoded = encode_index_entry_v2(&stored).expect("encode index entry");
        let generation = PartitionIndexTarget::new(partition.clone(), index_id);
        let stored_epoch =
            StoredIndexEpochV1::new(generation.clone(), binding(), IndexEpoch::first());
        let encoded_epoch = encode_index_epoch_v1(&stored_epoch).expect("encode index epoch");
        let access = ports.begin_write().expect("begin write");
        {
            let mut table = access
                .transaction()
                .expect("transaction")
                .open_table(SECONDARY_INDEXES)
                .expect("index table");
            table
                .insert(key.as_bytes(), encoded.as_bytes())
                .expect("insert index row");
        }
        {
            let mut table = access
                .transaction()
                .expect("transaction")
                .open_table(INDEX_EPOCHS)
                .expect("epoch table");
            table
                .insert(
                    encode_partition_index_key(&generation).as_slice(),
                    encoded_epoch.as_bytes(),
                )
                .expect("insert index epoch");
        }
        access.commit().expect("commit index row");

        let request = AuthoritativeIndexScanRequest::new(
            target.clone(),
            None,
            StorageScanLimit::new(10).expect("limit"),
        )
        .expect("scan request");
        let page = ports.scan_index(request).expect("scan index");
        let AuthoritativeIndexScanPage::ExactEnd { entries, epoch } = page else {
            panic!("one-row index is an exact-end page");
        };
        assert_eq!(epoch, IndexEpochPosition::Value(IndexEpoch::first()));
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].value().key(), &key);
        assert_eq!(
            entries[0].encoded_content_charge(),
            encoded.encoded_content_charge()
        );

        let snapshot = ports
            .read_snapshot(
                SnapshotRequest::new(plan(), Vec::new(), Vec::new(), vec![target])
                    .expect("snapshot request"),
            )
            .expect("snapshot");
        assert_eq!(snapshot.ranges().len(), 1);
        assert_eq!(
            snapshot.ranges()[0].epoch(),
            IndexEpochPosition::Value(IndexEpoch::first())
        );
        assert_eq!(snapshot.ranges()[0].entries()[0].key(), &key);
    }

    // req: OQ-040
    #[test]
    fn admitted_provider_index_page_failure_releases_a_partially_built_batch() {
        use riffdb_storage_api::OwnedSnapshotReader;
        use riffdb_types::exact_provider_budget_v1::{EXACT_PROVIDER_BUDGET_BYTES, ProviderBudget};
        let (_path, ports) = operational("provider-admitted-partial-index-page");
        seed_filtered_rows(
            &ports,
            (1..=6)
                .map(|i| filtered_row(i, if i % 2 == 0 { 1 } else { 2 }, "application-test"))
                .collect(),
        );
        let pinned = ports.open_owned_snapshot().unwrap();
        let request = AuthoritativeIndexScanRequest::new(
            filtered_range(),
            None,
            StorageScanLimit::new(2).unwrap(),
        )
        .unwrap();
        let expected = pinned.scan_index(request.clone()).unwrap();
        let budget = ProviderBudget::new();
        let occupied = budget
            .reserve(
                EXACT_PROVIDER_BUDGET_BYTES
                    - budget.observation().unwrap().fixed_owner_bytes
                    - 192 * 1024,
            )
            .unwrap();
        assert!(
            matches!(pinned.read_provider_index_page_v1(&request, &budget),
            Err(error) if error.kind() == StorageErrorKind::Unavailable)
        );
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reservations, 1);
        // Raw page/rows, the decoded epoch and multiple semantic row owners
        // were constructed and destroyed before the later admission refusal.
        assert!(budget.observation().unwrap().released_allocations >= 16);
        drop(occupied);
        let actual = pinned
            .read_provider_index_page_v1(&request, &budget)
            .unwrap();
        assert!(*actual == expected);
        drop(actual);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }

    // req: OQ-040, DEP-001
    #[test]
    fn admitted_provider_index_key_substitution_cannot_hide_in_another_partition() {
        use riffdb_storage_api::OwnedSnapshotReader;
        use riffdb_types::exact_provider_budget_v1::ProviderBudget;
        for partition in [1, 2] {
            let (_path, ports) = operational("provider-admitted-index-substitution");
            seed_filtered_rows(&ports, vec![filtered_row(1, 1, "application-test")]);
            let substituted =
                encode_index_entry_v2(&filtered_row(2, partition, "application-test")).unwrap();
            let access = ports.begin_write().unwrap();
            access
                .transaction()
                .unwrap()
                .open_table(SECONDARY_INDEXES)
                .unwrap()
                .insert(filtered_index_key(1).as_bytes(), substituted.as_bytes())
                .unwrap();
            access.commit().unwrap();
            let pinned = ports.open_owned_snapshot().unwrap();
            let request = AuthoritativeIndexScanRequest::new(
                filtered_range(),
                None,
                StorageScanLimit::new(1).unwrap(),
            )
            .unwrap();
            assert!(
                matches!(pinned.scan_index(request.clone()), Err(error) if error.kind() == StorageErrorKind::CorruptData)
            );
            let budget = ProviderBudget::new();
            assert!(
                matches!(pinned.read_provider_index_page_v1(&request, &budget), Err(error) if error.kind() == StorageErrorKind::CorruptData)
            );
            assert_eq!(budget.observation().unwrap().owned_bytes, 0);
            assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
        }
    }

    // req: DEP-001
    #[test]
    fn index_readers_reject_substituted_payload_before_partition_filtering() {
        use riffdb_storage_api::OwnedSnapshotReader;

        for partition in [1, 2] {
            let (_path, ports) = operational("index-payload-substitution");
            seed_filtered_rows(&ports, vec![filtered_row(1, 1, "application-test")]);
            let substituted = filtered_row(2, partition, "application-test");
            let encoded = encode_index_entry_v2(&substituted).expect("encode substitution");
            let access = ports.begin_write().expect("begin substitution");
            {
                let mut table = access
                    .transaction()
                    .expect("transaction")
                    .open_table(SECONDARY_INDEXES)
                    .expect("index table");
                table
                    .insert(filtered_index_key(1).as_bytes(), encoded.as_bytes())
                    .expect("replace payload under another physical key");
            }
            access.commit().expect("commit substitution");
            let owned = ports.open_owned_snapshot().expect("owned snapshot");
            let request = AuthoritativeIndexScanRequest::new(
                filtered_range(),
                None,
                StorageScanLimit::new(1).expect("limit"),
            )
            .expect("request");
            for result in [ports.scan_index(request.clone()), owned.scan_index(request)] {
                assert_eq!(
                    result.expect_err("substitution is not absence").kind(),
                    StorageErrorKind::CorruptData
                );
            }
            for result in [
                ports.scan_index_filtered(filtered_request(1, None, 1)),
                owned.scan_index_filtered(filtered_request(1, None, 1)),
            ] {
                assert_eq!(
                    result
                        .expect_err("foreign partition cannot hide corruption")
                        .kind(),
                    StorageErrorKind::CorruptData
                );
            }
            let request =
                SnapshotRequest::new(plan(), Vec::new(), Vec::new(), vec![filtered_range()])
                    .expect("snapshot request");
            for result in [
                ports.read_snapshot(request.clone()),
                owned.read_snapshot(request),
            ] {
                assert_eq!(
                    result
                        .expect_err("command snapshot rejects substitution")
                        .kind(),
                    StorageErrorKind::CorruptData
                );
            }
        }
    }

    // req: DEP-001
    #[test]
    fn small_snapshot_range_reads_continue_past_foreign_partition_batches() {
        let (_path, ports) = operational("bounded-snapshot-range");
        seed_filtered_rows(
            &ports,
            (0..20)
                .map(|key| filtered_row(key, if key < 7 { 2 } else { 1 }, "application-test"))
                .collect(),
        );
        SNAPSHOT_MAX_RANGE_READ.set(0);
        let snapshot = ports
            .read_snapshot(
                SnapshotRequest::new_with_cascade(
                    plan(),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    vec![(filtered_range_for(1), 1)],
                )
                .unwrap(),
            )
            .unwrap();
        assert_eq!(snapshot.ranges()[0].entries().len(), 1);
        assert_eq!(
            snapshot.ranges()[0].entries()[0].key(),
            &filtered_index_key(7)
        );
        assert_eq!(SNAPSHOT_MAX_RANGE_READ.get(), 2);
    }

    #[test]
    fn filtered_scan_requires_one_exact_partition_and_enforces_lineage() {
        let (_path, ports) = operational("filtered-partitions");
        seed_filtered_rows(
            &ports,
            vec![
                filtered_row(1, 1, "application-test"),
                filtered_row(2, 2, "foreign"),
                filtered_row(3, 3, "application-test"),
            ],
        );

        let explicit = ports
            .scan_index_filtered(filtered_request(3, None, 500))
            .expect("explicit scan");
        assert!(matches!(
            explicit,
            FilteredAuthoritativeIndexScanPage::ExactEnd { ref entries, .. }
                if entries.len() == 1 && entries[0].value().key() == &filtered_index_key(3)
        ));

        for scope in [
            IndexPartitionFilterScope::All,
            IndexPartitionFilterScope::None,
            IndexPartitionFilterScope::Explicit(vec![filtered_partition(1), filtered_partition(3)]),
        ] {
            let filter = IndexPartitionFilter::new(
                ContractLineage::new("application-test").expect("lineage"),
                scope,
            )
            .expect("structural filter");
            assert!(matches!(
                FilteredAuthoritativeIndexScanRequest::new(
                    filtered_range(),
                    filter,
                    None,
                    StorageScanLimit::new(500).expect("limit"),
                ),
                Err(StorageValueError::InvalidShape)
            ));
        }
    }

    #[test]
    fn sparse_filtered_scan_stops_after_500_physical_candidates() {
        let (_path, ports) = operational("filtered-sparse");
        seed_filtered_rows(
            &ports,
            (1_u64..=501)
                .map(|value| filtered_row(value, 1, "foreign"))
                .collect(),
        );

        let first = ports
            .scan_index_filtered(filtered_request(1, None, 500))
            .expect("first sparse page");
        let FilteredAuthoritativeIndexScanPage::Page {
            entries,
            scanned_through,
            epoch,
        } = first
        else {
            panic!("501 physical candidates require sparse progress");
        };
        assert!(entries.is_empty());
        assert_eq!(scanned_through, filtered_index_key(500));
        assert_eq!(epoch, IndexEpochPosition::Value(IndexEpoch::first()));

        let final_page = ports
            .scan_index_filtered(filtered_request(1, Some(scanned_through), 500))
            .expect("final sparse page");
        assert!(matches!(
            final_page,
            FilteredAuthoritativeIndexScanPage::ExactEnd { ref entries, epoch }
                if entries.is_empty()
                    && epoch == IndexEpochPosition::Value(IndexEpoch::first())
        ));
    }

    #[test]
    fn filtered_scan_return_limit_advances_only_through_inspected_rows() {
        let (_path, ports) = operational("filtered-limit");
        seed_filtered_rows(
            &ports,
            vec![
                filtered_row(1, 1, "application-test"),
                filtered_row(2, 1, "application-test"),
                filtered_row(3, 1, "application-test"),
            ],
        );

        let first = ports
            .scan_index_filtered(filtered_request(1, None, 2))
            .expect("bounded first page");
        let FilteredAuthoritativeIndexScanPage::Page {
            entries,
            scanned_through,
            ..
        } = first
        else {
            panic!("one eligible row remains");
        };
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].value().key(), &filtered_index_key(1));
        assert_eq!(entries[1].value().key(), &filtered_index_key(2));
        assert_eq!(scanned_through, filtered_index_key(2));

        let final_page = ports
            .scan_index_filtered(filtered_request(1, Some(scanned_through), 2))
            .expect("bounded final page");
        assert!(matches!(
            final_page,
            FilteredAuthoritativeIndexScanPage::ExactEnd { ref entries, .. }
                if entries.len() == 1 && entries[0].value().key() == &filtered_index_key(3)
        ));
    }

    // req: REC-006, REC-008
    #[test]
    fn entity_key_payload_mismatch_is_corruption() {
        let (_path, ports) = operational("entity-mismatch");
        let stored_target = entity_target(1);
        let lookup_target = entity_target(2);
        let stored = StoredEntityRecordV1::new(
            stored_target,
            EntityVersion::new(1).expect("entity version"),
            ContractVersion::new(1).expect("contract version"),
            binding(),
            CanonicalRecord::new(Vec::new()).expect("fields"),
        )
        .expect("stored entity");
        let encoded = encode_entity_record_v1(&stored).expect("encode entity");
        let access = ports.begin_write().expect("begin write");
        {
            let mut table = access
                .transaction()
                .expect("transaction")
                .open_table(ENTITIES)
                .expect("entity table");
            table
                .insert(lookup_target.key().as_bytes(), encoded.as_bytes())
                .expect("insert mismatched entity");
        }
        access.commit().expect("commit mismatched entity");

        let error = ports
            .read_entity(&lookup_target)
            .expect_err("key/payload mismatch must fail");
        assert_eq!(error.kind(), StorageErrorKind::CorruptData);
    }
}
