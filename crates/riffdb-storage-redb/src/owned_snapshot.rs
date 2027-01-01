//! API-neutral readers over one pinned composite read view.

#[path = "owned_snapshot_metadata.rs"]
mod metadata;

#[path = "owned_snapshot_provider_catalog.rs"]
mod provider_catalog;

#[path = "owned_snapshot_provider_index.rs"]
mod provider_index;
#[path = "owned_snapshot_provider_read.rs"]
mod provider_read;

#[path = "owned_snapshot_provider_ownership.rs"]
pub(crate) mod provider_ownership;

#[cfg(test)]
#[path = "owned_snapshot_engine_tests.rs"]
mod engine_tests;

use riffdb_storage_api::{
    AuthoritativeEntityPartitionScanPage, AuthoritativeEntityPartitionScanRequest,
    AuthoritativeIndexScanPage, AuthoritativeIndexScanRequest, AuthoritativePointReader,
    AuthoritativeScanReader, BorrowedIndexScanControlV1, CommitScanPageV1, CommitScanRequest,
    CompositeTableV1, EncodedPageItem, EntityTarget, FilteredAuthoritativeIndexScanPage,
    FilteredAuthoritativeIndexScanRequest, FilteredAuthoritativeScanReader, IdempotencyIdentity,
    IndexEpochPosition, IndexPartitionFilterScope, IndexRangeEntry, MAX_COMMIT_SCAN_PAGE_BYTES,
    MAX_INDEX_SCAN_INSPECTED_BYTES, MAX_INDEX_SCAN_INSPECTED_ENTRIES, MAX_SCAN_PAGE_BYTES,
    OwnedSnapshotReader, PartitionIndexTarget, ReadSnapshot, SnapshotEntityRangePageV1,
    SnapshotFenceReader, SnapshotIndexDirectionV1, SnapshotIndexRangePageV1,
    SnapshotIndexRangeRequestV1, SnapshotReader, SnapshotRequest, StorageError, StorageErrorKind,
    StoredCommitRecordV1, StoredDurableEventV1, StoredEntityRecordV1, StoredOutcomeV1,
    StoredProvenanceRecordV1, VectorEvidenceIndexPageV1, VectorEvidenceIndexRepository,
    VectorEvidenceIndexScanRequestV1, VectorHealthObservationV1, VectorObservationCountsV1,
    VectorObservationRepository, VectorObservationTargetV1,
};
use riffdb_types::{CommitSequence, ContractLineage, EventId, FrontierPosition, ProvenanceId};

use crate::codec::{
    IdempotencyRecordV1, decode_command_locator_v1, decode_durable_event_v1,
    decode_entity_record_v1, decode_idempotency_record_v1, decode_index_epoch_v1,
    decode_provenance_record_v1, decode_vector_evidence_index_v1,
    decode_vector_health_observation_v1, decode_vector_observation_v1,
};
use crate::command_authority::{
    CommandAuthorityMember, command_member_at_access, commit_at_access,
    commits_in_physical_row_access,
};
use crate::error::storage_error;
use crate::journal::JournalTable;
use crate::keys::{
    decode_application_sequence_key, decode_index_entry_key, decode_vector_evidence_index_key,
    encode_application_sequence_key, encode_event_key, encode_idempotency_key,
    encode_partition_index_key, encode_provenance_key, encode_vector_evidence_index_key,
    encode_vector_evidence_index_prefix, encode_vector_health_observation_key,
    encode_vector_observation_key,
};
use crate::reads::{
    decode_and_verify_index_entry, read_entity_record_access, read_epoch_position_access,
    read_snapshot_from_access,
};
use crate::shared_ports::RedbSharedPorts;
use crate::store::{RedbOperationalPorts, RedbReadAccess};

type EventCommandCache =
    std::sync::Arc<std::sync::Mutex<Option<(CommitSequence, Option<CommandAuthorityMember>)>>>;

/// One immutable redb view. Clones retain the same root; no transaction or iterator escapes.
#[derive(Clone)]
pub struct RedbOwnedSnapshot {
    access: RedbReadAccess,
    derived: Option<std::sync::Arc<redb::ReadTransaction>>,
    // redb closes its backend when Database drops, even with live read handles.
    _derived_engine: Option<
        riffdb_types::OwnedCapacitySharedV1<crate::engine_owner::EngineOwner<redb::Database>>,
    >,
    _derived_readonly: Option<std::sync::Arc<redb::ReadOnlyDatabase>>,
    source_pins: Option<std::sync::Arc<crate::derived_source_pin::DerivedSourcePins>>,
    shared: Option<std::sync::Weak<crate::store::SharedRedb>>,
    // Field order releases every read before the final retained lease/engine.
    validated_custody: Option<std::sync::Arc<crate::startup::ValidatedReadCustody>>,
    // Provider admission follows every immutable snapshot alias and source pin.
    provider_ownership:
        Option<riffdb_types::OwnedCapacitySharedV1<provider_ownership::ProviderSnapshotOwnership>>,
    event_command: Option<EventCommandCache>,
}

impl RedbOwnedSnapshot {
    /// Returns `true` only when the store's fail-closed in-memory entity
    /// mutation tracker proves that neither `(entity_id, partition_hash)` nor
    /// any `dependency_entities` mutated in `(prior_head, head]`.
    #[doc(hidden)]
    #[must_use]
    pub fn partition_unchanged_in_range(
        &self,
        prior_head: CommitSequence,
        head: CommitSequence,
        entity_id: riffdb_types::EntityTypeId,
        partition_hash: riffdb_types::PartitionKeyHash,
        dependency_entities: &[riffdb_types::EntityTypeId],
    ) -> bool {
        self.shared
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .is_some_and(|shared| {
                shared.entity_mutation_tracker.partition_unchanged_in_range(
                    prior_head,
                    head,
                    entity_id,
                    partition_hash,
                    dependency_entities,
                )
            })
    }

    fn snapshot_command_member(
        &self,
        kind: riffdb_storage_api::CommandDerivedIndexKindV1,
        key: &[u8],
    ) -> Result<
        Option<(
            crate::command_locator_read::LocatedCommand,
            crate::transient::CommandDerivedLocator,
        )>,
        StorageError,
    > {
        // ADR-0420 decision 4: the snapshot's own pinned view answers,
        // including absence; no directory construction is requested.
        self.verify_snapshot_custody()?;
        let scope = self
            .shared
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .map(|shared| shared.locator_cache_scope);
        let Some((command, locator)) =
            crate::command_locator_read::command_member(&self.access, scope, kind, key)?
        else {
            return Ok(None);
        };
        crate::command_locator_read::require_command_member(&locator)?;
        Ok(Some((command, locator)))
    }

    fn capsule_event(
        &self,
        event_id: EventId,
    ) -> Result<Option<StoredDurableEventV1>, StorageError> {
        let sequence = event_id.commit_sequence();
        let find = |member: Option<&CommandAuthorityMember>| {
            let Some(CommandAuthorityMember::CapsuleV2(capsule)) = member else {
                return Ok(None);
            };
            let ordinal = usize::try_from(event_id.event_ordinal()).map_err(|_| corrupt())?;
            let event = capsule.events().get(ordinal).ok_or_else(corrupt)?;
            if event.event_id() != event_id {
                return Err(corrupt());
            }
            Ok(Some(event.clone()))
        };
        let Some(cache) = &self.event_command else {
            return find(command_member_at_access(&self.access, sequence)?.as_ref());
        };
        let mut cached = cache
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        if cached.as_ref().is_none_or(|(prior, _)| *prior != sequence) {
            drop(cached.take());
            *cached = Some((sequence, command_member_at_access(&self.access, sequence)?));
        }
        find(cached.as_ref().and_then(|(_, member)| member.as_ref()))
    }

    fn verify_snapshot_custody(&self) -> Result<(), StorageError> {
        match &self.validated_custody {
            Some(custody) => custody.verify(),
            None => Ok(()),
        }?;
        Ok(())
    }

    pub(crate) fn from_read_access(access: RedbReadAccess) -> Self {
        Self {
            access,
            derived: None,
            _derived_engine: None,
            _derived_readonly: None,
            source_pins: None,
            shared: None,
            validated_custody: None,
            provider_ownership: None,
            event_command: None,
        }
    }

    pub(crate) fn with_validated_custody(
        mut self,
        custody: std::sync::Arc<crate::startup::ValidatedReadCustody>,
    ) -> Self {
        self.validated_custody = Some(custody);
        self
    }

    pub(crate) fn verify_validated_authorization_read(&self) -> Result<(), StorageError> {
        self.validated_custody
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .verify()
    }

    #[cfg(test)]
    pub(crate) fn complete_logical_access_for_test(&self) -> &RedbReadAccess {
        &self.access
    }

    pub(crate) fn derived_transaction(&self) -> Option<&redb::ReadTransaction> {
        self.derived.as_deref()
    }

    pub(crate) fn with_derived(
        mut self,
        derived: redb::ReadTransaction,
        engine: riffdb_types::OwnedCapacitySharedV1<
            crate::engine_owner::EngineOwner<redb::Database>,
        >,
    ) -> Self {
        self.derived = Some(std::sync::Arc::new(derived));
        self._derived_engine = Some(engine);
        self._derived_readonly = None;
        self
    }

    pub(crate) fn with_readonly_derived(
        mut self,
        derived: redb::ReadTransaction,
        engine: std::sync::Arc<redb::ReadOnlyDatabase>,
    ) -> Self {
        self.derived = Some(std::sync::Arc::new(derived));
        self._derived_engine = None;
        self._derived_readonly = Some(engine);
        self
    }

    pub(crate) fn with_source_pins(
        mut self,
        pins: std::sync::Arc<crate::derived_source_pin::DerivedSourcePins>,
    ) -> Self {
        self.source_pins = Some(pins);
        self
    }

    /// Retains the exact V3 tail of this already captured read view for bounded
    /// derived catch-up. This grants no writer, remote hold or serving authority.
    pub fn pin_derived_source_v3(
        &self,
    ) -> Result<crate::RedbDerivedSourcePin, riffdb_storage_api::ChangelogCursorErrorV3> {
        self.verify_snapshot_custody()?;
        let pins = self
            .source_pins
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?;
        crate::RedbDerivedSourcePin::capture(self.access.clone(), std::sync::Arc::clone(pins))
    }
    /// First-party provider pin validation admits snapshot custody in
    /// `snapshot_budget` (`ADR-0437` Decision 1) and receipt/root scratch in
    /// `work_budget`.
    #[doc(hidden)]
    pub fn pin_derived_source_admitted_v1(
        &self,
        snapshot_budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
        work_budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    ) -> Result<crate::RedbDerivedSourcePin, riffdb_storage_api::ChangelogCursorErrorV3> {
        self.verify_snapshot_custody()?;
        let pins = self
            .source_pins
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?;
        let ownership = self.admit_provider_ownership_v1(snapshot_budget)?;
        crate::RedbDerivedSourcePin::capture_admitted_v1(
            self.access.clone(),
            std::sync::Arc::clone(pins),
            snapshot_budget,
            work_budget,
            ownership,
        )
    }
}

impl RedbReadAccess {
    pub(crate) fn decoded_cache(&self) -> &crate::checkpoint_root::SnapshotDecodedCache {
        match self {
            Self::Current(root) | Self::Durable(root) => root.decoded_cache(),
            Self::Composite(view) => view.decoded_cache(),
        }
    }
}

impl OwnedSnapshotReader for RedbOperationalPorts {
    type Snapshot<'a> = RedbOwnedSnapshot;

    fn open_owned_snapshot(&self) -> Result<Self::Snapshot<'_>, StorageError> {
        let access = self.begin_composite_read()?;
        let (derived, engine) = self.shared.captured_derived_read()?;
        Ok(RedbOwnedSnapshot {
            access,
            derived: Some(std::sync::Arc::new(derived)),
            _derived_engine: Some(engine),
            _derived_readonly: None,
            source_pins: Some(std::sync::Arc::clone(&self.shared.derived_source_pins)),
            shared: Some(std::sync::Arc::downgrade(&self.shared)),
            validated_custody: None,
            provider_ownership: None,
            event_command: None,
        })
    }

    fn open_authoritative_query_snapshot(&self) -> Result<Self::Snapshot<'_>, StorageError> {
        let access = self.begin_composite_read()?;
        Ok(RedbOwnedSnapshot {
            access,
            derived: None,
            _derived_engine: None,
            _derived_readonly: None,
            source_pins: None,
            shared: Some(std::sync::Arc::downgrade(&self.shared)),
            validated_custody: None,
            provider_ownership: None,
            event_command: None,
        })
    }
}

impl OwnedSnapshotReader for RedbSharedPorts {
    type Snapshot<'a> = RedbOwnedSnapshot;

    fn open_owned_snapshot(&self) -> Result<Self::Snapshot<'_>, StorageError> {
        self.operational().open_owned_snapshot()
    }

    fn open_event_admission_snapshot(&self) -> Result<Self::Snapshot<'_>, StorageError> {
        let mut snapshot = self.open_owned_snapshot()?;
        snapshot.event_command = Some(Default::default());
        Ok(snapshot)
    }

    fn open_authoritative_query_snapshot(&self) -> Result<Self::Snapshot<'_>, StorageError> {
        self.operational().open_authoritative_query_snapshot()
    }
}

impl SnapshotFenceReader for RedbOwnedSnapshot {
    fn application_frontier(&self) -> Result<Option<CommitSequence>, StorageError> {
        self.verify_snapshot_custody()?;
        self.access.application_frontier()
    }

    fn partition_unchanged_in_range(
        &self,
        prior_head: CommitSequence,
        head: CommitSequence,
        entity_id: riffdb_types::EntityTypeId,
        partition_hash: riffdb_types::PartitionKeyHash,
        dependency_entities: &[riffdb_types::EntityTypeId],
    ) -> bool {
        RedbOwnedSnapshot::partition_unchanged_in_range(
            self,
            prior_head,
            head,
            entity_id,
            partition_hash,
            dependency_entities,
        )
    }

    fn index_epoch(&self, target: &PartitionIndexTarget) -> Result<u64, StorageError> {
        self.verify_snapshot_custody()?;
        self.access.decoded_cache().index_epoch(target, || {
            let key = encode_partition_index_key(target);
            let Some(encoded) = self.access.read_value(JournalTable::IndexEpochs, &key)? else {
                return Ok(0);
            };
            let epoch = decode_index_epoch_v1(&encoded)?.into_parts().0;
            if epoch.target() != target {
                return Err(corrupt());
            }
            Ok(epoch.epoch().get())
        })
    }

    fn scan_snapshot_index_range(
        &self,
        request: SnapshotIndexRangeRequestV1,
    ) -> Result<SnapshotIndexRangePageV1, StorageError> {
        self.verify_snapshot_custody()?;
        self.access
            .decoded_cache()
            .scan_index_range(request, |request| {
                let wanted = usize::from(request.limit().get());
                let mut upper = request.upper().to_vec();
                if request.upper_inclusive() {
                    upper.push(0);
                }
                let lower = request.lower();
                let raw = match request.direction() {
                    SnapshotIndexDirectionV1::Forward => self.access.read_range(
                        JournalTable::SecondaryIndexes,
                        request.after().unwrap_or(lower),
                        &upper,
                        wanted.saturating_add(2),
                    )?,
                    SnapshotIndexDirectionV1::Reverse => self.access.read_range_reverse(
                        JournalTable::SecondaryIndexes,
                        lower,
                        request.after().unwrap_or(upper.as_slice()),
                        wanted.saturating_add(2),
                    )?,
                };
                let mut entries = Vec::with_capacity(wanted);
                let mut has_more = false;
                for (physical, encoded) in raw {
                    let key = decode_index_entry_key(&physical).map_err(|_| corrupt())?;
                    if request.after().is_some_and(|after| after == key.as_bytes())
                        || (!request.lower_inclusive() && key.as_bytes() == request.lower())
                        || (!request.upper_inclusive() && key.as_bytes() == request.upper())
                    {
                        continue;
                    }
                    let decoded = decode_and_verify_index_entry(&key, &encoded)?;
                    if entries.len() == wanted {
                        has_more = true;
                        break;
                    }
                    let (entry, charge) = decoded.into_parts();
                    entries.push(EncodedPageItem::new(entry, charge));
                }
                SnapshotIndexRangePageV1::new(request, entries, has_more).map_err(value_error)
            })
    }

    fn scan_snapshot_entity_range(
        &self,
        request: SnapshotIndexRangeRequestV1,
    ) -> Result<SnapshotEntityRangePageV1, StorageError> {
        self.verify_snapshot_custody()?;
        let wanted = usize::from(request.limit().get());
        let mut upper = request.upper().to_vec();
        if request.upper_inclusive() {
            upper.push(0);
        }
        let lower = request.lower();
        let raw = match request.direction() {
            SnapshotIndexDirectionV1::Forward => self.access.read_range(
                JournalTable::Entities,
                request.after().unwrap_or(lower),
                &upper,
                wanted.saturating_add(2),
            )?,
            SnapshotIndexDirectionV1::Reverse => self.access.read_range_reverse(
                JournalTable::Entities,
                lower,
                request.after().unwrap_or(upper.as_slice()),
                wanted.saturating_add(2),
            )?,
        };
        let mut entries = Vec::with_capacity(wanted);
        let mut encoded_bytes = 0usize;
        let mut has_more = false;
        for (physical, encoded) in raw {
            if request
                .after()
                .is_some_and(|after| after == physical.as_ref())
                || (!request.lower_inclusive() && physical.as_ref() == request.lower())
                || (!request.upper_inclusive() && physical.as_ref() == request.upper())
            {
                continue;
            }
            if entries.len() == wanted {
                has_more = true;
                break;
            }
            let record = decode_entity_record_v1(&encoded)?;
            if record.value().target().key().as_bytes() != physical.as_ref() {
                return Err(corrupt());
            }
            let next_bytes = encoded_bytes
                .checked_add(record.encoded_content_charge().get())
                .ok_or_else(corrupt)?;
            if next_bytes > MAX_SCAN_PAGE_BYTES {
                if entries.is_empty() {
                    return Err(limit_exceeded());
                }
                has_more = true;
                break;
            }
            encoded_bytes = next_bytes;
            entries.push(record);
        }
        SnapshotEntityRangePageV1::new(&request, entries, has_more).map_err(value_error)
    }

    fn stream_snapshot_index_range_raw(
        &self,
        request: &SnapshotIndexRangeRequestV1,
        visitor: riffdb_storage_api::BorrowedIndexScanVisitorV1<'_>,
    ) -> Result<Option<bool>, StorageError> {
        use redb::ReadableTable as _;

        self.verify_snapshot_custody()?;
        let wanted = usize::from(request.limit().get());
        let mut upper_owned = Vec::new();
        let upper: &[u8] = if request.upper_inclusive() {
            upper_owned.reserve(request.upper().len().saturating_add(1));
            upper_owned.extend_from_slice(request.upper());
            upper_owned.push(0);
            upper_owned.as_slice()
        } else {
            request.upper()
        };
        let lower = request.lower();
        let (start, end) = match request.direction() {
            SnapshotIndexDirectionV1::Forward => (request.after().unwrap_or(lower), upper),
            SnapshotIndexDirectionV1::Reverse => (lower, request.after().unwrap_or(upper)),
        };
        if start >= end {
            return Ok(Some(false));
        }

        let mut emitted = 0usize;
        let mut total_bytes = 0usize;
        let mut has_more = false;
        let mut visit_entry =
            |physical: &[u8], encoded: &[u8]| -> Result<BorrowedIndexScanControlV1, StorageError> {
                if request.after().is_some_and(|after| after == physical)
                    || (!request.lower_inclusive() && physical == request.lower())
                    || (!request.upper_inclusive() && physical == request.upper())
                {
                    return Ok(BorrowedIndexScanControlV1::Continue);
                }
                if emitted == wanted {
                    has_more = true;
                    return Ok(BorrowedIndexScanControlV1::Stop);
                }
                if encoded.is_empty() {
                    return Err(corrupt());
                }
                let next_bytes = total_bytes
                    .checked_add(encoded.len())
                    .ok_or_else(limit_exceeded)?;
                if next_bytes > MAX_SCAN_PAGE_BYTES {
                    return Err(limit_exceeded());
                }
                total_bytes = next_bytes;
                emitted = emitted.saturating_add(1);
                visitor(physical, encoded)
            };

        match &self.access {
            crate::store::RedbReadAccess::Current(root)
            | crate::store::RedbReadAccess::Durable(root) => {
                let table = root
                    .journal_byte_table(JournalTable::SecondaryIndexes)
                    .ok_or_else(invariant)?
                    .map_err(crate::error::table_error)?;
                let range = table
                    .range((
                        std::ops::Bound::Included(start),
                        std::ops::Bound::Excluded(end),
                    ))
                    .map_err(crate::error::precommit_storage_error)?;
                match request.direction() {
                    SnapshotIndexDirectionV1::Forward => {
                        for row in range {
                            let (k, v) = row.map_err(crate::error::precommit_storage_error)?;
                            match visit_entry(k.value(), v.value())? {
                                BorrowedIndexScanControlV1::Continue => {}
                                BorrowedIndexScanControlV1::Stop => return Ok(Some(has_more)),
                                BorrowedIndexScanControlV1::Fallback => return Ok(None),
                            }
                        }
                    }
                    SnapshotIndexDirectionV1::Reverse => {
                        for row in range.rev() {
                            let (k, v) = row.map_err(crate::error::precommit_storage_error)?;
                            match visit_entry(k.value(), v.value())? {
                                BorrowedIndexScanControlV1::Continue => {}
                                BorrowedIndexScanControlV1::Stop => return Ok(Some(has_more)),
                                BorrowedIndexScanControlV1::Fallback => return Ok(None),
                            }
                        }
                    }
                }
                Ok(Some(has_more))
            }
            crate::store::RedbReadAccess::Composite(view) => {
                let table = view
                    .checkpoint_root()
                    .journal_byte_table(JournalTable::SecondaryIndexes)
                    .ok_or_else(invariant)?
                    .map_err(crate::error::table_error)?;
                let range = table
                    .range((
                        std::ops::Bound::Included(start),
                        std::ops::Bound::Excluded(end),
                    ))
                    .map_err(crate::error::precommit_storage_error)?;
                if !view.overlay().table_has_entries_in_range(
                    CompositeTableV1::SecondaryIndexes,
                    start,
                    Some(end),
                ) {
                    match request.direction() {
                        SnapshotIndexDirectionV1::Forward => {
                            for row in range {
                                let (k, v) = row.map_err(crate::error::precommit_storage_error)?;
                                match visit_entry(k.value(), v.value())? {
                                    BorrowedIndexScanControlV1::Continue => {}
                                    BorrowedIndexScanControlV1::Stop => return Ok(Some(has_more)),
                                    BorrowedIndexScanControlV1::Fallback => return Ok(None),
                                }
                            }
                        }
                        SnapshotIndexDirectionV1::Reverse => {
                            for row in range.rev() {
                                let (k, v) = row.map_err(crate::error::precommit_storage_error)?;
                                match visit_entry(k.value(), v.value())? {
                                    BorrowedIndexScanControlV1::Continue => {}
                                    BorrowedIndexScanControlV1::Stop => return Ok(Some(has_more)),
                                    BorrowedIndexScanControlV1::Fallback => return Ok(None),
                                }
                            }
                        }
                    }
                    return Ok(Some(has_more));
                }

                // Zero-copy streaming 2-way merge between the immutable redb
                // checkpoint range and the persistent in-memory overlay range.
                match request.direction() {
                    SnapshotIndexDirectionV1::Forward => {
                        let mut base_iter = range;
                        let mut overlay_iter = view.overlay().table_borrowed_range(
                            CompositeTableV1::SecondaryIndexes,
                            start,
                            end,
                        );
                        let mut base_next = base_iter
                            .next()
                            .transpose()
                            .map_err(crate::error::precommit_storage_error)?;
                        let mut overlay_next = overlay_iter.next();
                        loop {
                            let ctrl = match (&base_next, overlay_next) {
                                (None, None) => break,
                                (Some((bk, bv)), None) => {
                                    let c = visit_entry(bk.value(), bv.value())?;
                                    base_next = base_iter
                                        .next()
                                        .transpose()
                                        .map_err(crate::error::precommit_storage_error)?;
                                    c
                                }
                                (None, Some((ok, ov))) => {
                                    overlay_next = overlay_iter.next();
                                    if let Some(val) = ov {
                                        visit_entry(ok, val)?
                                    } else {
                                        BorrowedIndexScanControlV1::Continue
                                    }
                                }
                                (Some((bk, bv)), Some((ok, ov))) => match bk.value().cmp(ok) {
                                    std::cmp::Ordering::Less => {
                                        let c = visit_entry(bk.value(), bv.value())?;
                                        base_next = base_iter
                                            .next()
                                            .transpose()
                                            .map_err(crate::error::precommit_storage_error)?;
                                        c
                                    }
                                    std::cmp::Ordering::Greater => {
                                        overlay_next = overlay_iter.next();
                                        if let Some(val) = ov {
                                            visit_entry(ok, val)?
                                        } else {
                                            BorrowedIndexScanControlV1::Continue
                                        }
                                    }
                                    std::cmp::Ordering::Equal => {
                                        base_next = base_iter
                                            .next()
                                            .transpose()
                                            .map_err(crate::error::precommit_storage_error)?;
                                        overlay_next = overlay_iter.next();
                                        if let Some(val) = ov {
                                            visit_entry(ok, val)?
                                        } else {
                                            BorrowedIndexScanControlV1::Continue
                                        }
                                    }
                                },
                            };
                            match ctrl {
                                BorrowedIndexScanControlV1::Continue => {}
                                BorrowedIndexScanControlV1::Stop => return Ok(Some(has_more)),
                                BorrowedIndexScanControlV1::Fallback => return Ok(None),
                            }
                        }
                    }
                    SnapshotIndexDirectionV1::Reverse => {
                        let mut base_iter = range.rev();
                        let mut overlay_iter = view.overlay().table_borrowed_range_reverse(
                            CompositeTableV1::SecondaryIndexes,
                            start,
                            end,
                        );
                        let mut base_next = base_iter
                            .next()
                            .transpose()
                            .map_err(crate::error::precommit_storage_error)?;
                        let mut overlay_next = overlay_iter.next();
                        loop {
                            let ctrl = match (&base_next, overlay_next) {
                                (None, None) => break,
                                (Some((bk, bv)), None) => {
                                    let c = visit_entry(bk.value(), bv.value())?;
                                    base_next = base_iter
                                        .next()
                                        .transpose()
                                        .map_err(crate::error::precommit_storage_error)?;
                                    c
                                }
                                (None, Some((ok, ov))) => {
                                    overlay_next = overlay_iter.next();
                                    if let Some(val) = ov {
                                        visit_entry(ok, val)?
                                    } else {
                                        BorrowedIndexScanControlV1::Continue
                                    }
                                }
                                (Some((bk, bv)), Some((ok, ov))) => match bk.value().cmp(ok) {
                                    std::cmp::Ordering::Greater => {
                                        let c = visit_entry(bk.value(), bv.value())?;
                                        base_next = base_iter
                                            .next()
                                            .transpose()
                                            .map_err(crate::error::precommit_storage_error)?;
                                        c
                                    }
                                    std::cmp::Ordering::Less => {
                                        overlay_next = overlay_iter.next();
                                        if let Some(val) = ov {
                                            visit_entry(ok, val)?
                                        } else {
                                            BorrowedIndexScanControlV1::Continue
                                        }
                                    }
                                    std::cmp::Ordering::Equal => {
                                        base_next = base_iter
                                            .next()
                                            .transpose()
                                            .map_err(crate::error::precommit_storage_error)?;
                                        overlay_next = overlay_iter.next();
                                        if let Some(val) = ov {
                                            visit_entry(ok, val)?
                                        } else {
                                            BorrowedIndexScanControlV1::Continue
                                        }
                                    }
                                },
                            };
                            match ctrl {
                                BorrowedIndexScanControlV1::Continue => {}
                                BorrowedIndexScanControlV1::Stop => return Ok(Some(has_more)),
                                BorrowedIndexScanControlV1::Fallback => return Ok(None),
                            }
                        }
                    }
                }
                Ok(Some(has_more))
            }
        }
    }
}

#[cfg(feature = "test-fixtures")]
static TRANSIENT_IO_ENTITY_KEY: std::sync::Mutex<Option<(Vec<u8>, u32)>> =
    std::sync::Mutex::new(None);

/// Arms `remaining` consecutive transient `StorageErrorKind::Unavailable`
/// errors on entity reads targeting exact canonical key bytes `entity_key`.
/// Compiled only under `test-fixtures`.
#[cfg(feature = "test-fixtures")]
pub fn arm_transient_io_entity_read(entity_key: Vec<u8>, remaining: u32) {
    *TRANSIENT_IO_ENTITY_KEY
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) =
        (remaining > 0).then_some((entity_key, remaining));
}

/// Clears any armed transient I/O entity read fault, returning whether any
/// faults remained unconsumed. Compiled only under `test-fixtures`.
#[cfg(feature = "test-fixtures")]
pub fn disarm_transient_io_entity_read() -> bool {
    TRANSIENT_IO_ENTITY_KEY
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
        .is_some()
}

#[cfg(feature = "test-fixtures")]
pub(crate) fn consume_transient_io_entity_read(target: &EntityTarget) -> Result<(), StorageError> {
    let mut armed = TRANSIENT_IO_ENTITY_KEY
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some((key, remaining)) = armed.as_mut()
        && key.as_slice() == target.key().as_bytes()
    {
        *remaining = remaining.saturating_sub(1);
        if *remaining == 0 {
            *armed = None;
        }
        return Err(crate::error::storage_error(
            riffdb_storage_api::StorageErrorKind::Unavailable,
        ));
    }
    Ok(())
}

#[cfg(feature = "test-fixtures")]
type EntityMaterializationProbe =
    dyn Fn(&EntityTarget, Option<&[riffdb_types::FieldId]>) + Send + Sync;

#[cfg(feature = "test-fixtures")]
static ENTITY_MATERIALIZATION_PROBE: std::sync::OnceLock<Box<EntityMaterializationProbe>> =
    std::sync::OnceLock::new();

/// Observe fixture snapshot reads before entity materialization.
#[cfg(feature = "test-fixtures")]
pub fn install_entity_materialization_probe(
    probe: impl Fn(&EntityTarget, Option<&[riffdb_types::FieldId]>) + Send + Sync + 'static,
) -> bool {
    ENTITY_MATERIALIZATION_PROBE.set(Box::new(probe)).is_ok()
}

#[cfg(feature = "test-fixtures")]
pub(super) fn observe_entity_materialization(
    target: &EntityTarget,
    projection: Option<&[riffdb_types::FieldId]>,
) {
    if let Some(probe) = ENTITY_MATERIALIZATION_PROBE.get() {
        probe(target, projection);
    }
}

impl AuthoritativePointReader for RedbOwnedSnapshot {
    fn read_entity(
        &self,
        target: &EntityTarget,
    ) -> Result<Option<StoredEntityRecordV1>, StorageError> {
        self.verify_snapshot_custody()?;
        #[cfg(feature = "test-fixtures")]
        observe_entity_materialization(target, None);
        read_entity_record_access(&self.access, target)
    }

    fn read_entity_policy_fields_v1(
        &self,
        target: &EntityTarget,
        requested: &[riffdb_types::FieldId],
    ) -> Result<
        Option<(
            riffdb_storage_api::DurableKeySchemaBindingV1,
            riffdb_types::CanonicalRecord,
        )>,
        StorageError,
    > {
        self.with_borrowed_entity_v1(target, |encoded| {
            #[cfg(feature = "test-fixtures")]
            observe_entity_materialization(target, Some(requested));
            riffdb_storage_api::decode_entity_policy_fields_v1(encoded, target, requested)
                .map_err(crate::error::codec_error)
        })
    }

    fn read_stored_outcome(
        &self,
        identity: &IdempotencyIdentity,
    ) -> Result<Option<StoredOutcomeV1>, StorageError> {
        self.verify_snapshot_custody()?;
        let key = identity.storage_key().map_err(|_| invariant())?;
        let encoded_key = encode_idempotency_key(&key);
        if let Some((located, _)) = self.snapshot_command_member(
            riffdb_storage_api::CommandDerivedIndexKindV1::Idempotency,
            encoded_key,
        )? {
            let command = located.command();
            if command.base().outcome().identity() != identity {
                return Err(corrupt());
            }
            return Ok(Some(command.base().outcome().clone()));
        }
        let Some(encoded) = self
            .access
            .read_value(JournalTable::Idempotency, encoded_key)?
        else {
            return Ok(None);
        };
        match decode_idempotency_record_v1(&encoded)?.into_parts().0 {
            IdempotencyRecordV1::StoredOutcome(outcome) if outcome.identity() == identity => {
                Ok(Some(outcome))
            }
            IdempotencyRecordV1::ExecutionFailed(failure)
                if failure.pending().identity() == identity =>
            {
                Ok(None)
            }
            IdempotencyRecordV1::CommandLocator(locator) => {
                let command = command_member_at_access(&self.access, locator.commit_sequence())?
                    .ok_or_else(corrupt)?;
                if command.base().outcome().identity() != identity {
                    return Err(corrupt());
                }
                Ok(Some(command.base().outcome().clone()))
            }
            IdempotencyRecordV1::StoredOutcome(_) | IdempotencyRecordV1::ExecutionFailed(_) => {
                Err(corrupt())
            }
        }
    }

    fn read_commit(
        &self,
        sequence: CommitSequence,
    ) -> Result<Option<StoredCommitRecordV1>, StorageError> {
        self.verify_snapshot_custody()?;
        if let Some(command) = command_member_at_access(&self.access, sequence)? {
            if command.base().commit_sequence() != sequence {
                return Err(corrupt());
            }
            return Ok(Some(command.base().commit().clone()));
        }
        commit_at_access(&self.access, sequence)
    }

    fn read_provenance(
        &self,
        provenance_id: ProvenanceId,
    ) -> Result<Option<StoredProvenanceRecordV1>, StorageError> {
        self.verify_snapshot_custody()?;
        let encoded_key = encode_provenance_key(provenance_id);
        if let Some((located, _)) = self.snapshot_command_member(
            riffdb_storage_api::CommandDerivedIndexKindV1::Provenance,
            encoded_key.as_slice(),
        )? {
            let command = located.command();
            if command.base().provenance().provenance_id() != provenance_id {
                return Err(corrupt());
            }
            return Ok(Some(command.base().provenance().clone()));
        }
        let Some(encoded) = self
            .access
            .read_value(JournalTable::Provenance, encoded_key.as_slice())?
        else {
            return Ok(None);
        };
        let record = match decode_command_locator_v1(&encoded) {
            Ok(locator) => {
                let locator = locator.into_parts().0;
                let command = command_member_at_access(&self.access, locator.commit_sequence())?
                    .ok_or_else(corrupt)?;
                command.base().provenance().clone()
            }
            Err(_) => decode_provenance_record_v1(&encoded)?.into_parts().0,
        };
        if record.provenance_id() != provenance_id {
            return Err(corrupt());
        }
        Ok(Some(record))
    }

    fn read_durable_event(
        &self,
        event_id: EventId,
    ) -> Result<Option<StoredDurableEventV1>, StorageError> {
        self.verify_snapshot_custody()?;
        if let Some(event) = self.capsule_event(event_id)? {
            return Ok(Some(event));
        }
        let key = encode_event_key(event_id);
        let Some(encoded) = self.access.read_value(JournalTable::Events, &key)? else {
            return Ok(None);
        };
        let event = decode_durable_event_v1(&encoded)?.into_parts().0;
        if event.event_id() != event_id {
            return Err(corrupt());
        }
        Ok(Some(event))
    }
}

impl SnapshotReader for RedbOwnedSnapshot {
    fn read_snapshot(&self, request: SnapshotRequest) -> Result<ReadSnapshot, StorageError> {
        self.verify_snapshot_custody()?;
        let observed = self.access.application_frontier()?;
        read_snapshot_from_access(request, observed, &self.access)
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
        self.verify_snapshot_custody()?;
        let observed = self.access.application_frontier()?;
        requests
            .into_iter()
            .map(|(request, decider)| {
                crate::reads::read_decided_snapshot_from_access(
                    request,
                    observed,
                    &self.access,
                    decider,
                )
            })
            .collect()
    }
}

impl AuthoritativeScanReader for RedbOwnedSnapshot {
    fn scan_entity_partition(
        &self,
        request: AuthoritativeEntityPartitionScanRequest,
    ) -> Result<AuthoritativeEntityPartitionScanPage, StorageError> {
        self.verify_snapshot_custody()?;
        let application_head = self.access.application_frontier()?.map_or(
            FrontierPosition::BeforeFirst,
            FrontierPosition::AppliedThrough,
        );
        let upper = exclusive_prefix_end(request.prefix()).ok_or_else(corrupt)?;
        let start = request
            .after()
            .map_or(request.prefix(), riffdb_types::EntityKey::as_bytes);
        let scan = self.access.read_range(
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
            let next_bytes = encoded_bytes
                .checked_add(record.encoded_content_charge().get())
                .ok_or_else(corrupt)?;
            if next_bytes > riffdb_storage_api::MAX_SCAN_PAGE_BYTES {
                if records.is_empty() {
                    return Err(limit_exceeded());
                }
                has_more = true;
                break;
            }
            encoded_bytes = next_bytes;
            records.push(record);
        }
        AuthoritativeEntityPartitionScanPage::new(&request, application_head, records, has_more)
            .map_err(value_error)
    }

    fn scan_index(
        &self,
        request: AuthoritativeIndexScanRequest,
    ) -> Result<AuthoritativeIndexScanPage, StorageError> {
        self.verify_snapshot_custody()?;
        let epoch = read_epoch_position_access(&self.access, request.target().generation_target())?;
        let prefix = request.target().prefix().as_bytes();
        let upper = exclusive_prefix_end(prefix).ok_or_else(corrupt)?;
        let start = request
            .after()
            .map_or(prefix, riffdb_types::IndexEntryKey::as_bytes);
        let scan = self.access.read_range(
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
                    return Err(limit_exceeded());
                }
                has_more = true;
                break;
            }
            let row = IndexRangeEntry::new(key.index_id(), key, stored.into_covered_values())
                .map_err(value_error)?;
            entries.push(EncodedPageItem::new(row, charge));
            encoded_bytes = next_bytes;
        }
        if has_more {
            let next_after = entries.last().ok_or_else(corrupt)?.value().key().clone();
            AuthoritativeIndexScanPage::page(&request, epoch, entries, next_after)
                .map_err(value_error)
        } else {
            AuthoritativeIndexScanPage::exact_end(&request, epoch, entries).map_err(value_error)
        }
    }

    fn scan_commits(&self, request: CommitScanRequest) -> Result<CommitScanPageV1, StorageError> {
        self.verify_snapshot_custody()?;
        let inclusive_upper = match request.inclusive_upper() {
            Some(sequence) => FrontierPosition::AppliedThrough(sequence),
            None => self.access.application_frontier()?.map_or(
                FrontierPosition::BeforeFirst,
                FrontierPosition::AppliedThrough,
            ),
        };
        let Some(first_expected) = request
            .after()
            .map_or(Some(CommitSequence::first()), CommitSequence::checked_next)
        else {
            return CommitScanPageV1::exact_end(request, inclusive_upper, Vec::new())
                .map_err(value_error);
        };
        let FrontierPosition::AppliedThrough(upper) = inclusive_upper else {
            return CommitScanPageV1::exact_end(request, inclusive_upper, Vec::new())
                .map_err(value_error);
        };
        if first_expected > upper {
            return CommitScanPageV1::exact_end(request, inclusive_upper, Vec::new())
                .map_err(value_error);
        }
        if crate::retention::sequence_covered_by_watermark(
            first_expected.get(),
            crate::retention::watermark_at_access(&self.access)?,
        ) {
            return Err(storage_error(StorageErrorKind::HistoryPruned));
        }
        let first_key = encode_application_sequence_key(CommitSequence::first());
        let mut first_end = encode_application_sequence_key(first_expected).to_vec();
        first_end.push(0);
        let start = self
            .access
            .read_range_reverse(JournalTable::Commits, &first_key, &first_end, 1)?
            .into_iter()
            .next()
            .map(|(key, _)| key)
            .ok_or_else(corrupt)?;
        let mut end = encode_application_sequence_key(upper).to_vec();
        end.push(0);
        let scan = self.access.read_range(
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
                if records.len() == wanted {
                    has_more = physical_sequence <= upper;
                    break 'rows;
                }
                return Err(limit_exceeded());
            }
            if expected_physical.is_some_and(|value| value != physical_sequence) {
                return Err(corrupt());
            }
            let logical =
                commits_in_physical_row_access(&self.access, &encoded, physical_sequence)?;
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
                        return Err(limit_exceeded());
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
                .map_err(value_error)
        } else {
            CommitScanPageV1::exact_end(request, inclusive_upper, records).map_err(value_error)
        }
    }
}

impl FilteredAuthoritativeScanReader for RedbOwnedSnapshot {
    fn scan_index_filtered(
        &self,
        request: FilteredAuthoritativeIndexScanRequest,
    ) -> Result<FilteredAuthoritativeIndexScanPage, StorageError> {
        self.verify_snapshot_custody()?;
        if request.partition_filter().is_none() {
            return FilteredAuthoritativeIndexScanPage::exact_end(
                &request,
                IndexEpochPosition::BeforeFirst,
                Vec::new(),
            )
            .map_err(value_error);
        }
        let partition = match request.partition_filter().scope() {
            IndexPartitionFilterScope::Explicit(keys) if keys.len() == 1 => &keys[0],
            IndexPartitionFilterScope::All
            | IndexPartitionFilterScope::None
            | IndexPartitionFilterScope::Explicit(_) => return Err(invariant()),
        };
        let epoch = read_epoch_position_access(
            &self.access,
            &PartitionIndexTarget::new(partition.clone(), request.target().prefix().index_id()),
        )?;
        let prefix = request.target().prefix().as_bytes();
        let upper = exclusive_prefix_end(prefix).ok_or_else(corrupt)?;
        let start = request
            .after()
            .map_or(prefix, riffdb_types::IndexEntryKey::as_bytes);
        let scan = self.access.read_range(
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
            if returned.len() == returned_limit
                || candidate_index == MAX_INDEX_SCAN_INSPECTED_ENTRIES
            {
                exact_end = false;
                break;
            }
            let key = decode_index_entry_key(&physical_key).map_err(|_| corrupt())?;
            let decoded = decode_and_verify_index_entry(&key, &encoded)?;
            let charge = decoded.encoded_content_charge();
            let next_inspected_bytes = inspected_bytes
                .checked_add(charge.get())
                .ok_or_else(limit_exceeded)?;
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
                .ok_or_else(limit_exceeded)?;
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
                .map_err(value_error)
        } else {
            let scanned_through = scanned_through.ok_or_else(invariant)?;
            FilteredAuthoritativeIndexScanPage::page(&request, epoch, returned, scanned_through)
                .map_err(value_error)
        }
    }
}

impl VectorObservationRepository for RedbOwnedSnapshot {
    fn read_vector_observation(
        &self,
        target: &VectorObservationTargetV1,
    ) -> Result<Option<VectorObservationCountsV1>, StorageError> {
        self.verify_snapshot_custody()?;
        self.access
            .decoded_cache()
            .read_vector_observation(target, || {
                let key = encode_vector_observation_key(target).map_err(|_| invariant())?;
                self.access
                    .read_value(JournalTable::VectorObservations, &key)?
                    .map(|bytes| {
                        decode_vector_observation_v1(&bytes).map(|decoded| decoded.into_parts().0)
                    })
                    .transpose()
            })
    }

    fn read_vector_health_observation(
        &self,
        lineage: &ContractLineage,
    ) -> Result<Option<VectorHealthObservationV1>, StorageError> {
        self.verify_snapshot_custody()?;
        let key = encode_vector_health_observation_key(lineage).map_err(|_| invariant())?;
        self.access
            .read_value(JournalTable::VectorObservations, &key)?
            .map(|bytes| {
                decode_vector_health_observation_v1(&bytes).map(|decoded| decoded.into_parts().0)
            })
            .transpose()
    }
}

impl VectorEvidenceIndexRepository for RedbOwnedSnapshot {
    fn scan_vector_evidence_index(
        &self,
        request: &VectorEvidenceIndexScanRequestV1,
    ) -> Result<VectorEvidenceIndexPageV1, StorageError> {
        self.verify_snapshot_custody()?;
        self.access
            .decoded_cache()
            .scan_vector_evidence_page(request, || {
                let prefix = encode_vector_evidence_index_prefix(request.target())
                    .map_err(|_| invariant())?;
                let upper = exclusive_prefix_end(&prefix).ok_or_else(invariant)?;
                let start = request
                    .after()
                    .map_or_else(
                        || Ok(prefix.clone()),
                        |after| encode_vector_evidence_index_key(request.target(), after),
                    )
                    .map_err(|_| invariant())?;
                let limit = usize::from(request.limit().get());
                let rows = self.access.read_range(
                    JournalTable::VectorEvidenceIndex,
                    &start,
                    &upper,
                    limit.saturating_add(2),
                )?;
                let mut entries = Vec::with_capacity(limit);
                let mut encoded_bytes = 0usize;
                let mut more = false;
                for (key, value) in rows {
                    let (target, entity_key) =
                        decode_vector_evidence_index_key(&key).map_err(|_| corrupt())?;
                    if request.after().is_some_and(|after| after == &entity_key) {
                        continue;
                    }
                    if entries.len() == limit {
                        more = true;
                        break;
                    }
                    let decoded = decode_vector_evidence_index_v1(&value)?;
                    if decoded.value().target() != &target
                        || decoded.value().entity_key() != &entity_key
                        || &target != request.target()
                    {
                        return Err(corrupt());
                    }
                    encoded_bytes = encoded_bytes
                        .checked_add(decoded.encoded_content_charge().get())
                        .ok_or_else(limit_exceeded)?;
                    entries.push(decoded.into_parts().0);
                }
                let continuation = more
                    .then(|| entries.last().map(|entry| entry.entity_key().clone()))
                    .flatten();
                VectorEvidenceIndexPageV1::new(
                    request.target(),
                    entries,
                    continuation,
                    !more,
                    encoded_bytes,
                )
                .map_err(value_error)
            })
    }
}

const fn invariant() -> StorageError {
    storage_error(StorageErrorKind::InvariantViolation)
}

const fn corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}

const fn limit_exceeded() -> StorageError {
    storage_error(StorageErrorKind::LimitExceeded)
}

fn exclusive_prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    let position = upper.iter().rposition(|byte| *byte != u8::MAX)?;
    upper[position] = upper[position].saturating_add(1);
    upper.truncate(position + 1);
    Some(upper)
}

const fn value_error(_: riffdb_storage_api::StorageValueError) -> StorageError {
    corrupt()
}
