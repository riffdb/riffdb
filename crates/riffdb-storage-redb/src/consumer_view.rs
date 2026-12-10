//! The state one event-consumer transition reads and writes (`ADR-0418`
//! decisions 1, 3 and 8): the sequenced composite view and a closed journal
//! frame under the Standard profile, the direct Immediate transaction under
//! Hardened. Readers and the safe-point checks use the published composite
//! view in both profiles.

use std::collections::{BTreeMap, BTreeSet};

use redb::ReadableTable;
use riffdb_storage_api::{
    AdministrationSequenceAllocator, DeferredServiceAuditFence as _, EventConsumerIdentityV1,
    EventConsumerSnapshotV1, MAX_EVENT_CONSUMERS, ServiceAuditAppendIntentV1,
    ServiceAuditAppendRepository as _, ServiceAuditAppendResult, StorageError, StorageErrorKind,
    StoredAdministrationAuditRecordV1, StoredCapabilityRecordV1, StoredCommitRecordV1,
    StoredServiceAuditRecordV1, StoredServiceAuditRequestIndexV1, WriteAdmissionWait,
};
use riffdb_types::{
    CapabilityId, CommitSequence, DatabaseId, EventConsumerIdentityHash, ServiceAuditLinkV1,
    ServiceAuditPhaseV1, ServiceAuditTargetV1, ServiceOperationV1, event_consumer_identity_hash,
};

use crate::command_authority::{
    CommandAuthorityMember, command_member_at, command_member_at_access, commit_at,
    commit_at_access,
};
use crate::error::{precommit_storage_error, storage_error, table_error};
use crate::hooks::RedbTestOperation;
use crate::journal::JournalTable;
use crate::journal::transition_kill::TransitionLabel;
use crate::keys::{
    encode_audit_by_request_key, encode_audit_key, encode_event_consumer_delivery_key,
    encode_event_consumer_key,
};
use crate::layout::{
    CAPABILITIES, CAPABILITY_TOKENS, COMMITS, EVENTS, META_ADMINISTRATION_SEQUENCE,
};
use crate::store::{
    JournaledTransition, OperationalWriteTransaction, RedbOperationalPorts, RedbReadAccess,
    RedbWriteAccess,
};

/// One key-value row a view returns.
pub(crate) type ViewRow = (Vec<u8>, Vec<u8>);

/// Read access to the authoritative tables an event-consumer transition
/// evaluates against.
pub(crate) trait ConsumerView {
    /// The current value of `key` in `table`.
    fn point(&self, table: JournalTable, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError>;

    /// Up to `max_rows` rows of `table` in `[start, end)`, ascending; an
    /// absent `end` is unbounded.
    fn range(
        &self,
        table: JournalTable,
        start: &[u8],
        end: Option<&[u8]>,
        max_rows: usize,
    ) -> Result<Vec<ViewRow>, StorageError>;

    /// The command authority member at `sequence`.
    fn command_member(
        &self,
        sequence: CommitSequence,
    ) -> Result<Option<CommandAuthorityMember>, StorageError>;

    /// The commit record at `sequence`.
    fn commit(
        &self,
        sequence: CommitSequence,
    ) -> Result<Option<StoredCommitRecordV1>, StorageError>;

    /// The current capability record and its token lookup.
    fn capability(
        &self,
        database_id: DatabaseId,
        capability_id: CapabilityId,
    ) -> Result<Option<StoredCapabilityRecordV1>, StorageError>;

    /// Whether this exact writer view still serves the hydration's catalog binding.
    fn serves_hydration_catalog(
        &self,
        hash: riffdb_types::ContractBundleHash,
        version: riffdb_types::ContractVersion,
    ) -> Result<bool, StorageError>;
}

impl ConsumerView for RedbReadAccess {
    fn point(&self, table: JournalTable, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.read_value(table, key)
    }

    fn range(
        &self,
        table: JournalTable,
        start: &[u8],
        end: Option<&[u8]>,
        max_rows: usize,
    ) -> Result<Vec<ViewRow>, StorageError> {
        Ok(self
            .read_range_to(table, start, end, max_rows)?
            .into_iter()
            .map(|(key, value)| (key.into_vec(), value.into_vec()))
            .collect())
    }

    fn command_member(
        &self,
        sequence: CommitSequence,
    ) -> Result<Option<CommandAuthorityMember>, StorageError> {
        command_member_at_access(self, sequence)
    }

    fn commit(
        &self,
        sequence: CommitSequence,
    ) -> Result<Option<StoredCommitRecordV1>, StorageError> {
        commit_at_access(self, sequence)
    }

    fn capability(
        &self,
        database_id: DatabaseId,
        capability_id: CapabilityId,
    ) -> Result<Option<StoredCapabilityRecordV1>, StorageError> {
        // Capabilities are never journaled: the captured checkpoint root is
        // their current state for every variant.
        let capabilities = self.open_table(CAPABILITIES).map_err(table_error)?;
        let lookups = self.open_table(CAPABILITY_TOKENS).map_err(table_error)?;
        crate::administration::capability_from_tables(
            &capabilities,
            &lookups,
            database_id,
            capability_id,
        )
    }

    fn serves_hydration_catalog(
        &self,
        hash: riffdb_types::ContractBundleHash,
        version: riffdb_types::ContractVersion,
    ) -> Result<bool, StorageError> {
        serves_hydration_catalog_from_tables(
            &self
                .open_table(crate::layout::CATALOG_ACTIVE)
                .map_err(table_error)?,
            &self
                .open_table(crate::layout::CONTRACT_WRITE_RETIREMENTS)
                .map_err(table_error)?,
            hash,
            version,
        )
    }
}

fn serves_hydration_catalog_from_tables(
    active_table: &impl ReadableTable<&'static [u8], &'static [u8]>,
    retirements: &impl ReadableTable<&'static [u8], &'static [u8]>,
    hash: riffdb_types::ContractBundleHash,
    version: riffdb_types::ContractVersion,
) -> Result<bool, StorageError> {
    let Some(active) = active_table
        .get(crate::layout::CATALOG_ACTIVE_KEY.as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(false);
    };
    let pointer = crate::codec::decode_active_catalog_pointer_v1(active.value())?
        .into_parts()
        .0;
    if pointer.bundle_hash() != hash || version > pointer.contract_version() {
        return Ok(false);
    }
    let floor =
        crate::administration::read_serving_floor_from_table(retirements, pointer.lineage())?;
    Ok(floor.is_none_or(|(first, _)| first <= version))
}

fn byte_table(
    table: JournalTable,
) -> Result<redb::TableDefinition<'static, &'static [u8], &'static [u8]>, StorageError> {
    crate::journal::byte_table_definition(table)
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
}

impl ConsumerView for OperationalWriteTransaction {
    fn point(&self, table: JournalTable, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.read_command_value(table, key)
            .map_err(crate::store::journal_io_error)
    }

    fn range(
        &self,
        table: JournalTable,
        start: &[u8],
        end: Option<&[u8]>,
        max_rows: usize,
    ) -> Result<Vec<ViewRow>, StorageError> {
        let table = self.open_table(byte_table(table)?).map_err(table_error)?;
        table
            .range((
                std::ops::Bound::Included(start),
                end.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded),
            ))
            .map_err(precommit_storage_error)?
            .take(max_rows)
            .map(|row| {
                row.map(|(key, value)| (key.value().to_vec(), value.value().to_vec()))
                    .map_err(precommit_storage_error)
            })
            .collect()
    }

    fn command_member(
        &self,
        sequence: CommitSequence,
    ) -> Result<Option<CommandAuthorityMember>, StorageError> {
        let commits = self.open_table(COMMITS).map_err(table_error)?;
        let events = self.open_table(EVENTS).map_err(table_error)?;
        command_member_at(&commits, &events, sequence)
    }

    fn commit(
        &self,
        sequence: CommitSequence,
    ) -> Result<Option<StoredCommitRecordV1>, StorageError> {
        let commits = self.open_table(COMMITS).map_err(table_error)?;
        let events = self.open_table(EVENTS).map_err(table_error)?;
        commit_at(&commits, &events, sequence)
    }

    fn capability(
        &self,
        database_id: DatabaseId,
        capability_id: CapabilityId,
    ) -> Result<Option<StoredCapabilityRecordV1>, StorageError> {
        let capabilities = self.open_table(CAPABILITIES).map_err(table_error)?;
        let lookups = self.open_table(CAPABILITY_TOKENS).map_err(table_error)?;
        crate::administration::capability_from_tables(
            &capabilities,
            &lookups,
            database_id,
            capability_id,
        )
    }

    fn serves_hydration_catalog(
        &self,
        hash: riffdb_types::ContractBundleHash,
        version: riffdb_types::ContractVersion,
    ) -> Result<bool, StorageError> {
        serves_hydration_catalog_from_tables(
            &self
                .open_table(crate::layout::CATALOG_ACTIVE)
                .map_err(table_error)?,
            &self
                .open_table(crate::layout::CONTRACT_WRITE_RETIREMENTS)
                .map_err(table_error)?,
            hash,
            version,
        )
    }
}

/// One event-consumer transition write.
pub(crate) struct ConsumerWrite {
    access: RedbWriteAccess,
    /// The composite view a journaled write sequences against; `None` for
    /// the Hardened direct transaction.
    sequenced: Option<RedbReadAccess>,
}

impl ConsumerWrite {
    pub(crate) fn begin(ports: &RedbOperationalPorts) -> Result<Self, StorageError> {
        ports.refuse_transition_on_follower()?;
        if ports.standard_writer_journal_enabled() {
            // Under Standard there is no direct fallback: a fenced store
            // refuses the transition with the fence's cause (`ADR-0420`
            // decision 8), a not yet open journal `Unavailable`.
            let access = ports.begin_deferred_service_audit_write()?;
            let sequenced = access.sequenced_view()?;
            Ok(Self {
                access,
                sequenced: Some(sequenced),
            })
        } else {
            Ok(Self {
                access: ports.begin_attributed_write(
                    riffdb_storage_api::ChangelogAttributionV3::EventConsumerTransition,
                )?,
                sequenced: None,
            })
        }
    }

    pub(crate) fn begin_within(
        ports: &RedbOperationalPorts,
        wait: &WriteAdmissionWait,
    ) -> Result<Self, StorageError> {
        ports.refuse_transition_on_follower()?;
        if ports.standard_writer_journal_enabled() {
            let access = ports.begin_deferred_service_audit_write_within(wait)?;
            let sequenced = access.sequenced_view()?;
            Ok(Self {
                access,
                sequenced: Some(sequenced),
            })
        } else {
            Ok(Self {
                access: ports.begin_attributed_write(
                    riffdb_storage_api::ChangelogAttributionV3::EventConsumerTransition,
                )?,
                sequenced: None,
            })
        }
    }

    /// The state this transition evaluates against.
    pub(crate) fn view(&self) -> Result<&dyn ConsumerView, StorageError> {
        match &self.sequenced {
            Some(view) => Ok(view),
            None => Ok(self.access.transaction()?),
        }
    }

    /// Discards this write; nothing is staged in the journal or redb.
    pub(crate) fn abort(self) -> Result<(), StorageError> {
        self.access.abort()
    }

    /// Replaces `current` by `replacement` as one net change: the consumer
    /// row, and only the delivery rows that differ.
    pub(crate) fn replace(
        &self,
        current: Option<&EventConsumerSnapshotV1>,
        replacement: &EventConsumerSnapshotV1,
    ) -> Result<(), StorageError> {
        let identity = replacement.consumer().identity().identity_hash();
        if current.is_some_and(|current| current.consumer().identity().identity_hash() != identity)
        {
            return Err(corrupt());
        }
        if current.is_none() && self.consumer_count()? >= MAX_EVENT_CONSUMERS {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        let consumer_key = encode_event_consumer_key(identity).to_vec();
        let consumer_value = crate::codec::encode_event_consumer_v1(replacement.consumer())?;
        let prior = self.prior(JournalTable::EventConsumers, &consumer_key)?;
        if prior.is_some() != current.is_some() {
            return Err(corrupt());
        }
        self.access.put_proven_command_value(
            JournalTable::EventConsumers,
            consumer_key,
            prior,
            consumer_value,
        )?;
        let current_rows = current
            .map_or(&[][..], EventConsumerSnapshotV1::deliveries)
            .iter()
            .map(|row| (row.event_id(), row))
            .collect::<BTreeMap<_, _>>();
        let replacement_rows = replacement
            .deliveries()
            .iter()
            .map(|row| (row.event_id(), row))
            .collect::<BTreeMap<_, _>>();
        for (event_id, delivery) in &replacement_rows {
            let existing = current_rows.get(event_id);
            if existing == Some(delivery) {
                continue;
            }
            let key = encode_event_consumer_delivery_key(identity, *event_id).to_vec();
            let prior = self.prior(JournalTable::EventConsumerDeliveries, &key)?;
            if prior.is_some() != existing.is_some() {
                return Err(corrupt());
            }
            self.access.put_proven_command_value(
                JournalTable::EventConsumerDeliveries,
                key,
                prior,
                crate::codec::encode_event_consumer_delivery_v1(delivery)?,
            )?;
        }
        for event_id in current_rows.keys() {
            if !replacement_rows.contains_key(event_id) {
                self.delete_delivery(identity, *event_id)?;
            }
        }
        Ok(())
    }

    /// Removes the consumer row and every delivery row of `current`.
    pub(crate) fn remove(
        &self,
        current: Option<&EventConsumerSnapshotV1>,
        identity: EventConsumerIdentityHash,
    ) -> Result<(), StorageError> {
        let current = current.ok_or_else(corrupt)?;
        let consumer_key = encode_event_consumer_key(identity).to_vec();
        let prior = self
            .prior(JournalTable::EventConsumers, &consumer_key)?
            .ok_or_else(corrupt)?;
        self.access.delete_proven_command_value(
            JournalTable::EventConsumers,
            consumer_key,
            prior,
        )?;
        for row in current.deliveries() {
            self.delete_delivery(identity, row.event_id())?;
        }
        Ok(())
    }

    fn delete_delivery(
        &self,
        identity: EventConsumerIdentityHash,
        event_id: riffdb_types::EventId,
    ) -> Result<(), StorageError> {
        let key = encode_event_consumer_delivery_key(identity, event_id).to_vec();
        let prior = self
            .prior(JournalTable::EventConsumerDeliveries, &key)?
            .ok_or_else(corrupt)?;
        self.access
            .delete_proven_command_value(JournalTable::EventConsumerDeliveries, key, prior)
    }

    /// The exact stored bytes a mutation of `key` replaces.
    fn prior(&self, table: JournalTable, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        if self.sequenced.is_some() {
            self.access.read_command_value(table, key)
        } else {
            self.access.transaction()?.point(table, key)
        }
    }

    fn consumer_count(&self) -> Result<usize, StorageError> {
        Ok(self
            .view()?
            .range(
                JournalTable::EventConsumers,
                &[],
                None,
                MAX_EVENT_CONSUMERS.saturating_add(1),
            )?
            .len())
    }

    /// Commits the staged net change, returning once it is durable and
    /// visible: as one journal frame under Standard, by the direct
    /// transaction under Hardened.
    pub(crate) fn commit(self, label: TransitionLabel) -> Result<(), StorageError> {
        if self.sequenced.is_some() {
            self.access
                .submit_journaled_transition(JournaledTransition::EventConsumer(label))
        } else {
            self.access
                .commit_for(RedbTestOperation::EventConsumerTransition)
        }
    }

    /// Validates the closed `AcknowledgeEventStream` audit pair against
    /// `identity`, checks `request_id` vacancy under the writer lease, and
    /// allocates the pair's two consecutive administration sequences.
    pub(crate) fn prepare_fused_acknowledgement_audits(
        &self,
        identity: &EventConsumerIdentityV1,
        started: &ServiceAuditAppendIntentV1,
        succeeded: &ServiceAuditAppendIntentV1,
    ) -> Result<PreparedFusedAcknowledgementAudits, StorageError> {
        if started.operation() != ServiceOperationV1::AcknowledgeEventStream
            || succeeded.operation() != ServiceOperationV1::AcknowledgeEventStream
            || started.phase() != ServiceAuditPhaseV1::Started
            || succeeded.phase() != ServiceAuditPhaseV1::Succeeded
            || started.principal().is_none()
            || started.link() != ServiceAuditLinkV1::None
            || succeeded.link() != ServiceAuditLinkV1::None
            || started.request_id() != succeeded.request_id()
            || started.principal() != succeeded.principal()
            || started.ingress() != succeeded.ingress()
            || started.targets() != succeeded.targets()
            || started.approval_id() != succeeded.approval_id()
            || started.timestamp() > succeeded.timestamp()
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let expected_target_hash = event_consumer_identity_hash(
            identity.database_id(),
            identity.reactive_module_hash(),
            identity.operation_name(),
            identity.parameter_hash(),
            identity.consumer_name(),
        );
        let target_matches = match started.targets().as_slice() {
            [
                ServiceAuditTargetV1::EventConsumer {
                    lineage: _,
                    module_hash,
                    operation_name,
                    consumer_identity_hash,
                },
            ] => {
                *module_hash == identity.reactive_module_hash()
                    && operation_name == identity.operation_name()
                    && *consumer_identity_hash == expected_target_hash
            }
            _ => false,
        };
        if !target_matches {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }

        let distinct = BTreeSet::from([started.request_id()]);
        let sequences = self.access.service_audit_sequences_for(&distinct)?;
        if sequences
            .get(&started.request_id())
            .is_some_and(|existing| !existing.is_empty())
        {
            return Err(storage_error(StorageErrorKind::RequestConflict));
        }

        let allocator = crate::administration::validate_administration_tail(&self.access)?;
        let (assigned, next_allocator) = crate::administration::allocate_sequences(allocator, 2)?;
        if assigned.len() != 2 {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        Ok(PreparedFusedAcknowledgementAudits {
            prior_allocator: allocator,
            next_allocator,
            started: StoredServiceAuditRecordV1::from_intent(assigned[0], started),
            succeeded: StoredServiceAuditRecordV1::from_intent(assigned[1], succeeded),
        })
    }

    pub(crate) fn stage_fused_started_audit(
        &self,
        audits: &PreparedFusedAcknowledgementAudits,
    ) -> Result<(), StorageError> {
        stage_one_audit_and_index(&self.access, &audits.started)
    }

    pub(crate) fn stage_fused_succeeded_audit_and_allocator(
        &self,
        audits: &PreparedFusedAcknowledgementAudits,
    ) -> Result<(), StorageError> {
        stage_one_audit_and_index(&self.access, &audits.succeeded)?;
        stage_admin_allocator_advance(&self.access, audits.prior_allocator, audits.next_allocator)
    }

    /// Commits a fused acknowledgement frame holding `Started`, the consumer
    /// transition, and `Succeeded` (`ADR-0421` decision 5).
    pub(crate) fn commit_fused_acknowledgement(
        self,
        label: TransitionLabel,
        audits: PreparedFusedAcknowledgementAudits,
    ) -> Result<(), StorageError> {
        if self.sequenced.is_some() {
            self.access.submit_journaled_transition_with_audits(
                vec![
                    ServiceAuditAppendResult::Appended(audits.started),
                    ServiceAuditAppendResult::Appended(audits.succeeded),
                ],
                JournaledTransition::EventConsumer(label),
            )
        } else {
            self.access
                .commit_for(RedbTestOperation::EventConsumerTransition)
        }
    }

    /// Commits the fused `Started` and `Succeeded` audit pair alone when an
    /// acknowledgement request changes no consumer row (`ADR-0421` decision 5):
    /// one journaled `ServiceAudit` frame under Standard, one direct service
    /// audit transaction under Hardened.
    pub(crate) fn commit_audit_pair_only(
        self,
        ports: &mut RedbOperationalPorts,
        started_intent: &ServiceAuditAppendIntentV1,
        succeeded_intent: &ServiceAuditAppendIntentV1,
        audits: PreparedFusedAcknowledgementAudits,
    ) -> Result<(), StorageError> {
        if self.sequenced.is_some() {
            stage_audit_row(&self.access, &audits.started)?;
            stage_audit_row(&self.access, &audits.succeeded)?;
            stage_audit_index_row(&self.access, &audits.started)?;
            stage_audit_index_row(&self.access, &audits.succeeded)?;
            stage_admin_allocator_advance(
                &self.access,
                audits.prior_allocator,
                audits.next_allocator,
            )?;
            let fence = self.access.submit_service_audit(vec![
                ServiceAuditAppendResult::Appended(audits.started),
                ServiceAuditAppendResult::Appended(audits.succeeded),
            ])?;
            let _ = Box::new(fence).wait()?;
            Ok(())
        } else {
            self.access.abort()?;
            match ports.append_service_audit_fused_pair(started_intent, succeeded_intent)? {
                ServiceAuditAppendResult::Appended(_) => Ok(()),
                ServiceAuditAppendResult::PhaseConflict
                | ServiceAuditAppendResult::MatchingStart => {
                    Err(storage_error(StorageErrorKind::RequestConflict))
                }
            }
        }
    }
}

pub(crate) struct PreparedFusedAcknowledgementAudits {
    prior_allocator: AdministrationSequenceAllocator,
    next_allocator: AdministrationSequenceAllocator,
    started: StoredServiceAuditRecordV1,
    succeeded: StoredServiceAuditRecordV1,
}

fn stage_one_audit_and_index(
    access: &RedbWriteAccess,
    record: &StoredServiceAuditRecordV1,
) -> Result<(), StorageError> {
    stage_audit_row(access, record)?;
    stage_audit_index_row(access, record)
}

fn stage_audit_row(
    access: &RedbWriteAccess,
    record: &StoredServiceAuditRecordV1,
) -> Result<(), StorageError> {
    let encoded = crate::codec::encode_administration_audit_record_v1(
        &StoredAdministrationAuditRecordV1::Service(record.clone()),
    )?;
    let key = encode_audit_key(record.administration_sequence());
    if access
        .put_command_value(
            JournalTable::Audit,
            key.to_vec(),
            encoded.as_bytes().to_vec(),
        )?
        .is_some()
    {
        return Err(corrupt());
    }
    Ok(())
}

fn stage_audit_index_row(
    access: &RedbWriteAccess,
    record: &StoredServiceAuditRecordV1,
) -> Result<(), StorageError> {
    let key = encode_audit_by_request_key(record.request_id(), record.administration_sequence());
    let value = crate::codec::encode_service_audit_request_index_v1(
        StoredServiceAuditRequestIndexV1::new(
            record.request_id(),
            record.administration_sequence(),
        ),
    )?;
    if access
        .put_command_value(
            JournalTable::AuditByRequest,
            key.to_vec(),
            value.as_bytes().to_vec(),
        )?
        .is_some()
    {
        return Err(corrupt());
    }
    Ok(())
}

fn stage_admin_allocator_advance(
    access: &RedbWriteAccess,
    prior_allocator: AdministrationSequenceAllocator,
    next_allocator: AdministrationSequenceAllocator,
) -> Result<(), StorageError> {
    let prior_encoded = crate::codec::encode_administration_sequence_allocator_v1(prior_allocator)?;
    let next_encoded = crate::codec::encode_administration_sequence_allocator_v1(next_allocator)?;
    let observed = access.put_command_value(
        JournalTable::Meta,
        META_ADMINISTRATION_SEQUENCE.as_bytes().to_vec(),
        next_encoded.as_bytes().to_vec(),
    )?;
    if observed.as_deref() != Some(prior_encoded.as_bytes()) {
        return Err(corrupt());
    }
    Ok(())
}

fn corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}
