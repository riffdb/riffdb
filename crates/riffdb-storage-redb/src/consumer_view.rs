//! The state one event-consumer transition reads and writes (`ADR-0418`
//! decisions 1, 3 and 8): the sequenced composite view and a closed journal
//! frame under the Standard profile, the direct Immediate transaction under
//! Hardened. Readers and the safe-point checks use the published composite
//! view in both profiles.

use std::collections::BTreeMap;

use redb::ReadableTable;
use riffdb_storage_api::{
    EventConsumerSnapshotV1, MAX_EVENT_CONSUMERS, StorageError, StorageErrorKind,
    StoredCapabilityRecordV1, StoredCommitRecordV1,
};
use riffdb_types::{CapabilityId, CommitSequence, DatabaseId, EventConsumerIdentityHash};

use crate::command_authority::{
    CommandAuthorityMember, command_member_at, command_member_at_access, commit_at,
    commit_at_access,
};
use crate::error::{precommit_storage_error, storage_error, table_error};
use crate::hooks::RedbTestOperation;
use crate::journal::JournalTable;
use crate::journal::transition_kill::TransitionLabel;
use crate::keys::{encode_event_consumer_delivery_key, encode_event_consumer_key};
use crate::layout::{CAPABILITIES, CAPABILITY_TOKENS, COMMITS, EVENTS};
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

    /// The last row of `table` in `[start, end)`.
    fn last(
        &self,
        table: JournalTable,
        start: &[u8],
        end: &[u8],
    ) -> Result<Option<ViewRow>, StorageError>;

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

    fn last(
        &self,
        table: JournalTable,
        start: &[u8],
        end: &[u8],
    ) -> Result<Option<ViewRow>, StorageError> {
        Ok(self
            .read_range_reverse(table, start, end, 1)?
            .pop()
            .map(|(key, value)| (key.into_vec(), value.into_vec())))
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
            .range::<&[u8]>((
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

    fn last(
        &self,
        table: JournalTable,
        start: &[u8],
        end: &[u8],
    ) -> Result<Option<ViewRow>, StorageError> {
        let table = self.open_table(byte_table(table)?).map_err(table_error)?;
        table
            .range::<&[u8]>(start..end)
            .map_err(precommit_storage_error)?
            .next_back()
            .transpose()
            .map_err(precommit_storage_error)
            .map(|row| row.map(|(key, value)| (key.value().to_vec(), value.value().to_vec())))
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
}

fn corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}
