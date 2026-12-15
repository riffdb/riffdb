//! Closed frame shapes for journaled outbox and event-consumer transitions
//! (`ADR-0418` decision 2, `ADR-0421` decisions 5 and 6).
//!
//! An outbox frame holds `OutboxStatus` puts on distinct event keys, each
//! decoding to a status for its key's event, in exactly one of two shapes
//! (Amendment 2): one to sixty-four puts of any states, or a combined frame
//! of one to sixty-four puts to `Delivered` followed by one to sixty-four
//! puts to `Delivering`.
//!
//! A consumer frame holds the net change of one consumer identity:
//! - unfused (`audit_count == 0`): one put or delete of its `EventConsumers`
//!   row and puts or deletes of only its changed delivery rows, advancing no
//!   administration sequence;
//! - fused batched acknowledgement (`audit_count == 2`, `ADR-0421` decision 5):
//!   the `Started` audit and request-index puts before the consumer transition,
//!   one `EventConsumers` put and 1 to 64 `EventConsumerDeliveries` deletes (no
//!   delivery puts), the `Succeeded` audit and request-index puts after the
//!   consumer transition, and the checked `META_ADMINISTRATION_SEQUENCE`
//!   allocator advance assigning those two consecutive administration sequences.
//!
//! Both kinds hold exactly one changelog allocator assignment and no other table.

use std::collections::BTreeSet;

use riffdb_storage_api::{
    AdministrationSequenceAllocator, EventConsumerIdentityV1, MAX_CONSUMER_BATCH_ITEMS,
    MAX_CONSUMER_DELIVERY_RECORDS, MAX_OUTBOX_CLAIM_GROUP_ENTRIES, OutboxDeliveryStateV1,
    StoredAdministrationAuditRecordV1, StoredServiceAuditRecordV1,
};
use riffdb_types::{
    AdministrationSequence, DatabaseId, EventConsumerIdentityHash, RequestId, ServiceAuditLinkV1,
    ServiceAuditPhaseV1, ServiceAuditTargetV1, ServiceOperationV1, event_consumer_identity_hash,
};
use sha2::{Digest, Sha256};

use super::{JournalFrameKind, JournalMutation, JournalTable};
use crate::layout::META_ADMINISTRATION_SEQUENCE;

/// The most outbox transitions a frame of any states carries: the larger of
/// the claim and success group bounds.
pub(super) const MAX_OUTBOX_FRAME_TRANSITIONS: usize = {
    let claim = MAX_OUTBOX_CLAIM_GROUP_ENTRIES;
    let success = riffdb_storage_api::MAX_OUTBOX_SUCCESS_GROUP_ENTRIES;
    if claim > success { claim } else { success }
};

/// The most successes, and separately the most claims, a combined frame
/// carries (`ADR-0418` Amendment 2).
pub(super) const MAX_OUTBOX_COMBINED_GROUP_ENTRIES: usize = {
    let claim = MAX_OUTBOX_CLAIM_GROUP_ENTRIES;
    let success = riffdb_storage_api::MAX_OUTBOX_SUCCESS_GROUP_ENTRIES;
    if claim < success { claim } else { success }
};

/// The state class of one outbox put, in frame order, for the combined
/// shape.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum OutboxPutState {
    Delivered,
    Delivering,
    Other,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ConsumerMutationPosition {
    BeforeConsumerRows,
    AfterConsumerRows,
}

#[derive(Debug)]
struct ObservedAuditRow {
    record: StoredServiceAuditRecordV1,
    position: ConsumerMutationPosition,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ObservedAuditIndexRow {
    request_id: RequestId,
    sequence: AdministrationSequence,
    position: ConsumerMutationPosition,
}

#[derive(Debug)]
struct ObservedAdminAllocator {
    expected_hash: [u8; 32],
    next: AdministrationSequenceAllocator,
}

/// Streaming observation of one transition frame's mutations.
#[derive(Debug, Default)]
pub(super) struct TransitionFrameShape {
    outbox_keys: BTreeSet<Box<[u8]>>,
    /// Each outbox put's state class, in frame order.
    outbox_states: Vec<OutboxPutState>,
    consumer: Option<EventConsumerIdentityHash>,
    consumer_put_identity: Option<EventConsumerIdentityV1>,
    consumer_rows: usize,
    delivery_keys: BTreeSet<Box<[u8]>>,
    delivery_puts: usize,
    delivery_deletes: usize,
    database_ids: BTreeSet<DatabaseId>,
    allocators: usize,
    audit_rows: Vec<ObservedAuditRow>,
    audit_index_rows: Vec<ObservedAuditIndexRow>,
    admin_allocators: Vec<ObservedAdminAllocator>,
    audit_after_consumer_seen: bool,
    /// A mutation outside both closed shapes.
    foreign: bool,
    /// A consumer-table mutation present in the frame: only a consumer
    /// transition frame may carry one.
    consumer_tables: bool,
    outbox_invalid: bool,
    consumer_invalid: bool,
    audit_invalid: bool,
}

impl TransitionFrameShape {
    pub(super) fn observe(&mut self, mutation: &JournalMutation) {
        match mutation.table() {
            JournalTable::OutboxStatus => self.observe_outbox(mutation),
            JournalTable::EventConsumers => {
                self.consumer_tables = true;
                if self.audit_after_consumer_seen {
                    self.audit_invalid = true;
                }
                self.observe_consumer(mutation);
            }
            JournalTable::EventConsumerDeliveries => {
                self.consumer_tables = true;
                if self.audit_after_consumer_seen {
                    self.audit_invalid = true;
                }
                self.observe_delivery(mutation);
            }
            JournalTable::Audit => self.observe_audit(mutation),
            JournalTable::AuditByRequest => self.observe_audit_by_request(mutation),
            JournalTable::Meta if mutation.key() == META_ADMINISTRATION_SEQUENCE.as_bytes() => {
                self.observe_admin_allocator(mutation);
            }
            JournalTable::Meta
                if crate::changelog_v3::journal_allocator_assignment(mutation).is_ok() =>
            {
                self.allocators += 1;
            }
            _ => self.foreign = true,
        }
    }

    fn current_position(&mut self) -> ConsumerMutationPosition {
        if self.consumer_tables {
            self.audit_after_consumer_seen = true;
            ConsumerMutationPosition::AfterConsumerRows
        } else {
            ConsumerMutationPosition::BeforeConsumerRows
        }
    }

    fn observe_audit(&mut self, mutation: &JournalMutation) {
        let position = self.current_position();
        if self.audit_rows.len() >= 3 || mutation.expected_hash().is_some() {
            self.audit_invalid = true;
            return;
        }
        let Some(value) = mutation.value() else {
            self.audit_invalid = true;
            return;
        };
        let Ok(sequence) = crate::keys::decode_audit_key(mutation.key()) else {
            self.audit_invalid = true;
            return;
        };
        match crate::codec::decode_administration_audit_record_v1(value) {
            Ok(decoded) => match decoded.value() {
                StoredAdministrationAuditRecordV1::Service(record)
                    if record.administration_sequence() == sequence =>
                {
                    self.audit_rows.push(ObservedAuditRow {
                        record: record.clone(),
                        position,
                    });
                }
                _ => self.audit_invalid = true,
            },
            Err(_) => self.audit_invalid = true,
        }
    }

    fn observe_audit_by_request(&mut self, mutation: &JournalMutation) {
        let position = self.current_position();
        if self.audit_index_rows.len() >= 3 || mutation.expected_hash().is_some() {
            self.audit_invalid = true;
            return;
        }
        let Some(value) = mutation.value() else {
            self.audit_invalid = true;
            return;
        };
        let Ok((key_request, key_seq)) = crate::keys::decode_audit_by_request_key(mutation.key())
        else {
            self.audit_invalid = true;
            return;
        };
        match crate::codec::decode_service_audit_request_index_v1(value) {
            Ok(decoded)
                if decoded.value().request_id() == key_request
                    && decoded.value().administration_sequence() == key_seq =>
            {
                self.audit_index_rows.push(ObservedAuditIndexRow {
                    request_id: key_request,
                    sequence: key_seq,
                    position,
                });
            }
            _ => self.audit_invalid = true,
        }
    }

    fn observe_admin_allocator(&mut self, mutation: &JournalMutation) {
        if !self.admin_allocators.is_empty() {
            self.audit_invalid = true;
            return;
        }
        let (Some(expected_hash), Some(value)) = (mutation.expected_hash(), mutation.value())
        else {
            self.audit_invalid = true;
            return;
        };
        match crate::codec::decode_administration_sequence_allocator_v1(value) {
            Ok(decoded) => {
                let next = *decoded.value();
                let canonical_matches =
                    crate::codec::encode_administration_sequence_allocator_v1(next)
                        .is_ok_and(|encoded| encoded.as_bytes() == value);
                if canonical_matches {
                    self.admin_allocators.push(ObservedAdminAllocator {
                        expected_hash,
                        next,
                    });
                } else {
                    self.audit_invalid = true;
                }
            }
            Err(_) => self.audit_invalid = true,
        }
    }

    fn observe_outbox(&mut self, mutation: &JournalMutation) {
        let valid = crate::keys::decode_event_key(mutation.key())
            .ok()
            .zip(mutation.value())
            .and_then(|(event_id, value)| {
                crate::codec::decode_outbox_status_v1(value)
                    .ok()
                    .filter(|status| status.value().event_id() == event_id)
            })
            .map(|status| match status.value().state() {
                OutboxDeliveryStateV1::Delivered { .. } => OutboxPutState::Delivered,
                OutboxDeliveryStateV1::Delivering { .. } => OutboxPutState::Delivering,
                OutboxDeliveryStateV1::Pending(_) | OutboxDeliveryStateV1::DeadLetter { .. } => {
                    OutboxPutState::Other
                }
            });
        // Bounded: past the largest shape the frame is refused anyway.
        if self.outbox_states.len()
            <= MAX_OUTBOX_FRAME_TRANSITIONS + MAX_OUTBOX_COMBINED_GROUP_ENTRIES
        {
            self.outbox_states
                .push(valid.unwrap_or(OutboxPutState::Other));
        }
        let valid = valid.is_some();
        self.outbox_invalid |= !valid || !self.outbox_keys.insert(mutation.key().into());
    }

    fn observe_consumer(&mut self, mutation: &JournalMutation) {
        self.consumer_rows += 1;
        let Ok(identity) = crate::keys::decode_event_consumer_key(mutation.key()) else {
            self.consumer_invalid = true;
            return;
        };
        self.bind_identity(identity);
        if let Some(value) = mutation.value() {
            match crate::codec::decode_event_consumer_v1(value) {
                Ok(consumer) if consumer.value().identity().identity_hash() == identity => {
                    self.database_ids
                        .insert(consumer.value().identity().database_id());
                    self.consumer_put_identity = Some(consumer.value().identity().clone());
                }
                _ => self.consumer_invalid = true,
            }
        }
    }

    fn observe_delivery(&mut self, mutation: &JournalMutation) {
        let Ok((identity, event_id)) =
            crate::keys::decode_event_consumer_delivery_key(mutation.key())
        else {
            self.consumer_invalid = true;
            return;
        };
        self.bind_identity(identity);
        self.consumer_invalid |= !self.delivery_keys.insert(mutation.key().into());
        match mutation.value() {
            Some(value) => {
                self.delivery_puts += 1;
                let matches =
                    crate::codec::decode_event_consumer_delivery_v1(value).is_ok_and(|delivery| {
                        delivery.value().consumer_identity_hash() == identity
                            && delivery.value().event_id() == event_id
                    });
                self.consumer_invalid |= !matches;
            }
            None => self.delivery_deletes += 1,
        }
    }

    fn bind_identity(&mut self, identity: EventConsumerIdentityHash) {
        match self.consumer {
            None => self.consumer = Some(identity),
            Some(bound) => self.consumer_invalid |= bound != identity,
        }
    }

    /// Whether the outbox puts form one of the two closed shapes: one to
    /// sixty-four of any states, or one to sixty-four `Delivered` followed by
    /// one to sixty-four `Delivering` (`ADR-0418` Amendment 2).
    fn outbox_shape_closed(&self) -> bool {
        let puts = self.outbox_states.len();
        if (1..=MAX_OUTBOX_FRAME_TRANSITIONS).contains(&puts) {
            return true;
        }
        let successes = self
            .outbox_states
            .iter()
            .take_while(|state| **state == OutboxPutState::Delivered)
            .count();
        let claims = &self.outbox_states[successes..];
        (1..=MAX_OUTBOX_COMBINED_GROUP_ENTRIES).contains(&successes)
            && (1..=MAX_OUTBOX_COMBINED_GROUP_ENTRIES).contains(&claims.len())
            && claims
                .iter()
                .all(|state| *state == OutboxPutState::Delivering)
    }

    fn no_audit_mutations(&self) -> bool {
        !self.audit_invalid
            && self.audit_rows.is_empty()
            && self.audit_index_rows.is_empty()
            && self.admin_allocators.is_empty()
    }

    fn fused_acknowledgement_audit_valid(
        &self,
        predecessor_administration_sequence: Option<AdministrationSequence>,
        covered_administration_sequence: Option<AdministrationSequence>,
    ) -> bool {
        if self.audit_invalid
            || self.audit_rows.len() != 2
            || self.audit_index_rows.len() != 2
            || self.admin_allocators.len() != 1
        {
            return false;
        }
        let Some(consumer_identity) = self.consumer_put_identity.as_ref() else {
            return false;
        };
        if self.delivery_puts != 0
            || !(1..=MAX_CONSUMER_BATCH_ITEMS).contains(&self.delivery_deletes)
        {
            return false;
        }
        let Some(seq_1) = (match predecessor_administration_sequence {
            None => Some(AdministrationSequence::first()),
            Some(prior) => prior.checked_next(),
        }) else {
            return false;
        };
        let Some(seq_2) = seq_1.checked_next() else {
            return false;
        };
        if covered_administration_sequence != Some(seq_2) {
            return false;
        }

        let first = &self.audit_rows[0];
        let second = &self.audit_rows[1];
        if first.position != ConsumerMutationPosition::BeforeConsumerRows
            || second.position != ConsumerMutationPosition::AfterConsumerRows
        {
            return false;
        }
        let started = &first.record;
        let succeeded = &second.record;
        if started.administration_sequence() != seq_1
            || succeeded.administration_sequence() != seq_2
            || started.operation() != ServiceOperationV1::AcknowledgeEventStream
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
            return false;
        }

        let expected_audit_target_hash = event_consumer_identity_hash(
            consumer_identity.database_id(),
            consumer_identity.reactive_module_hash(),
            consumer_identity.operation_name(),
            consumer_identity.parameter_hash(),
            consumer_identity.consumer_name(),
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
                *module_hash == consumer_identity.reactive_module_hash()
                    && operation_name == consumer_identity.operation_name()
                    && *consumer_identity_hash == expected_audit_target_hash
            }
            _ => false,
        };
        if !target_matches {
            return false;
        }

        if self.audit_index_rows[0]
            != (ObservedAuditIndexRow {
                request_id: started.request_id(),
                sequence: seq_1,
                position: ConsumerMutationPosition::BeforeConsumerRows,
            })
            || self.audit_index_rows[1]
                != (ObservedAuditIndexRow {
                    request_id: succeeded.request_id(),
                    sequence: seq_2,
                    position: ConsumerMutationPosition::AfterConsumerRows,
                })
        {
            return false;
        }

        let expected_before = AdministrationSequenceAllocator::Next(seq_1);
        let Ok(encoded_before) =
            crate::codec::encode_administration_sequence_allocator_v1(expected_before)
        else {
            return false;
        };
        let expected_before_hash: [u8; 32] = Sha256::digest(encoded_before.as_bytes()).into();
        let expected_next = match seq_2.checked_next() {
            Some(after) => AdministrationSequenceAllocator::Next(after),
            None => AdministrationSequenceAllocator::Exhausted,
        };
        let allocator = &self.admin_allocators[0];
        allocator.expected_hash == expected_before_hash && allocator.next == expected_next
    }

    /// Whether the frame carried a consumer table, which no other kind may.
    pub(super) const fn consumer_tables_present(&self) -> bool {
        self.consumer_tables
    }

    /// Whether the observed mutations form the closed shape of `kind`, whose
    /// header declares `transition_count` transitions and `audit_count`
    /// audits for `database_id`.
    pub(super) fn valid(
        &self,
        kind: JournalFrameKind,
        database_id: DatabaseId,
        transition_count: u16,
        predecessor_administration_sequence: Option<AdministrationSequence>,
        covered_administration_sequence: Option<AdministrationSequence>,
        audit_count: u16,
    ) -> bool {
        if self.foreign || self.allocators != 1 {
            return false;
        }
        match kind {
            JournalFrameKind::OutboxTransition => {
                audit_count == 0
                    && self.no_audit_mutations()
                    && !self.outbox_invalid
                    && self.consumer.is_none()
                    && self.outbox_keys.len() == self.outbox_states.len()
                    && self.outbox_keys.len() == usize::from(transition_count)
                    && self.outbox_shape_closed()
            }
            JournalFrameKind::EventConsumerTransition => {
                let base_valid = !self.consumer_invalid
                    && self.outbox_keys.is_empty()
                    && transition_count == 1
                    && self.consumer_rows == 1
                    && self.delivery_puts <= MAX_CONSUMER_DELIVERY_RECORDS
                    && self.delivery_deletes <= MAX_CONSUMER_DELIVERY_RECORDS
                    && self.database_ids.iter().all(|id| *id == database_id);
                if !base_valid {
                    return false;
                }
                match audit_count {
                    0 => {
                        predecessor_administration_sequence == covered_administration_sequence
                            && self.no_audit_mutations()
                    }
                    2 => self.fused_acknowledgement_audit_valid(
                        predecessor_administration_sequence,
                        covered_administration_sequence,
                    ),
                    _ => false,
                }
            }
            JournalFrameKind::Command
            | JournalFrameKind::ServiceAudit
            | JournalFrameKind::RetentionPrune
            | JournalFrameKind::SourceReclamation
            | JournalFrameKind::SagaTransition
            | JournalFrameKind::ReceivedReceipts => false,
        }
    }
}

/// Whether `table` may appear only in a transition frame of version 7.
pub(super) const fn is_consumer_table(table: JournalTable) -> bool {
    matches!(
        table,
        JournalTable::EventConsumers | JournalTable::EventConsumerDeliveries
    )
}

#[cfg(test)]
#[path = "transition_frame_tests.rs"]
mod tests;
