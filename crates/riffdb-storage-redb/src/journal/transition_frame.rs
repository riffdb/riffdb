//! Closed frame shapes for journaled outbox and event-consumer transitions
//! (ADR-0418 decision 2).
//!
//! An outbox frame holds `OutboxStatus` puts on distinct event keys, each
//! decoding to a status for its key's event, in exactly one of two shapes
//! (Amendment 2): one to sixty-four puts of any states, or a combined frame
//! of one to sixty-four puts to `Delivered` followed by one to sixty-four
//! puts to `Delivering`. A consumer frame holds
//! the net change of one consumer identity: one put or delete of its
//! `EventConsumers` row and puts or deletes of only its changed delivery rows.
//! Both hold exactly one changelog allocator assignment and no other table.

use std::collections::BTreeSet;

use riffdb_storage_api::{
    MAX_CONSUMER_DELIVERY_RECORDS, MAX_OUTBOX_CLAIM_GROUP_ENTRIES, OutboxDeliveryStateV1,
};
use riffdb_types::{DatabaseId, EventConsumerIdentityHash};

use super::{JournalFrameKind, JournalMutation, JournalTable};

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

/// Streaming observation of one transition frame's mutations.
#[derive(Debug, Default)]
pub(super) struct TransitionFrameShape {
    outbox_keys: BTreeSet<Box<[u8]>>,
    /// Each outbox put's state class, in frame order.
    outbox_states: Vec<OutboxPutState>,
    consumer: Option<EventConsumerIdentityHash>,
    consumer_rows: usize,
    delivery_keys: BTreeSet<Box<[u8]>>,
    delivery_puts: usize,
    delivery_deletes: usize,
    database_ids: BTreeSet<DatabaseId>,
    allocators: usize,
    /// A mutation outside both closed shapes.
    foreign: bool,
    /// A consumer-table mutation present in the frame: only a consumer
    /// transition frame may carry one.
    consumer_tables: bool,
    outbox_invalid: bool,
    consumer_invalid: bool,
}

impl TransitionFrameShape {
    pub(super) fn observe(&mut self, mutation: &JournalMutation) {
        match mutation.table() {
            JournalTable::OutboxStatus => self.observe_outbox(mutation),
            JournalTable::EventConsumers => {
                self.consumer_tables = true;
                self.observe_consumer(mutation);
            }
            JournalTable::EventConsumerDeliveries => {
                self.consumer_tables = true;
                self.observe_delivery(mutation);
            }
            JournalTable::Meta
                if crate::changelog_v3::journal_allocator_assignment(mutation).is_ok() =>
            {
                self.allocators += 1;
            }
            _ => self.foreign = true,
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

    /// Whether the frame carried a consumer table, which no other kind may.
    pub(super) const fn consumer_tables_present(&self) -> bool {
        self.consumer_tables
    }

    /// Whether the observed mutations form the closed shape of `kind`, whose
    /// header declares `transition_count` transitions for `database_id`.
    pub(super) fn valid(
        &self,
        kind: JournalFrameKind,
        database_id: DatabaseId,
        transition_count: u16,
    ) -> bool {
        if self.foreign || self.allocators != 1 {
            return false;
        }
        match kind {
            JournalFrameKind::OutboxTransition => {
                !self.outbox_invalid
                    && self.consumer.is_none()
                    && self.outbox_keys.len() == self.outbox_states.len()
                    && self.outbox_keys.len() == usize::from(transition_count)
                    && self.outbox_shape_closed()
            }
            JournalFrameKind::EventConsumerTransition => {
                !self.consumer_invalid
                    && self.outbox_keys.is_empty()
                    && transition_count == 1
                    && self.consumer_rows == 1
                    && self.delivery_puts <= MAX_CONSUMER_DELIVERY_RECORDS
                    && self.delivery_deletes <= MAX_CONSUMER_DELIVERY_RECORDS
                    && self.database_ids.iter().all(|id| *id == database_id)
            }
            JournalFrameKind::Command
            | JournalFrameKind::ServiceAudit
            | JournalFrameKind::RetentionPrune
            | JournalFrameKind::SourceReclamation
            | JournalFrameKind::SagaTransition => false,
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
