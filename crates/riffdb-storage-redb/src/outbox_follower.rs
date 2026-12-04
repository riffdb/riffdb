//! Bounded follower maintenance of the interim outbox membership sets.
//!
//! A follower receipt names every row it changes, so the events whose outbox
//! membership it can change are read from that receipt and from the write
//! view's prior `COMMITS` rows, never from a scan. After the batch applies,
//! each event's absolute membership is read back from the same write view.
use std::collections::BTreeSet;

use redb::{ReadableTable, WriteTransaction};
use riffdb_storage_api::{
    AuthoritativeMutationV3, AuthoritativeNamespaceV1 as N, CommandDerivedIndexKindV1,
    OutboxDeliveryStateV1, StorageError, StorageErrorKind,
};
use riffdb_types::EventId;

use crate::codec::decode_outbox_status_v1;
use crate::keys::{decode_event_key, encode_event_key};
use crate::transient::ObservedOutboxMembership;

fn corrupt() -> StorageError {
    StorageError::new(StorageErrorKind::CorruptData, None)
}

/// Adds the events one receipt may move in or out of outbox membership. Call
/// it before the receipt's mutations apply, so prior segment rows are read.
pub(crate) fn note_receipt_outbox_events(
    write: &WriteTransaction,
    mutations: &[AuthoritativeMutationV3],
    events: &mut BTreeSet<EventId>,
) -> Result<(), StorageError> {
    let commits = write
        .open_table(crate::layout::COMMITS)
        .map_err(|_| corrupt())?;
    for mutation in mutations {
        match mutation.namespace().as_v1() {
            Some(N::Commits) => {
                let prior = commits
                    .get(mutation.key())
                    .map_err(|_| corrupt())?
                    .map(|row| row.value().to_vec());
                for value in [prior.as_deref(), mutation.value()].into_iter().flatten() {
                    let rows = crate::command_locators::commits_value_rows(value)?;
                    for (key, _) in rows.into_iter().flatten() {
                        if crate::command_locators::decode_key_kind(&key)?
                            == CommandDerivedIndexKindV1::PendingOutbox
                        {
                            let exact = key.get(1..).ok_or_else(corrupt)?;
                            events.insert(decode_event_key(exact).map_err(|_| corrupt())?);
                        }
                    }
                }
            }
            Some(N::Outbox | N::OutboxStatus) => {
                events.insert(decode_event_key(mutation.key()).map_err(|_| corrupt())?);
            }
            _ => {}
        }
    }
    Ok(())
}

/// Each noted event's complete membership in the applied write view.
pub(crate) fn observe_outbox_events(
    write: &WriteTransaction,
    events: &BTreeSet<EventId>,
) -> Result<Vec<ObservedOutboxMembership>, StorageError> {
    let locators = write
        .open_table(crate::layout::COMMAND_LOCATORS)
        .map_err(|_| corrupt())?;
    let intents = write
        .open_table(crate::layout::OUTBOX)
        .map_err(|_| corrupt())?;
    let statuses = write
        .open_table(crate::layout::OUTBOX_STATUS)
        .map_err(|_| corrupt())?;
    let mut observed = Vec::with_capacity(events.len());
    for &event_id in events {
        let key = encode_event_key(event_id);
        let derived = crate::command_locators::read_row(
            &locators,
            CommandDerivedIndexKindV1::PendingOutbox,
            key.as_slice(),
        )?
        .is_some();
        let intent = derived
            || intents
                .get(key.as_slice())
                .map_err(|_| corrupt())?
                .is_some();
        let status = statuses
            .get(key.as_slice())
            .map_err(|_| corrupt())?
            .map(|row| decode_outbox_status_v1(row.value()).map(|value| value.into_parts().0))
            .transpose()?;
        if status
            .as_ref()
            .is_some_and(|status| !intent || status.event_id() != event_id)
        {
            return Err(corrupt());
        }
        let pending = intent
            && status
                .as_ref()
                .is_none_or(|status| status.state().is_pending());
        let undelivered = intent
            && status.as_ref().is_none_or(|status| {
                !matches!(status.state(), OutboxDeliveryStateV1::Delivered { .. })
            });
        observed.push(ObservedOutboxMembership {
            event_id,
            intent,
            pending,
            undelivered,
        });
    }
    Ok(observed)
}
