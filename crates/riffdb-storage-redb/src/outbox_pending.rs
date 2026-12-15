//! ADR-0420 Amendment 1: the durable pending-outbox index.
//!
//! `OUTBOX_PENDING` holds one row per undelivered event. Its key is a closed
//! state byte (1 pending: no status row or `Pending`; 2 `Delivering`; 3
//! `DeadLetter`) followed by the event's exact `OUTBOX` key; its value is one
//! version byte. A `Delivered` event has no row. Rows are a pure function of
//! materialized rows, written in every transaction that materializes a command
//! segment, an outbox intent or an `OUTBOX_STATUS` put; no frame or receipt
//! carries one, except a retention prune's checked deletes. Enumeration reads
//! ranges of the reader's own composite view, proportional to the backlog.

use redb::{ReadableTable, Table, WriteTransaction};
use riffdb_storage_api::{OutboxDeliveryStateV1, StorageError, StorageErrorKind};
use riffdb_types::EventId;

use crate::journal::JournalTable;
use crate::keys::{decode_event_key, encode_event_key};
use crate::store::RedbReadAccess;

/// No status row, or a `Pending` status.
pub(crate) const STATE_PENDING: u8 = 1;
/// A `Delivering` status.
pub(crate) const STATE_DELIVERING: u8 = 2;
/// A `DeadLetter` status: still undelivered until an operator redrives it.
pub(crate) const STATE_DEAD_LETTER: u8 = 3;
/// Every state byte, in key order.
pub(crate) const STATES: [u8; 3] = [STATE_PENDING, STATE_DELIVERING, STATE_DEAD_LETTER];
/// The only value: its version byte.
pub(crate) const VALUE: [u8; 1] = [1];
/// Rows read per page while counting a backlog.
const COUNT_PAGE_ROWS: usize = 512;

type PendingTable<'a> = Table<'a, &'static [u8], &'static [u8]>;

const fn corrupt() -> StorageError {
    StorageError::new(StorageErrorKind::CorruptData, None)
}

/// The row key: the state byte, then the exact 12-byte `OUTBOX` key.
pub(crate) fn encode_key(state: u8, event_key: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(event_key.len() + 1);
    key.push(state);
    key.extend_from_slice(event_key);
    key
}

pub(crate) fn encode_arc_key(state: u8, event_key: &[u8]) -> std::sync::Arc<[u8]> {
    if let Some(total) = event_key.len().checked_add(1)
        && total <= 64
    {
        let mut buf = [0_u8; 64];
        buf[0] = state;
        buf[1..total].copy_from_slice(event_key);
        return std::sync::Arc::from(&buf[..total]);
    }
    std::sync::Arc::from(encode_key(state, event_key))
}

pub(crate) fn encode_event(state: u8, event_id: EventId) -> Vec<u8> {
    encode_key(state, &encode_event_key(event_id))
}

/// The state and event a row key names. Any other shape is corruption.
pub(crate) fn decode_key(key: &[u8]) -> Result<(u8, EventId), StorageError> {
    let (state, event_key) = key.split_first().ok_or_else(corrupt)?;
    if !STATES.contains(state) {
        return Err(corrupt());
    }
    let event_id = decode_event_key(event_key).map_err(|_| corrupt())?;
    Ok((*state, event_id))
}

/// Checks the one admitted value.
pub(crate) fn decode_value(value: &[u8]) -> Result<(), StorageError> {
    if value == VALUE {
        Ok(())
    } else {
        Err(corrupt())
    }
}

/// The state a status row names: `None` for `Delivered`, which has no row.
pub(crate) fn state_of(status: &[u8]) -> Result<Option<u8>, StorageError> {
    let status = crate::codec::decode_outbox_status_v1(status)
        .map_err(|_| corrupt())?
        .into_parts()
        .0;
    Ok(match status.state() {
        OutboxDeliveryStateV1::Pending(_) => Some(STATE_PENDING),
        OutboxDeliveryStateV1::Delivering { .. } => Some(STATE_DELIVERING),
        OutboxDeliveryStateV1::DeadLetter { .. } => Some(STATE_DEAD_LETTER),
        OutboxDeliveryStateV1::Delivered { .. } => None,
    })
}

/// The row the status `transaction` holds for an event names (absence
/// names state 1; `Delivered` names none).
pub(crate) fn state_for_status(status: Option<&[u8]>) -> Result<Option<u8>, StorageError> {
    prior_state(status)
}

/// The row a prior status row (or its absence) names.
pub(crate) fn prior_state(prior: Option<&[u8]>) -> Result<Option<u8>, StorageError> {
    prior.map_or(Ok(Some(STATE_PENDING)), state_of)
}

/// The rows one status put implies: the row to delete, named by its prior
/// (absence names state 1), and the row to put, unless the new status is
/// `Delivered`. A status delete (a prune) implies nothing: the prune names
/// its deletes.
pub(crate) fn status_change(
    prior: Option<&[u8]>,
    next: Option<&[u8]>,
) -> Result<(Option<u8>, Option<u8>), StorageError> {
    let Some(next) = next else {
        return Ok((None, None));
    };
    Ok((prior_state(prior)?, state_of(next)?))
}

/// The state-1 keys of a segment's events, from its derived pending-outbox
/// locator rows (kind 6, keyed by the event's exact `OUTBOX` key).
pub(crate) fn segment_event_keys(rows: &[crate::command_locators::LocatorRow]) -> Vec<Vec<u8>> {
    let kind = crate::command_locators::kind_tag(
        riffdb_storage_api::CommandDerivedIndexKindV1::PendingOutbox,
    );
    rows.iter()
        .filter(|(key, _)| key.first() == Some(&kind))
        .map(|(key, _)| key[1..].to_vec())
        .collect()
}

/// Inserts one row without a pre-read. A prior differing value is corruption;
/// an equal one is the same derivation repeated.
fn insert(table: &mut PendingTable<'_>, key: &[u8]) -> Result<(), StorageError> {
    let prior = table.insert(key, VALUE.as_slice()).map_err(|_| corrupt())?;
    if prior.is_some_and(|prior| prior.value() != VALUE) {
        return Err(corrupt());
    }
    Ok(())
}

/// Removes one row that must hold the derived value.
fn remove_expected(table: &mut PendingTable<'_>, key: &[u8]) -> Result<(), StorageError> {
    let prior = table.remove(key).map_err(|_| corrupt())?;
    if prior.is_none_or(|prior| prior.value() != VALUE) {
        return Err(corrupt());
    }
    Ok(())
}

fn open(transaction: &WriteTransaction) -> Result<PendingTable<'_>, StorageError> {
    transaction
        .open_table(crate::layout::OUTBOX_PENDING)
        .map_err(|_| corrupt())
}

/// A freshly materialized event (its segment or intent inserted into an
/// absent row) enters state 1.
pub(crate) fn insert_pending(
    transaction: &WriteTransaction,
    event_keys: &[Vec<u8>],
) -> Result<(), StorageError> {
    if event_keys.is_empty() {
        return Ok(());
    }
    let mut table = open(transaction)?;
    for event_key in event_keys {
        insert(&mut table, &encode_key(STATE_PENDING, event_key))?;
    }
    Ok(())
}

/// One materialized status put or delete: deletes the row its prior names and
/// puts the new state's row, unless `Delivered` (decision 3).
pub(crate) fn apply_status_change(
    transaction: &WriteTransaction,
    event_key: &[u8],
    prior: Option<&[u8]>,
    next: Option<&[u8]>,
) -> Result<(), StorageError> {
    let (delete, put) = status_change(prior, next)?;
    if delete.is_none() && put.is_none() {
        return Ok(());
    }
    let mut table = open(transaction)?;
    if let Some(state) = delete {
        remove_expected(&mut table, &encode_key(state, event_key))?;
    }
    if let Some(state) = put {
        insert(&mut table, &encode_key(state, event_key))?;
    }
    Ok(())
}

/// Removes whatever row remains for each event, in any state. A follower's
/// received prune derives its deletes this way, from the removed rows.
pub(crate) fn remove_events(
    transaction: &WriteTransaction,
    event_keys: &[Vec<u8>],
) -> Result<(), StorageError> {
    if event_keys.is_empty() {
        return Ok(());
    }
    let mut table = open(transaction)?;
    for event_key in event_keys {
        for state in STATES {
            if let Some(prior) = table
                .remove(encode_key(state, event_key).as_slice())
                .map_err(|_| corrupt())?
                && prior.value() != VALUE
            {
                return Err(corrupt());
            }
        }
    }
    Ok(())
}

/// A received status row (a follower receipt or bootstrap page). Once
/// `transaction` holds the event's intent (a segment's pending-outbox locator
/// or a standalone `OUTBOX` row), the change is the primary's: the row the
/// prior status names (absence names state 1) must exist and is replaced by
/// the new state's row. A missing or foreign prior row is typed corruption,
/// never repaired. Before the intent is held the status derives nothing; the
/// intent's arrival derives the row from the status then current, so the
/// result does not depend on the order a page delivers statuses and segments.
/// A status delete (a prune) derives nothing: the prune removes its rows.
pub(crate) fn apply_received_status(
    transaction: &WriteTransaction,
    event_key: &[u8],
    prior: Option<&[u8]>,
    next: Option<&[u8]>,
) -> Result<(), StorageError> {
    if next.is_none() {
        return Ok(());
    }
    let intent = {
        let kind = riffdb_storage_api::CommandDerivedIndexKindV1::PendingOutbox;
        let locators = transaction
            .open_table(crate::layout::COMMAND_LOCATORS)
            .map_err(|_| corrupt())?;
        let intents = transaction
            .open_table(crate::layout::OUTBOX)
            .map_err(|_| corrupt())?;
        locators
            .get(crate::command_locators::encode_key(kind, event_key).as_slice())
            .map_err(|_| corrupt())?
            .is_some()
            || intents.get(event_key).map_err(|_| corrupt())?.is_some()
    };
    if !intent {
        return Ok(());
    }
    apply_status_change(transaction, event_key, prior, next)
}

/// Puts each event's row for the status `transaction` holds for it. A
/// follower derives a received segment or intent this way, since a receipt
/// replacing a segment may land after the event's status.
pub(crate) fn insert_from_status(
    transaction: &WriteTransaction,
    event_keys: &[Vec<u8>],
) -> Result<(), StorageError> {
    if event_keys.is_empty() {
        return Ok(());
    }
    let statuses = transaction
        .open_table(crate::layout::OUTBOX_STATUS)
        .map_err(|_| corrupt())?;
    let mut states = Vec::with_capacity(event_keys.len());
    for event_key in event_keys {
        let status = statuses.get(event_key.as_slice()).map_err(|_| corrupt())?;
        states.push(prior_state(status.as_ref().map(|row| row.value()))?);
    }
    drop(statuses);
    let mut table = open(transaction)?;
    for (event_key, state) in event_keys.iter().zip(states) {
        if let Some(state) = state {
            insert(&mut table, &encode_key(state, event_key))?;
        }
    }
    Ok(())
}

/// Removes every row of the events of sequences `[first, last]`, in each
/// state (Hardened and offline retention). Returns the number removed.
pub(crate) fn remove_sequence_range(
    transaction: &WriteTransaction,
    first: u64,
    last: u64,
) -> Result<usize, StorageError> {
    let (Some(first), Some(last)) = (
        riffdb_types::CommitSequence::new(first),
        riffdb_types::CommitSequence::new(last),
    ) else {
        return Err(corrupt());
    };
    let lower = encode_event_key(EventId::new(first, 0));
    let upper = encode_event_key(EventId::new(last, u32::MAX));
    let mut table = open(transaction)?;
    let mut removed = 0;
    for state in STATES {
        let start = encode_key(state, &lower);
        let end = encode_key(state, &upper);
        // One row at a time: nothing buffered grows with the pruned range.
        loop {
            let key = {
                let Some(entry) = table
                    .range(start.as_slice()..=end.as_slice())
                    .map_err(|_| corrupt())?
                    .next()
                else {
                    break;
                };
                let (key, value) = entry.map_err(|_| corrupt())?;
                decode_key(key.value())?;
                decode_value(value.value())?;
                key.value().to_vec()
            };
            remove_expected(&mut table, &key)?;
            removed += 1;
        }
    }
    Ok(removed)
}

/// The decoded key of one read row, checked.
fn row_event(state: u8, key: &[u8], value: &[u8]) -> Result<EventId, StorageError> {
    let (found, event_id) = decode_key(key)?;
    decode_value(value)?;
    if found != state {
        return Err(corrupt());
    }
    Ok(event_id)
}

/// At most `wanted` events of one state after `after`, in event order.
fn state_page(
    access: &RedbReadAccess,
    state: u8,
    after: Option<EventId>,
    wanted: usize,
) -> Result<Vec<EventId>, StorageError> {
    let start = match after {
        Some(after) => {
            let mut start = encode_event(state, after);
            start.push(0);
            start
        }
        None => vec![state],
    };
    let end = [state + 1];
    access
        .read_range(JournalTable::OutboxPending, &start, &end, wanted)?
        .iter()
        .map(|(key, value)| row_event(state, key, value))
        .collect()
}

/// The pending page: state 1 after `after`, at most `limit` events and
/// whether more follow, from `access` alone.
pub(crate) fn pending_page(
    access: &RedbReadAccess,
    after: Option<EventId>,
    limit: usize,
) -> Result<(Vec<EventId>, bool), StorageError> {
    if limit == 0 {
        return Ok((Vec::new(), false));
    }
    let mut events = state_page(access, STATE_PENDING, after, limit.saturating_add(1))?;
    let has_more = events.len() > limit;
    events.truncate(limit);
    Ok((events, has_more))
}

/// The undelivered page: the ordered merge by event of states 1 to 3 after
/// `after`, at most `limit` events and whether more follow.
pub(crate) fn undelivered_page(
    access: &RedbReadAccess,
    after: Option<EventId>,
    limit: usize,
) -> Result<(Vec<EventId>, bool), StorageError> {
    if limit == 0 {
        return Ok((Vec::new(), false));
    }
    let wanted = limit.saturating_add(1);
    let mut events = Vec::new();
    for state in STATES {
        events.extend(state_page(access, state, after, wanted)?);
    }
    events.sort_unstable();
    // An event has exactly one row while it is undelivered.
    if events.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(corrupt());
    }
    let has_more = events.len() > limit;
    events.truncate(limit);
    Ok((events, has_more))
}

/// The number of undelivered events in `access`: a paged count of states 1
/// to 3, proportional to the backlog.
pub(crate) fn undelivered_count(access: &RedbReadAccess) -> Result<u64, StorageError> {
    crate::derivation_evidence::outbox_backlog_count();
    let mut count = 0_u64;
    for state in STATES {
        let end = [state + 1];
        let mut start = vec![state];
        loop {
            let rows =
                access.read_range(JournalTable::OutboxPending, &start, &end, COUNT_PAGE_ROWS)?;
            for (key, value) in &rows {
                row_event(state, key, value)?;
            }
            count = count
                .checked_add(u64::try_from(rows.len()).map_err(|_| corrupt())?)
                .ok_or_else(corrupt)?;
            if rows.len() < COUNT_PAGE_ROWS {
                break;
            }
            let Some((last, _)) = rows.last() else {
                break;
            };
            start = last.to_vec();
            start.push(0);
        }
    }
    Ok(count)
}

/// The greatest event any retained command or standalone intent of `access`
/// published: a reverse range of the pending-outbox locator kind, and of
/// `OUTBOX`.
pub(crate) fn intent_last(access: &RedbReadAccess) -> Result<Option<EventId>, StorageError> {
    let kind = riffdb_storage_api::CommandDerivedIndexKindV1::PendingOutbox;
    let tag = crate::command_locators::kind_tag(kind);
    let derived = access
        .read_range_reverse(JournalTable::CommandLocators, &[tag], &[tag + 1], 1)?
        .into_iter()
        .next()
        .map(|(key, value)| {
            crate::command_locators::decode_value(kind, &value)?;
            decode_event_key(key.get(1..).ok_or_else(corrupt)?).map_err(|_| corrupt())
        })
        .transpose()?;
    let standalone = access
        .read_range_reverse(JournalTable::Outbox, &[], &[u8::MAX; 13], 1)?
        .into_iter()
        .next()
        .map(|(key, _)| decode_event_key(&key).map_err(|_| corrupt()))
        .transpose()?;
    Ok(derived.max(standalone))
}

#[cfg(test)]
#[path = "outbox_pending_tests.rs"]
mod tests;
