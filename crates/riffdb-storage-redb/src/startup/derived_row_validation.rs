//! ADR-0420 decision 9 and Amendment 1 item 5: complete validation and the
//! scrub verify the engine-derived `COMMAND_LOCATORS` and `OUTBOX_PENDING`
//! rows against their sources in the same pinned snapshot, never repairing
//! them. A retained segment lacking a derived row is `MissingCrossLink`; a
//! row whose value or state differs from its source is `CrossLinkMismatch`.
//! When the walk covers the whole of `COMMITS`, `OUTBOX` and `OUTBOX_STATUS`
//! (no checkpoint skip), the derived tables' lengths must equal the rows the
//! walk proved, so no row may name a missing segment or event.

use redb::{ReadTransaction, ReadableTableMetadata};
use riffdb_storage_api::{StorageError, StructuralFindingCode};

use crate::error::{precommit_storage_error, table_error};
use crate::layout::{COMMAND_LOCATORS, OUTBOX_PENDING, OUTBOX_STATUS};

/// Rows the walk has proved present, for the length comparison.
#[derive(Debug, Default)]
pub(super) struct DerivedRowTally {
    locator_rows: u64,
    pending_rows: u64,
}

/// Verifies one `COMMITS` value's derived rows: every locator row of its
/// segment, and for each of its events the one `OUTBOX_PENDING` row its
/// status names (none once delivered).
pub(super) fn check_commits_row(
    transaction: &ReadTransaction,
    value: &[u8],
    tally: &mut DerivedRowTally,
) -> Result<Option<StructuralFindingCode>, StorageError> {
    let Some(rows) = crate::command_locators::commits_value_rows(value)? else {
        return Ok(None);
    };
    let locators = transaction
        .open_table(COMMAND_LOCATORS)
        .map_err(table_error)?;
    for (key, expected) in &rows {
        match locators
            .get(key.as_slice())
            .map_err(precommit_storage_error)?
        {
            None => return Ok(Some(StructuralFindingCode::MissingCrossLink)),
            Some(stored) if stored.value() != expected.as_slice() => {
                return Ok(Some(StructuralFindingCode::CrossLinkMismatch));
            }
            Some(_) => {}
        }
    }
    tally.locator_rows = tally
        .locator_rows
        .saturating_add(u64::try_from(rows.len()).unwrap_or(u64::MAX));
    for event_key in crate::outbox_pending::segment_event_keys(&rows) {
        if let Some(code) = check_event(transaction, &event_key, tally)? {
            return Ok(Some(code));
        }
    }
    Ok(None)
}

/// Verifies the `OUTBOX_PENDING` row of one standalone `OUTBOX` intent.
pub(super) fn check_outbox_row(
    transaction: &ReadTransaction,
    event_key: &[u8],
    tally: &mut DerivedRowTally,
) -> Result<Option<StructuralFindingCode>, StorageError> {
    check_event(transaction, event_key, tally)
}

/// Exactly the row the event's status names exists, in no other state.
fn check_event(
    transaction: &ReadTransaction,
    event_key: &[u8],
    tally: &mut DerivedRowTally,
) -> Result<Option<StructuralFindingCode>, StorageError> {
    let statuses = transaction.open_table(OUTBOX_STATUS).map_err(table_error)?;
    let pending = transaction
        .open_table(OUTBOX_PENDING)
        .map_err(table_error)?;
    let expected = match statuses.get(event_key).map_err(precommit_storage_error)? {
        // No status row is pending (SPEC 8.6).
        None => Some(crate::outbox_pending::STATE_PENDING),
        // A malformed status is the status phase's finding, in its own
        // scope, not this one's: the state its row should name is unknown.
        // The event still has at most one row, and the rows it has are
        // proved here, so the table-length check does not report the
        // status defect a second time as a derived-row mismatch.
        Some(status) => match crate::outbox_pending::state_of(status.value()) {
            Ok(state) => state,
            Err(_) => {
                let mut present = 0_u64;
                for state in crate::outbox_pending::STATES {
                    let key = crate::outbox_pending::encode_key(state, event_key);
                    if let Some(row) = pending
                        .get(key.as_slice())
                        .map_err(precommit_storage_error)?
                    {
                        if crate::outbox_pending::decode_value(row.value()).is_err() {
                            return Ok(Some(StructuralFindingCode::CrossLinkMismatch));
                        }
                        present = present.saturating_add(1);
                    }
                }
                if present > 1 {
                    return Ok(Some(StructuralFindingCode::CrossLinkMismatch));
                }
                tally.pending_rows = tally.pending_rows.saturating_add(present);
                return Ok(None);
            }
        },
    };
    for state in crate::outbox_pending::STATES {
        let key = crate::outbox_pending::encode_key(state, event_key);
        let row = pending
            .get(key.as_slice())
            .map_err(precommit_storage_error)?;
        match (row, Some(state) == expected) {
            (None, true) => return Ok(Some(StructuralFindingCode::MissingCrossLink)),
            (Some(row), true) if crate::outbox_pending::decode_value(row.value()).is_err() => {
                return Ok(Some(StructuralFindingCode::CrossLinkMismatch));
            }
            (Some(_), false) => return Ok(Some(StructuralFindingCode::CrossLinkMismatch)),
            _ => {}
        }
    }
    if expected.is_some() {
        tally.pending_rows = tally.pending_rows.saturating_add(1);
    }
    Ok(None)
}

/// After a whole `COMMITS` walk: the locator table holds exactly the rows
/// the walk proved, so none names a missing segment.
pub(super) fn check_locator_table_length(
    transaction: &ReadTransaction,
    tally: &DerivedRowTally,
) -> Result<Option<StructuralFindingCode>, StorageError> {
    let length = transaction
        .open_table(COMMAND_LOCATORS)
        .map_err(table_error)?
        .len()
        .map_err(precommit_storage_error)?;
    Ok((length != tally.locator_rows).then_some(StructuralFindingCode::CrossLinkMismatch))
}

/// After whole `COMMITS`, `OUTBOX` and `OUTBOX_STATUS` walks: the pending
/// table holds one row per undelivered event the walk proved and no other.
pub(super) fn check_pending_table_length(
    transaction: &ReadTransaction,
    tally: &DerivedRowTally,
) -> Result<Option<StructuralFindingCode>, StorageError> {
    let length = transaction
        .open_table(OUTBOX_PENDING)
        .map_err(table_error)?
        .len()
        .map_err(precommit_storage_error)?;
    Ok((length != tally.pending_rows).then_some(StructuralFindingCode::CrossLinkMismatch))
}
