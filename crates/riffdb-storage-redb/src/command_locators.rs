//! ADR-0420: exact command locators as durable redb rows.
//!
//! Each retained command segment's canonical manifest derives one row per
//! entry. The row key is a closed kind byte followed by the kind's exact
//! manifest key; the value is a fixed 15-byte versioned record naming the
//! segment's first commit sequence, the command ordinal, the member and the
//! member ordinal. Rows are written in the redb transaction that writes their
//! segment's COMMITS row or stub, and deleted with explicit before-images when
//! retention removes the command.

use redb::Table;
use riffdb_storage_api::{
    CommandDerivedIndexKindV1, CommandDerivedMemberV1, StorageError, StorageErrorKind,
    StoredCommandSegmentV1,
};
use riffdb_types::CommitSequence;

use crate::transient::CommandDerivedLocator;

/// The only value encoding version.
pub(crate) const LOCATOR_VALUE_VERSION: u8 = 1;
/// Fixed value width: version, kind, first sequence, command ordinal, member,
/// member ordinal.
pub(crate) const LOCATOR_VALUE_BYTES: usize = 15;

/// One derived row: its full table key and exact value.
pub(crate) type LocatorRow = (std::sync::Arc<[u8]>, [u8; LOCATOR_VALUE_BYTES]);

fn corrupt() -> StorageError {
    StorageError::new(StorageErrorKind::CorruptData, None)
}

/// The closed kind byte of ADR-0420 decision 1.
pub(crate) const fn kind_tag(kind: CommandDerivedIndexKindV1) -> u8 {
    match kind {
        CommandDerivedIndexKindV1::Idempotency => 1,
        CommandDerivedIndexKindV1::Provenance => 2,
        CommandDerivedIndexKindV1::AuditSequence => 3,
        CommandDerivedIndexKindV1::AuditRequest => 4,
        CommandDerivedIndexKindV1::EventRoute => 5,
        CommandDerivedIndexKindV1::PendingOutbox => 6,
    }
}

pub(crate) const fn kind_from_tag(tag: u8) -> Option<CommandDerivedIndexKindV1> {
    Some(match tag {
        1 => CommandDerivedIndexKindV1::Idempotency,
        2 => CommandDerivedIndexKindV1::Provenance,
        3 => CommandDerivedIndexKindV1::AuditSequence,
        4 => CommandDerivedIndexKindV1::AuditRequest,
        5 => CommandDerivedIndexKindV1::EventRoute,
        6 => CommandDerivedIndexKindV1::PendingOutbox,
        _ => return None,
    })
}

const fn member_tag(member: CommandDerivedMemberV1) -> u8 {
    match member {
        CommandDerivedMemberV1::Command => 1,
        CommandDerivedMemberV1::AuditStarted => 2,
        CommandDerivedMemberV1::AuditTerminal => 3,
        CommandDerivedMemberV1::Event => 4,
    }
}

const fn member_from_tag(tag: u8) -> Option<CommandDerivedMemberV1> {
    Some(match tag {
        1 => CommandDerivedMemberV1::Command,
        2 => CommandDerivedMemberV1::AuditStarted,
        3 => CommandDerivedMemberV1::AuditTerminal,
        4 => CommandDerivedMemberV1::Event,
        _ => return None,
    })
}

/// The member a kind may name (ADR-0165 decision 1).
const fn member_matches_kind(
    kind: CommandDerivedIndexKindV1,
    member: CommandDerivedMemberV1,
) -> bool {
    match kind {
        CommandDerivedIndexKindV1::Idempotency | CommandDerivedIndexKindV1::Provenance => {
            matches!(member, CommandDerivedMemberV1::Command)
        }
        CommandDerivedIndexKindV1::AuditSequence | CommandDerivedIndexKindV1::AuditRequest => {
            matches!(
                member,
                CommandDerivedMemberV1::AuditStarted | CommandDerivedMemberV1::AuditTerminal
            )
        }
        CommandDerivedIndexKindV1::EventRoute | CommandDerivedIndexKindV1::PendingOutbox => {
            matches!(member, CommandDerivedMemberV1::Event)
        }
    }
}

/// The table key: kind byte, then the kind's exact manifest key.
pub(crate) fn encode_key(kind: CommandDerivedIndexKindV1, exact_key: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(exact_key.len() + 1);
    key.push(kind_tag(kind));
    key.extend_from_slice(exact_key);
    key
}

fn encode_arc_key(kind: CommandDerivedIndexKindV1, exact_key: &[u8]) -> std::sync::Arc<[u8]> {
    if let Some(total) = exact_key.len().checked_add(1)
        && total <= 256
    {
        let mut buf = [0_u8; 256];
        buf[0] = kind_tag(kind);
        buf[1..total].copy_from_slice(exact_key);
        return std::sync::Arc::from(&buf[..total]);
    }
    std::sync::Arc::from(encode_key(kind, exact_key))
}

/// The kind a table key names. An empty exact key or unknown kind is corrupt.
pub(crate) fn decode_key_kind(key: &[u8]) -> Result<CommandDerivedIndexKindV1, StorageError> {
    match key.split_first() {
        Some((tag, rest)) if !rest.is_empty() => kind_from_tag(*tag).ok_or_else(corrupt),
        _ => Err(corrupt()),
    }
}

pub(crate) fn encode_value(
    kind: CommandDerivedIndexKindV1,
    locator: &CommandDerivedLocator,
) -> [u8; LOCATOR_VALUE_BYTES] {
    let mut value = [0_u8; LOCATOR_VALUE_BYTES];
    value[0] = LOCATOR_VALUE_VERSION;
    value[1] = kind_tag(kind);
    value[2..10].copy_from_slice(&locator.segment_first.get().to_be_bytes());
    value[10..12].copy_from_slice(&locator.command_ordinal.to_be_bytes());
    value[12] = member_tag(locator.member);
    value[13..15].copy_from_slice(&locator.member_ordinal.to_be_bytes());
    value
}

/// Decodes one value for the kind its key names. Any other version, width,
/// kind, member or ordinal relation is typed corruption.
pub(crate) fn decode_value(
    kind: CommandDerivedIndexKindV1,
    value: &[u8],
) -> Result<CommandDerivedLocator, StorageError> {
    let value: &[u8; LOCATOR_VALUE_BYTES] = value.try_into().map_err(|_| corrupt())?;
    if value[0] != LOCATOR_VALUE_VERSION || value[1] != kind_tag(kind) {
        return Err(corrupt());
    }
    let first = u64::from_be_bytes(value[2..10].try_into().map_err(|_| corrupt())?);
    let segment_first = CommitSequence::new(first).ok_or_else(corrupt)?;
    let command_ordinal = u16::from_be_bytes([value[10], value[11]]);
    let member = member_from_tag(value[12]).ok_or_else(corrupt)?;
    let member_ordinal = u16::from_be_bytes([value[13], value[14]]);
    if !member_matches_kind(kind, member)
        || (!matches!(member, CommandDerivedMemberV1::Event) && member_ordinal != 0)
    {
        return Err(corrupt());
    }
    Ok(CommandDerivedLocator {
        segment_first,
        command_ordinal,
        member_ordinal,
        member,
    })
}

/// Derives every row of one segment from its canonical manifest, checking
/// each entry against the key its command actually produces.
pub(crate) fn segment_rows(
    segment: &StoredCommandSegmentV1,
) -> Result<Vec<LocatorRow>, StorageError> {
    let first = segment.first_commit_sequence();
    let entries = segment.manifest().entries();
    let mut rows = Vec::with_capacity(entries.len());
    for entry in entries {
        if entry.segment_first_commit_sequence() != first
            || !member_matches_kind(entry.kind(), entry.member())
        {
            return Err(corrupt());
        }
        let command = segment
            .commands()
            .get(usize::from(entry.command_ordinal()))
            .ok_or_else(corrupt)?;
        let expected = crate::transient::expected_manifest_key(
            command,
            entry.kind(),
            entry.member(),
            entry.member_ordinal(),
        )?;
        if entry.exact_key() != expected {
            return Err(corrupt());
        }
        let locator = CommandDerivedLocator {
            segment_first: first,
            command_ordinal: entry.command_ordinal(),
            member_ordinal: entry.member_ordinal(),
            member: entry.member(),
        };
        rows.push((
            encode_arc_key(entry.kind(), entry.exact_key()),
            encode_value(entry.kind(), &locator),
        ));
    }
    Ok(rows)
}

/// Rows of a segment the writer itself just built from its commands, whose
/// manifest is canonical by construction. Recovery, followers and the
/// checkpoint derive through [`segment_rows`], which checks every entry.
pub(crate) fn manifest_rows(segment: &StoredCommandSegmentV1) -> Vec<LocatorRow> {
    let first = segment.first_commit_sequence();
    segment
        .manifest()
        .entries()
        .iter()
        .map(|entry| {
            let locator = CommandDerivedLocator {
                segment_first: first,
                command_ordinal: entry.command_ordinal(),
                member_ordinal: entry.member_ordinal(),
                member: entry.member(),
            };
            (
                encode_arc_key(entry.kind(), entry.exact_key()),
                encode_value(entry.kind(), &locator),
            )
        })
        .collect()
}

/// Rows of one COMMITS value, resolving a history stub. A legacy commit
/// record that is not a segment derives no row.
pub(crate) fn commits_value_rows(value: &[u8]) -> Result<Option<Vec<LocatorRow>>, StorageError> {
    let resolved = crate::history_stub::resolve_commits_value(value)?;
    canonical_segment_rows(&resolved)
}

/// Rows of canonical (never stub) COMMITS bytes.
pub(crate) fn canonical_segment_rows(
    bytes: &[u8],
) -> Result<Option<Vec<LocatorRow>>, StorageError> {
    decode_commits_segment(bytes)?
        .map(|segment| segment_rows(&segment))
        .transpose()
}

/// The segment canonical (never stub) COMMITS bytes hold; `None` for a
/// legacy commit record that is not a segment.
pub(crate) fn decode_commits_segment(
    bytes: &[u8],
) -> Result<Option<StoredCommandSegmentV1>, StorageError> {
    if riffdb_storage_api::locator_segment_decode_work_bound_v1(bytes)
        .map_err(|_| corrupt())?
        .is_none()
    {
        return Ok(None);
    }
    Ok(Some(
        crate::command_prefix::decode_segment(bytes)
            .map_err(|_| corrupt())?
            .into_parts()
            .0,
    ))
}

/// Inserts rows without a pre-read. A prior value that differs from the new
/// one is corruption (ADR-0420 decision 2); an equal one is the same command.
pub(crate) fn insert_rows(
    table: &mut Table<'_, &'static [u8], &'static [u8]>,
    rows: &[LocatorRow],
) -> Result<(), StorageError> {
    for (key, value) in rows {
        let prior = table
            .insert(key.as_ref(), value.as_slice())
            .map_err(|_| corrupt())?;
        if prior.is_some_and(|prior| prior.value() != value.as_slice()) {
            return Err(corrupt());
        }
    }
    Ok(())
}

/// Deletes rows whose current value must equal the derived one. A missing or
/// different row is corruption (ADR-0420 decision 7).
pub(crate) fn delete_rows(
    table: &mut Table<'_, &'static [u8], &'static [u8]>,
    rows: &[LocatorRow],
) -> Result<(), StorageError> {
    for (key, value) in rows {
        let prior = table.remove(key.as_ref()).map_err(|_| corrupt())?;
        if prior.is_none_or(|prior| prior.value() != value.as_slice()) {
            return Err(corrupt());
        }
    }
    Ok(())
}

pub(crate) fn insert_segment_rows(
    transaction: &redb::WriteTransaction,
    rows: &[LocatorRow],
) -> Result<(), StorageError> {
    let mut table = transaction
        .open_table(crate::layout::COMMAND_LOCATORS)
        .map_err(|_| corrupt())?;
    insert_rows(&mut table, rows)
}

pub(crate) fn delete_segment_rows(
    transaction: &redb::WriteTransaction,
    rows: &[LocatorRow],
) -> Result<(), StorageError> {
    let mut table = transaction
        .open_table(crate::layout::COMMAND_LOCATORS)
        .map_err(|_| corrupt())?;
    delete_rows(&mut table, rows)
}

/// A canonical one-command segment for test frames whose COMMITS value is
/// otherwise opaque: every COMMITS insert derives its locator rows.
#[cfg(test)]
pub(crate) fn fixture_commit_value() -> Vec<u8> {
    fixture_commit_value_at(CommitSequence::first())
}

/// The same one-command segment whose first sequence is `sequence`, so a
/// frame covering `sequence` carries a segment that names its own key.
#[cfg(test)]
pub(crate) fn fixture_commit_value_at(sequence: CommitSequence) -> Vec<u8> {
    use crate::derived::follower_indexes::{capsule, segment};
    let (_, encoded) = segment(vec![capsule(sequence)], None);
    encoded.as_bytes().to_vec()
}

/// The administration frontier the segment of [`fixture_commit_value_at`]
/// names: its command's terminal audit sequence.
#[cfg(test)]
pub(crate) fn fixture_terminal_administration(
    sequence: CommitSequence,
) -> riffdb_types::AdministrationSequence {
    crate::derived::follower_indexes::capsule(sequence)
        .base()
        .terminal_audit()
        .administration_sequence()
}

/// A one-command segment at `sequence` whose two audits follow the
/// administration frontier `after`, as a command committed there would.
#[cfg(test)]
pub(crate) fn fixture_commit_value_after(
    sequence: CommitSequence,
    after: Option<riffdb_types::AdministrationSequence>,
) -> Vec<u8> {
    use crate::derived::follower_indexes::{capsule_with_started_audit, segment};
    let started = after.map_or(0, riffdb_types::AdministrationSequence::get) + 1;
    let (_, encoded) = segment(vec![capsule_with_started_audit(sequence, started)], None);
    encoded.as_bytes().to_vec()
}

#[cfg(test)]
#[path = "command_locators_tests.rs"]
mod tests;
