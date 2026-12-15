//! ADR-0422 decision 2: `ReceivedReceipts` (kind 8, version 8) follower journal
//! frame payload codec, immediate follower extent retirement (decision 10),
//! fresh-extent reanchoring (decision 8), and `test-fixtures` kill hooks.

use std::path::Path;

use riffdb_storage_api::{MAX_STAGED_COMMANDS, RECEIVED_RECEIPTS_JOURNAL_FRAME_VERSION};
use riffdb_types::{AdministrationSequence, CommitSequence, DatabaseId};

use super::{
    ExtentMaintenanceGuard, FRAME_FOOTER_BYTES, FRAME_HEADER_BYTES, HASH_BYTES, JournalCodecError,
    JournalExtentProfile, JournalFileHeader, JournalFrame, JournalFrameKind, JournalIoError,
    MAX_JOURNAL_FRAME_BYTES, MAX_JOURNAL_TRANSITIONS, checkpoint_journal_path, journal_path,
    preparing_spare_journal_path, read_u32, recycled_journal_path,
    reset_journal_after_generation_with_media_and_capacity, sealing_journal_path,
    spare_journal_path, sync_parent_with_media,
};
use crate::media::JournalMedia;

/// Exact payload byte length for a `ReceivedReceipts` frame carrying `receipts`.
pub(super) fn payload_len(receipts: &[Box<[u8]>]) -> Result<usize, JournalCodecError> {
    if receipts.is_empty() || receipts.len() > MAX_STAGED_COMMANDS {
        return Err(JournalCodecError::InvalidValue);
    }
    receipts.iter().try_fold(4_usize, |total, receipt| {
        if receipt.is_empty() || receipt.len() > MAX_JOURNAL_FRAME_BYTES {
            return Err(JournalCodecError::InvalidValue);
        }
        total
            .checked_add(4)
            .and_then(|value| value.checked_add(receipt.len()))
            .ok_or(JournalCodecError::LimitExceeded)
    })
}

/// Exact encoded logical frame length for a `ReceivedReceipts` frame carrying
/// the given verbatim V3 receipt slices.
pub(crate) fn encoded_len_for_slices(receipts: &[&[u8]]) -> Result<usize, JournalCodecError> {
    if receipts.is_empty() || receipts.len() > MAX_STAGED_COMMANDS {
        return Err(JournalCodecError::InvalidValue);
    }
    let payload = receipts.iter().try_fold(4_usize, |total, receipt| {
        if receipt.is_empty() || receipt.len() > MAX_JOURNAL_FRAME_BYTES {
            return Err(JournalCodecError::InvalidValue);
        }
        total
            .checked_add(4)
            .and_then(|value| value.checked_add(receipt.len()))
            .ok_or(JournalCodecError::LimitExceeded)
    })?;
    FRAME_HEADER_BYTES
        .checked_add(payload)
        .and_then(|value| value.checked_add(FRAME_FOOTER_BYTES))
        .ok_or(JournalCodecError::LimitExceeded)
}

/// Appends the canonical `ReceivedReceipts` payload into `bytes`.
pub(super) fn encode_payload(
    receipts: &[Box<[u8]>],
    bytes: &mut Vec<u8>,
) -> Result<(), JournalCodecError> {
    if receipts.is_empty() || receipts.len() > MAX_STAGED_COMMANDS {
        return Err(JournalCodecError::InvalidValue);
    }
    bytes.extend_from_slice(
        &u32::try_from(receipts.len())
            .map_err(|_| JournalCodecError::LimitExceeded)?
            .to_be_bytes(),
    );
    for receipt in receipts {
        if receipt.is_empty() || receipt.len() > MAX_JOURNAL_FRAME_BYTES {
            return Err(JournalCodecError::InvalidValue);
        }
        bytes.extend_from_slice(
            &u32::try_from(receipt.len())
                .map_err(|_| JournalCodecError::LimitExceeded)?
                .to_be_bytes(),
        );
        bytes.extend_from_slice(receipt);
    }
    Ok(())
}

/// Decodes the canonical `ReceivedReceipts` payload spanning `bytes[cursor..footer]`.
pub(super) fn decode_payload(
    bytes: &[u8],
    mut cursor: usize,
    footer: usize,
) -> Result<Vec<Box<[u8]>>, JournalCodecError> {
    if cursor.checked_add(4).is_none_or(|end| end > footer) {
        return Err(JournalCodecError::Truncated);
    }
    let count =
        usize::try_from(read_u32(bytes, cursor)?).map_err(|_| JournalCodecError::LimitExceeded)?;
    cursor += 4;
    if count == 0 || count > MAX_STAGED_COMMANDS {
        return Err(JournalCodecError::InvalidValue);
    }
    let remaining = footer.saturating_sub(cursor);
    // Each receipt takes at least 4 length bytes + 1 payload byte.
    if count > remaining / 5 {
        return Err(JournalCodecError::InvalidValue);
    }
    let mut receipts = Vec::with_capacity(count);
    for _ in 0..count {
        if cursor.checked_add(4).is_none_or(|end| end > footer) {
            return Err(JournalCodecError::Truncated);
        }
        let len = usize::try_from(read_u32(bytes, cursor)?)
            .map_err(|_| JournalCodecError::LimitExceeded)?;
        cursor += 4;
        if len == 0 || len > MAX_JOURNAL_FRAME_BYTES {
            return Err(JournalCodecError::InvalidValue);
        }
        let end = cursor
            .checked_add(len)
            .filter(|end| *end <= footer)
            .ok_or(JournalCodecError::Truncated)?;
        receipts.push(bytes[cursor..end].to_vec().into_boxed_slice());
        cursor = end;
    }
    if cursor != footer {
        return Err(JournalCodecError::InvalidValue);
    }
    Ok(receipts)
}

/// Validates header invariants and builds a `ReceivedReceipts` frame.
#[expect(
    clippy::too_many_arguments,
    reason = "matches JournalFrame header fields directly without an intermediate wrapper"
)]
pub(super) fn build_frame(
    database_id: DatabaseId,
    predecessor_sequence: Option<CommitSequence>,
    covered_sequence: Option<CommitSequence>,
    predecessor_administration_sequence: Option<AdministrationSequence>,
    covered_administration_sequence: Option<AdministrationSequence>,
    transition_count: u16,
    command_count: u16,
    audit_count: u16,
    previous_hash: [u8; HASH_BYTES],
    received_receipts: Vec<Box<[u8]>>,
) -> Result<JournalFrame, JournalCodecError> {
    if transition_count == 0
        || usize::from(transition_count) > MAX_JOURNAL_TRANSITIONS
        || command_count != 0
        || audit_count != 0
        || predecessor_sequence > covered_sequence
        || predecessor_administration_sequence > covered_administration_sequence
        || received_receipts.is_empty()
        || received_receipts.len() > MAX_STAGED_COMMANDS
    {
        return Err(JournalCodecError::InvalidValue);
    }
    let payload = payload_len(&received_receipts)?;
    let total = FRAME_HEADER_BYTES
        .checked_add(payload)
        .and_then(|value| value.checked_add(FRAME_FOOTER_BYTES))
        .ok_or(JournalCodecError::LimitExceeded)?;
    if total > MAX_JOURNAL_FRAME_BYTES {
        return Err(JournalCodecError::LimitExceeded);
    }
    Ok(JournalFrame {
        format_version: RECEIVED_RECEIPTS_JOURNAL_FRAME_VERSION,
        database_id,
        kind: JournalFrameKind::ReceivedReceipts,
        predecessor_sequence,
        covered_sequence,
        predecessor_administration_sequence,
        covered_administration_sequence,
        transition_count,
        command_count: 0,
        audit_count: 0,
        previous_hash,
        mutations: Vec::new(),
        changelog: None,
        source_reclamation: None,
        received_receipts,
    })
}

/// ADR-0422 decision 10: a retired follower extent wholly at or below the
/// materialized anchor is removed at once, since no history stub or source
/// stream reads it.
pub(crate) fn retire_follower_extent_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
) -> Result<(), JournalIoError> {
    let _maintenance = ExtentMaintenanceGuard::enter();
    let mut removed = false;
    for path in [
        checkpoint_journal_path(database_path),
        sealing_journal_path(database_path),
    ] {
        if media.try_exists(&path).map_err(|_| JournalIoError::Io)? {
            media.remove_file(&path).map_err(|_| JournalIoError::Io)?;
            removed = true;
        }
    }
    if removed {
        sync_parent_with_media(media, database_path)?;
    }
    Ok(())
}

/// ADR-0422 decision 8: reanchors a follower journal at `header` in a fresh
/// synced extent and removes any retired/spare sidecars so no frame past the
/// anchor survives to replay.
pub(crate) fn reanchor_follower_journal_in_fresh_extent_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
    profile: JournalExtentProfile,
    header: &JournalFileHeader,
) -> Result<(), JournalIoError> {
    let _maintenance = ExtentMaintenanceGuard::enter();
    let active = journal_path(database_path);
    let previous_generation = if media.try_exists(&active).map_err(|_| JournalIoError::Io)? {
        super::extent_generation_with_media(media, &active)
            .ok()
            .flatten()
    } else {
        None
    };
    reset_journal_after_generation_with_media_and_capacity(
        media,
        &active,
        header,
        previous_generation,
        profile.extent_data_bytes(),
    )?;
    for stale in [
        checkpoint_journal_path(database_path),
        sealing_journal_path(database_path),
        spare_journal_path(database_path),
        preparing_spare_journal_path(database_path),
        recycled_journal_path(database_path),
    ] {
        if media.try_exists(&stale).map_err(|_| JournalIoError::Io)? {
            media.remove_file(&stale).map_err(|_| JournalIoError::Io)?;
        }
    }
    sync_parent_with_media(media, &active)
}

/// Removes all follower journal sidecars beside `database_path` and syncs the
/// parent directory (used on rebootstrap / Hardened cleanup).
pub(crate) fn remove_all_follower_journal_files_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
) -> Result<(), JournalIoError> {
    let _maintenance = ExtentMaintenanceGuard::enter();
    let mut removed = false;
    for path in [
        journal_path(database_path),
        checkpoint_journal_path(database_path),
        sealing_journal_path(database_path),
        spare_journal_path(database_path),
        preparing_spare_journal_path(database_path),
        recycled_journal_path(database_path),
    ] {
        if media.try_exists(&path).map_err(|_| JournalIoError::Io)? {
            media.remove_file(&path).map_err(|_| JournalIoError::Io)?;
            removed = true;
        }
    }
    if removed {
        sync_parent_with_media(media, database_path)?;
    }
    Ok(())
}

/// ADR-0422 OBL-0422-1 `test-fixtures` kill steps on the follower journal path.
#[cfg(feature = "test-fixtures")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FollowerJournalFailpoint {
    /// Kill after pre-sync Decision 3 checks pass, before appending to the journal.
    AfterChecksBeforeAppend,
    /// Write a torn partial frame mid-append and kill before completing it.
    MidAppendTorn,
    /// Kill after syncing the journal frame, before sending the acknowledgement.
    AfterSyncBeforeAck,
    /// Kill immediately after sending the acknowledgement on the replication stream.
    AfterAckSent,
}

#[cfg(feature = "test-fixtures")]
impl FollowerJournalFailpoint {
    const ENV_VAR: &'static str = "RIFFDB_TEST_FOLLOWER_JOURNAL_FAILPOINT";
    const KILL_MARKER_ENV_VAR: &'static str = "RIFFDB_TEST_FOLLOWER_KILL_MARKER";

    const fn as_str(self) -> &'static str {
        match self {
            Self::AfterChecksBeforeAppend => "after_checks_before_append",
            Self::MidAppendTorn => "mid_append_torn",
            Self::AfterSyncBeforeAck => "after_sync_before_ack",
            Self::AfterAckSent => "after_ack_sent",
        }
    }

    /// Returns whether this failpoint is currently armed by environment variables.
    pub fn is_armed(self) -> bool {
        let Ok(value) = std::env::var(Self::ENV_VAR) else {
            return false;
        };
        if value.trim() != self.as_str() {
            return false;
        }
        // Only fire when the optional gate marker file exists (or no gate is configured).
        match std::env::var_os("RIFFDB_TEST_FOLLOWER_KILL_ARM") {
            Some(path) => Path::new(&path).exists(),
            None => true,
        }
    }

    /// Records the kill marker (if configured) and aborts if this failpoint is armed.
    pub fn trigger_if_armed(self) {
        if !self.is_armed() {
            return;
        }
        if let Some(marker) = std::env::var_os(Self::KILL_MARKER_ENV_VAR) {
            let _ = std::fs::write(&marker, self.as_str().as_bytes());
        }
        crate::hooks::abort_without_core_dump()
    }
}

#[cfg(test)]
#[path = "received_receipts_tests.rs"]
mod tests;
