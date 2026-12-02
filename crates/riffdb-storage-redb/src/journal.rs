//! Versioned local durability-frame encoding for the standard application profile.
#![expect(
    clippy::expect_used,
    clippy::unreachable,
    reason = "validated journal frames have closed tags, bounded widths, and complete segment payloads"
)]

#[path = "journal_offline_integrity.rs"]
mod offline_integrity;
#[path = "journal_recovery_memory.rs"]
mod recovery_memory;
#[path = "journal_recovery_stream.rs"]
mod recovery_stream;

use crate::history_stub::StubLocator;
use std::collections::BTreeMap;
use std::fs::File;
use std::io;
#[cfg(not(unix))]
use std::io::{Read, Seek, SeekFrom, Write};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

use redb::{
    Database, Durability, ReadTransaction, ReadableDatabase, ReadableTable, TableDefinition,
};

use riffdb_storage_api::{
    DURABILITY_JOURNAL_EXTENT_VERSION as EXTENT_FORMAT_VERSION,
    DURABILITY_JOURNAL_FRAME_VERSION as FORMAT_VERSION,
    DURABILITY_JOURNAL_FRAME_VERSION_V3 as FRAME_VERSION_V3, SAGA_JOURNAL_FRAME_VERSION,
};
use riffdb_types::{AdministrationSequence, CommitSequence, DatabaseId};

use crate::media::{JournalMedia, MediaFile, RealJournalMedia};

use crate::keys::{decode_application_sequence_key, decode_audit_key};
use crate::layout::{
    AUDIT, AUDIT_BY_REQUEST, COMMITS, ENTITIES, ENTITY_CHAIN_HEADS, EVENT_ROUTES, EVENTS,
    IDEMPOTENCY, IDEMPOTENCY_PENDING, INDEX_EPOCHS, META, PROVENANCE, SECONDARY_INDEXES,
    VECTOR_EVIDENCE, VECTOR_EVIDENCE_INDEX, VECTOR_OBSERVATIONS,
};

const FILE_MAGIC: [u8; 8] = *b"RDBJRN01";
const FRAME_MAGIC: [u8; 8] = *b"RDBFRM01";
const FOOTER_MAGIC: [u8; 8] = *b"RDBEND01";
const EXTENT_MAGIC: [u8; 8] = *b"RDBJEX03";
const EXTENT_FRAME_MAGIC: [u8; 8] = *b"RDBJPF03";
const EXTENT_FRAME_FOOTER_MAGIC: [u8; 8] = *b"RDBJPE03";
/// Physical frame format inside an extent. It is independent of the extent
/// header format: header version 4 changed only the header slots.
const EXTENT_FRAME_VERSION: u16 = 3;
/// Header version 3: no revision and no anchor; every frame is suffix.
const EXTENT_HEADER_VERSION_V3: u16 = 3;
/// Magic of a sealed extent's footer, written at its anchor (ADR-0263).
const SEALED_FOOTER_MAGIC: [u8; 8] = *b"RDBJSF04";
const EXTENT_HEADER_SLOT_BYTES: usize = 4 * 1024;
const EXTENT_HEADER_SLOT_COUNT: usize = 2;
const EXTENT_DATA_OFFSET: usize = EXTENT_HEADER_SLOT_BYTES * EXTENT_HEADER_SLOT_COUNT;
/// Compact journal extent data capacity (8 MiB, ADR-0317).
pub const COMPACT_EXTENT_DATA_BYTES: usize = 8 * 1024 * 1024;
/// Maximum logical frame bytes in the compact journal extent profile (4 MiB, ADR-0317).
pub const COMPACT_MAX_JOURNAL_FRAME_BYTES: usize = 4 * 1024 * 1024;
/// Physical utilization at which the compact profile's extent fullness
/// reaches the spare-preparation threshold: about a quarter of its rotation
/// threshold (8 MiB less one 4 MiB padded frame), 1 MiB (ADR-0317 Amendment
/// 1 item 2 as amended by ADR-0417).
pub const COMPACT_LAZY_SPARE_THRESHOLD_BYTES: usize = COMPACT_EXTENT_DATA_BYTES / 8;
/// Data capacity of every extent written so far. Each extent stamps its own
/// capacity, so recovery reads it whatever the configured size, and the open
/// path replaces a recovered extent of another size with one of the configured
/// capacity (`normalize_extent_capacity_to`).
pub(crate) const LEGACY_EXTENT_DATA_BYTES: usize = 40 * 1024 * 1024;
/// ADR-0263 Decision 7's extent capacity, configured together with the raised
/// suffix ceilings now that command history has left redb.
pub(crate) const PRODUCTION_EXTENT_DATA_BYTES: usize = 320 * 1024 * 1024;
/// Configured extent data capacity. Test builds keep the legacy capacity:
/// every test database zero-fills an active and a spare extent, and the
/// physical ceiling then selects checkpoints before the suffix ceilings do.
#[cfg(not(any(test, feature = "test-fixtures")))]
pub(crate) const EXTENT_DATA_BYTES: usize = PRODUCTION_EXTENT_DATA_BYTES;
#[cfg(any(test, feature = "test-fixtures"))]
pub(crate) const EXTENT_DATA_BYTES: usize = LEGACY_EXTENT_DATA_BYTES;
#[cfg(test)]
const EXTENT_FILE_BYTES: usize = EXTENT_DATA_OFFSET + EXTENT_DATA_BYTES;

/// Per-database durability journal extent sizing profile (ADR-0317). Both
/// profiles prepare the next spare lazily, once checkpoint progress reaches a
/// quarter, and pace it to be ready at seven eighths (Amendment 1).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum JournalExtentProfile {
    /// Standard extent capacity (`320 MiB` in production, `40 MiB` in test builds).
    #[default]
    Standard,
    /// Compact `8 MiB` extent capacity with a `4 MiB` physical checkpoint threshold.
    Compact,
}

impl JournalExtentProfile {
    /// Stamped data capacity in bytes for active and spare extents under this profile.
    #[must_use]
    pub const fn extent_data_bytes(self) -> usize {
        match self {
            Self::Standard => EXTENT_DATA_BYTES,
            Self::Compact => COMPACT_EXTENT_DATA_BYTES,
        }
    }

    /// Maximum logical frame size in bytes admitted under this profile.
    #[must_use]
    pub const fn max_frame_bytes(self) -> usize {
        match self {
            Self::Standard => MAX_JOURNAL_FRAME_BYTES,
            Self::Compact => COMPACT_MAX_JOURNAL_FRAME_BYTES,
        }
    }

    /// Physical bytes in use at or past which the active extent is full and
    /// rotates (ADR-0417 decision 3): the data capacity less one maximum
    /// padded frame, so any admitted frame below it still fits whole.
    pub(crate) fn rotation_threshold_bytes(self) -> Option<usize> {
        self.extent_data_bytes()
            .checked_sub(extent_frame_bytes(self.max_frame_bytes())?)
    }
}

/// The active extent's fullness (ADR-0317 Amendment 1 item 1 as amended by
/// ADR-0417): its physical bytes in use over the rotation threshold, in
/// millionths. Progress of one million or more is exactly the condition under
/// which the extent rotates.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct CheckpointProgress(u32);

impl CheckpointProgress {
    /// Progress at which the writer starts preparing the next spare.
    pub(crate) const SPARE_PREPARATION: Self = Self(crate::media::CHECKPOINT_PROGRESS_SCALE / 4);

    /// `count / start`, saturating at four rotations' worth so it always
    /// fits; a zero start counts as reached.
    pub(crate) fn of(count: usize, start: usize) -> Self {
        let scale = u128::from(crate::media::CHECKPOINT_PROGRESS_SCALE);
        let ceiling = scale * 4;
        let ratio = match (u128::try_from(count), u128::try_from(start)) {
            (Ok(_), Ok(0)) | (Err(_), _) | (_, Err(_)) => ceiling,
            (Ok(count), Ok(start)) => (count * scale / start).min(ceiling),
        };
        Self(u32::try_from(ratio).unwrap_or(u32::MAX))
    }

    /// Whether the writer may start preparing the next spare.
    pub(crate) const fn reaches_spare_preparation(self) -> bool {
        self.0 >= Self::SPARE_PREPARATION.0
    }

    pub(crate) const fn millionths(self) -> u32 {
        self.0
    }
}

pub(crate) const fn extent_file_bytes(data_bytes: usize) -> usize {
    EXTENT_DATA_OFFSET + data_bytes
}

/// Where a frame lands in its extent when `used_bytes` data bytes precede it.
pub(crate) fn frame_placement_after(
    used_bytes: usize,
    frame: &EncodedJournalFrame,
) -> Option<FramePlacement> {
    Some(FramePlacement {
        position: EXTENT_DATA_OFFSET.checked_add(used_bytes)?,
        padded_len: extent_frame_bytes(frame.as_bytes().len())?,
        frame_hash: frame.frame_hash(),
    })
}

/// Data bytes an extent already holds when its complete tail is at
/// `complete_bytes` (zero for an absent extent).
pub(crate) fn extent_used_bytes(complete_bytes: usize) -> usize {
    complete_bytes.saturating_sub(EXTENT_DATA_OFFSET)
}

fn known_extent_data_bytes(data_bytes: usize) -> bool {
    data_bytes == COMPACT_EXTENT_DATA_BYTES
        || data_bytes == EXTENT_DATA_BYTES
        || data_bytes == LEGACY_EXTENT_DATA_BYTES
        || data_bytes == PRODUCTION_EXTENT_DATA_BYTES
}
/// Most zero-fill bytes an extent preparation leaves unsynced.
///
/// Preparation runs beside the live journal on the same device. Buffering a
/// whole 320 MiB extent and syncing it once queues the entire extent ahead of
/// the next journal `fdatasync`, which then waits behind it: on the
/// development host a concurrent 136 KiB journal sync stalled for up to 177 ms
/// in isolation (WP-814 attributes the remaining ~0.7 s writer maximum to this
/// fill). Syncing every 2 MiB bounds that queue to one chunk (worst concurrent
/// sync 7.8 ms there) for about 10% longer preparation, which runs off the
/// writer path. Durability is unchanged: each chunk sync only precedes the
/// existing final sync.
const EXTENT_ZERO_FILL_SYNC_BYTES: usize = 2 * 1024 * 1024;
const EXTENT_FRAME_ALIGNMENT: usize = 4 * 1024;
const EXTENT_FRAME_HEADER_BYTES: usize = 128;
const EXTENT_FRAME_FOOTER_BYTES: usize = 64;
const EXTENT_HEADER_CHECKSUM_OFFSET: usize = EXTENT_HEADER_SLOT_BYTES - HASH_BYTES;
const HASH_BYTES: usize = 32;
#[cfg(any(test, feature = "test-fixtures"))]
const FILE_HEADER_BYTES: usize = 8 + 2 + 16 + 8 + 8 + HASH_BYTES + HASH_BYTES;
/// Fixed header of a version 2 logical frame (and every legacy journal frame).
const FRAME_HEADER_BYTES_V2: usize =
    8 + 2 + 16 + 1 + 1 + 8 + 8 + 8 + 8 + 2 + 2 + 2 + 2 + 4 + 4 + HASH_BYTES;
/// Version 3 appends the frame's changelog binding (ADR-0263 Amendment 2 B4):
/// presence flag and padding, history incarnation, predecessor and assigned
/// changelog sequences, prior history hash, and catalog digest.
const FRAME_BINDING_BYTES: usize = 8 + 8 + 8 + 8 + HASH_BYTES + HASH_BYTES;
/// Fixed header of the current (version 3) logical frame.
const FRAME_HEADER_BYTES: usize = FRAME_HEADER_BYTES_V2 + FRAME_BINDING_BYTES;
const FRAME_VERSION_V2: u16 = 2;
const FRAME_VERSION_V4: u16 = 4;
const FRAME_VERSION_V5: u16 = 5;
const FRAME_FOOTER_BYTES: usize = 8 + 8 + HASH_BYTES;
const MUTATION_HEADER_BYTES: usize = 1 + 1 + 1 + 1 + 4 + 4 + HASH_BYTES;

pub(crate) const MAX_JOURNAL_TRANSITIONS: usize = 256;
pub(crate) const MAX_JOURNAL_COMMANDS: usize = MAX_JOURNAL_TRANSITIONS;
/// Maximum complete published-plus-unpublished recovery suffix retained before
/// redb checkpoint reclamation. The tighter 256-transition limit above still
/// governs one frame flush and all unpublished work; this independent cap
/// prevents already-published small frames from forcing byte-inefficient redb
/// checkpoints while keeping restart CPU bounded.
pub(crate) const MAX_JOURNAL_SUFFIX_TRANSITIONS: usize = 65_536;
pub(crate) const MAX_JOURNAL_FRAME_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const MAX_JOURNAL_SUFFIX_BYTES: usize = 256 * 1024 * 1024;

mod source_suffix_scan;
pub(crate) use recovery_memory::admit_native_frame as admit_native_recovery_frame;
pub(crate) use source_suffix_scan::{
    SOURCE_SUFFIX_BYTES, SOURCE_SUFFIX_TRANSITIONS, scan_online_source_suffix_with_media,
};
const DELETE_VALUE_LENGTH: u32 = u32::MAX;

static COMMAND_FRAME_COUNT: AtomicU64 = AtomicU64::new(0);
static COMMAND_FRAME_COMMANDS: AtomicU64 = AtomicU64::new(0);
static COMMAND_FRAME_SELECTED_BYTES: AtomicU64 = AtomicU64::new(0);
static COMMAND_FRAME_RAW_EQUIVALENT_BYTES: AtomicU64 = AtomicU64::new(0);
static COMMAND_SEGMENT_SELECTED_BYTES: AtomicU64 = AtomicU64::new(0);
static COMMAND_SEGMENT_RAW_BYTES: AtomicU64 = AtomicU64::new(0);
static COMMAND_FLUSH_COUNT: AtomicU64 = AtomicU64::new(0);
static COMMAND_FLUSH_FRAMES: AtomicU64 = AtomicU64::new(0);
static COMMAND_FLUSH_COMMANDS: AtomicU64 = AtomicU64::new(0);
static COMMAND_FLUSH_BYTES: AtomicU64 = AtomicU64::new(0);
static COMMAND_FLUSH_MAX_FRAMES: AtomicU64 = AtomicU64::new(0);
static COMMAND_FLUSH_IO_MICROS: AtomicU64 = AtomicU64::new(0);
pub(crate) const COMMANDS_PER_DURABLE_FLUSH_BUCKETS: usize = 10;

static COMMAND_FLUSH_MAX_IO_MICROS: AtomicU64 = AtomicU64::new(0);
static COMMANDS_PER_DURABLE_FLUSH: [AtomicU64; COMMANDS_PER_DURABLE_FLUSH_BUCKETS] =
    [const { AtomicU64::new(0) }; COMMANDS_PER_DURABLE_FLUSH_BUCKETS];
static EPOCH_QUEUE_DRAINED_SEALS: AtomicU64 = AtomicU64::new(0);
static EPOCH_CEILING_SEALS: AtomicU64 = AtomicU64::new(0);
static COMMAND_QUEUE_OBSERVATIONS: AtomicU64 = AtomicU64::new(0);
static COMMAND_QUEUE_MICROS: AtomicU64 = AtomicU64::new(0);
static COMMAND_QUEUE_MAX_MICROS: AtomicU64 = AtomicU64::new(0);
static COMMAND_ENCODE_MICROS: AtomicU64 = AtomicU64::new(0);
static COMMAND_ENCODE_MAX_MICROS: AtomicU64 = AtomicU64::new(0);
static COMMAND_WRITE_MICROS: AtomicU64 = AtomicU64::new(0);
static COMMAND_WRITE_MAX_MICROS: AtomicU64 = AtomicU64::new(0);
static COMMAND_SYNC_MICROS: AtomicU64 = AtomicU64::new(0);
static COMMAND_SYNC_MAX_MICROS: AtomicU64 = AtomicU64::new(0);
static ACTIVE_EXTENT_MAINTENANCE: AtomicU64 = AtomicU64::new(0);

pub(crate) struct ExtentMaintenanceGuard;

impl ExtentMaintenanceGuard {
    pub(crate) fn enter() -> Self {
        ACTIVE_EXTENT_MAINTENANCE.fetch_add(1, Ordering::AcqRel);
        Self
    }
}

impl Drop for ExtentMaintenanceGuard {
    fn drop(&mut self) {
        ACTIVE_EXTENT_MAINTENANCE.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(crate) fn extent_maintenance_active() -> bool {
    ACTIVE_EXTENT_MAINTENANCE.load(Ordering::Acquire) > 0
}

pub(crate) const fn commands_per_durable_flush_bucket(commands: usize) -> usize {
    match commands {
        0 | 1 => 0,
        2 => 1,
        3..=4 => 2,
        5..=8 => 3,
        9..=16 => 4,
        17..=32 => 5,
        33..=64 => 6,
        65..=128 => 7,
        129..=256 => 8,
        _ => 9,
    }
}

pub(crate) fn record_commands_per_durable_flush(commands: usize) {
    if commands == 0 {
        return;
    }
    let bucket = commands_per_durable_flush_bucket(commands);
    saturating_atomic_add(&COMMANDS_PER_DURABLE_FLUSH[bucket], 1);
}

pub(crate) fn record_epoch_seal_reason(reached_ceiling: bool) {
    if reached_ceiling {
        saturating_atomic_add(&EPOCH_CEILING_SEALS, 1);
    } else {
        saturating_atomic_add(&EPOCH_QUEUE_DRAINED_SEALS, 1);
    }
}

pub(crate) fn command_durable_flush_group_census()
-> ([u64; COMMANDS_PER_DURABLE_FLUSH_BUCKETS], u64, u64) {
    (
        std::array::from_fn(|index| COMMANDS_PER_DURABLE_FLUSH[index].load(Ordering::Relaxed)),
        EPOCH_QUEUE_DRAINED_SEALS.load(Ordering::Relaxed),
        EPOCH_CEILING_SEALS.load(Ordering::Relaxed),
    )
}

fn saturating_atomic_add(target: &AtomicU64, value: usize) {
    let value = u64::try_from(value).unwrap_or(u64::MAX);
    let _ = target.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}

fn record_duration(sum: &AtomicU64, maximum: &AtomicU64, elapsed: Duration) {
    let micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
    let _ = sum.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(micros))
    });
    let _ = maximum.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.max(micros))
    });
}

fn record_command_frame_census(frame: &EncodedJournalFrame) {
    if frame.command_count() == 0 {
        return;
    }
    saturating_atomic_add(&COMMAND_FRAME_COUNT, 1);
    saturating_atomic_add(&COMMAND_FRAME_COMMANDS, usize::from(frame.command_count()));
    saturating_atomic_add(&COMMAND_FRAME_SELECTED_BYTES, frame.as_bytes().len());
    saturating_atomic_add(
        &COMMAND_FRAME_RAW_EQUIVALENT_BYTES,
        frame.raw_equivalent_frame_bytes(),
    );
    saturating_atomic_add(
        &COMMAND_SEGMENT_SELECTED_BYTES,
        frame.selected_command_segment_bytes(),
    );
    saturating_atomic_add(
        &COMMAND_SEGMENT_RAW_BYTES,
        frame.raw_command_segment_bytes(),
    );
}

pub(crate) fn command_frame_census() -> [u64; 6] {
    [
        COMMAND_FRAME_COUNT.load(Ordering::Relaxed),
        COMMAND_FRAME_COMMANDS.load(Ordering::Relaxed),
        COMMAND_FRAME_SELECTED_BYTES.load(Ordering::Relaxed),
        COMMAND_FRAME_RAW_EQUIVALENT_BYTES.load(Ordering::Relaxed),
        COMMAND_SEGMENT_SELECTED_BYTES.load(Ordering::Relaxed),
        COMMAND_SEGMENT_RAW_BYTES.load(Ordering::Relaxed),
    ]
}

fn record_command_flush_census(
    batch: &[JournalSubmission],
    encode_started: Instant,
    encode_elapsed: Duration,
    write_elapsed: Duration,
    sync_elapsed: Duration,
) {
    let mut frames = 0_usize;
    let mut commands = 0_usize;
    let mut bytes = 0_usize;
    for submission in batch {
        let command_count = usize::from(submission.frame.command_count());
        if command_count == 0 {
            continue;
        }
        frames = frames.saturating_add(1);
        commands = commands.saturating_add(command_count);
        bytes = bytes.saturating_add(submission.frame.as_bytes().len());
    }
    if frames == 0 {
        return;
    }
    for submission in batch
        .iter()
        .filter(|submission| submission.frame.command_count() > 0)
    {
        saturating_atomic_add(&COMMAND_QUEUE_OBSERVATIONS, 1);
        record_duration(
            &COMMAND_QUEUE_MICROS,
            &COMMAND_QUEUE_MAX_MICROS,
            encode_started
                .checked_duration_since(submission.submitted_at)
                .unwrap_or_default(),
        );
    }
    saturating_atomic_add(&COMMAND_FLUSH_COUNT, 1);
    saturating_atomic_add(&COMMAND_FLUSH_FRAMES, frames);
    saturating_atomic_add(&COMMAND_FLUSH_COMMANDS, commands);
    saturating_atomic_add(&COMMAND_FLUSH_BYTES, bytes);
    record_commands_per_durable_flush(commands);
    let frames = u64::try_from(frames).unwrap_or(u64::MAX);
    let _ = COMMAND_FLUSH_MAX_FRAMES.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.max(frames))
    });
    let io_elapsed = encode_elapsed
        .saturating_add(write_elapsed)
        .saturating_add(sync_elapsed);
    let io_micros = u64::try_from(io_elapsed.as_micros()).unwrap_or(u64::MAX);
    let _ = COMMAND_FLUSH_IO_MICROS.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(io_micros))
    });
    let _ =
        COMMAND_FLUSH_MAX_IO_MICROS.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            Some(current.max(io_micros))
        });
    record_duration(
        &COMMAND_ENCODE_MICROS,
        &COMMAND_ENCODE_MAX_MICROS,
        encode_elapsed,
    );
    record_duration(
        &COMMAND_WRITE_MICROS,
        &COMMAND_WRITE_MAX_MICROS,
        write_elapsed,
    );
    record_duration(&COMMAND_SYNC_MICROS, &COMMAND_SYNC_MAX_MICROS, sync_elapsed);
}

pub(crate) fn command_flush_census() -> [u64; 7] {
    [
        COMMAND_FLUSH_COUNT.load(Ordering::Relaxed),
        COMMAND_FLUSH_FRAMES.load(Ordering::Relaxed),
        COMMAND_FLUSH_COMMANDS.load(Ordering::Relaxed),
        COMMAND_FLUSH_BYTES.load(Ordering::Relaxed),
        COMMAND_FLUSH_MAX_FRAMES.load(Ordering::Relaxed),
        COMMAND_FLUSH_IO_MICROS.load(Ordering::Relaxed),
        COMMAND_FLUSH_MAX_IO_MICROS.load(Ordering::Relaxed),
    ]
}

pub(crate) fn command_journal_stage_census() -> [u64; 10] {
    [
        COMMAND_QUEUE_OBSERVATIONS.load(Ordering::Relaxed),
        COMMAND_QUEUE_MICROS.load(Ordering::Relaxed),
        COMMAND_QUEUE_MAX_MICROS.load(Ordering::Relaxed),
        COMMAND_FLUSH_COUNT.load(Ordering::Relaxed),
        COMMAND_ENCODE_MICROS.load(Ordering::Relaxed),
        COMMAND_ENCODE_MAX_MICROS.load(Ordering::Relaxed),
        COMMAND_WRITE_MICROS.load(Ordering::Relaxed),
        COMMAND_WRITE_MAX_MICROS.load(Ordering::Relaxed),
        COMMAND_SYNC_MICROS.load(Ordering::Relaxed),
        COMMAND_SYNC_MAX_MICROS.load(Ordering::Relaxed),
    ]
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
#[repr(u8)]
pub(crate) enum JournalTable {
    Meta = 1,
    Entities = 2,
    SecondaryIndexes = 3,
    IndexEpochs = 4,
    Idempotency = 5,
    IdempotencyPending = 6,
    Events = 7,
    EventRoutes = 8,
    Outbox = 9,
    Provenance = 10,
    Commits = 11,
    Audit = 12,
    AuditByRequest = 13,
    EntityChainHeads = 14,
    VectorEvidence = 15,
    VectorObservations = 16,
    VectorEvidenceIndex = 17,
    /// Retired ADR-0165 locator tags retained for exact historical decoding and
    /// replay. ADR-0244 new command writers never emit these mutations.
    IdempotencyLocators = 18,
    ProvenanceLocators = 19,
    AuditByRequestLocators = 20,
    HistoryTombstones = 21,
    OutboxStatus = 22,
    ApplicationInstallationCampaigns = 23,
}

impl JournalTable {
    pub(crate) const ALL: [Self; 23] = [
        Self::Meta,
        Self::Entities,
        Self::SecondaryIndexes,
        Self::IndexEpochs,
        Self::Idempotency,
        Self::IdempotencyPending,
        Self::Events,
        Self::EventRoutes,
        Self::Outbox,
        Self::Provenance,
        Self::Commits,
        Self::Audit,
        Self::AuditByRequest,
        Self::EntityChainHeads,
        Self::VectorEvidence,
        Self::VectorObservations,
        Self::VectorEvidenceIndex,
        Self::IdempotencyLocators,
        Self::ProvenanceLocators,
        Self::AuditByRequestLocators,
        Self::HistoryTombstones,
        Self::OutboxStatus,
        Self::ApplicationInstallationCampaigns,
    ];

    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Meta => "meta",
            Self::Entities => "entities",
            Self::SecondaryIndexes => "secondary_indexes",
            Self::IndexEpochs => "index_epochs",
            Self::Idempotency => "idempotency",
            Self::IdempotencyPending => "idempotency_pending",
            Self::Events => "events",
            Self::EventRoutes => "event_routes",
            Self::Outbox => "outbox",
            Self::Provenance => "provenance",
            Self::Commits => "commits",
            Self::Audit => "audit",
            Self::AuditByRequest => "audit_by_request",
            Self::EntityChainHeads => "entity_chain_heads",
            Self::VectorEvidence => "vector_evidence",
            Self::VectorObservations => "vector_observations",
            Self::VectorEvidenceIndex => "vector_evidence_index",
            Self::IdempotencyLocators => "idempotency_locators",
            Self::ProvenanceLocators => "provenance_locators",
            Self::AuditByRequestLocators => "audit_by_request_locators",
            Self::HistoryTombstones => "history_tombstones",
            Self::OutboxStatus => "outbox_status",
            Self::ApplicationInstallationCampaigns => "application_installation_campaigns",
        }
    }

    fn decode(value: u8) -> Result<Self, JournalCodecError> {
        match value {
            1 => Ok(Self::Meta),
            2 => Ok(Self::Entities),
            3 => Ok(Self::SecondaryIndexes),
            4 => Ok(Self::IndexEpochs),
            5 => Ok(Self::Idempotency),
            6 => Ok(Self::IdempotencyPending),
            7 => Ok(Self::Events),
            8 => Ok(Self::EventRoutes),
            9 => Ok(Self::Outbox),
            10 => Ok(Self::Provenance),
            11 => Ok(Self::Commits),
            12 => Ok(Self::Audit),
            13 => Ok(Self::AuditByRequest),
            14 => Ok(Self::EntityChainHeads),
            15 => Ok(Self::VectorEvidence),
            16 => Ok(Self::VectorObservations),
            17 => Ok(Self::VectorEvidenceIndex),
            18 => Ok(Self::IdempotencyLocators),
            19 => Ok(Self::ProvenanceLocators),
            20 => Ok(Self::AuditByRequestLocators),
            21 => Ok(Self::HistoryTombstones),
            22 => Ok(Self::OutboxStatus),
            23 => Ok(Self::ApplicationInstallationCampaigns),
            _ => Err(JournalCodecError::UnknownTable),
        }
    }

    pub(crate) const fn composite(self) -> riffdb_storage_api::CompositeTableV1 {
        match self {
            Self::HistoryTombstones => riffdb_storage_api::CompositeTableV1::HistoryTombstones,
            Self::OutboxStatus => riffdb_storage_api::CompositeTableV1::OutboxStatus,
            Self::ApplicationInstallationCampaigns => {
                riffdb_storage_api::CompositeTableV1::ApplicationInstallationCampaigns
            }
            Self::Meta => riffdb_storage_api::CompositeTableV1::Meta,
            Self::Entities => riffdb_storage_api::CompositeTableV1::Entities,
            Self::SecondaryIndexes => riffdb_storage_api::CompositeTableV1::SecondaryIndexes,
            Self::IndexEpochs => riffdb_storage_api::CompositeTableV1::IndexEpochs,
            Self::Idempotency => riffdb_storage_api::CompositeTableV1::Idempotency,
            Self::IdempotencyPending => riffdb_storage_api::CompositeTableV1::IdempotencyPending,
            Self::Events => riffdb_storage_api::CompositeTableV1::Events,
            Self::EventRoutes => riffdb_storage_api::CompositeTableV1::EventRoutes,
            Self::Outbox => riffdb_storage_api::CompositeTableV1::Outbox,
            Self::Provenance => riffdb_storage_api::CompositeTableV1::Provenance,
            Self::Commits => riffdb_storage_api::CompositeTableV1::Commits,
            Self::Audit => riffdb_storage_api::CompositeTableV1::Audit,
            Self::AuditByRequest => riffdb_storage_api::CompositeTableV1::AuditByRequest,
            Self::EntityChainHeads => riffdb_storage_api::CompositeTableV1::EntityChainHeads,
            Self::VectorEvidence => riffdb_storage_api::CompositeTableV1::VectorEvidence,
            Self::VectorObservations => riffdb_storage_api::CompositeTableV1::VectorObservations,
            Self::VectorEvidenceIndex => riffdb_storage_api::CompositeTableV1::VectorEvidenceIndex,
            Self::IdempotencyLocators => riffdb_storage_api::CompositeTableV1::IdempotencyLocators,
            Self::ProvenanceLocators => riffdb_storage_api::CompositeTableV1::ProvenanceLocators,
            Self::AuditByRequestLocators => {
                riffdb_storage_api::CompositeTableV1::AuditByRequestLocators
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum JournalFrameKind {
    Command = 1,
    ServiceAudit = 2,
    RetentionPrune = 3,
    SourceReclamation = 4,
    SagaTransition = 5,
}

impl JournalFrameKind {
    fn decode(value: u8) -> Result<Self, JournalCodecError> {
        match value {
            1 => Ok(Self::Command),
            2 => Ok(Self::ServiceAudit),
            3 => Ok(Self::RetentionPrune),
            4 => Ok(Self::SourceReclamation),
            5 => Ok(Self::SagaTransition),
            _ => Err(JournalCodecError::UnknownVersion),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum JournalMutation {
    Put {
        table: JournalTable,
        key: Box<[u8]>,
        expected_hash: Option<[u8; HASH_BYTES]>,
        value: Box<[u8]>,
    },
    Delete {
        table: JournalTable,
        key: Box<[u8]>,
        expected_hash: [u8; HASH_BYTES],
    },
}

impl JournalMutation {
    pub(crate) fn put(
        table: JournalTable,
        key: impl Into<Box<[u8]>>,
        value: impl Into<Box<[u8]>>,
    ) -> Result<Self, JournalCodecError> {
        let key = key.into();
        let value = value.into();
        validate_component(&key)?;
        validate_component(&value)?;
        Ok(Self::Put {
            table,
            key,
            expected_hash: None,
            value,
        })
    }

    pub(crate) fn replace(
        table: JournalTable,
        key: impl Into<Box<[u8]>>,
        expected: &[u8],
        value: impl Into<Box<[u8]>>,
    ) -> Result<Self, JournalCodecError> {
        let key = key.into();
        let value = value.into();
        validate_component(&key)?;
        validate_component(expected)?;
        validate_component(&value)?;
        Ok(Self::Put {
            table,
            key,
            expected_hash: Some(digest(expected)),
            value,
        })
    }

    pub(crate) fn delete_matching(
        table: JournalTable,
        key: impl Into<Box<[u8]>>,
        expected: &[u8],
    ) -> Result<Self, JournalCodecError> {
        let key = key.into();
        validate_component(&key)?;
        validate_component(expected)?;
        Ok(Self::Delete {
            table,
            key,
            expected_hash: digest(expected),
        })
    }

    pub(crate) fn table(&self) -> JournalTable {
        match self {
            Self::Put { table, .. } | Self::Delete { table, .. } => *table,
        }
    }

    pub(crate) fn key(&self) -> &[u8] {
        match self {
            Self::Put { key, .. } | Self::Delete { key, .. } => key,
        }
    }

    pub(crate) fn value(&self) -> Option<&[u8]> {
        match self {
            Self::Put { value, .. } => Some(value),
            Self::Delete { .. } => None,
        }
    }

    pub(crate) fn expected_hash(&self) -> Option<[u8; HASH_BYTES]> {
        match self {
            Self::Put { expected_hash, .. } => *expected_hash,
            Self::Delete { expected_hash, .. } => Some(*expected_hash),
        }
    }

    pub(crate) fn composite(
        &self,
    ) -> Result<riffdb_storage_api::CompositeMutationV1, riffdb_storage_api::StorageValueError>
    {
        match self {
            Self::Put {
                table,
                key,
                expected_hash,
                value,
            } => riffdb_storage_api::CompositeMutationV1::put_checked(
                table.composite(),
                key.clone(),
                *expected_hash,
                value.clone(),
            ),
            Self::Delete {
                table,
                key,
                expected_hash,
            } => riffdb_storage_api::CompositeMutationV1::delete_checked(
                table.composite(),
                key.clone(),
                *expected_hash,
            ),
        }
    }
}

/// A frame-sized mutation encoder used by the live writer path.
///
/// The buffer reserves the durable frame header up front, so record staging
/// writes each key and value directly into its final journal allocation. This
/// avoids retaining one heap object per table mutation and avoids the sizing
/// plus second encoding walk at epoch seal. Decoding deliberately continues to
/// materialize [`JournalMutation`] values because recovery is off the request
/// hot path and benefits from the closed semantic representation.
#[derive(Debug)]
pub(crate) struct JournalMutationBuffer {
    bytes: Vec<u8>,
    mutation_count: u32,
    logical_command_put_count: u16,
    command_audit_count: u16,
    audit_put_count: u16,
    service_audit_closed: bool,
    saga_shape: saga_frame::SagaFrameShape,
    retention_prune_shape: retention_frame::RetentionPruneShape,
    selected_command_segment_bytes: usize,
    raw_command_segment_bytes: usize,
}

impl Default for JournalMutationBuffer {
    fn default() -> Self {
        let mut bytes = Vec::with_capacity(64 * 1024);
        bytes.resize(FRAME_HEADER_BYTES, 0);
        Self {
            bytes,
            mutation_count: 0,
            logical_command_put_count: 0,
            command_audit_count: 0,
            audit_put_count: 0,
            service_audit_closed: true,
            saga_shape: saga_frame::SagaFrameShape::default(),
            retention_prune_shape: retention_frame::RetentionPruneShape::default(),
            selected_command_segment_bytes: 0,
            raw_command_segment_bytes: 0,
        }
    }
}

impl JournalMutationBuffer {
    pub(crate) const fn mutation_count(&self) -> u32 {
        self.mutation_count
    }

    /// Returns the exact logical frame length after the fixed footer is sealed.
    pub(crate) fn encoded_frame_len(&self) -> Result<usize, JournalCodecError> {
        self.bytes
            .len()
            .checked_add(FRAME_FOOTER_BYTES)
            .filter(|size| *size <= MAX_JOURNAL_FRAME_BYTES)
            .ok_or(JournalCodecError::LimitExceeded)
    }

    pub(crate) fn extend(
        &mut self,
        mutations: impl IntoIterator<Item = JournalMutation>,
    ) -> Result<(), JournalCodecError> {
        for mutation in mutations {
            self.push(&mutation)?;
        }
        Ok(())
    }

    pub(crate) fn fits_saga_put(
        &self,
        key_bytes: usize,
        value_bytes: usize,
        allocator_payload_bytes: usize,
        frame_limit: usize,
    ) -> Result<bool, JournalCodecError> {
        let mutations = self.mutation_count as usize + 2;
        let frame_bytes = self
            .encoded_frame_len()?
            .checked_add(2 * MUTATION_HEADER_BYTES + key_bytes + value_bytes)
            .and_then(|size| size.checked_add(allocator_payload_bytes))
            .ok_or(JournalCodecError::LimitExceeded)?;
        if frame_bytes > frame_limit {
            return Ok(false);
        }
        let payload = frame_bytes
            - FRAME_HEADER_BYTES
            - FRAME_FOOTER_BYTES
            - mutations * MUTATION_HEADER_BYTES;
        match recovery_memory::admit_native_layout(mutations, payload) {
            Ok(()) => Ok(true),
            Err(JournalCodecError::LimitExceeded) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Appends a newly sealed command segment without decoding its canonical
    /// bytes again merely to recover counts already proven by the typed
    /// staging path.
    ///
    /// The mutation encoding is byte-identical to a normal `Commits` put. The
    /// supplied count remains checked against the frame's commit and
    /// administration frontiers at seal, while startup recovery independently
    /// decodes the segment and validates the same counts before replay.
    pub(crate) fn push_command_segment(
        &mut self,
        key: impl Into<Box<[u8]>>,
        value: impl Into<Box<[u8]>>,
        command_count: usize,
        raw_envelope_bytes: usize,
    ) -> Result<(), JournalCodecError> {
        let command_count = u16::try_from(command_count)
            .ok()
            .filter(|count| *count != 0)
            .ok_or(JournalCodecError::LimitExceeded)?;
        let audit_count = command_count
            .checked_mul(2)
            .ok_or(JournalCodecError::LimitExceeded)?;
        let mutation = JournalMutation::put(JournalTable::Commits, key, value)?;
        let selected_bytes = mutation
            .value()
            .map(<[u8]>::len)
            .ok_or(JournalCodecError::InvalidValue)?;
        if raw_envelope_bytes < selected_bytes {
            return Err(JournalCodecError::InvalidValue);
        }
        self.push_with_command_counts(&mutation, Some((command_count, audit_count)))?;
        self.selected_command_segment_bytes = self
            .selected_command_segment_bytes
            .checked_add(selected_bytes)
            .ok_or(JournalCodecError::LimitExceeded)?;
        self.raw_command_segment_bytes = self
            .raw_command_segment_bytes
            .checked_add(raw_envelope_bytes)
            .ok_or(JournalCodecError::LimitExceeded)?;
        Ok(())
    }

    fn push(&mut self, mutation: &JournalMutation) -> Result<(), JournalCodecError> {
        self.push_with_command_counts(mutation, None)
    }

    fn push_with_command_counts(
        &mut self,
        mutation: &JournalMutation,
        proven_command_counts: Option<(u16, u16)>,
    ) -> Result<(), JournalCodecError> {
        let key = mutation.key();
        let value = mutation.value();
        validate_component(key)?;
        if let Some(value) = value {
            validate_component(value)?;
        }
        let added = MUTATION_HEADER_BYTES
            .checked_add(key.len())
            .and_then(|size| size.checked_add(value.map_or(0, <[u8]>::len)))
            .ok_or(JournalCodecError::LimitExceeded)?;
        if self
            .bytes
            .len()
            .checked_add(added)
            .and_then(|size| size.checked_add(FRAME_FOOTER_BYTES))
            .is_none_or(|size| size > MAX_JOURNAL_FRAME_BYTES)
        {
            return Err(JournalCodecError::LimitExceeded);
        }
        self.mutation_count = self
            .mutation_count
            .checked_add(1)
            .ok_or(JournalCodecError::LimitExceeded)?;
        if mutation.table() == JournalTable::Commits
            && let Some(value) = value
        {
            let (logical_commands, command_audits) = match proven_command_counts {
                Some(counts) => counts,
                None => (
                    logical_commands_in_commit_value(value)?,
                    logical_command_audits_in_commit_value(value)?,
                ),
            };
            self.logical_command_put_count = self
                .logical_command_put_count
                .checked_add(logical_commands)
                .ok_or(JournalCodecError::LimitExceeded)?;
            self.command_audit_count = self
                .command_audit_count
                .checked_add(command_audits)
                .ok_or(JournalCodecError::LimitExceeded)?;
        }
        if value.is_some() && mutation.table() == JournalTable::Audit {
            self.audit_put_count = self
                .audit_put_count
                .checked_add(1)
                .ok_or(JournalCodecError::LimitExceeded)?;
        }
        self.service_audit_closed &= service_audit_mutation_is_closed(mutation);
        self.saga_shape.observe(mutation);
        self.retention_prune_shape.observe(mutation);
        self.bytes.push(mutation.table() as u8);
        self.bytes.push(u8::from(value.is_none()));
        self.bytes
            .push(u8::from(mutation.expected_hash().is_some()));
        self.bytes.push(0);
        self.bytes.extend_from_slice(
            &u32::try_from(key.len())
                .map_err(|_| JournalCodecError::LimitExceeded)?
                .to_be_bytes(),
        );
        self.bytes.extend_from_slice(
            &value
                .map(|bytes| u32::try_from(bytes.len()))
                .transpose()
                .map_err(|_| JournalCodecError::LimitExceeded)?
                .unwrap_or(DELETE_VALUE_LENGTH)
                .to_be_bytes(),
        );
        self.bytes
            .extend_from_slice(&mutation.expected_hash().unwrap_or([0; HASH_BYTES]));
        self.bytes.extend_from_slice(key);
        if let Some(value) = value {
            self.bytes.extend_from_slice(value);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn finish(
        mut self,
        database_id: DatabaseId,
        kind: JournalFrameKind,
        predecessor_sequence: Option<CommitSequence>,
        covered_sequence: Option<CommitSequence>,
        predecessor_administration_sequence: Option<AdministrationSequence>,
        covered_administration_sequence: Option<AdministrationSequence>,
        transition_count: u16,
        command_count: u16,
        audit_count: u16,
        previous_hash: [u8; HASH_BYTES],
        changelog: Option<FrameChangelogBinding>,
    ) -> Result<EncodedJournalFrame, JournalCodecError> {
        let payload_len = self
            .bytes
            .len()
            .checked_sub(FRAME_HEADER_BYTES)
            .ok_or(JournalCodecError::InvalidValue)?;
        let total_len = self
            .bytes
            .len()
            .checked_add(FRAME_FOOTER_BYTES)
            .ok_or(JournalCodecError::LimitExceeded)?;
        if transition_count == 0
            || usize::from(transition_count) > MAX_JOURNAL_TRANSITIONS
            || self.mutation_count == 0
            || total_len > MAX_JOURNAL_FRAME_BYTES
            || sequence_delta(
                predecessor_sequence.map(CommitSequence::get),
                covered_sequence.map(CommitSequence::get),
            ) != Some(u64::from(command_count))
            || sequence_delta(
                predecessor_administration_sequence.map(AdministrationSequence::get),
                covered_administration_sequence.map(AdministrationSequence::get),
            ) != Some(u64::from(audit_count))
            || self.logical_command_put_count != command_count
            || (kind != JournalFrameKind::SagaTransition && self.saga_shape.saga_puts_present())
            || match kind {
                JournalFrameKind::Command => {
                    transition_count != command_count
                        || command_count == 0
                        || (self.audit_put_count != audit_count
                            && self.command_audit_count != audit_count)
                }
                JournalFrameKind::RetentionPrune => {
                    transition_count != 1
                        || command_count != 0
                        || audit_count != 0
                        || !self.retention_prune_shape.valid(covered_sequence)
                }
                JournalFrameKind::SourceReclamation => true,
                JournalFrameKind::SagaTransition => {
                    changelog.is_none() || !self.saga_shape.valid(database_id, transition_count)
                }
                JournalFrameKind::ServiceAudit => {
                    transition_count != audit_count
                        || command_count != 0
                        || self.audit_put_count != audit_count
                        || !self.service_audit_closed
                }
            }
        {
            return Err(JournalCodecError::InvalidValue);
        }
        if changelog.is_some() {
            let count = usize::try_from(self.mutation_count)
                .map_err(|_| JournalCodecError::LimitExceeded)?;
            let payload = payload_len
                .checked_sub(
                    count
                        .checked_mul(MUTATION_HEADER_BYTES)
                        .ok_or(JournalCodecError::LimitExceeded)?,
                )
                .ok_or(JournalCodecError::InvalidValue)?;
            recovery_memory::admit_native_layout(count, payload)?;
        }
        let header = &mut self.bytes[..FRAME_HEADER_BYTES];
        header[0..8].copy_from_slice(&FRAME_MAGIC);
        let version = if kind == JournalFrameKind::SagaTransition {
            SAGA_JOURNAL_FRAME_VERSION
        } else {
            FORMAT_VERSION
        };
        header[8..10].copy_from_slice(&version.to_be_bytes());
        header[10..26].copy_from_slice(database_id.as_bytes());
        header[26] = kind as u8;
        header[27] = 0;
        header[28..36].copy_from_slice(&encode_commit_frontier(predecessor_sequence));
        header[36..44].copy_from_slice(&encode_commit_frontier(covered_sequence));
        header[44..52].copy_from_slice(&encode_administration_frontier(
            predecessor_administration_sequence,
        ));
        header[52..60].copy_from_slice(&encode_administration_frontier(
            covered_administration_sequence,
        ));
        header[60..62].copy_from_slice(&transition_count.to_be_bytes());
        header[62..64].copy_from_slice(&command_count.to_be_bytes());
        header[64..66].copy_from_slice(&audit_count.to_be_bytes());
        header[66..68].copy_from_slice(&0_u16.to_be_bytes());
        header[68..72].copy_from_slice(&self.mutation_count.to_be_bytes());
        header[72..76].copy_from_slice(
            &u32::try_from(payload_len)
                .map_err(|_| JournalCodecError::LimitExceeded)?
                .to_be_bytes(),
        );
        header[76..108].copy_from_slice(&previous_hash);
        header[FRAME_HEADER_BYTES_V2..FRAME_HEADER_BYTES]
            .copy_from_slice(&FrameChangelogBinding::encode(changelog.as_ref()));
        let frame_hash = digest(&self.bytes);
        self.bytes.extend_from_slice(&FOOTER_MAGIC);
        self.bytes.extend_from_slice(
            &u64::try_from(total_len)
                .map_err(|_| JournalCodecError::LimitExceeded)?
                .to_be_bytes(),
        );
        self.bytes.extend_from_slice(&frame_hash);
        Ok(EncodedJournalFrame {
            kind,
            bytes: Arc::from(self.bytes),
            frame_hash,
            transition_count,
            command_count,
            audit_count,
            covered_sequence,
            covered_administration_sequence,
            selected_command_segment_bytes: self.selected_command_segment_bytes,
            raw_command_segment_bytes: self.raw_command_segment_bytes,
            raw_equivalent_frame_bytes: total_len
                .checked_sub(self.selected_command_segment_bytes)
                .and_then(|bytes| bytes.checked_add(self.raw_command_segment_bytes))
                .ok_or(JournalCodecError::LimitExceeded)?,
            records_changelog: changelog.is_some(),
        })
    }
}

fn mutation_put_count(
    mutations: &[JournalMutation],
    table: JournalTable,
) -> Result<u16, JournalCodecError> {
    u16::try_from(
        mutations
            .iter()
            .filter(|mutation| mutation.table() == table && mutation.value().is_some())
            .count(),
    )
    .map_err(|_| JournalCodecError::LimitExceeded)
}

fn logical_command_put_count(mutations: &[JournalMutation]) -> Result<u16, JournalCodecError> {
    mutations
        .iter()
        .filter(|mutation| mutation.table() == JournalTable::Commits)
        .filter_map(JournalMutation::value)
        .try_fold(0_u16, |count, value| {
            count
                .checked_add(logical_commands_in_commit_value(value)?)
                .ok_or(JournalCodecError::LimitExceeded)
        })
}

fn logical_command_audit_count(mutations: &[JournalMutation]) -> Result<u16, JournalCodecError> {
    mutations
        .iter()
        .filter(|mutation| mutation.table() == JournalTable::Commits)
        .filter_map(JournalMutation::value)
        .try_fold(0_u16, |count, value| {
            count
                .checked_add(logical_command_audits_in_commit_value(value)?)
                .ok_or(JournalCodecError::LimitExceeded)
        })
}

/// Counts the logical commands represented by one authoritative commit put.
/// Historical commit and capsule revisions occupy one row per command. A V1
/// segment occupies one row for a bounded, contiguous command group.
fn logical_commands_in_commit_value(value: &[u8]) -> Result<u16, JournalCodecError> {
    match riffdb_storage_api::decode_command_segment_v1(value) {
        Ok(segment) => u16::try_from(segment.value().commands().len())
            .map_err(|_| JournalCodecError::LimitExceeded),
        // Every pre-segment authority revision represents exactly one logical
        // command. This layer deliberately does not attempt all historical
        // decoders; startup recovery performs complete record validation after
        // the frame checksum and mutation bounds have been proven.
        Err(_) => Ok(1),
    }
}

/// Counts the command-owned service-audit members carried by a segment.
/// Historical commit rows carry no embedded audit authority.
fn logical_command_audits_in_commit_value(value: &[u8]) -> Result<u16, JournalCodecError> {
    match riffdb_storage_api::decode_command_segment_v1(value) {
        Ok(segment) => u16::try_from(segment.value().commands().len())
            .ok()
            .and_then(|commands| commands.checked_mul(2))
            .ok_or(JournalCodecError::LimitExceeded),
        Err(_) => Ok(0),
    }
}

#[path = "journal/retention_frame.rs"]
mod retention_frame;

#[path = "journal/saga_frame.rs"]
mod saga_frame;

mod source_reclamation;
pub(crate) use source_reclamation::{SourceReceiptPreimage, SourceReclamationProof};

fn service_audit_mutation_is_closed(mutation: &JournalMutation) -> bool {
    match mutation.table() {
        JournalTable::Audit | JournalTable::AuditByRequest => mutation.value().is_some(),
        JournalTable::Meta => {
            (mutation.value().is_some()
                && mutation.key() == crate::layout::META_ADMINISTRATION_SEQUENCE.as_bytes())
                // ADR-0186 adds exactly this checked physical allocator domain.
                // No journal field, table tag, or existing metadata meaning changes.
                // Successful shape validation does not authorize replay into an
                // inactive database: the checkpoint owner must validate V3 roots.
                || crate::changelog_v3::journal_allocator_assignment(mutation).is_ok()
        }
        JournalTable::Entities
        | JournalTable::SecondaryIndexes
        | JournalTable::IndexEpochs
        | JournalTable::Idempotency
        | JournalTable::IdempotencyPending
        | JournalTable::IdempotencyLocators
        | JournalTable::ProvenanceLocators
        | JournalTable::AuditByRequestLocators
        | JournalTable::Events
        | JournalTable::EventRoutes
        | JournalTable::Outbox
        | JournalTable::Provenance
        | JournalTable::Commits
        | JournalTable::EntityChainHeads
        | JournalTable::VectorEvidence
        | JournalTable::VectorObservations
        | JournalTable::VectorEvidenceIndex
        | JournalTable::HistoryTombstones
        | JournalTable::OutboxStatus
        | JournalTable::ApplicationInstallationCampaigns => false,
    }
}

fn sequence_delta(previous: Option<u64>, covered: Option<u64>) -> Option<u64> {
    match (previous, covered) {
        (None, None) => Some(0),
        (None, Some(covered)) => Some(covered),
        (Some(previous), Some(covered)) => covered.checked_sub(previous),
        (Some(_), None) => None,
    }
}

fn encode_commit_frontier(sequence: Option<CommitSequence>) -> [u8; 8] {
    sequence.map_or(0, CommitSequence::get).to_be_bytes()
}

fn encode_administration_frontier(sequence: Option<AdministrationSequence>) -> [u8; 8] {
    sequence
        .map_or(0, AdministrationSequence::get)
        .to_be_bytes()
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct JournalFileHeader {
    database_id: DatabaseId,
    checkpoint_sequence: Option<CommitSequence>,
    checkpoint_administration_sequence: Option<AdministrationSequence>,
    checkpoint_frame_hash: [u8; HASH_BYTES],
}

impl JournalFileHeader {
    #[cfg(test)]
    pub(crate) fn new(
        database_id: DatabaseId,
        checkpoint_sequence: Option<CommitSequence>,
        checkpoint_frame_hash: [u8; HASH_BYTES],
    ) -> Self {
        Self::with_frontiers(
            database_id,
            checkpoint_sequence,
            None,
            checkpoint_frame_hash,
        )
    }

    pub(crate) fn with_frontiers(
        database_id: DatabaseId,
        checkpoint_sequence: Option<CommitSequence>,
        checkpoint_administration_sequence: Option<AdministrationSequence>,
        checkpoint_frame_hash: [u8; HASH_BYTES],
    ) -> Self {
        Self {
            database_id,
            checkpoint_sequence,
            checkpoint_administration_sequence,
            checkpoint_frame_hash,
        }
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub(crate) fn encode(&self) -> [u8; FILE_HEADER_BYTES] {
        let mut bytes = [0_u8; FILE_HEADER_BYTES];
        bytes[..8].copy_from_slice(&FILE_MAGIC);
        bytes[8..10].copy_from_slice(&FORMAT_VERSION.to_be_bytes());
        bytes[10..26].copy_from_slice(self.database_id.as_bytes());
        bytes[26..34].copy_from_slice(
            &self
                .checkpoint_sequence
                .map_or(0, riffdb_types::CommitSequence::get)
                .to_be_bytes(),
        );
        bytes[34..42].copy_from_slice(
            &self
                .checkpoint_administration_sequence
                .map_or(0, riffdb_types::AdministrationSequence::get)
                .to_be_bytes(),
        );
        bytes[42..74].copy_from_slice(&self.checkpoint_frame_hash);
        let checksum = digest(&bytes[..74]);
        bytes[74..].copy_from_slice(&checksum);
        bytes
    }

    pub(crate) fn database_id(&self) -> DatabaseId {
        self.database_id
    }

    pub(crate) fn checkpoint_sequence(&self) -> Option<CommitSequence> {
        self.checkpoint_sequence
    }

    pub(crate) fn checkpoint_administration_sequence(&self) -> Option<AdministrationSequence> {
        self.checkpoint_administration_sequence
    }

    pub(crate) fn checkpoint_frame_hash(&self) -> [u8; HASH_BYTES] {
        self.checkpoint_frame_hash
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ExtentHeader {
    logical: JournalFileHeader,
    generation: u64,
    slot: u16,
    /// Stamped data capacity: the configured size, or the legacy size of an
    /// extent written before ADR-0263 that recovery must still read.
    data_bytes: usize,
    /// Header rewrite count within one generation. The selected slot is the
    /// highest (generation, revision); a crash while writing the other slot
    /// falls back to the previous header.
    revision: u64,
    /// Physical position of the first frame after `logical`'s checkpoint. The
    /// frames before it are materialized history that the extent retains
    /// (ADR-0263); recovery scans from here.
    anchor_position: usize,
}

impl ExtentHeader {
    #[cfg(test)]
    fn initial(logical: JournalFileHeader) -> Self {
        Self::initial_with_capacity(logical, EXTENT_DATA_BYTES)
    }

    fn initial_with_capacity(logical: JournalFileHeader, data_bytes: usize) -> Self {
        Self {
            logical,
            generation: 1,
            slot: 0,
            data_bytes,
            revision: 0,
            anchor_position: EXTENT_DATA_OFFSET,
        }
    }

    /// The same generation with its checkpoint anchor advanced to
    /// `anchor_position`, written to the other slot at the next revision.
    /// Frames before the anchor stay in place as retained history.
    fn anchored(
        &self,
        logical: JournalFileHeader,
        anchor_position: usize,
    ) -> Result<Self, JournalIoError> {
        if anchor_position < self.anchor_position
            || anchor_position > extent_file_bytes(self.data_bytes)
            || !anchor_position.is_multiple_of(EXTENT_FRAME_ALIGNMENT)
            || logical.database_id() != self.logical.database_id()
        {
            return Err(JournalIoError::Corrupt);
        }
        Ok(Self {
            logical,
            generation: self.generation,
            slot: if self.slot == 0 { 1 } else { 0 },
            data_bytes: self.data_bytes,
            revision: self
                .revision
                .checked_add(1)
                .ok_or(JournalIoError::Corrupt)?,
            anchor_position,
        })
    }

    fn successor(&self, logical: JournalFileHeader) -> Result<Self, JournalIoError> {
        Ok(Self {
            logical,
            generation: self
                .generation
                .checked_add(1)
                .ok_or(JournalIoError::Corrupt)?,
            slot: if self.slot == 0 { 1 } else { 0 },
            data_bytes: self.data_bytes,
            revision: 0,
            anchor_position: EXTENT_DATA_OFFSET,
        })
    }

    fn encode(&self) -> [u8; EXTENT_HEADER_SLOT_BYTES] {
        let mut bytes = [0_u8; EXTENT_HEADER_SLOT_BYTES];
        bytes[..8].copy_from_slice(&EXTENT_MAGIC);
        bytes[8..10].copy_from_slice(&EXTENT_FORMAT_VERSION.to_be_bytes());
        bytes[104..112].copy_from_slice(&self.revision.to_be_bytes());
        bytes[112..120].copy_from_slice(
            &u64::try_from(self.anchor_position)
                .expect("extent anchor is bounded")
                .to_be_bytes(),
        );
        bytes[10..12].copy_from_slice(&self.slot.to_be_bytes());
        bytes[12..16].copy_from_slice(
            &u32::try_from(EXTENT_HEADER_SLOT_BYTES)
                .expect("extent header is bounded")
                .to_be_bytes(),
        );
        bytes[16..32].copy_from_slice(self.logical.database_id().as_bytes());
        bytes[32..40].copy_from_slice(&self.generation.to_be_bytes());
        bytes[40..48].copy_from_slice(
            &self
                .logical
                .checkpoint_sequence()
                .map_or(0, CommitSequence::get)
                .to_be_bytes(),
        );
        bytes[48..56].copy_from_slice(
            &self
                .logical
                .checkpoint_administration_sequence()
                .map_or(0, AdministrationSequence::get)
                .to_be_bytes(),
        );
        bytes[56..88].copy_from_slice(&self.logical.checkpoint_frame_hash());
        bytes[88..96].copy_from_slice(
            &u64::try_from(EXTENT_DATA_OFFSET)
                .expect("extent data offset is bounded")
                .to_be_bytes(),
        );
        bytes[96..104].copy_from_slice(
            &u64::try_from(self.data_bytes)
                .expect("extent data capacity is bounded")
                .to_be_bytes(),
        );
        let checksum = digest(&bytes[..EXTENT_HEADER_CHECKSUM_OFFSET]);
        bytes[EXTENT_HEADER_CHECKSUM_OFFSET..].copy_from_slice(&checksum);
        bytes
    }

    fn decode(bytes: &[u8], expected_slot: u16) -> Result<Self, JournalCodecError> {
        if bytes.len() != EXTENT_HEADER_SLOT_BYTES {
            return Err(JournalCodecError::Truncated);
        }
        let version = read_u16(bytes, 8)?;
        if bytes[..8] != EXTENT_MAGIC
            || (version != EXTENT_FORMAT_VERSION && version != EXTENT_HEADER_VERSION_V3)
            || read_u16(bytes, 10)? != expected_slot
            || usize::try_from(read_u32(bytes, 12)?).ok() != Some(EXTENT_HEADER_SLOT_BYTES)
            || usize::try_from(read_u64(bytes, 88)?).ok() != Some(EXTENT_DATA_OFFSET)
            || !usize::try_from(read_u64(bytes, 96)?).is_ok_and(known_extent_data_bytes)
        {
            return Err(JournalCodecError::UnknownVersion);
        }
        if digest(&bytes[..EXTENT_HEADER_CHECKSUM_OFFSET]).as_slice()
            != &bytes[EXTENT_HEADER_CHECKSUM_OFFSET..]
        {
            return Err(JournalCodecError::Checksum);
        }
        let reserved_from = if version == EXTENT_HEADER_VERSION_V3 {
            104
        } else {
            120
        };
        if bytes[reserved_from..EXTENT_HEADER_CHECKSUM_OFFSET]
            .iter()
            .any(|byte| *byte != 0)
        {
            return Err(JournalCodecError::InvalidValue);
        }
        let data_bytes =
            usize::try_from(read_u64(bytes, 96)?).map_err(|_| JournalCodecError::InvalidValue)?;
        let (revision, anchor_position) = if version == EXTENT_HEADER_VERSION_V3 {
            (0, EXTENT_DATA_OFFSET)
        } else {
            let anchor_position = usize::try_from(read_u64(bytes, 112)?)
                .map_err(|_| JournalCodecError::InvalidValue)?;
            if anchor_position < EXTENT_DATA_OFFSET
                || anchor_position > extent_file_bytes(data_bytes)
                || !anchor_position.is_multiple_of(EXTENT_FRAME_ALIGNMENT)
            {
                return Err(JournalCodecError::InvalidValue);
            }
            (read_u64(bytes, 104)?, anchor_position)
        };
        let database_id = DatabaseId::from_bytes(read_array::<16>(bytes, 16)?)
            .map_err(|_| JournalCodecError::InvalidValue)?;
        let generation = read_u64(bytes, 32)?;
        if generation == 0 {
            return Err(JournalCodecError::InvalidValue);
        }
        let checkpoint = read_u64(bytes, 40)?;
        let checkpoint_sequence = if checkpoint == 0 {
            None
        } else {
            Some(CommitSequence::new(checkpoint).ok_or(JournalCodecError::InvalidValue)?)
        };
        let checkpoint_administration_sequence = AdministrationSequence::new(read_u64(bytes, 48)?);
        Ok(Self {
            logical: JournalFileHeader::with_frontiers(
                database_id,
                checkpoint_sequence,
                checkpoint_administration_sequence,
                read_array::<HASH_BYTES>(bytes, 56)?,
            ),
            generation,
            slot: expected_slot,
            data_bytes,
            revision,
            anchor_position,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ExtentState {
    header: ExtentHeader,
    next_position: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct JournalFrame {
    format_version: u16,
    database_id: DatabaseId,
    kind: JournalFrameKind,
    predecessor_sequence: Option<CommitSequence>,
    covered_sequence: Option<CommitSequence>,
    predecessor_administration_sequence: Option<AdministrationSequence>,
    covered_administration_sequence: Option<AdministrationSequence>,
    transition_count: u16,
    command_count: u16,
    audit_count: u16,
    previous_hash: [u8; HASH_BYTES],
    mutations: Vec<JournalMutation>,
    changelog: Option<FrameChangelogBinding>,
    source_reclamation: Option<SourceReclamationProof>,
}

/// The V3 changelog binding a journaled frame's receipt is derived with, beyond
/// the database identity and frontiers the frame header already carries. It is
/// recorded in the frame so a retained extent re-derives its receipts without
/// the history state that existed when it was written.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct FrameChangelogBinding {
    history_incarnation: u64,
    predecessor: Option<riffdb_storage_api::ChangelogTransactionSequence>,
    sequence: riffdb_storage_api::ChangelogTransactionSequence,
    prior_history_hash: [u8; HASH_BYTES],
    catalog_digest: [u8; HASH_BYTES],
}

impl FrameChangelogBinding {
    pub(crate) fn new(
        binding: &riffdb_storage_api::AuthoritativeTransactionBindingV3,
        catalog_digest: [u8; HASH_BYTES],
    ) -> Self {
        Self {
            history_incarnation: binding.history_incarnation,
            predecessor: binding.predecessor,
            sequence: binding.sequence,
            prior_history_hash: binding.prior_history_hash,
            catalog_digest,
        }
    }

    pub(crate) const fn assigned_sequence(
        &self,
    ) -> riffdb_storage_api::ChangelogTransactionSequence {
        self.sequence
    }

    /// The complete binding, with identity and frontiers taken from the frame.
    pub(crate) fn binding(
        &self,
        frame: &JournalFrame,
    ) -> riffdb_storage_api::AuthoritativeTransactionBindingV3 {
        riffdb_storage_api::AuthoritativeTransactionBindingV3 {
            database_id: frame.database_id,
            history_incarnation: self.history_incarnation,
            predecessor: self.predecessor,
            sequence: self.sequence,
            predecessor_frontier: riffdb_types::DualFrontier::new(
                frame.predecessor_sequence,
                frame.predecessor_administration_sequence,
            ),
            covered_frontier: riffdb_types::DualFrontier::new(
                frame.covered_sequence,
                frame.covered_administration_sequence,
            ),
            prior_history_hash: self.prior_history_hash,
        }
    }

    pub(crate) const fn catalog_digest(&self) -> [u8; HASH_BYTES] {
        self.catalog_digest
    }

    fn encode(binding: Option<&Self>) -> [u8; FRAME_BINDING_BYTES] {
        let mut bytes = [0_u8; FRAME_BINDING_BYTES];
        if let Some(binding) = binding {
            bytes[0] = 1;
            bytes[8..16].copy_from_slice(&binding.history_incarnation.to_be_bytes());
            bytes[16..24].copy_from_slice(
                &binding
                    .predecessor
                    .map_or(0, riffdb_storage_api::ChangelogTransactionSequence::get)
                    .to_be_bytes(),
            );
            bytes[24..32].copy_from_slice(&binding.sequence.get().to_be_bytes());
            bytes[32..64].copy_from_slice(&binding.prior_history_hash);
            bytes[64..96].copy_from_slice(&binding.catalog_digest);
        }
        bytes
    }

    fn decode(bytes: &[u8]) -> Result<Option<Self>, JournalCodecError> {
        let bytes = bytes
            .get(..FRAME_BINDING_BYTES)
            .ok_or(JournalCodecError::Truncated)?;
        if bytes[1..8].iter().any(|byte| *byte != 0) {
            return Err(JournalCodecError::InvalidValue);
        }
        match bytes[0] {
            0 if bytes.iter().all(|byte| *byte == 0) => Ok(None),
            1 => {
                let history_incarnation = read_u64(bytes, 8)?;
                let sequence =
                    riffdb_storage_api::ChangelogTransactionSequence::new(read_u64(bytes, 24)?)
                        .ok_or(JournalCodecError::InvalidValue)?;
                let predecessor =
                    riffdb_storage_api::ChangelogTransactionSequence::new(read_u64(bytes, 16)?);
                if history_incarnation == 0
                    || predecessor
                        .map(riffdb_storage_api::ChangelogTransactionSequence::get)
                        .and_then(|value| value.checked_add(1))
                        .is_some_and(|next| next != sequence.get())
                {
                    return Err(JournalCodecError::InvalidValue);
                }
                Ok(Some(Self {
                    history_incarnation,
                    predecessor,
                    sequence,
                    prior_history_hash: read_array::<HASH_BYTES>(bytes, 32)?,
                    catalog_digest: read_array::<HASH_BYTES>(bytes, 64)?,
                }))
            }
            _ => Err(JournalCodecError::InvalidValue),
        }
    }
}

impl JournalFrame {
    /// Records a changelog binding on a constructed frame, for fixtures that
    /// build frames outside the ordered writer.
    #[cfg(test)]
    pub(crate) fn with_changelog(self, changelog: Option<FrameChangelogBinding>) -> Self {
        Self { changelog, ..self }
    }

    /// The recorded changelog binding, absent for a version 2 frame or a frame
    /// written before the source adopted V3 history.
    pub(crate) const fn changelog(&self) -> Option<&FrameChangelogBinding> {
        self.changelog.as_ref()
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn encode_buffered_command(
        database_id: DatabaseId,
        predecessor_sequence: Option<CommitSequence>,
        covered_sequence: Option<CommitSequence>,
        predecessor_administration_sequence: Option<AdministrationSequence>,
        covered_administration_sequence: Option<AdministrationSequence>,
        command_count: u16,
        previous_hash: [u8; HASH_BYTES],
        mutations: JournalMutationBuffer,
        changelog: Option<FrameChangelogBinding>,
    ) -> Result<EncodedJournalFrame, JournalCodecError> {
        let audit_count = sequence_delta(
            predecessor_administration_sequence.map(AdministrationSequence::get),
            covered_administration_sequence.map(AdministrationSequence::get),
        )
        .and_then(|count| u16::try_from(count).ok())
        .ok_or(JournalCodecError::LimitExceeded)?;
        mutations.finish(
            database_id,
            JournalFrameKind::Command,
            predecessor_sequence,
            covered_sequence,
            predecessor_administration_sequence,
            covered_administration_sequence,
            command_count,
            command_count,
            audit_count,
            previous_hash,
            changelog,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn encode_buffered_service_audit(
        database_id: DatabaseId,
        application_sequence: Option<CommitSequence>,
        predecessor_administration_sequence: Option<AdministrationSequence>,
        covered_administration_sequence: Option<AdministrationSequence>,
        audit_count: u16,
        previous_hash: [u8; HASH_BYTES],
        mutations: JournalMutationBuffer,
        changelog: Option<FrameChangelogBinding>,
    ) -> Result<EncodedJournalFrame, JournalCodecError> {
        mutations.finish(
            database_id,
            JournalFrameKind::ServiceAudit,
            application_sequence,
            application_sequence,
            predecessor_administration_sequence,
            covered_administration_sequence,
            audit_count,
            0,
            audit_count,
            previous_hash,
            changelog,
        )
    }

    pub(crate) fn encode_buffered_saga(
        database_id: DatabaseId,
        application_sequence: Option<CommitSequence>,
        administration_sequence: Option<AdministrationSequence>,
        transition_count: u16,
        previous_hash: [u8; HASH_BYTES],
        mutations: JournalMutationBuffer,
        changelog: FrameChangelogBinding,
    ) -> Result<EncodedJournalFrame, JournalCodecError> {
        mutations.finish(
            database_id,
            JournalFrameKind::SagaTransition,
            application_sequence,
            application_sequence,
            administration_sequence,
            administration_sequence,
            transition_count,
            0,
            0,
            previous_hash,
            Some(changelog),
        )
    }

    #[cfg(test)]
    pub(crate) fn new(
        database_id: DatabaseId,
        first_sequence: CommitSequence,
        last_sequence: CommitSequence,
        command_count: u16,
        previous_hash: [u8; HASH_BYTES],
        mutations: Vec<JournalMutation>,
    ) -> Result<Self, JournalCodecError> {
        let predecessor_sequence = if first_sequence == CommitSequence::first() {
            None
        } else {
            CommitSequence::new(first_sequence.get().saturating_sub(1))
        };
        Self::command(
            database_id,
            predecessor_sequence,
            Some(last_sequence),
            None,
            None,
            command_count,
            previous_hash,
            mutations,
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn command(
        database_id: DatabaseId,
        predecessor_sequence: Option<CommitSequence>,
        covered_sequence: Option<CommitSequence>,
        predecessor_administration_sequence: Option<AdministrationSequence>,
        covered_administration_sequence: Option<AdministrationSequence>,
        command_count: u16,
        previous_hash: [u8; HASH_BYTES],
        mutations: Vec<JournalMutation>,
    ) -> Result<Self, JournalCodecError> {
        let audit_count = sequence_delta(
            predecessor_administration_sequence.map(AdministrationSequence::get),
            covered_administration_sequence.map(AdministrationSequence::get),
        )
        .and_then(|count| u16::try_from(count).ok())
        .ok_or(JournalCodecError::LimitExceeded)?;
        Self::checked(
            database_id,
            JournalFrameKind::Command,
            predecessor_sequence,
            covered_sequence,
            predecessor_administration_sequence,
            covered_administration_sequence,
            command_count,
            command_count,
            audit_count,
            previous_hash,
            mutations,
        )
    }

    #[cfg(test)]
    pub(crate) fn service_audit(
        database_id: DatabaseId,
        application_sequence: Option<CommitSequence>,
        predecessor_administration_sequence: Option<AdministrationSequence>,
        covered_administration_sequence: Option<AdministrationSequence>,
        audit_count: u16,
        previous_hash: [u8; HASH_BYTES],
        mutations: Vec<JournalMutation>,
    ) -> Result<Self, JournalCodecError> {
        Self::checked(
            database_id,
            JournalFrameKind::ServiceAudit,
            application_sequence,
            application_sequence,
            predecessor_administration_sequence,
            covered_administration_sequence,
            audit_count,
            0,
            audit_count,
            previous_hash,
            mutations,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn checked(
        database_id: DatabaseId,
        kind: JournalFrameKind,
        predecessor_sequence: Option<CommitSequence>,
        covered_sequence: Option<CommitSequence>,
        predecessor_administration_sequence: Option<AdministrationSequence>,
        covered_administration_sequence: Option<AdministrationSequence>,
        transition_count: u16,
        command_count: u16,
        audit_count: u16,
        previous_hash: [u8; HASH_BYTES],
        mutations: Vec<JournalMutation>,
    ) -> Result<Self, JournalCodecError> {
        Self::checked_with(
            database_id,
            kind,
            predecessor_sequence,
            covered_sequence,
            predecessor_administration_sequence,
            covered_administration_sequence,
            transition_count,
            command_count,
            audit_count,
            previous_hash,
            mutations,
            true,
        )
    }

    /// `derive_counts` re-derives the command and command-audit counts from
    /// every command segment. Only a frame whose hash equals one recorded from
    /// an already validated frame may skip it (see [`Self::decode_proven`]).
    #[allow(clippy::too_many_arguments)]
    fn checked_with(
        database_id: DatabaseId,
        kind: JournalFrameKind,
        predecessor_sequence: Option<CommitSequence>,
        covered_sequence: Option<CommitSequence>,
        predecessor_administration_sequence: Option<AdministrationSequence>,
        covered_administration_sequence: Option<AdministrationSequence>,
        transition_count: u16,
        command_count: u16,
        audit_count: u16,
        previous_hash: [u8; HASH_BYTES],
        mutations: Vec<JournalMutation>,
        derive_counts: bool,
    ) -> Result<Self, JournalCodecError> {
        if transition_count == 0
            || usize::from(transition_count) > MAX_JOURNAL_TRANSITIONS
            || mutations.is_empty()
            || sequence_delta(
                predecessor_sequence.map(CommitSequence::get),
                covered_sequence.map(CommitSequence::get),
            ) != Some(u64::from(command_count))
            || sequence_delta(
                predecessor_administration_sequence.map(AdministrationSequence::get),
                covered_administration_sequence.map(AdministrationSequence::get),
            ) != Some(u64::from(audit_count))
            || (derive_counts && logical_command_put_count(&mutations)? != command_count)
            || (kind != JournalFrameKind::SagaTransition
                && mutations.iter().any(|mutation| {
                    mutation.table() == JournalTable::ApplicationInstallationCampaigns
                }))
            || match kind {
                JournalFrameKind::Command => {
                    transition_count != command_count
                        || command_count == 0
                        || (derive_counts
                            && mutation_put_count(&mutations, JournalTable::Audit)? != audit_count
                            && logical_command_audit_count(&mutations)? != audit_count)
                }
                JournalFrameKind::RetentionPrune => {
                    transition_count != 1
                        || command_count != 0
                        || audit_count != 0
                        || !retention_frame::retention_prune_shape_is_valid(
                            &mutations,
                            covered_sequence,
                        )
                }
                JournalFrameKind::SagaTransition => {
                    let mut shape = saga_frame::SagaFrameShape::default();
                    for mutation in &mutations {
                        shape.observe(mutation);
                    }
                    !shape.valid(database_id, transition_count)
                }
                JournalFrameKind::SourceReclamation => {
                    transition_count != 1
                        || command_count != 0
                        || audit_count != 0
                        || mutations.len() != 1
                        || crate::changelog_v3::journal_allocator_assignment(&mutations[0]).is_err()
                }
                JournalFrameKind::ServiceAudit => {
                    transition_count != audit_count
                        || command_count != 0
                        || mutation_put_count(&mutations, JournalTable::Audit)? != audit_count
                        || !mutations.iter().all(service_audit_mutation_is_closed)
                }
            }
        {
            return Err(JournalCodecError::InvalidValue);
        }
        let frame = Self {
            format_version: if kind == JournalFrameKind::SagaTransition {
                SAGA_JOURNAL_FRAME_VERSION
            } else {
                FORMAT_VERSION
            },
            database_id,
            kind,
            predecessor_sequence,
            covered_sequence,
            predecessor_administration_sequence,
            covered_administration_sequence,
            transition_count,
            command_count,
            audit_count,
            previous_hash,
            mutations,
            changelog: None,
            source_reclamation: None,
        };
        if frame.encoded_len()? > MAX_JOURNAL_FRAME_BYTES {
            return Err(JournalCodecError::LimitExceeded);
        }
        Ok(frame)
    }

    pub(crate) fn encode(&self) -> Result<EncodedJournalFrame, JournalCodecError> {
        self.encode_as(self.format_version)
    }

    /// A version 2 encoding, as every legacy journal and pre-ADR-0263 extent
    /// holds. Recovery still reads these; only fixtures still write them.
    #[cfg(test)]
    pub(crate) fn encode_version_2(&self) -> Result<EncodedJournalFrame, JournalCodecError> {
        if self.changelog.is_some() {
            return Err(JournalCodecError::InvalidValue);
        }
        self.encode_as(FRAME_VERSION_V2)
    }

    fn encode_as(&self, version: u16) -> Result<EncodedJournalFrame, JournalCodecError> {
        self.validate_source_reclamation()?;
        if (self.kind == JournalFrameKind::SourceReclamation && version < FRAME_VERSION_V5)
            || (self.kind == JournalFrameKind::SagaTransition
                && (version != SAGA_JOURNAL_FRAME_VERSION || self.changelog.is_none()))
            || (version == SAGA_JOURNAL_FRAME_VERSION
                && self.kind != JournalFrameKind::SagaTransition)
        {
            return Err(JournalCodecError::UnknownVersion);
        }
        let header_bytes = match version {
            FRAME_VERSION_V3 | FRAME_VERSION_V4 | FRAME_VERSION_V5 | SAGA_JOURNAL_FRAME_VERSION => {
                FRAME_HEADER_BYTES
            }
            FRAME_VERSION_V2 => FRAME_HEADER_BYTES_V2,
            _ => return Err(JournalCodecError::UnknownVersion),
        };
        if version < FRAME_VERSION_V4
            && (self.kind == JournalFrameKind::RetentionPrune
                || self.mutations.iter().any(|m| {
                    matches!(
                        m.table(),
                        JournalTable::HistoryTombstones | JournalTable::OutboxStatus
                    )
                }))
        {
            return Err(JournalCodecError::UnknownVersion);
        }
        let payload_len = self.payload_len()?;
        let total_len = header_bytes
            .checked_add(payload_len)
            .and_then(|value| value.checked_add(FRAME_FOOTER_BYTES))
            .ok_or(JournalCodecError::LimitExceeded)?;
        if total_len > MAX_JOURNAL_FRAME_BYTES {
            return Err(JournalCodecError::LimitExceeded);
        }
        let mut bytes = Vec::with_capacity(total_len);
        bytes.extend_from_slice(&FRAME_MAGIC);
        bytes.extend_from_slice(&version.to_be_bytes());
        bytes.extend_from_slice(self.database_id.as_bytes());
        bytes.push(self.kind as u8);
        bytes.push(0);
        bytes.extend_from_slice(&encode_commit_frontier(self.predecessor_sequence));
        bytes.extend_from_slice(&encode_commit_frontier(self.covered_sequence));
        bytes.extend_from_slice(&encode_administration_frontier(
            self.predecessor_administration_sequence,
        ));
        bytes.extend_from_slice(&encode_administration_frontier(
            self.covered_administration_sequence,
        ));
        bytes.extend_from_slice(&self.transition_count.to_be_bytes());
        bytes.extend_from_slice(&self.command_count.to_be_bytes());
        bytes.extend_from_slice(&self.audit_count.to_be_bytes());
        bytes.extend_from_slice(&0_u16.to_be_bytes());
        bytes.extend_from_slice(
            &u32::try_from(self.mutations.len())
                .map_err(|_| JournalCodecError::LimitExceeded)?
                .to_be_bytes(),
        );
        bytes.extend_from_slice(
            &u32::try_from(payload_len)
                .map_err(|_| JournalCodecError::LimitExceeded)?
                .to_be_bytes(),
        );
        bytes.extend_from_slice(&self.previous_hash);
        if header_bytes == FRAME_HEADER_BYTES {
            bytes.extend_from_slice(&FrameChangelogBinding::encode(self.changelog.as_ref()));
        }
        if let Some(proof) = &self.source_reclamation {
            let proof = proof.encode()?;
            bytes.extend_from_slice(
                &u32::try_from(proof.len())
                    .map_err(|_| JournalCodecError::LimitExceeded)?
                    .to_be_bytes(),
            );
            bytes.extend_from_slice(&proof);
        }
        for mutation in &self.mutations {
            bytes.push(mutation.table() as u8);
            bytes.push(u8::from(mutation.value().is_none()));
            bytes.push(u8::from(mutation.expected_hash().is_some()));
            bytes.push(0);
            bytes.extend_from_slice(
                &u32::try_from(mutation.key().len())
                    .map_err(|_| JournalCodecError::LimitExceeded)?
                    .to_be_bytes(),
            );
            let value_len = mutation
                .value()
                .map(|value| u32::try_from(value.len()))
                .transpose()
                .map_err(|_| JournalCodecError::LimitExceeded)?
                .unwrap_or(DELETE_VALUE_LENGTH);
            bytes.extend_from_slice(&value_len.to_be_bytes());
            bytes.extend_from_slice(&mutation.expected_hash().unwrap_or([0; HASH_BYTES]));
            bytes.extend_from_slice(mutation.key());
            if let Some(value) = mutation.value() {
                bytes.extend_from_slice(value);
            }
        }
        let frame_hash = digest(&bytes);
        bytes.extend_from_slice(&FOOTER_MAGIC);
        bytes.extend_from_slice(
            &u64::try_from(total_len)
                .map_err(|_| JournalCodecError::LimitExceeded)?
                .to_be_bytes(),
        );
        bytes.extend_from_slice(&frame_hash);
        debug_assert_eq!(bytes.len(), total_len);
        Ok(EncodedJournalFrame {
            kind: self.kind,
            bytes: Arc::from(bytes),
            frame_hash,
            transition_count: self.transition_count,
            command_count: self.command_count,
            audit_count: self.audit_count,
            covered_sequence: self.covered_sequence,
            covered_administration_sequence: self.covered_administration_sequence,
            selected_command_segment_bytes: 0,
            raw_command_segment_bytes: 0,
            raw_equivalent_frame_bytes: total_len,
            records_changelog: header_bytes == FRAME_HEADER_BYTES && self.changelog.is_some(),
        })
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<(Self, [u8; HASH_BYTES]), JournalCodecError> {
        Self::decode_with(bytes, None, None, true)
    }

    /// Decodes a retained frame a history stub names (ADR-0263 Amendment 3).
    /// Its hash must equal `proven`, recorded from this frame after full
    /// validation, so identical bytes skip only re-deriving the command counts
    /// from every segment: that deep decode would otherwise run inside every
    /// history read, on threads with fixed stacks. All other checks remain.
    pub(crate) fn decode_proven(
        bytes: &[u8],
        proven: &[u8; HASH_BYTES],
    ) -> Result<Self, JournalCodecError> {
        Self::decode_with(bytes, Some(proven), None, true).map(|(frame, _)| frame)
    }

    fn decode_proven_header_only(
        bytes: &[u8],
        proven: &[u8; HASH_BYTES],
    ) -> Result<Self, JournalCodecError> {
        Self::decode_with(bytes, Some(proven), None, false).map(|(frame, _)| frame)
    }

    pub(crate) fn decode_proven_commits_value_with_options(
        bytes: &[u8],
        proven: &[u8; HASH_BYTES],
        commits_key: &[u8],
        verified_sealed: bool,
    ) -> Result<(DatabaseId, Option<Vec<u8>>), JournalCodecError> {
        if bytes.len() < FRAME_HEADER_BYTES_V2 + FRAME_FOOTER_BYTES {
            return Err(JournalCodecError::Truncated);
        }
        if bytes[..8] != FRAME_MAGIC {
            return Err(JournalCodecError::UnknownVersion);
        }
        let version = read_u16(bytes, 8)?;
        let header_bytes = match version {
            FRAME_VERSION_V3 | FRAME_VERSION_V4 | FRAME_VERSION_V5 | SAGA_JOURNAL_FRAME_VERSION => {
                FRAME_HEADER_BYTES
            }
            FRAME_VERSION_V2 => FRAME_HEADER_BYTES_V2,
            _ => return Err(JournalCodecError::UnknownVersion),
        };
        if bytes.len() < header_bytes + FRAME_FOOTER_BYTES {
            return Err(JournalCodecError::Truncated);
        }
        if bytes.get(26) != Some(&(JournalFrameKind::Command as u8))
            || read_u16(bytes, 64).unwrap_or(1) != 0
            || read_u16(bytes, 60).unwrap_or(0) != read_u16(bytes, 62).unwrap_or(1)
        {
            let frame = Self::decode_proven(bytes, proven)?;
            let value = frame
                .mutations()
                .iter()
                .find(|m| m.table() == JournalTable::Commits && m.key() == commits_key)
                .and_then(|m| m.value())
                .map(<[u8]>::to_vec);
            return Ok((frame.database_id(), value));
        }
        if header_bytes == FRAME_HEADER_BYTES {
            let _ =
                FrameChangelogBinding::decode(&bytes[FRAME_HEADER_BYTES_V2..FRAME_HEADER_BYTES])?;
        }
        if bytes.get(27) != Some(&0) || read_u16(bytes, 66)? != 0 {
            return Err(JournalCodecError::InvalidValue);
        }
        let mutation_count =
            usize::try_from(read_u32(bytes, 68)?).map_err(|_| JournalCodecError::LimitExceeded)?;
        let payload_len =
            usize::try_from(read_u32(bytes, 72)?).map_err(|_| JournalCodecError::LimitExceeded)?;
        let expected_len = header_bytes
            .checked_add(payload_len)
            .and_then(|value| value.checked_add(FRAME_FOOTER_BYTES))
            .ok_or(JournalCodecError::LimitExceeded)?;
        if expected_len > MAX_JOURNAL_FRAME_BYTES
            || FRAME_HEADER_BYTES
                .checked_add(payload_len)
                .and_then(|value| value.checked_add(FRAME_FOOTER_BYTES))
                .ok_or(JournalCodecError::LimitExceeded)?
                > MAX_JOURNAL_FRAME_BYTES
        {
            return Err(JournalCodecError::LimitExceeded);
        }
        if bytes.len() != expected_len {
            return Err(JournalCodecError::Truncated);
        }
        let footer = header_bytes + payload_len;
        if bytes[footer..footer + 8] != FOOTER_MAGIC
            || usize::try_from(read_u64(bytes, footer + 8)?)
                .map_err(|_| JournalCodecError::LimitExceeded)?
                != expected_len
        {
            return Err(JournalCodecError::InvalidValue);
        }
        let recorded_hash = read_array::<HASH_BYTES>(bytes, footer + 16)?;
        let frame_hash = if verified_sealed && !cfg!(test) {
            recorded_hash
        } else {
            logical_frame_digest(&bytes[..footer])
        };
        if frame_hash != recorded_hash || *proven != frame_hash {
            return Err(JournalCodecError::Checksum);
        }
        if mutation_count == 0 || mutation_count > payload_len / MUTATION_HEADER_BYTES {
            return Err(JournalCodecError::InvalidValue);
        }
        let database_id = DatabaseId::from_bytes(read_array::<16>(bytes, 10)?)
            .map_err(|_| JournalCodecError::InvalidValue)?;
        let predecessor_sequence = CommitSequence::new(read_u64(bytes, 28)?);
        let covered_sequence = CommitSequence::new(read_u64(bytes, 36)?);
        let predecessor_administration_sequence = AdministrationSequence::new(read_u64(bytes, 44)?);
        let covered_administration_sequence = AdministrationSequence::new(read_u64(bytes, 52)?);
        let transition_count = read_u16(bytes, 60)?;
        let command_count = read_u16(bytes, 62)?;
        let audit_count = read_u16(bytes, 64)?;
        let _ = read_array::<HASH_BYTES>(bytes, 76)?;
        if transition_count == 0
            || usize::from(transition_count) > MAX_JOURNAL_TRANSITIONS
            || transition_count != command_count
            || command_count == 0
            || sequence_delta(
                predecessor_sequence.map(CommitSequence::get),
                covered_sequence.map(CommitSequence::get),
            ) != Some(u64::from(command_count))
            || sequence_delta(
                predecessor_administration_sequence.map(AdministrationSequence::get),
                covered_administration_sequence.map(AdministrationSequence::get),
            ) != Some(u64::from(audit_count))
        {
            return Err(JournalCodecError::InvalidValue);
        }
        let mut cursor = header_bytes;
        let mut matched: Option<&[u8]> = None;
        for _ in 0..mutation_count {
            let table =
                JournalTable::decode(*bytes.get(cursor).ok_or(JournalCodecError::Truncated)?)?;
            if table == JournalTable::ApplicationInstallationCampaigns {
                return Err(JournalCodecError::InvalidValue);
            }
            if version < FRAME_VERSION_V4
                && matches!(
                    table,
                    JournalTable::HistoryTombstones | JournalTable::OutboxStatus
                )
            {
                return Err(JournalCodecError::UnknownVersion);
            }
            let operation = *bytes.get(cursor + 1).ok_or(JournalCodecError::Truncated)?;
            let expectation = *bytes.get(cursor + 2).ok_or(JournalCodecError::Truncated)?;
            if bytes.get(cursor + 3) != Some(&0) {
                return Err(JournalCodecError::InvalidValue);
            }
            let key_len = usize::try_from(read_u32(bytes, cursor + 4)?)
                .map_err(|_| JournalCodecError::LimitExceeded)?;
            let value_len = read_u32(bytes, cursor + 8)?;
            let expected_hash = read_array::<HASH_BYTES>(bytes, cursor + 12)?;
            cursor = cursor
                .checked_add(MUTATION_HEADER_BYTES)
                .ok_or(JournalCodecError::LimitExceeded)?;
            let key_end = cursor
                .checked_add(key_len)
                .ok_or(JournalCodecError::LimitExceeded)?;
            let key = bytes
                .get(cursor..key_end)
                .ok_or(JournalCodecError::Truncated)?;
            cursor = key_end;
            match (operation, value_len) {
                (0, value_len) if value_len != DELETE_VALUE_LENGTH => {
                    let value_end = cursor
                        .checked_add(
                            usize::try_from(value_len)
                                .map_err(|_| JournalCodecError::LimitExceeded)?,
                        )
                        .ok_or(JournalCodecError::LimitExceeded)?;
                    let value = bytes
                        .get(cursor..value_end)
                        .ok_or(JournalCodecError::Truncated)?;
                    cursor = value_end;
                    match expectation {
                        0 if expected_hash == [0; HASH_BYTES] => {
                            validate_component(key)?;
                            validate_component(value)?;
                        }
                        1 => {}
                        _ => return Err(JournalCodecError::InvalidValue),
                    }
                    if table == JournalTable::Commits && key == commits_key && matched.is_none() {
                        matched = Some(value);
                    }
                }
                (1, DELETE_VALUE_LENGTH) if expectation == 1 => {
                    if table == JournalTable::Commits && key == commits_key && matched.is_none() {
                        return Ok((database_id, None));
                    }
                }
                _ => return Err(JournalCodecError::InvalidValue),
            }
        }
        if cursor != footer {
            return Err(JournalCodecError::InvalidValue);
        }
        Ok((database_id, matched.map(<[u8]>::to_vec)))
    }

    pub(crate) fn decode_proven_history_summary(
        bytes: &[u8],
        proven: &[u8; HASH_BYTES],
    ) -> Result<(DatabaseId, crate::changelog_v3::ValidatedReceiptSummaryV3), JournalCodecError>
    {
        Self::decode_proven_history_summary_with_options(bytes, proven, false)
    }

    pub(crate) fn decode_proven_history_summary_with_options(
        bytes: &[u8],
        proven: &[u8; HASH_BYTES],
        verified_sealed: bool,
    ) -> Result<(DatabaseId, crate::changelog_v3::ValidatedReceiptSummaryV3), JournalCodecError>
    {
        if bytes.len() < FRAME_HEADER_BYTES_V2 + FRAME_FOOTER_BYTES {
            return Err(JournalCodecError::Truncated);
        }
        if bytes[..8] != FRAME_MAGIC {
            return Err(JournalCodecError::UnknownVersion);
        }
        let version = read_u16(bytes, 8)?;
        let header_bytes = match version {
            FRAME_VERSION_V3 | FRAME_VERSION_V4 | FRAME_VERSION_V5 | SAGA_JOURNAL_FRAME_VERSION => {
                FRAME_HEADER_BYTES
            }
            FRAME_VERSION_V2 => FRAME_HEADER_BYTES_V2,
            _ => return Err(JournalCodecError::UnknownVersion),
        };
        if bytes.len() < header_bytes + FRAME_FOOTER_BYTES {
            return Err(JournalCodecError::Truncated);
        }
        if bytes.get(26) != Some(&(JournalFrameKind::Command as u8))
            || header_bytes != FRAME_HEADER_BYTES
            || read_u16(bytes, 64).unwrap_or(1) != 0
            || read_u16(bytes, 60).unwrap_or(0) != read_u16(bytes, 62).unwrap_or(1)
        {
            let frame = Self::decode_proven(bytes, proven)?;
            let recorded = frame.changelog().ok_or(JournalCodecError::InvalidValue)?;
            let summary = crate::changelog_v3::summary_from_proven_journal_for_catalog(
                &frame,
                recorded.binding(&frame),
                recorded.catalog_digest(),
            )
            .map_err(|_| JournalCodecError::InvalidValue)?;
            return Ok((frame.database_id(), summary));
        }
        let changelog =
            FrameChangelogBinding::decode(&bytes[FRAME_HEADER_BYTES_V2..FRAME_HEADER_BYTES])?
                .ok_or(JournalCodecError::InvalidValue)?;
        if bytes.get(27) != Some(&0) || read_u16(bytes, 66)? != 0 {
            return Err(JournalCodecError::InvalidValue);
        }
        let mutation_count =
            usize::try_from(read_u32(bytes, 68)?).map_err(|_| JournalCodecError::LimitExceeded)?;
        let payload_len =
            usize::try_from(read_u32(bytes, 72)?).map_err(|_| JournalCodecError::LimitExceeded)?;
        let expected_len = header_bytes
            .checked_add(payload_len)
            .and_then(|value| value.checked_add(FRAME_FOOTER_BYTES))
            .ok_or(JournalCodecError::LimitExceeded)?;
        if expected_len > MAX_JOURNAL_FRAME_BYTES {
            return Err(JournalCodecError::LimitExceeded);
        }
        if bytes.len() != expected_len {
            return Err(JournalCodecError::Truncated);
        }
        let footer = header_bytes + payload_len;
        if bytes[footer..footer + 8] != FOOTER_MAGIC
            || usize::try_from(read_u64(bytes, footer + 8)?)
                .map_err(|_| JournalCodecError::LimitExceeded)?
                != expected_len
        {
            return Err(JournalCodecError::InvalidValue);
        }
        let recorded_hash = read_array::<HASH_BYTES>(bytes, footer + 16)?;
        let frame_hash = if verified_sealed && !cfg!(test) {
            recorded_hash
        } else {
            logical_frame_digest(&bytes[..footer])
        };
        if frame_hash != recorded_hash || *proven != frame_hash {
            return Err(JournalCodecError::Checksum);
        }
        if mutation_count == 0 || mutation_count > payload_len / MUTATION_HEADER_BYTES {
            return Err(JournalCodecError::InvalidValue);
        }
        let database_id = DatabaseId::from_bytes(read_array::<16>(bytes, 10)?)
            .map_err(|_| JournalCodecError::InvalidValue)?;
        let predecessor_sequence = CommitSequence::new(read_u64(bytes, 28)?);
        let covered_sequence = CommitSequence::new(read_u64(bytes, 36)?);
        let predecessor_administration_sequence = AdministrationSequence::new(read_u64(bytes, 44)?);
        let covered_administration_sequence = AdministrationSequence::new(read_u64(bytes, 52)?);
        let transition_count = read_u16(bytes, 60)?;
        let command_count = read_u16(bytes, 62)?;
        let audit_count = read_u16(bytes, 64)?;
        let _ = read_array::<HASH_BYTES>(bytes, 76)?;
        if transition_count == 0
            || usize::from(transition_count) > MAX_JOURNAL_TRANSITIONS
            || transition_count != command_count
            || command_count == 0
            || sequence_delta(
                predecessor_sequence.map(CommitSequence::get),
                covered_sequence.map(CommitSequence::get),
            ) != Some(u64::from(command_count))
            || sequence_delta(
                predecessor_administration_sequence.map(AdministrationSequence::get),
                covered_administration_sequence.map(AdministrationSequence::get),
            ) != Some(u64::from(audit_count))
        {
            return Err(JournalCodecError::InvalidValue);
        }
        let mut cursor = header_bytes;
        let mut decode_err: Option<JournalCodecError> = None;
        let binding = riffdb_storage_api::AuthoritativeTransactionBindingV3 {
            database_id,
            history_incarnation: changelog.history_incarnation,
            predecessor: changelog.predecessor,
            sequence: changelog.sequence,
            predecessor_frontier: riffdb_types::DualFrontier::new(
                predecessor_sequence,
                predecessor_administration_sequence,
            ),
            covered_frontier: riffdb_types::DualFrontier::new(
                covered_sequence,
                covered_administration_sequence,
            ),
            prior_history_hash: changelog.prior_history_hash,
        };
        type DecodedMutationStep<'a> = (
            JournalTable,
            &'a [u8],
            Option<[u8; HASH_BYTES]>,
            Option<&'a [u8]>,
        );
        let iter = (0..mutation_count).map(|_| {
            let step = (|| -> Result<DecodedMutationStep<'_>, JournalCodecError> {
                let table =
                    JournalTable::decode(*bytes.get(cursor).ok_or(JournalCodecError::Truncated)?)?;
                if table == JournalTable::ApplicationInstallationCampaigns {
                    return Err(JournalCodecError::InvalidValue);
                }
                if version < FRAME_VERSION_V4
                    && matches!(
                        table,
                        JournalTable::HistoryTombstones | JournalTable::OutboxStatus
                    )
                {
                    return Err(JournalCodecError::UnknownVersion);
                }
                let operation = *bytes.get(cursor + 1).ok_or(JournalCodecError::Truncated)?;
                let expectation = *bytes.get(cursor + 2).ok_or(JournalCodecError::Truncated)?;
                if bytes.get(cursor + 3) != Some(&0) {
                    return Err(JournalCodecError::InvalidValue);
                }
                let key_len = usize::try_from(read_u32(bytes, cursor + 4)?)
                    .map_err(|_| JournalCodecError::LimitExceeded)?;
                let value_len = read_u32(bytes, cursor + 8)?;
                let expected_hash = read_array::<HASH_BYTES>(bytes, cursor + 12)?;
                cursor = cursor
                    .checked_add(MUTATION_HEADER_BYTES)
                    .ok_or(JournalCodecError::LimitExceeded)?;
                let key_end = cursor
                    .checked_add(key_len)
                    .ok_or(JournalCodecError::LimitExceeded)?;
                let key = bytes
                    .get(cursor..key_end)
                    .ok_or(JournalCodecError::Truncated)?;
                cursor = key_end;
                match (operation, value_len) {
                    (0, value_len) if value_len != DELETE_VALUE_LENGTH => {
                        let value_end = cursor
                            .checked_add(
                                usize::try_from(value_len)
                                    .map_err(|_| JournalCodecError::LimitExceeded)?,
                            )
                            .ok_or(JournalCodecError::LimitExceeded)?;
                        let value = bytes
                            .get(cursor..value_end)
                            .ok_or(JournalCodecError::Truncated)?;
                        cursor = value_end;
                        let exp = match expectation {
                            0 if expected_hash == [0; HASH_BYTES] => {
                                validate_component(key)?;
                                validate_component(value)?;
                                None
                            }
                            1 => Some(expected_hash),
                            _ => return Err(JournalCodecError::InvalidValue),
                        };
                        Ok((table, key, exp, Some(value)))
                    }
                    (1, DELETE_VALUE_LENGTH) if expectation == 1 => {
                        Ok((table, key, Some(expected_hash), None))
                    }
                    _ => Err(JournalCodecError::InvalidValue),
                }
            })();
            match step {
                Ok(item) => Ok(item),
                Err(err) => {
                    decode_err = Some(err);
                    Err(riffdb_storage_api::ChangelogV3Error::InvalidEncoding)
                }
            }
        });
        let summary_res = crate::changelog_v3::summary_from_borrowed_mutations_for_catalog(
            binding,
            riffdb_storage_api::ChangelogAttributionV3::JournaledApplicationGroup,
            changelog.catalog_digest(),
            iter,
        );
        if let Some(err) = decode_err {
            return Err(err);
        }
        if cursor != footer {
            return Err(JournalCodecError::InvalidValue);
        }
        let summary = summary_res.map_err(|_| JournalCodecError::InvalidValue)?;
        Ok((database_id, summary))
    }

    /// Reuses only the digest already checked for this immutable borrow. Every
    /// ordinary semantic check, including deep command counts, still runs.
    fn decode_admitted(
        admitted: recovery_memory::LogicalFrameHashAdmission<'_>,
    ) -> Result<(Self, [u8; HASH_BYTES]), JournalCodecError> {
        Self::decode_with(admitted.bytes(), None, Some(admitted), true)
    }

    fn decode_with<'a>(
        bytes: &'a [u8],
        proven: Option<&[u8; HASH_BYTES]>,
        admitted: Option<recovery_memory::LogicalFrameHashAdmission<'a>>,
        retain_mutations: bool,
    ) -> Result<(Self, [u8; HASH_BYTES]), JournalCodecError> {
        if bytes.len() < FRAME_HEADER_BYTES_V2 + FRAME_FOOTER_BYTES {
            return Err(JournalCodecError::Truncated);
        }
        if bytes[..8] != FRAME_MAGIC {
            return Err(JournalCodecError::UnknownVersion);
        }
        let header_bytes = match read_u16(bytes, 8)? {
            FRAME_VERSION_V3 | FRAME_VERSION_V4 | FRAME_VERSION_V5 | SAGA_JOURNAL_FRAME_VERSION => {
                FRAME_HEADER_BYTES
            }
            FRAME_VERSION_V2 => FRAME_HEADER_BYTES_V2,
            _ => return Err(JournalCodecError::UnknownVersion),
        };
        if bytes.len() < header_bytes + FRAME_FOOTER_BYTES {
            return Err(JournalCodecError::Truncated);
        }
        let changelog = if header_bytes == FRAME_HEADER_BYTES {
            FrameChangelogBinding::decode(&bytes[FRAME_HEADER_BYTES_V2..FRAME_HEADER_BYTES])?
        } else {
            None
        };
        if bytes.get(27) != Some(&0) || read_u16(bytes, 66)? != 0 {
            return Err(JournalCodecError::InvalidValue);
        }
        let mutation_count =
            usize::try_from(read_u32(bytes, 68)?).map_err(|_| JournalCodecError::LimitExceeded)?;
        let payload_len =
            usize::try_from(read_u32(bytes, 72)?).map_err(|_| JournalCodecError::LimitExceeded)?;
        let expected_len = header_bytes
            .checked_add(payload_len)
            .and_then(|value| value.checked_add(FRAME_FOOTER_BYTES))
            .ok_or(JournalCodecError::LimitExceeded)?;
        if expected_len > MAX_JOURNAL_FRAME_BYTES {
            return Err(JournalCodecError::LimitExceeded);
        }
        if bytes.len() != expected_len {
            return Err(JournalCodecError::Truncated);
        }
        let footer = header_bytes + payload_len;
        if bytes[footer..footer + 8] != FOOTER_MAGIC
            || usize::try_from(read_u64(bytes, footer + 8)?)
                .map_err(|_| JournalCodecError::LimitExceeded)?
                != expected_len
        {
            return Err(JournalCodecError::InvalidValue);
        }
        let frame_hash = match admitted {
            Some(admitted) => admitted.hash_for(bytes)?,
            None => logical_frame_digest(&bytes[..footer]),
        };
        if frame_hash != read_array::<HASH_BYTES>(bytes, footer + 16)?
            || proven.is_some_and(|proven| *proven != frame_hash)
        {
            return Err(JournalCodecError::Checksum);
        }
        if mutation_count > payload_len / MUTATION_HEADER_BYTES {
            return Err(JournalCodecError::InvalidValue);
        }
        let kind = JournalFrameKind::decode(bytes[26])?;
        let version = read_u16(bytes, 8)?;
        if (version == SAGA_JOURNAL_FRAME_VERSION) != (kind == JournalFrameKind::SagaTransition) {
            return Err(JournalCodecError::UnknownVersion);
        }
        if kind == JournalFrameKind::SagaTransition && changelog.is_none() {
            return Err(JournalCodecError::InvalidValue);
        }
        let mut cursor = header_bytes;
        let source_reclamation = if kind == JournalFrameKind::SourceReclamation {
            if read_u16(bytes, 8)? < FRAME_VERSION_V5 {
                return Err(JournalCodecError::UnknownVersion);
            }
            let length = usize::try_from(read_u32(bytes, cursor)?)
                .map_err(|_| JournalCodecError::LimitExceeded)?;
            cursor = cursor
                .checked_add(4)
                .ok_or(JournalCodecError::LimitExceeded)?;
            let end = cursor
                .checked_add(length)
                .filter(|end| *end <= footer)
                .ok_or(JournalCodecError::Truncated)?;
            let proof = SourceReclamationProof::decode(&bytes[cursor..end])?;
            cursor = end;
            Some(proof)
        } else {
            None
        };
        if !retain_mutations && proven.is_some() && kind == JournalFrameKind::Command {
            if mutation_count == 0
                || FRAME_HEADER_BYTES
                    .checked_add(payload_len)
                    .and_then(|value| value.checked_add(FRAME_FOOTER_BYTES))
                    .ok_or(JournalCodecError::LimitExceeded)?
                    > MAX_JOURNAL_FRAME_BYTES
            {
                return Err(JournalCodecError::InvalidValue);
            }
            for _ in 0..mutation_count {
                let table =
                    JournalTable::decode(*bytes.get(cursor).ok_or(JournalCodecError::Truncated)?)?;
                if table == JournalTable::ApplicationInstallationCampaigns {
                    return Err(JournalCodecError::InvalidValue);
                }
                if version < FRAME_VERSION_V4
                    && matches!(
                        table,
                        JournalTable::HistoryTombstones | JournalTable::OutboxStatus
                    )
                {
                    return Err(JournalCodecError::UnknownVersion);
                }
                let operation = *bytes.get(cursor + 1).ok_or(JournalCodecError::Truncated)?;
                let expectation = *bytes.get(cursor + 2).ok_or(JournalCodecError::Truncated)?;
                if bytes.get(cursor + 3) != Some(&0) {
                    return Err(JournalCodecError::InvalidValue);
                }
                let key_len = usize::try_from(read_u32(bytes, cursor + 4)?)
                    .map_err(|_| JournalCodecError::LimitExceeded)?;
                let value_len = read_u32(bytes, cursor + 8)?;
                let expected_hash = read_array::<HASH_BYTES>(bytes, cursor + 12)?;
                cursor = cursor
                    .checked_add(MUTATION_HEADER_BYTES)
                    .ok_or(JournalCodecError::LimitExceeded)?;
                let key_end = cursor
                    .checked_add(key_len)
                    .ok_or(JournalCodecError::LimitExceeded)?;
                let key = bytes
                    .get(cursor..key_end)
                    .ok_or(JournalCodecError::Truncated)?;
                cursor = key_end;
                match (operation, value_len) {
                    (0, value_len) if value_len != DELETE_VALUE_LENGTH => {
                        let value_end = cursor
                            .checked_add(
                                usize::try_from(value_len)
                                    .map_err(|_| JournalCodecError::LimitExceeded)?,
                            )
                            .ok_or(JournalCodecError::LimitExceeded)?;
                        let value = bytes
                            .get(cursor..value_end)
                            .ok_or(JournalCodecError::Truncated)?;
                        cursor = value_end;
                        match expectation {
                            0 if expected_hash == [0; HASH_BYTES] => {
                                validate_component(key)?;
                                validate_component(value)?;
                            }
                            1 => {}
                            _ => return Err(JournalCodecError::InvalidValue),
                        }
                    }
                    (1, DELETE_VALUE_LENGTH) if expectation == 1 => {}
                    _ => return Err(JournalCodecError::InvalidValue),
                }
            }
            if cursor != footer {
                return Err(JournalCodecError::InvalidValue);
            }
            let database_id = DatabaseId::from_bytes(read_array::<16>(bytes, 10)?)
                .map_err(|_| JournalCodecError::InvalidValue)?;
            let predecessor_sequence = CommitSequence::new(read_u64(bytes, 28)?);
            let covered_sequence = CommitSequence::new(read_u64(bytes, 36)?);
            let predecessor_administration_sequence =
                AdministrationSequence::new(read_u64(bytes, 44)?);
            let covered_administration_sequence = AdministrationSequence::new(read_u64(bytes, 52)?);
            let transition_count = read_u16(bytes, 60)?;
            let command_count = read_u16(bytes, 62)?;
            let audit_count = read_u16(bytes, 64)?;
            let previous_hash = read_array::<HASH_BYTES>(bytes, 76)?;
            if transition_count == 0
                || usize::from(transition_count) > MAX_JOURNAL_TRANSITIONS
                || transition_count != command_count
                || command_count == 0
                || sequence_delta(
                    predecessor_sequence.map(CommitSequence::get),
                    covered_sequence.map(CommitSequence::get),
                ) != Some(u64::from(command_count))
                || sequence_delta(
                    predecessor_administration_sequence.map(AdministrationSequence::get),
                    covered_administration_sequence.map(AdministrationSequence::get),
                ) != Some(u64::from(audit_count))
            {
                return Err(JournalCodecError::InvalidValue);
            }
            return Ok((
                Self {
                    format_version: version,
                    database_id,
                    kind,
                    predecessor_sequence,
                    covered_sequence,
                    predecessor_administration_sequence,
                    covered_administration_sequence,
                    transition_count,
                    command_count,
                    audit_count,
                    previous_hash,
                    mutations: Vec::new(),
                    changelog,
                    source_reclamation: None,
                },
                frame_hash,
            ));
        }
        let mut mutations = Vec::with_capacity(mutation_count);
        for _ in 0..mutation_count {
            let table =
                JournalTable::decode(*bytes.get(cursor).ok_or(JournalCodecError::Truncated)?)?;
            let operation = *bytes.get(cursor + 1).ok_or(JournalCodecError::Truncated)?;
            let expectation = *bytes.get(cursor + 2).ok_or(JournalCodecError::Truncated)?;
            if bytes.get(cursor + 3) != Some(&0) {
                return Err(JournalCodecError::InvalidValue);
            }
            let key_len = usize::try_from(read_u32(bytes, cursor + 4)?)
                .map_err(|_| JournalCodecError::LimitExceeded)?;
            let value_len = read_u32(bytes, cursor + 8)?;
            let expected_hash = read_array::<HASH_BYTES>(bytes, cursor + 12)?;
            cursor = cursor
                .checked_add(MUTATION_HEADER_BYTES)
                .ok_or(JournalCodecError::LimitExceeded)?;
            let key_end = cursor
                .checked_add(key_len)
                .ok_or(JournalCodecError::LimitExceeded)?;
            let key = bytes
                .get(cursor..key_end)
                .ok_or(JournalCodecError::Truncated)?
                .to_vec();
            cursor = key_end;
            let mutation = match (operation, value_len) {
                (0, value_len) if value_len != DELETE_VALUE_LENGTH => {
                    let value_end = cursor
                        .checked_add(
                            usize::try_from(value_len)
                                .map_err(|_| JournalCodecError::LimitExceeded)?,
                        )
                        .ok_or(JournalCodecError::LimitExceeded)?;
                    let value = bytes
                        .get(cursor..value_end)
                        .ok_or(JournalCodecError::Truncated)?
                        .to_vec();
                    cursor = value_end;
                    match expectation {
                        0 if expected_hash == [0; HASH_BYTES] => {
                            JournalMutation::put(table, key, value)?
                        }
                        1 => JournalMutation::Put {
                            table,
                            key: key.into_boxed_slice(),
                            expected_hash: Some(expected_hash),
                            value: value.into_boxed_slice(),
                        },
                        _ => return Err(JournalCodecError::InvalidValue),
                    }
                }
                (1, DELETE_VALUE_LENGTH) if expectation == 1 => JournalMutation::Delete {
                    table,
                    key: key.into_boxed_slice(),
                    expected_hash,
                },
                _ => return Err(JournalCodecError::InvalidValue),
            };
            mutations.push(mutation);
        }
        if cursor != footer {
            return Err(JournalCodecError::InvalidValue);
        }
        if read_u16(bytes, 8)? < FRAME_VERSION_V4
            && (bytes[26] == JournalFrameKind::RetentionPrune as u8
                || mutations.iter().any(|m| {
                    matches!(
                        m.table(),
                        JournalTable::HistoryTombstones | JournalTable::OutboxStatus
                    )
                }))
        {
            return Err(JournalCodecError::UnknownVersion);
        }
        let database_id = DatabaseId::from_bytes(read_array::<16>(bytes, 10)?)
            .map_err(|_| JournalCodecError::InvalidValue)?;
        let frame = Self::checked_with(
            database_id,
            JournalFrameKind::decode(*bytes.get(26).ok_or(JournalCodecError::Truncated)?)?,
            CommitSequence::new(read_u64(bytes, 28)?),
            CommitSequence::new(read_u64(bytes, 36)?),
            AdministrationSequence::new(read_u64(bytes, 44)?),
            AdministrationSequence::new(read_u64(bytes, 52)?),
            read_u16(bytes, 60)?,
            read_u16(bytes, 62)?,
            read_u16(bytes, 64)?,
            read_array::<HASH_BYTES>(bytes, 76)?,
            mutations,
            proven.is_none(),
        )?;
        let frame = Self {
            format_version: read_u16(bytes, 8)?,
            changelog,
            source_reclamation,
            ..frame
        };
        frame.validate_source_reclamation()?;
        Ok((frame, frame_hash))
    }

    fn payload_len(&self) -> Result<usize, JournalCodecError> {
        let proof_bytes = self
            .source_reclamation
            .as_ref()
            .map(|proof| {
                proof.encode().and_then(|bytes| {
                    bytes
                        .len()
                        .checked_add(4)
                        .ok_or(JournalCodecError::LimitExceeded)
                })
            })
            .transpose()?
            .unwrap_or(0);
        self.mutations
            .iter()
            .try_fold(proof_bytes, |total, mutation| {
                total
                    .checked_add(MUTATION_HEADER_BYTES)
                    .and_then(|value| value.checked_add(mutation.key().len()))
                    .and_then(|value| value.checked_add(mutation.value().map_or(0, <[u8]>::len)))
                    .ok_or(JournalCodecError::LimitExceeded)
            })
    }

    fn encoded_len(&self) -> Result<usize, JournalCodecError> {
        FRAME_HEADER_BYTES
            .checked_add(self.payload_len()?)
            .and_then(|value| value.checked_add(FRAME_FOOTER_BYTES))
            .ok_or(JournalCodecError::LimitExceeded)
    }

    pub(crate) fn database_id(&self) -> DatabaseId {
        self.database_id
    }

    pub(crate) fn kind(&self) -> JournalFrameKind {
        self.kind
    }

    pub(crate) fn predecessor_sequence(&self) -> Option<CommitSequence> {
        self.predecessor_sequence
    }

    pub(crate) fn covered_sequence(&self) -> Option<CommitSequence> {
        self.covered_sequence
    }

    pub(crate) fn predecessor_administration_sequence(&self) -> Option<AdministrationSequence> {
        self.predecessor_administration_sequence
    }

    pub(crate) fn covered_administration_sequence(&self) -> Option<AdministrationSequence> {
        self.covered_administration_sequence
    }

    pub(crate) fn transition_count(&self) -> u16 {
        self.transition_count
    }

    pub(crate) fn command_count(&self) -> u16 {
        self.command_count
    }

    pub(crate) fn audit_count(&self) -> u16 {
        self.audit_count
    }

    pub(crate) fn previous_hash(&self) -> [u8; HASH_BYTES] {
        self.previous_hash
    }

    pub(crate) fn mutations(&self) -> &[JournalMutation] {
        &self.mutations
    }

    #[cfg(test)]
    pub(crate) fn composite(
        &self,
    ) -> Result<riffdb_storage_api::CompositeFrameV1, riffdb_storage_api::StorageValueError> {
        let encoded = self
            .encode()
            .map_err(|_| riffdb_storage_api::StorageValueError::InvalidShape)?;
        let kind = match self.kind {
            JournalFrameKind::Command => riffdb_storage_api::CompositeFrameKindV1::Command,
            JournalFrameKind::RetentionPrune => {
                riffdb_storage_api::CompositeFrameKindV1::RetentionPrune
            }
            JournalFrameKind::SourceReclamation => {
                riffdb_storage_api::CompositeFrameKindV1::SourceReclamation
            }
            JournalFrameKind::ServiceAudit => {
                riffdb_storage_api::CompositeFrameKindV1::ServiceAudit
            }
            JournalFrameKind::SagaTransition => {
                riffdb_storage_api::CompositeFrameKindV1::SagaTransition
            }
        };
        let mutations = self
            .mutations
            .iter()
            .map(JournalMutation::composite)
            .collect::<Result<Vec<_>, _>>()?;
        riffdb_storage_api::CompositeFrameV1::new(
            kind,
            self.database_id,
            self.predecessor_sequence,
            self.covered_sequence,
            self.predecessor_administration_sequence,
            self.covered_administration_sequence,
            self.transition_count,
            encoded.as_bytes().len(),
            self.previous_hash,
            encoded.frame_hash(),
            mutations,
        )
    }
}

#[derive(Clone)]
pub(crate) struct EncodedJournalFrame {
    kind: JournalFrameKind,
    bytes: Arc<[u8]>,
    frame_hash: [u8; HASH_BYTES],
    transition_count: u16,
    command_count: u16,
    audit_count: u16,
    covered_sequence: Option<CommitSequence>,
    covered_administration_sequence: Option<AdministrationSequence>,
    selected_command_segment_bytes: usize,
    raw_command_segment_bytes: usize,
    raw_equivalent_frame_bytes: usize,
    /// Whether the frame records its changelog binding (version 3 with one).
    records_changelog: bool,
}

impl EncodedJournalFrame {
    pub(crate) fn kind(&self) -> JournalFrameKind {
        self.kind
    }

    /// Whether the frame records the binding its receipt re-derives with.
    pub(crate) const fn records_changelog(&self) -> bool {
        self.records_changelog
    }

    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub(crate) fn frame_hash(&self) -> [u8; HASH_BYTES] {
        self.frame_hash
    }

    pub(crate) fn transition_count(&self) -> u16 {
        self.transition_count
    }

    pub(crate) fn command_count(&self) -> u16 {
        self.command_count
    }

    fn selected_command_segment_bytes(&self) -> usize {
        self.selected_command_segment_bytes
    }

    fn raw_command_segment_bytes(&self) -> usize {
        self.raw_command_segment_bytes
    }

    fn raw_equivalent_frame_bytes(&self) -> usize {
        self.raw_equivalent_frame_bytes
    }

    pub(crate) fn audit_count(&self) -> u16 {
        self.audit_count
    }

    pub(crate) fn covered_sequence(&self) -> Option<CommitSequence> {
        self.covered_sequence
    }

    pub(crate) fn covered_administration_sequence(&self) -> Option<AdministrationSequence> {
        self.covered_administration_sequence
    }
}

struct EncodedExtentFrame {
    bytes: Vec<u8>,
    position: usize,
}

impl EncodedExtentFrame {
    #[cfg(test)]
    fn encode(
        generation: u64,
        position: usize,
        logical: &EncodedJournalFrame,
    ) -> Result<Self, JournalIoError> {
        Self::encode_for_extent(generation, position, EXTENT_DATA_BYTES, logical)
    }

    fn encode_for_extent(
        generation: u64,
        position: usize,
        extent_data_bytes: usize,
        logical: &EncodedJournalFrame,
    ) -> Result<Self, JournalIoError> {
        if generation == 0
            || position < EXTENT_DATA_OFFSET
            || !position.is_multiple_of(EXTENT_FRAME_ALIGNMENT)
        {
            return Err(JournalIoError::Corrupt);
        }
        let encoded_len = logical.as_bytes().len();
        let padded_len = extent_frame_bytes(encoded_len).ok_or(JournalIoError::Capacity)?;
        let file_bytes = extent_file_bytes(extent_data_bytes);
        if padded_len > extent_data_bytes
            || position
                .checked_add(padded_len)
                .filter(|end| *end <= file_bytes)
                .is_none()
        {
            return Err(JournalIoError::Capacity);
        }
        let encoded_len_u32 = u32::try_from(encoded_len).map_err(|_| JournalIoError::Capacity)?;
        let padded_len_u32 = u32::try_from(padded_len).map_err(|_| JournalIoError::Capacity)?;
        let position_u64 = u64::try_from(position).map_err(|_| JournalIoError::Capacity)?;
        let mut bytes = vec![0_u8; padded_len];
        bytes[..8].copy_from_slice(&EXTENT_FRAME_MAGIC);
        bytes[8..10].copy_from_slice(&EXTENT_FRAME_VERSION.to_be_bytes());
        bytes[10..12].copy_from_slice(
            &u16::try_from(EXTENT_FRAME_HEADER_BYTES)
                .expect("physical frame header is bounded")
                .to_be_bytes(),
        );
        bytes[12..20].copy_from_slice(&generation.to_be_bytes());
        bytes[20..28].copy_from_slice(&position_u64.to_be_bytes());
        bytes[28..32].copy_from_slice(&encoded_len_u32.to_be_bytes());
        bytes[32..36].copy_from_slice(&padded_len_u32.to_be_bytes());
        bytes[36..68].copy_from_slice(&logical.frame_hash());
        bytes[EXTENT_FRAME_HEADER_BYTES..EXTENT_FRAME_HEADER_BYTES + encoded_len]
            .copy_from_slice(logical.as_bytes());
        let footer = padded_len - EXTENT_FRAME_FOOTER_BYTES;
        bytes[footer..footer + 8].copy_from_slice(&EXTENT_FRAME_FOOTER_MAGIC);
        bytes[footer + 8..footer + 16].copy_from_slice(&generation.to_be_bytes());
        bytes[footer + 16..footer + 24].copy_from_slice(&position_u64.to_be_bytes());
        bytes[footer + 24..footer + 56].copy_from_slice(&logical.frame_hash());
        let checksum = extent_frame_checksum(&bytes);
        bytes[68..100].copy_from_slice(&checksum);
        Ok(Self { bytes, position })
    }
}

pub(crate) fn extent_frame_bytes(encoded_len: usize) -> Option<usize> {
    EXTENT_FRAME_HEADER_BYTES
        .checked_add(encoded_len)
        .and_then(|value| value.checked_add(EXTENT_FRAME_FOOTER_BYTES))
        .and_then(|value| align_up(value, EXTENT_FRAME_ALIGNMENT))
        .filter(|value| *value <= EXTENT_DATA_BYTES)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct JournalFence {
    pub(crate) covered_sequence: Option<CommitSequence>,
    pub(crate) covered_administration_sequence: Option<AdministrationSequence>,
    pub(crate) frame_hash: [u8; HASH_BYTES],
    pub(crate) durable_at: Instant,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum JournalIoError {
    Corrupt,
    Io,
    Stopped,
    Capacity,
    /// A legacy (pre-extent) journal, empty or not: another release's format,
    /// refused and never migrated (`ADR-0407` decision 4). Carries no path.
    LegacyFormat,
}

struct JournalSubmission {
    frame: EncodedJournalFrame,
    completion: Arc<JournalFenceCompletion>,
    submitted_at: Instant,
}

impl Drop for JournalSubmission {
    fn drop(&mut self) {
        // Preserve the former channel-disconnect behavior: a worker unwind or
        // premature exit must wake every waiter instead of leaving a shared
        // completion cell pending forever. Successful/error completion is
        // idempotent and therefore wins before this fallback runs.
        self.completion.complete(Err(JournalIoError::Stopped));
    }
}

#[derive(Default)]
struct JournalFenceCompletion {
    result: Mutex<Option<Result<JournalFence, JournalIoError>>>,
    ready: Condvar,
    command_bearing: bool,
}

/// Counts blocking-method invocations, including ready rechecks and errors.
/// Concurrent callers can overlap: this is not a partition of writer wall.
#[derive(Default)]
struct CommandReceiptWaitCensus {
    calls: AtomicU64,
    errors: AtomicU64,
    sum_us: AtomicU64,
    max_us: AtomicU64,
}

static COMMAND_RECEIPT_WAITS: CommandReceiptWaitCensus = CommandReceiptWaitCensus {
    calls: AtomicU64::new(0),
    errors: AtomicU64::new(0),
    sum_us: AtomicU64::new(0),
    max_us: AtomicU64::new(0),
};

impl CommandReceiptWaitCensus {
    fn record(&self, elapsed: Duration, failed: bool) {
        saturating_atomic_add(&self.calls, 1);
        if failed {
            saturating_atomic_add(&self.errors, 1);
        }
        record_duration(&self.sum_us, &self.max_us, elapsed);
    }

    fn snapshot(&self) -> [u64; 4] {
        [
            self.calls.load(Ordering::Relaxed),
            self.errors.load(Ordering::Relaxed),
            self.sum_us.load(Ordering::Relaxed),
            self.max_us.load(Ordering::Relaxed),
        ]
    }
}

pub(crate) fn command_receipt_wait_census() -> [u64; 4] {
    COMMAND_RECEIPT_WAITS.snapshot()
}

#[cfg(test)]
#[path = "journal_wait_tests.rs"]
mod wait_tests;

impl JournalFenceCompletion {
    fn complete(&self, result: Result<JournalFence, JournalIoError>) {
        if let Ok(mut slot) = self.result.lock()
            && slot.is_none()
        {
            *slot = Some(result);
            self.ready.notify_all();
        }
    }

    fn try_wait(&self) -> Result<Option<JournalFence>, JournalIoError> {
        self.result
            .lock()
            .map_err(|_| JournalIoError::Stopped)?
            .clone()
            .transpose()
    }

    fn wait(&self) -> Result<JournalFence, JournalIoError> {
        self.wait_observed(&COMMAND_RECEIPT_WAITS, Instant::now, || {})
    }

    fn wait_observed(
        &self,
        census: &CommandReceiptWaitCensus,
        now: impl Fn() -> Instant,
        before_park: impl Fn(),
    ) -> Result<JournalFence, JournalIoError> {
        let started = self.command_bearing.then(&now);
        let result = (|| {
            let mut slot = self.result.lock().map_err(|_| JournalIoError::Stopped)?;
            while slot.is_none() {
                before_park();
                slot = self.ready.wait(slot).map_err(|_| JournalIoError::Stopped)?;
            }
            slot.clone().expect("journal completion is present")
        })();
        if let Some(started) = started {
            census.record(now().saturating_duration_since(started), result.is_err());
        }
        result
    }
}

#[derive(Clone)]
pub(crate) struct JournalFenceReceipt {
    completion: Arc<JournalFenceCompletion>,
}

impl JournalFenceReceipt {
    pub(crate) fn try_wait(&self) -> Result<Option<JournalFence>, JournalIoError> {
        self.completion.try_wait()
    }

    pub(crate) fn wait(&self) -> Result<JournalFence, JournalIoError> {
        self.completion.wait()
    }
}

pub(crate) struct JournalLane {
    sender: Option<mpsc::SyncSender<JournalSubmission>>,
    worker: Option<thread::JoinHandle<()>>,
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "worker flush counter retained on lane for deterministic flush-count tests"
        )
    )]
    durable_flushes: Arc<AtomicU64>,
    /// Generation of the extent this lane appends to; a history stub names it.
    generation: u64,
    file_identity: Option<JournalFileIdentity>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
struct JournalFileIdentity {
    device: u64,
    inode: u64,
}

fn journal_file_identity(file: &MediaFile) -> Result<Option<JournalFileIdentity>, JournalIoError> {
    #[cfg(unix)]
    if let MediaFile::Fs(file) = file {
        use std::os::unix::fs::MetadataExt;
        let metadata = file.metadata().map_err(|_| JournalIoError::Io)?;
        return Ok(Some(JournalFileIdentity {
            device: metadata.dev(),
            inode: metadata.ino(),
        }));
    }
    let _ = file;
    Ok(None)
}

impl JournalLane {
    /// Real-filesystem wrapper retained for this module's unit tests; every
    /// production caller routes through the media-parameterized form.
    #[cfg(test)]
    pub(crate) fn open(path: &Path, header: &JournalFileHeader) -> Result<Self, JournalIoError> {
        Self::open_with_media(
            &RealJournalMedia,
            path,
            header,
            #[cfg(feature = "test-fixtures")]
            None,
        )
    }

    #[cfg(test)]
    pub(crate) fn open_with_media(
        media: &dyn JournalMedia,
        path: &Path,
        header: &JournalFileHeader,
        #[cfg(feature = "test-fixtures")] controller: Option<crate::hooks::RedbTestController>,
    ) -> Result<Self, JournalIoError> {
        Self::open_with_media_and_capacity(
            media,
            path,
            header,
            EXTENT_DATA_BYTES,
            #[cfg(feature = "test-fixtures")]
            controller,
        )
    }

    pub(crate) fn open_with_media_and_capacity(
        media: &dyn JournalMedia,
        path: &Path,
        header: &JournalFileHeader,
        data_bytes: usize,
        #[cfg(feature = "test-fixtures")] controller: Option<crate::hooks::RedbTestController>,
    ) -> Result<Self, JournalIoError> {
        let state =
            initialize_or_validate_file_with_media_and_capacity(media, path, header, data_bytes)?;
        let generation = state.header.generation;
        let file = media
            .open_read_write(path)
            .map_err(|_| JournalIoError::Io)?;
        let file_identity = journal_file_identity(&file)?;
        let (sender, receiver) = mpsc::sync_channel(MAX_JOURNAL_COMMANDS);
        let durable_flushes = Arc::new(AtomicU64::new(0));
        let worker_flushes = Arc::clone(&durable_flushes);
        let worker = thread::Builder::new()
            .name("riffdb-journal".to_string())
            .stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)
            .spawn(move || {
                journal_worker(
                    file,
                    receiver,
                    &worker_flushes,
                    state,
                    #[cfg(feature = "test-fixtures")]
                    controller,
                )
            })
            .map_err(|_| JournalIoError::Io)?;
        Ok(Self {
            sender: Some(sender),
            worker: Some(worker),
            durable_flushes,
            generation,
            file_identity,
        })
    }

    /// Only the same owned native file can retain an idle append cursor.
    /// Simulated or otherwise unidentifiable handles keep the fresh-open path.
    pub(crate) fn owns_current_file(
        &self,
        media: &dyn JournalMedia,
        path: &Path,
    ) -> Result<bool, JournalIoError> {
        let Some(identity) = self.file_identity else {
            return Ok(false);
        };
        let file = media.open_read(path).map_err(|_| JournalIoError::Io)?;
        Ok(journal_file_identity(&file)? == Some(identity))
    }

    /// Runs the ordinary complete open checks before reusing physical ownership.
    pub(crate) fn can_reuse_cursor(
        &self,
        media: &dyn JournalMedia,
        path: &Path,
        header: &JournalFileHeader,
        physical_bytes: usize,
    ) -> Result<bool, JournalIoError> {
        if self
            .worker
            .as_ref()
            .is_none_or(thread::JoinHandle::is_finished)
        {
            return Ok(false);
        }
        let state = initialize_or_validate_file_with_media(media, path, header)?;
        Ok(state.header.generation == self.generation
            && extent_used_bytes(state.next_position) == physical_bytes
            && self.owns_current_file(media, path)?)
    }

    /// Generation of the extent this lane appends to.
    pub(crate) const fn generation(&self) -> u64 {
        self.generation
    }

    pub(crate) fn submit(
        &self,
        frame: EncodedJournalFrame,
    ) -> Result<JournalFenceReceipt, JournalIoError> {
        let completion = Arc::new(JournalFenceCompletion {
            command_bearing: frame.command_count() > 0,
            ..JournalFenceCompletion::default()
        });
        self.sender
            .as_ref()
            .ok_or(JournalIoError::Stopped)?
            .send(JournalSubmission {
                frame,
                completion: Arc::clone(&completion),
                submitted_at: Instant::now(),
            })
            .map_err(|_| JournalIoError::Stopped)?;
        Ok(JournalFenceReceipt { completion })
    }

    #[cfg(test)]
    fn durable_flushes(&self) -> u64 {
        self.durable_flushes.load(Ordering::Relaxed)
    }
}

impl Drop for JournalLane {
    fn drop(&mut self) {
        drop(self.sender.take());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

/// Real-filesystem wrapper retained for this module's unit tests; every
/// production caller routes through the media-parameterized form.
#[cfg(test)]
fn initialize_or_validate_file(
    path: &Path,
    expected: &JournalFileHeader,
) -> Result<ExtentState, JournalIoError> {
    initialize_or_validate_file_with_media(&RealJournalMedia, path, expected)
}

fn initialize_or_validate_file_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    expected: &JournalFileHeader,
) -> Result<ExtentState, JournalIoError> {
    initialize_or_validate_file_with_media_and_capacity(media, path, expected, EXTENT_DATA_BYTES)
}

fn initialize_or_validate_file_with_media_and_capacity(
    media: &dyn JournalMedia,
    path: &Path,
    expected: &JournalFileHeader,
    data_bytes: usize,
) -> Result<ExtentState, JournalIoError> {
    match media.open_read(path) {
        Ok(mut file) => {
            let mut magic = [0_u8; 8];
            file.read_exact(&mut magic)
                .map_err(|_| JournalIoError::Corrupt)?;
            if magic == FILE_MAGIC {
                return Err(JournalIoError::LegacyFormat);
            } else if magic != EXTENT_MAGIC {
                return Err(JournalIoError::Corrupt);
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            // The active name must never expose a partially initialized file.
            // Reuse the existing synced replacement ceremony for the first
            // extent too: a crash leaves absence or a complete anchored extent.
            create_initial_extent_with_media_and_capacity(media, path, expected, data_bytes)?;
        }
        Err(_) => return Err(JournalIoError::Io),
    }
    let state = inspect_extent_with_media(media, path)?;
    if state.header.logical != *expected {
        return Err(JournalIoError::Corrupt);
    }
    Ok(state)
}

fn journal_worker(
    mut file: MediaFile,
    receiver: mpsc::Receiver<JournalSubmission>,
    durable_flushes: &AtomicU64,
    state: ExtentState,
    #[cfg(feature = "test-fixtures")] controller: Option<crate::hooks::RedbTestController>,
) {
    let generation = state.header.generation;
    let file_bytes = extent_file_bytes(state.header.data_bytes);
    let mut next_position = state.next_position;
    let mut deferred = None;
    loop {
        let first = match deferred.take() {
            Some(value) => value,
            None => match receiver.recv() {
                Ok(value) => value,
                Err(_) => return,
            },
        };
        let mut transition_count = usize::from(first.frame.transition_count());
        let mut byte_count = first.frame.as_bytes().len();
        let mut batch = vec![first];
        while batch.len() < MAX_JOURNAL_TRANSITIONS {
            let next = match receiver.try_recv() {
                Ok(value) => value,
                Err(mpsc::TryRecvError::Empty | mpsc::TryRecvError::Disconnected) => break,
            };
            let next_transitions =
                transition_count.saturating_add(usize::from(next.frame.transition_count()));
            let next_bytes = byte_count.saturating_add(next.frame.as_bytes().len());
            if next_transitions > MAX_JOURNAL_TRANSITIONS || next_bytes > MAX_JOURNAL_FRAME_BYTES {
                deferred = Some(next);
                break;
            }
            transition_count = next_transitions;
            byte_count = next_bytes;
            batch.push(next);
        }

        let encode_started = Instant::now();
        let mut physical = Vec::with_capacity(batch.len());
        let mut encode_error = None;
        for submission in &batch {
            match EncodedExtentFrame::encode_for_extent(
                generation,
                next_position,
                state.header.data_bytes,
                &submission.frame,
            ) {
                Ok(frame) => {
                    next_position = match next_position.checked_add(frame.bytes.len()) {
                        Some(position) => position,
                        None => {
                            encode_error = Some(JournalIoError::Capacity);
                            break;
                        }
                    };
                    physical.push(frame);
                }
                Err(error) => {
                    encode_error = Some(error);
                    break;
                }
            }
        }
        let encode_elapsed = encode_started.elapsed();
        let tail_position = next_position;
        let write_started = Instant::now();
        let positional_write = if let Some(error) = encode_error {
            Err(error)
        } else {
            physical
                .iter()
                .try_for_each(|frame| {
                    file.write_all_at(&frame.bytes, frame.position)
                        .map_err(|_| JournalIoError::Io)
                })
                .and_then(|()| {
                    // A recycled extent can retain an older, differently sized
                    // frame beyond this generation's shorter suffix. Seal one
                    // zero header at the new tail in the same durability fence
                    // so recovery cannot mistake stale frame interior bytes for
                    // a torn current-generation frame.
                    if tail_position < file_bytes {
                        file.write_all_at(&[0_u8; EXTENT_FRAME_HEADER_BYTES], tail_position)
                            .map_err(|_| JournalIoError::Io)?;
                    }
                    Ok(())
                })
        };
        let write_elapsed = write_started.elapsed();
        #[cfg(feature = "test-fixtures")]
        if let Some(controller) = &controller {
            controller
                .checkpoint_test_pause(crate::hooks::RedbCheckpointTestPoint::BeforeJournalSync);
        }
        let sync_started = Instant::now();
        let write =
            positional_write.and_then(|()| file.sync_data().map_err(|_| JournalIoError::Io));
        let sync_elapsed = sync_started.elapsed();
        if write.is_ok() {
            durable_flushes.fetch_add(1, Ordering::Relaxed);
            record_command_flush_census(
                &batch,
                encode_started,
                encode_elapsed,
                write_elapsed,
                sync_elapsed,
            );
            for submission in &batch {
                record_command_frame_census(&submission.frame);
            }
        }
        for submission in batch {
            let result = if write.is_ok() {
                Ok(JournalFence {
                    covered_sequence: submission.frame.covered_sequence(),
                    covered_administration_sequence: submission
                        .frame
                        .covered_administration_sequence(),
                    frame_hash: submission.frame.frame_hash(),
                    durable_at: Instant::now(),
                })
            } else {
                Err(write.clone().expect_err("failed write carries an error"))
            };
            submission.completion.complete(result);
        }
        if let Err(error) = write {
            for submission in receiver.try_iter() {
                submission.completion.complete(Err(error.clone()));
            }
            return;
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum JournalCodecError {
    Checksum,
    InvalidValue,
    LimitExceeded,
    Truncated,
    UnknownTable,
    UnknownVersion,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct JournalScanTail {
    pub(crate) last_sequence: Option<CommitSequence>,
    pub(crate) last_administration_sequence: Option<AdministrationSequence>,
    pub(crate) last_hash: [u8; HASH_BYTES],
    pub(crate) incomplete_tail: bool,
    pub(crate) complete_bytes: usize,
    pub(crate) transition_count: usize,
    pub(crate) command_count: usize,
    pub(crate) audit_count: usize,
}

/// Whether the store's active durability journal begins with the legacy
/// (pre-extent) magic: another release's format, refused empty or not and
/// never migrated (`ADR-0407` decision 4). Reads at most eight bytes; an
/// absent, short or unreadable journal is left to the engine open to decide.
pub(crate) fn journal_is_legacy_encoding(media: &dyn JournalMedia, database_path: &Path) -> bool {
    let Ok(mut file) = media.open_read(&journal_path(database_path)) else {
        return false;
    };
    let mut magic = [0_u8; 8];
    file.read_exact(&mut magic).is_ok() && magic == FILE_MAGIC
}

/// Replaces a stopped store's active journal with a legacy (pre-extent)
/// journal of the same logical header, with a frame suffix when `nonempty`.
/// Test fixture only: no release writes this format (`ADR-0407` decision 4).
#[cfg(feature = "test-fixtures")]
pub(crate) fn replace_with_legacy_journal_fixture(
    database_path: &Path,
    nonempty: bool,
) -> Result<(), JournalIoError> {
    let path = journal_path(database_path);
    let logical = inspect_extent_with_media(&RealJournalMedia, &path)?
        .header
        .logical;
    let mut bytes = logical.encode().to_vec();
    if nonempty {
        // Any byte after the legacy header is a frame suffix; no release reads
        // one, so its content is immaterial to the refusal.
        bytes.extend_from_slice(&[0xA5; 64]);
    }
    let mut file = std::fs::File::create(&path).map_err(|_| JournalIoError::Io)?;
    std::io::Write::write_all(&mut file, &bytes).map_err(|_| JournalIoError::Io)?;
    file.sync_all().map_err(|_| JournalIoError::Io)
}

pub(crate) fn journal_path(database_path: &Path) -> PathBuf {
    let mut path = database_path.as_os_str().to_os_string();
    path.push(".riffjournal");
    PathBuf::from(path)
}

/// Immutable journal extent currently being materialized into redb.
pub(crate) fn checkpoint_journal_path(database_path: &Path) -> PathBuf {
    let mut path = database_path.as_os_str().to_os_string();
    path.push(".riffjournal.checkpoint");
    PathBuf::from(path)
}

/// Preallocated non-authoritative extent reserved for the next rotation.
pub(crate) fn spare_journal_path(database_path: &Path) -> PathBuf {
    let mut path = database_path.as_os_str().to_os_string();
    path.push(".riffjournal.next");
    PathBuf::from(path)
}

static SEALED_EXTENTS: AtomicU64 = AtomicU64::new(0);
static SEAL_FAILURES: AtomicU64 = AtomicU64::new(0);
static PREPARED_SPARES: AtomicU64 = AtomicU64::new(0);
static SPARE_FAILURES: AtomicU64 = AtomicU64::new(0);

/// Counts one background seal attempt's outcome.
pub(crate) fn record_seal_outcome(outcome: Result<Option<PathBuf>, JournalIoError>) {
    match outcome {
        Ok(Some(_)) => {
            SEALED_EXTENTS.fetch_add(1, Ordering::Relaxed);
        }
        Ok(None) => {}
        Err(_) => {
            SEAL_FAILURES.fetch_add(1, Ordering::Relaxed);
        }
    }
}

static SPARE_PREPARATIONS_STARTED: AtomicU64 = AtomicU64::new(0);
static SPARE_ROTATION_WAITS_BY_TRIGGER: [AtomicU64; 2] = [AtomicU64::new(0), AtomicU64::new(0)];
static ROTATIONS_BY_TRIGGER: [AtomicU64; 2] = [AtomicU64::new(0), AtomicU64::new(0)];
static IN_PLACE_CHECKPOINTS_BY_TRIGGER: [AtomicU64; 2] = [AtomicU64::new(0), AtomicU64::new(0)];
static SPARE_FILL_REFUSALS: AtomicU64 = AtomicU64::new(0);
static SPARE_PACED_PAUSES: AtomicU64 = AtomicU64::new(0);
static SPARE_MIN_START_PROGRESS: AtomicU64 = AtomicU64::new(u64::MAX);
static EXTENT_MAINTENANCE_JOBS: AtomicU64 = AtomicU64::new(0);

/// Counts one background spare preparation's outcome.
pub(crate) fn record_spare_outcome(outcome: Result<bool, JournalIoError>) {
    match outcome {
        Ok(true) => {
            PREPARED_SPARES.fetch_add(1, Ordering::Relaxed);
        }
        Ok(false) => {}
        Err(_) => {
            SPARE_FAILURES.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Counts one spare preparation started at `progress` millionths.
pub(crate) fn record_spare_preparation_start(progress: u32) {
    SPARE_PREPARATIONS_STARTED.fetch_add(1, Ordering::Relaxed);
    SPARE_MIN_START_PROGRESS.fetch_min(u64::from(progress), Ordering::Relaxed);
}

/// What made the writer rotate the active extent (ADR-0417 decision 1;
/// ADR-0317 Amendment 2 item 5 as restated).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RotationTrigger {
    /// Physical bytes in use reached the rotation threshold.
    Fullness,
    /// The active extent must be re-anchored.
    Reanchor,
}

impl RotationTrigger {
    const fn slot(self) -> usize {
        match self {
            Self::Fullness => 0,
            Self::Reanchor => 1,
        }
    }
}

/// What started an in-place checkpoint (ADR-0417 decision 2).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum InPlaceTrigger {
    /// A scheduled trigger: suffix transitions, encoded bytes or overlay
    /// charge reached ADR-0263 decision 7's start values.
    Scheduled,
    /// A source drain (outbox, event consumer, retention reclamation, a
    /// follower's checkpoint request) needs the suffix checkpointed.
    OnDemand,
}

impl InPlaceTrigger {
    const fn slot(self) -> usize {
        match self {
            Self::Scheduled => 0,
            Self::OnDemand => 1,
        }
    }
}

/// Counts one rotation, by trigger.
pub(crate) fn record_rotation(trigger: RotationTrigger) {
    ROTATIONS_BY_TRIGGER[trigger.slot()].fetch_add(1, Ordering::Relaxed);
}

/// Counts one started in-place checkpoint, by trigger.
pub(crate) fn record_in_place_checkpoint(trigger: InPlaceTrigger) {
    IN_PLACE_CHECKPOINTS_BY_TRIGGER[trigger.slot()].fetch_add(1, Ordering::Relaxed);
}

/// Counts one rotation that found no published spare and completed one on
/// its own path, by trigger (ADR-0317 Amendment 1 item 5).
pub(crate) fn record_spare_rotation_wait(trigger: RotationTrigger) {
    SPARE_ROTATION_WAITS_BY_TRIGGER[trigger.slot()].fetch_add(1, Ordering::Relaxed);
}

/// Counts one admission refused because the spare it needed failed to
/// prepare (ADR-0317 Amendment 2 item 3).
pub(crate) fn record_spare_fill_refusal() {
    SPARE_FILL_REFUSALS.fetch_add(1, Ordering::Relaxed);
}

/// Counts one background extent-maintenance job (sealing and, when asked,
/// spare preparation).
pub(crate) fn record_extent_maintenance_job() {
    EXTENT_MAINTENANCE_JOBS.fetch_add(1, Ordering::Relaxed);
}

/// See `riffdb_storage_redb::writer_spare_census_v1`.
pub(crate) fn spare_census() -> [u64; 14] {
    let started = SPARE_PREPARATIONS_STARTED.load(Ordering::Relaxed);
    let min_start = SPARE_MIN_START_PROGRESS.load(Ordering::Relaxed);
    let load = |counters: &[AtomicU64; 2]| -> [u64; 2] {
        std::array::from_fn(|slot| counters[slot].load(Ordering::Relaxed))
    };
    let [waits_fullness, waits_reanchor] = load(&SPARE_ROTATION_WAITS_BY_TRIGGER);
    let [rotations_fullness, rotations_reanchor] = load(&ROTATIONS_BY_TRIGGER);
    let [in_place_scheduled, in_place_on_demand] = load(&IN_PLACE_CHECKPOINTS_BY_TRIGGER);
    [
        started,
        PREPARED_SPARES.load(Ordering::Relaxed),
        SPARE_FAILURES.load(Ordering::Relaxed),
        waits_fullness.saturating_add(waits_reanchor),
        waits_fullness,
        waits_reanchor,
        rotations_fullness,
        rotations_reanchor,
        in_place_scheduled,
        in_place_on_demand,
        SPARE_FILL_REFUSALS.load(Ordering::Relaxed),
        SPARE_PACED_PAUSES.load(Ordering::Relaxed),
        if started == 0 { 0 } else { min_start },
        EXTENT_MAINTENANCE_JOBS.load(Ordering::Relaxed),
    ]
}

/// Test-fixture kill, hold and failure points inside a spare preparation
/// (`RIFFDB_TEST_SPARE_PREPARATION_FAILPOINT`), read once per process. They
/// never exist outside `test-fixtures` builds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SparePreparationPoint {
    /// The first preparation of the process waits, before its first chunk,
    /// until a rotation or another joiner marks it urgent.
    #[cfg(feature = "test-fixtures")]
    HoldFirst,
    /// As [`Self::HoldFirst`], and the held preparation then fails; the
    /// first unpaced fill at a spare name fails once too.
    #[cfg(feature = "test-fixtures")]
    HoldFirstFailInline,
    /// The first asynchronous checkpoint waits, before materializing, until
    /// the database's `.test-release-checkpoint` sibling exists.
    #[cfg(feature = "test-fixtures")]
    HoldFirstCheckpoint,
    /// Abort as the first paced pause begins.
    AbortInPause,
    /// Abort after the first synced chunk, before the next chunk's write.
    AbortBetweenChunks,
    /// Abort after the zero-fill, before the extent header write.
    AbortBeforeHeader,
    /// Abort after the publishing rename, before its directory sync.
    AbortBeforePublicationSync,
}

#[cfg(feature = "test-fixtures")]
fn armed_spare_preparation_point() -> Option<SparePreparationPoint> {
    static ARMED: std::sync::OnceLock<Option<SparePreparationPoint>> = std::sync::OnceLock::new();
    *ARMED.get_or_init(|| {
        match std::env::var("RIFFDB_TEST_SPARE_PREPARATION_FAILPOINT").as_deref() {
            Ok("hold_first") => Some(SparePreparationPoint::HoldFirst),
            Ok("hold_first_fail_inline") => Some(SparePreparationPoint::HoldFirstFailInline),
            Ok("hold_first_checkpoint") => Some(SparePreparationPoint::HoldFirstCheckpoint),
            Ok("abort_in_pause") => Some(SparePreparationPoint::AbortInPause),
            Ok("abort_between_chunks") => Some(SparePreparationPoint::AbortBetweenChunks),
            Ok("abort_before_header") => Some(SparePreparationPoint::AbortBeforeHeader),
            Ok("abort_before_publication_sync") => {
                Some(SparePreparationPoint::AbortBeforePublicationSync)
            }
            _ => None,
        }
    })
}

/// Reaches one paced-preparation kill point. Without `test-fixtures` it does
/// nothing.
fn reach_spare_preparation_point(
    point: SparePreparationPoint,
    pacing: Option<&crate::media::ExtentPreparationPacing>,
) {
    #[cfg(feature = "test-fixtures")]
    if pacing.is_some() && armed_spare_preparation_point() == Some(point) {
        crate::hooks::abort_without_core_dump();
    }
    #[cfg(not(feature = "test-fixtures"))]
    let _ = (point, pacing);
}

/// The hold and failure points a fill at `path` reaches before its first
/// chunk. Without `test-fixtures` it does nothing.
fn reach_spare_fill_points(
    path: &Path,
    pacing: Option<&crate::media::ExtentPreparationPacing>,
) -> Result<(), JournalIoError> {
    #[cfg(feature = "test-fixtures")]
    {
        use std::sync::atomic::AtomicBool;
        let armed = armed_spare_preparation_point();
        if let (
            Some(SparePreparationPoint::HoldFirst | SparePreparationPoint::HoldFirstFailInline),
            Some(pacing),
        ) = (armed, pacing)
        {
            static HELD: AtomicBool = AtomicBool::new(false);
            if !HELD.swap(true, Ordering::AcqRel) {
                while !pacing.is_urgent() {
                    pacing.wait_unless_urgent(Duration::from_millis(100));
                }
                if armed == Some(SparePreparationPoint::HoldFirstFailInline) {
                    return Err(JournalIoError::Io);
                }
            }
        }
        let at_spare_name = path.file_name().is_some_and(|name| {
            let name = name.to_string_lossy();
            name.ends_with(".riffjournal.next") || name.ends_with(".riffjournal.next.prep")
        });
        if at_spare_name
            && pacing.is_none()
            && armed == Some(SparePreparationPoint::HoldFirstFailInline)
        {
            static FAILED: AtomicBool = AtomicBool::new(false);
            if !FAILED.swap(true, Ordering::AcqRel) {
                return Err(JournalIoError::Io);
            }
        }
    }
    #[cfg(not(feature = "test-fixtures"))]
    let _ = (path, pacing);
    Ok(())
}

/// Kill points of an in-place checkpoint (ADR-0417 decision 7), armed by
/// `RIFFDB_TEST_IN_PLACE_ANCHOR_FAILPOINT` as `<point>` or
/// `<point>:<scheduled|on_demand>`; the first in-place checkpoint of the
/// process with a matching trigger that reaches the point aborts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum InPlaceAnchorPoint {
    /// Before the batch's redb commit (`abort_before_commit`).
    BeforeCommit,
    /// After the redb commit, before the header write (`abort_before_header`).
    BeforeHeader,
    /// After the header write, before its sync (`abort_during_header`).
    DuringHeader,
    /// After the header write and its sync (`abort_after_header`).
    AfterHeader,
}

/// Reaches one in-place kill point. Without `test-fixtures` it does nothing.
pub(crate) fn reach_in_place_anchor_point(point: InPlaceAnchorPoint, trigger: InPlaceTrigger) {
    #[cfg(feature = "test-fixtures")]
    {
        static ARMED: std::sync::OnceLock<Option<(InPlaceAnchorPoint, Option<InPlaceTrigger>)>> =
            std::sync::OnceLock::new();
        let armed = *ARMED.get_or_init(|| {
            let value = std::env::var("RIFFDB_TEST_IN_PLACE_ANCHOR_FAILPOINT").ok()?;
            let (name, armed_trigger) = match value.split_once(':') {
                Some((name, "scheduled")) => (name.to_owned(), Some(InPlaceTrigger::Scheduled)),
                Some((name, "on_demand")) => (name.to_owned(), Some(InPlaceTrigger::OnDemand)),
                Some(_) => return None,
                None => (value, None),
            };
            let point = match name.as_str() {
                "abort_before_commit" => InPlaceAnchorPoint::BeforeCommit,
                "abort_before_header" => InPlaceAnchorPoint::BeforeHeader,
                "abort_during_header" => InPlaceAnchorPoint::DuringHeader,
                "abort_after_header" => InPlaceAnchorPoint::AfterHeader,
                _ => return None,
            };
            Some((point, armed_trigger))
        });
        if let Some((armed_point, armed_trigger)) = armed
            && armed_point == point
            && armed_trigger.is_none_or(|armed| armed == trigger)
        {
            crate::hooks::abort_without_core_dump();
        }
    }
    #[cfg(not(feature = "test-fixtures"))]
    let _ = (point, trigger);
}

/// Holds the process's first asynchronous checkpoint, before it
/// materializes, until the database's `.test-release-checkpoint` sibling
/// exists or two minutes pass (`hold_first_checkpoint`).
#[cfg(feature = "test-fixtures")]
pub(crate) fn hold_first_checkpoint(media: &dyn JournalMedia, database_path: &Path) {
    use std::sync::atomic::AtomicBool;
    static HELD: AtomicBool = AtomicBool::new(false);
    if armed_spare_preparation_point() != Some(SparePreparationPoint::HoldFirstCheckpoint)
        || HELD.swap(true, Ordering::AcqRel)
    {
        return;
    }
    let mut release = database_path.as_os_str().to_os_string();
    release.push(".test-release-checkpoint");
    let release = PathBuf::from(release);
    for _ in 0..1_200 {
        if media.try_exists(&release).unwrap_or(true) {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Paces one extent preparation's synced zero-fill chunks against checkpoint
/// progress (ADR-0317 Amendment 1 item 3). Without pacing it only marks
/// chunk boundaries, so unpaced preparation keeps its exact syscalls.
struct PreparationPace<'a> {
    media: &'a dyn JournalMedia,
    pacing: Option<&'a crate::media::ExtentPreparationPacing>,
    chunk_started: Duration,
    total: usize,
}

impl<'a> PreparationPace<'a> {
    fn begin(
        media: &'a dyn JournalMedia,
        path: &Path,
        pacing: Option<&'a crate::media::ExtentPreparationPacing>,
        total: usize,
    ) -> Result<Self, JournalIoError> {
        reach_spare_fill_points(path, pacing)?;
        let chunk_started = if pacing.is_some() {
            media.extent_preparation_clock()
        } else {
            Duration::ZERO
        };
        Ok(Self {
            media,
            pacing,
            chunk_started,
            total,
        })
    }

    /// Called after a chunk's sync, with `filled` bytes now synced. While on
    /// schedule and work remains, pauses for as long as the chunk took.
    fn chunk_synced(&mut self, filled: usize) {
        let Some(pacing) = self.pacing else {
            return;
        };
        let now = self.media.extent_preparation_clock();
        let chunk = now.saturating_sub(self.chunk_started);
        if filled < self.total {
            reach_spare_preparation_point(SparePreparationPoint::AbortBetweenChunks, self.pacing);
            if pacing.on_schedule(filled, self.total) {
                reach_spare_preparation_point(SparePreparationPoint::AbortInPause, self.pacing);
                SPARE_PACED_PAUSES.fetch_add(1, Ordering::Relaxed);
                self.media.pause_extent_preparation(chunk, pacing);
            }
        }
        self.chunk_started = self.media.extent_preparation_clock();
    }

    fn before_header(&self) {
        reach_spare_preparation_point(SparePreparationPoint::AbortBeforeHeader, self.pacing);
    }
}

/// The one extent being sealed after its checkpoint installed (ADR-0263).
/// Sealing finishes before another extent may take this name.
pub(crate) fn sealing_journal_path(database_path: &Path) -> PathBuf {
    let mut path = database_path.as_os_str().to_os_string();
    path.push(".riffjournal.sealing");
    PathBuf::from(path)
}

/// A sealed, retained extent, named by its unique generation.
pub(crate) fn sealed_journal_path(database_path: &Path, generation: u64) -> PathBuf {
    let mut path = database_path.as_os_str().to_os_string();
    path.push(format!(".riffjournal.sealed.{generation:020}"));
    PathBuf::from(path)
}

/// Where a spare extent is zero-filled before it takes the spare name.
pub(crate) fn preparing_spare_journal_path(database_path: &Path) -> PathBuf {
    let mut path = database_path.as_os_str().to_os_string();
    path.push(".riffjournal.next.prep");
    PathBuf::from(path)
}

const SEALED_FOOTER_VERSION: u16 = 1;
const SEALED_FOOTER_HEADER_BYTES: usize = 8 + 2 + 2 + 4 + 8 + 8 + 8 + HASH_BYTES + 8;
const SEALED_FOOTER_ENTRY_BYTES: usize = 192;
/// The most frames a sealed footer indexes (ADR-0417 decision 10): every
/// frame of a Standard extent starts below its rotation threshold, 304 MiB,
/// at the 4 KiB frame alignment. In-place checkpoints let one extent hold
/// that many frames, more than one suffix's transition ceiling.
pub(crate) const MAX_SEALED_FOOTER_ENTRIES: usize = 77_824;

/// One retained frame as a sealed footer records it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SealedFrameEntry {
    pub(crate) placement: FramePlacement,
    pub(crate) kind: JournalFrameKind,
    pub(crate) predecessor_sequence: Option<CommitSequence>,
    pub(crate) covered_sequence: Option<CommitSequence>,
    pub(crate) predecessor_administration_sequence: Option<AdministrationSequence>,
    pub(crate) covered_administration_sequence: Option<AdministrationSequence>,
    pub(crate) changelog: Option<FrameChangelogBinding>,
}

impl SealedFrameEntry {
    fn from_frame(frame: &JournalFrame, placement: FramePlacement) -> Self {
        Self {
            placement,
            kind: frame.kind,
            predecessor_sequence: frame.predecessor_sequence,
            covered_sequence: frame.covered_sequence,
            predecessor_administration_sequence: frame.predecessor_administration_sequence,
            covered_administration_sequence: frame.covered_administration_sequence,
            changelog: frame.changelog,
        }
    }
}

/// A sealed extent's self-describing index (ADR-0263 Decision 3 and
/// Amendment 2 B4): every frame's placement, frontiers, and receipt binding,
/// so the history index can be rebuilt from footers alone.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SealedExtentFooter {
    pub(crate) generation: u64,
    pub(crate) origin: ChainPoint,
    pub(crate) entries: Vec<SealedFrameEntry>,
}

impl SealedExtentFooter {
    fn encoded_len(entries: usize) -> Option<usize> {
        entries
            .checked_mul(SEALED_FOOTER_ENTRY_BYTES)?
            .checked_add(SEALED_FOOTER_HEADER_BYTES + HASH_BYTES)
    }

    fn encode(&self) -> Result<Vec<u8>, JournalIoError> {
        let len = Self::encoded_len(self.entries.len()).ok_or(JournalIoError::Corrupt)?;
        let padded = align_up(len, EXTENT_FRAME_ALIGNMENT).ok_or(JournalIoError::Corrupt)?;
        let mut bytes = Vec::with_capacity(padded);
        bytes.extend_from_slice(&SEALED_FOOTER_MAGIC);
        bytes.extend_from_slice(&SEALED_FOOTER_VERSION.to_be_bytes());
        bytes.extend_from_slice(&0_u16.to_be_bytes());
        bytes.extend_from_slice(
            &u32::try_from(self.entries.len())
                .map_err(|_| JournalIoError::Corrupt)?
                .to_be_bytes(),
        );
        bytes.extend_from_slice(&self.generation.to_be_bytes());
        bytes.extend_from_slice(&encode_commit_frontier(self.origin.0));
        bytes.extend_from_slice(&encode_administration_frontier(self.origin.1));
        bytes.extend_from_slice(&self.origin.2);
        bytes.extend_from_slice(&[0; 8]);
        for entry in &self.entries {
            bytes.extend_from_slice(
                &u64::try_from(entry.placement.position)
                    .map_err(|_| JournalIoError::Corrupt)?
                    .to_be_bytes(),
            );
            bytes.extend_from_slice(
                &u32::try_from(entry.placement.padded_len)
                    .map_err(|_| JournalIoError::Corrupt)?
                    .to_be_bytes(),
            );
            bytes.push(entry.kind as u8);
            bytes.extend_from_slice(&[0; 3]);
            bytes.extend_from_slice(&entry.placement.frame_hash);
            bytes.extend_from_slice(&encode_commit_frontier(entry.predecessor_sequence));
            bytes.extend_from_slice(&encode_commit_frontier(entry.covered_sequence));
            bytes.extend_from_slice(&encode_administration_frontier(
                entry.predecessor_administration_sequence,
            ));
            bytes.extend_from_slice(&encode_administration_frontier(
                entry.covered_administration_sequence,
            ));
            bytes.extend_from_slice(&FrameChangelogBinding::encode(entry.changelog.as_ref()));
            bytes.extend_from_slice(&[0; 16]);
        }
        let checksum = digest(&bytes);
        bytes.extend_from_slice(&checksum);
        debug_assert_eq!(bytes.len(), len);
        bytes.resize(padded, 0);
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> Result<Self, JournalIoError> {
        let corrupt = |_| JournalIoError::Corrupt;
        if bytes.get(..8) != Some(SEALED_FOOTER_MAGIC.as_slice())
            || read_u16(bytes, 8).map_err(corrupt)? != SEALED_FOOTER_VERSION
            || read_u16(bytes, 10).map_err(corrupt)? != 0
        {
            return Err(JournalIoError::Corrupt);
        }
        let count = usize::try_from(read_u32(bytes, 12).map_err(corrupt)?)
            .map_err(|_| JournalIoError::Corrupt)?;
        let len = Self::encoded_len(count).ok_or(JournalIoError::Corrupt)?;
        let body = bytes
            .get(..len - HASH_BYTES)
            .ok_or(JournalIoError::Corrupt)?;
        // The reserved bytes follow the origin hash at 40..72.
        if digest(body).as_slice() != &bytes[len - HASH_BYTES..len]
            || bytes[len..].iter().any(|byte| *byte != 0)
            || body[72..SEALED_FOOTER_HEADER_BYTES]
                .iter()
                .any(|byte| *byte != 0)
        {
            return Err(JournalIoError::Corrupt);
        }
        let origin = (
            CommitSequence::new(read_u64(body, 24).map_err(corrupt)?),
            AdministrationSequence::new(read_u64(body, 32).map_err(corrupt)?),
            read_array::<HASH_BYTES>(body, 40).map_err(corrupt)?,
        );
        let mut entries = Vec::with_capacity(count);
        for index in 0..count {
            let at = SEALED_FOOTER_HEADER_BYTES + index * SEALED_FOOTER_ENTRY_BYTES;
            let entry = &body[at..at + SEALED_FOOTER_ENTRY_BYTES];
            if entry[13..16].iter().any(|byte| *byte != 0)
                || entry[176..].iter().any(|byte| *byte != 0)
            {
                return Err(JournalIoError::Corrupt);
            }
            entries.push(SealedFrameEntry {
                placement: FramePlacement {
                    position: usize::try_from(read_u64(entry, 0).map_err(corrupt)?)
                        .map_err(|_| JournalIoError::Corrupt)?,
                    padded_len: usize::try_from(read_u32(entry, 8).map_err(corrupt)?)
                        .map_err(|_| JournalIoError::Corrupt)?,
                    frame_hash: read_array::<HASH_BYTES>(entry, 16).map_err(corrupt)?,
                },
                kind: JournalFrameKind::decode(entry[12]).map_err(corrupt)?,
                predecessor_sequence: CommitSequence::new(read_u64(entry, 48).map_err(corrupt)?),
                covered_sequence: CommitSequence::new(read_u64(entry, 56).map_err(corrupt)?),
                predecessor_administration_sequence: AdministrationSequence::new(
                    read_u64(entry, 64).map_err(corrupt)?,
                ),
                covered_administration_sequence: AdministrationSequence::new(
                    read_u64(entry, 72).map_err(corrupt)?,
                ),
                changelog: FrameChangelogBinding::decode(&entry[80..176]).map_err(corrupt)?,
            });
        }
        Ok(Self {
            generation: read_u64(body, 16).map_err(corrupt)?,
            origin,
            entries,
        })
    }
}

/// Retires an installed checkpoint extent: finishes any earlier seal so the
/// sealing name is free, moves the extent to it, and seals it (ADR-0263). An
/// absent checkpoint extent makes this a no-op, so a caller may repeat it.
pub(crate) fn retire_checkpoint_extent_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
    database_id: DatabaseId,
) -> Result<(), JournalIoError> {
    let _maintenance = ExtentMaintenanceGuard::enter();
    let checkpoint = checkpoint_journal_path(database_path);
    if !media
        .try_exists(&checkpoint)
        .map_err(|_| JournalIoError::Io)?
    {
        return Ok(());
    }
    seal_extent_with_media(media, database_path, database_id)?;
    let sealing = sealing_journal_path(database_path);
    media
        .rename(&checkpoint, &sealing)
        .map_err(|_| JournalIoError::Io)?;
    sync_parent_with_media(media, &sealing)?;
    seal_extent_with_media(media, database_path, database_id).map(drop)
}

/// Seals the extent waiting at [`sealing_journal_path`], if any, and returns
/// the retained path it now has.
///
/// The caller renamed it there only after the checkpoint that materialized
/// its last frame installed, so every frame in it is already in the engine.
/// Each step is idempotent, so a crash at any point resumes here on the next
/// seal or open: anchor the header at the tail, write the footer at the anchor,
/// trim the file to frames plus footer, sync it, then rename it to its unique
/// sealed name and sync the directory.
pub(crate) fn seal_extent_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
    database_id: DatabaseId,
) -> Result<Option<PathBuf>, JournalIoError> {
    let _maintenance = ExtentMaintenanceGuard::enter();
    let sealing = sealing_journal_path(database_path);
    if !media.try_exists(&sealing).map_err(|_| JournalIoError::Io)? {
        return Ok(None);
    }
    let mut file = media
        .open_read_write(&sealing)
        .map_err(|_| JournalIoError::Io)?;
    let extent = read_selected_extent_header(&mut file, false)?;
    if extent.logical.database_id() != database_id {
        return Err(JournalIoError::Corrupt);
    }
    let file_len = usize::try_from(file.len().map_err(|_| JournalIoError::Io)?)
        .map_err(|_| JournalIoError::Corrupt)?;
    let mut entries = Vec::new();
    let walk = walk_extent_frames(
        &mut file,
        &extent,
        ExtentWalk::FromOrigin,
        file_len,
        |frame, placement| {
            entries.push(SealedFrameEntry::from_frame(frame, placement));
            Ok(())
        },
    )?;
    if walk.tail.incomplete_tail {
        return Err(JournalIoError::Corrupt);
    }
    let tail = walk.tail.complete_bytes;
    let footer = SealedExtentFooter {
        generation: extent.generation,
        origin: walk.origin.unwrap_or((
            extent.logical.checkpoint_sequence(),
            extent.logical.checkpoint_administration_sequence(),
            extent.logical.checkpoint_frame_hash(),
        )),
        entries,
    };
    let encoded = footer.encode()?;
    if extent.anchor_position != tail {
        let anchored = extent.anchored(
            JournalFileHeader::with_frontiers(
                database_id,
                walk.tail
                    .last_sequence
                    .max(extent.logical.checkpoint_sequence()),
                walk.tail
                    .last_administration_sequence
                    .max(extent.logical.checkpoint_administration_sequence()),
                walk.tail.last_hash,
            ),
            tail,
        )?;
        file.write_all_at(
            &anchored.encode(),
            usize::from(anchored.slot) * EXTENT_HEADER_SLOT_BYTES,
        )
        .and_then(|()| file.sync_data())
        .map_err(|_| JournalIoError::Io)?;
    }
    if walk.footer {
        let mut written = vec![0_u8; encoded.len()];
        file.read_exact_at(&mut written, tail)
            .map_err(|_| JournalIoError::Corrupt)?;
        if SealedExtentFooter::decode(&written)? != footer {
            return Err(JournalIoError::Corrupt);
        }
    } else {
        file.write_all_at(&encoded, tail)
            .and_then(|()| file.sync_data())
            .map_err(|_| JournalIoError::Io)?;
    }
    let end = tail
        .checked_add(encoded.len())
        .ok_or(JournalIoError::Corrupt)?;
    if file_len != end {
        file.set_len(u64::try_from(end).map_err(|_| JournalIoError::Corrupt)?)
            .map_err(|_| JournalIoError::Io)?;
    }
    file.sync_all().map_err(|_| JournalIoError::Io)?;
    drop(file);
    let sealed = sealed_journal_path(database_path, extent.generation);
    if media.try_exists(&sealed).map_err(|_| JournalIoError::Io)? {
        return Err(JournalIoError::Corrupt);
    }
    media
        .rename(&sealing, &sealed)
        .map_err(|_| JournalIoError::Io)?;
    media
        .sync_parent_all(&sealed)
        .map_err(|_| JournalIoError::Io)?;
    Ok(Some(sealed))
}

type SealedExtentShaCacheKey = (
    riffdb_storage_api::BackupIntegrityChecksumV1,
    DatabaseId,
    u64,
    usize,
    usize,
);

struct BoundedSealedFooterCache<K> {
    entries: std::collections::VecDeque<(K, SealedExtentFooter)>,
}

impl<K: Eq> BoundedSealedFooterCache<K> {
    const CAPACITY: usize = 64;

    const fn new() -> Self {
        Self {
            entries: std::collections::VecDeque::new(),
        }
    }

    fn get(&self, key: &K) -> Option<SealedExtentFooter> {
        self.entries
            .iter()
            .find(|(candidate, _)| candidate == key)
            .map(|(_, value)| value.clone())
    }

    fn insert(&mut self, key: K, footer: SealedExtentFooter) {
        if let Some(pos) = self
            .entries
            .iter()
            .position(|(candidate, _)| candidate == &key)
        {
            self.entries.remove(pos);
        } else if self.entries.len() >= Self::CAPACITY {
            self.entries.pop_front();
        }
        self.entries.push_back((key, footer));
    }
}

static SEALED_EXTENT_VERIFIED_SHA_CACHE: Mutex<BoundedSealedFooterCache<SealedExtentShaCacheKey>> =
    Mutex::new(BoundedSealedFooterCache::new());

fn lookup_cached_verified_sha_footer(
    verified_sha256: &riffdb_storage_api::BackupIntegrityChecksumV1,
    database_id: DatabaseId,
    generation: u64,
    anchor: usize,
    file_len: usize,
) -> Option<SealedExtentFooter> {
    if file_len < 256 * 1024 {
        return None;
    }
    let key = (
        verified_sha256.clone(),
        database_id,
        generation,
        anchor,
        file_len,
    );
    SEALED_EXTENT_VERIFIED_SHA_CACHE.lock().ok()?.get(&key)
}

fn store_cached_verified_sha_footer(
    verified_sha256: &riffdb_storage_api::BackupIntegrityChecksumV1,
    database_id: DatabaseId,
    generation: u64,
    anchor: usize,
    file_len: usize,
    footer: &SealedExtentFooter,
) {
    if file_len < 256 * 1024 {
        return;
    }
    let key = (
        verified_sha256.clone(),
        database_id,
        generation,
        anchor,
        file_len,
    );
    if let Ok(mut guard) = SEALED_EXTENT_VERIFIED_SHA_CACHE.lock() {
        guard.insert(key, footer.clone());
    }
}

/// Test support: removes a sealed extent's footer and restores its full
/// zero-filled capacity, leaving it exactly as a seal that crashed after
/// anchoring its tail and before writing the footer would.
#[cfg(any(test, feature = "test-fixtures"))]
pub(crate) fn unseal_extent_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    database_id: DatabaseId,
) -> Result<(), JournalIoError> {
    read_sealed_extent_with_media(media, path, database_id)?;
    let mut file = media
        .open_read_write(path)
        .map_err(|_| JournalIoError::Io)?;
    let extent = read_selected_extent_header(&mut file, false)?;
    let to_u64 = |bytes: usize| u64::try_from(bytes).map_err(|_| JournalIoError::Corrupt);
    let (tail, full) = (
        to_u64(extent.anchor_position)?,
        to_u64(extent_file_bytes(extent.data_bytes))?,
    );
    file.set_len(tail)
        .and_then(|()| file.set_len(full))
        .and_then(|()| file.sync_all())
        .map_err(|_| JournalIoError::Io)
}

/// Reads the bounded, checksummed sealed index without walking frame payloads.
/// This is only a preflight: reclamation must verify every frame before reuse.
pub(crate) fn read_sealed_index_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    database_id: DatabaseId,
) -> Result<SealedExtentFooter, JournalIoError> {
    let mut file = media.open_read(path).map_err(|_| JournalIoError::Io)?;
    let extent = read_selected_extent_header(&mut file, false)?;
    if extent.logical.database_id() != database_id {
        return Err(JournalIoError::Corrupt);
    }
    let length = usize::try_from(file.len().map_err(|_| JournalIoError::Io)?)
        .map_err(|_| JournalIoError::Corrupt)?;
    let bytes = bounded_sealed_footer_bytes(length, extent.anchor_position)?;
    let mut encoded = vec![0; bytes];
    file.read_exact_at(&mut encoded, extent.anchor_position)
        .map_err(|_| JournalIoError::Corrupt)?;
    let footer = SealedExtentFooter::decode(&encoded)?;
    if footer.generation != extent.generation {
        return Err(JournalIoError::Corrupt);
    }
    Ok(footer)
}

/// The index preflight and complete reader share one allocation ceiling.
/// Validate the footer tail before either reader allocates its contents.
fn bounded_sealed_footer_bytes(length: usize, anchor: usize) -> Result<usize, JournalIoError> {
    let bytes = length.checked_sub(anchor).ok_or(JournalIoError::Corrupt)?;
    let maximum = SealedExtentFooter::encoded_len(MAX_SEALED_FOOTER_ENTRIES)
        .and_then(|bytes| align_up(bytes, EXTENT_FRAME_ALIGNMENT))
        .ok_or(JournalIoError::Corrupt)?;
    if bytes < SEALED_FOOTER_HEADER_BYTES + HASH_BYTES || bytes > maximum {
        return Err(JournalIoError::Corrupt);
    }
    Ok(bytes)
}

/// Reads a sealed extent's footer, verifying it against the frames it indexes.
pub(crate) fn read_sealed_extent_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    database_id: DatabaseId,
) -> Result<SealedExtentFooter, JournalIoError> {
    read_sealed_extent_inner(media, path, database_id, None)
}

/// Reads a sealed extent's footer when the caller has already verified the
/// file's full SHA-256 digest (e.g., backup restore verification, `P-04`).
pub(crate) fn read_sealed_extent_with_verified_sha256(
    media: &dyn JournalMedia,
    path: &Path,
    database_id: DatabaseId,
    verified_sha256: &riffdb_storage_api::BackupIntegrityChecksumV1,
) -> Result<SealedExtentFooter, JournalIoError> {
    read_sealed_extent_inner(media, path, database_id, Some(verified_sha256))
}

fn read_sealed_extent_inner(
    media: &dyn JournalMedia,
    path: &Path,
    database_id: DatabaseId,
    verified_sha256: Option<&riffdb_storage_api::BackupIntegrityChecksumV1>,
) -> Result<SealedExtentFooter, JournalIoError> {
    let mut file = media.open_read(path).map_err(|_| JournalIoError::Io)?;
    let extent = read_selected_extent_header(&mut file, false)?;
    if extent.logical.database_id() != database_id {
        return Err(JournalIoError::Corrupt);
    }
    let file_len = usize::try_from(file.len().map_err(|_| JournalIoError::Io)?)
        .map_err(|_| JournalIoError::Corrupt)?;
    let footer_bytes = bounded_sealed_footer_bytes(file_len, extent.anchor_position)?;
    let mut bytes = vec![0_u8; footer_bytes];
    file.read_exact_at(&mut bytes, extent.anchor_position)
        .map_err(|_| JournalIoError::Corrupt)?;
    let footer = SealedExtentFooter::decode(&bytes)?;
    if footer.generation != extent.generation {
        return Err(JournalIoError::Corrupt);
    }
    if let Some(sha) = verified_sha256
        && let Some(cached) = lookup_cached_verified_sha_footer(
            sha,
            database_id,
            extent.generation,
            extent.anchor_position,
            file_len,
        )
        && cached == footer
    {
        return Ok(footer);
    }
    let mut entries = Vec::with_capacity(footer.entries.len());
    let walk = walk_extent_frames(
        &mut file,
        &extent,
        ExtentWalk::FromOrigin,
        file_len,
        |frame, placement| {
            entries.push(SealedFrameEntry::from_frame(frame, placement));
            Ok(())
        },
    )?;
    let tail = walk.tail.complete_bytes;
    if !walk.footer || extent.anchor_position != tail || footer.entries != entries {
        return Err(JournalIoError::Corrupt);
    }
    if let Some(sha) = verified_sha256 {
        store_cached_verified_sha_footer(
            sha,
            database_id,
            extent.generation,
            extent.anchor_position,
            file_len,
            &footer,
        );
    }
    Ok(footer)
}

/// One reusable, fully unreferenced extent; never an authoritative history name.
pub(crate) fn recycled_journal_path(database_path: &Path) -> PathBuf {
    let mut path = database_path.as_os_str().to_os_string();
    path.push(".riffjournal.recycled");
    PathBuf::from(path)
}

fn prepare_recycled_extent_with_media_and_capacity(
    media: &dyn JournalMedia,
    path: &Path,
    header: &JournalFileHeader,
    data_bytes: usize,
    pacing: Option<&crate::media::ExtentPreparationPacing>,
) -> Result<(), JournalIoError> {
    let mut file = media
        .open_read_write(path)
        .map_err(|_| JournalIoError::Io)?;
    let current = read_selected_extent_header(&mut file, false)?;
    if current.logical.database_id() != header.database_id() {
        return Err(JournalIoError::Corrupt);
    }
    let length = usize::try_from(file.len().map_err(|_| JournalIoError::Io)?)
        .map_err(|_| JournalIoError::Corrupt)?;
    let full = extent_file_bytes(data_bytes);
    // Preserve already allocated frame blocks. Only the trimmed tail needs
    // allocation, on the background preparation thread, never the writer. A
    // recycled extent's shorter fill is paced like a fresh one.
    let zeros = [0_u8; 64 * 1024];
    let mut offset = length.min(full);
    let first = offset;
    let mut pace = PreparationPace::begin(media, path, pacing, full - first)?;
    let mut unsynced = 0_usize;
    while offset < full {
        let bytes = zeros.len().min(full - offset);
        file.write_all_at(&zeros[..bytes], offset)
            .map_err(|_| JournalIoError::Io)?;
        offset += bytes;
        unsynced += bytes;
        if unsynced >= EXTENT_ZERO_FILL_SYNC_BYTES {
            file.sync_data().map_err(|_| JournalIoError::Io)?;
            unsynced = 0;
            pace.chunk_synced(offset - first);
        }
    }
    file.set_len(u64::try_from(full).map_err(|_| JournalIoError::Corrupt)?)
        .map_err(|_| JournalIoError::Io)?;
    pace.before_header();
    let mut successor = current.successor(header.clone())?;
    successor.data_bytes = data_bytes;
    file.write_all_at(
        &successor.encode(),
        usize::from(successor.slot) * EXTENT_HEADER_SLOT_BYTES,
    )
    .and_then(|()| file.sync_all())
    .map_err(|_| JournalIoError::Io)
}

/// Prepares a recycled or zero-filled extent off the writer's path, then
/// publishes it under the spare name. Rotation fences its generation above
/// the active predecessor before use.
#[cfg(test)]
pub(crate) fn prepare_spare_extent_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
    header: &JournalFileHeader,
    spare_lock: &std::sync::Mutex<()>,
) -> Result<bool, JournalIoError> {
    prepare_spare_extent_with_media_and_capacity(
        media,
        database_path,
        header,
        spare_lock,
        EXTENT_DATA_BYTES,
        None,
    )
}

/// With `pacing`, the zero-fill is paced against checkpoint progress
/// (ADR-0317 Amendment 1 item 3); chunk size, syncs, header write, directory
/// sync, and publication order are unchanged.
pub(crate) fn prepare_spare_extent_with_media_and_capacity(
    media: &dyn JournalMedia,
    database_path: &Path,
    header: &JournalFileHeader,
    spare_lock: &std::sync::Mutex<()>,
    data_bytes: usize,
    pacing: Option<&crate::media::ExtentPreparationPacing>,
) -> Result<bool, JournalIoError> {
    let _maintenance = ExtentMaintenanceGuard::enter();
    let spare = spare_journal_path(database_path);
    if media.try_exists(&spare).map_err(|_| JournalIoError::Io)? {
        return Ok(false);
    }
    let preparing = preparing_spare_journal_path(database_path);
    match media.remove_file(&preparing) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(_) => return Err(JournalIoError::Io),
    }
    let recycled = recycled_journal_path(database_path);
    let reuse = {
        let _guard = spare_lock.lock().map_err(|_| JournalIoError::Io)?;
        if media
            .try_exists(&recycled)
            .map_err(|_| JournalIoError::Io)?
        {
            media
                .rename(&recycled, &preparing)
                .map_err(|_| JournalIoError::Io)?;
            true
        } else {
            false
        }
    };
    if reuse {
        // The pool claim is complete. Foreground rotation need not wait for
        // this scratch-name directory sync while holding its spare lock.
        sync_parent_with_media(media, &preparing)?;
        prepare_recycled_extent_with_media_and_capacity(
            media, &preparing, header, data_bytes, pacing,
        )?;
    } else {
        create_extent_file_with_media(
            media,
            &preparing,
            &ExtentHeader::initial_with_capacity(header.clone(), data_bytes),
            pacing,
        )?;
    }
    let _guard = spare_lock.lock().map_err(|_| JournalIoError::Io)?;
    if media.try_exists(&spare).map_err(|_| JournalIoError::Io)? {
        media
            .remove_file(&preparing)
            .map_err(|_| JournalIoError::Io)?;
        return Ok(false);
    }
    media
        .rename(&preparing, &spare)
        .map_err(|_| JournalIoError::Io)?;
    reach_spare_preparation_point(SparePreparationPoint::AbortBeforePublicationSync, pacing);
    sync_parent_with_media(media, &spare)?;
    Ok(true)
}

pub(crate) fn sync_parent_directory_with_media(
    media: &dyn JournalMedia,
    path: &Path,
) -> Result<(), JournalIoError> {
    media.sync_parent_all(path).map_err(|_| JournalIoError::Io)
}

fn align_up(value: usize, alignment: usize) -> Option<usize> {
    value
        .checked_add(alignment.checked_sub(1)?)
        .map(|value| value / alignment * alignment)
}

fn extent_frame_checksum(bytes: &[u8]) -> [u8; HASH_BYTES] {
    let mut hasher = Sha256::new();
    hasher.update(&bytes[..68]);
    hasher.update([0_u8; HASH_BYTES]);
    hasher.update(&bytes[100..]);
    hasher.finalize().into()
}

fn create_extent_file_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    header: &ExtentHeader,
    pacing: Option<&crate::media::ExtentPreparationPacing>,
) -> Result<(), JournalIoError> {
    let mut file = media
        .create_new_read_write(path)
        .map_err(|_| JournalIoError::Io)?;
    let zeroes = vec![0_u8; 1024 * 1024];
    let total = extent_file_bytes(header.data_bytes);
    let mut remaining = total;
    let mut pace = PreparationPace::begin(media, path, pacing, total)?;
    let mut unsynced = 0_usize;
    while remaining != 0 {
        let count = remaining.min(zeroes.len());
        let mut synced = false;
        let written = file.write_all(&zeroes[..count]).and_then(|()| {
            unsynced += count;
            if unsynced >= EXTENT_ZERO_FILL_SYNC_BYTES {
                unsynced = 0;
                synced = true;
                file.sync_data()
            } else {
                Ok(())
            }
        });
        if let Err(error) = written {
            drop(file);
            let _ = media.remove_file(path);
            return Err(classify_extent_creation_error(&error));
        }
        remaining -= count;
        if synced {
            pace.chunk_synced(total - remaining);
        }
    }
    pace.before_header();
    if let Err(error) = file
        .write_all_at(&header.encode(), 0)
        .and_then(|()| file.sync_data())
    {
        drop(file);
        let _ = media.remove_file(path);
        return Err(classify_extent_creation_error(&error));
    }
    sync_parent_with_media(media, path)
}

fn classify_extent_creation_error(error: &io::Error) -> JournalIoError {
    if error.kind() == io::ErrorKind::StorageFull {
        JournalIoError::Capacity
    } else {
        JournalIoError::Io
    }
}

fn create_initial_extent_with_media_and_capacity(
    media: &dyn JournalMedia,
    path: &Path,
    expected: &JournalFileHeader,
    data_bytes: usize,
) -> Result<(), JournalIoError> {
    let parent = path.parent().ok_or(JournalIoError::Io)?;
    let file_name = path.file_name().ok_or(JournalIoError::Io)?;
    let mut replacement_name = file_name.to_os_string();
    replacement_name.push(".extent-v3");
    let replacement = parent.join(replacement_name);
    match media.remove_file(&replacement) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err(JournalIoError::Io),
    }
    create_extent_file_with_media(
        media,
        &replacement,
        &ExtentHeader::initial_with_capacity(expected.clone(), data_bytes),
        None,
    )?;
    media
        .rename(&replacement, path)
        .map_err(|_| JournalIoError::Io)?;
    sync_parent_with_media(media, path)
}

/// Replaces a recovered extent whose stamped capacity is not the configured one
/// (an extent written before ADR-0263 raised the ceilings) with a zero-filled
/// extent of the configured capacity carrying the same checkpoint anchor.
///
/// Runs only after recovery has re-anchored the extent, so its suffix is empty;
/// a non-empty suffix refuses rather than dropping frames. A crash leaves either
/// the old extent or the replacement at `path`, never a partial file: the
/// replacement is complete and synced before the rename.
fn normalize_extent_capacity_to(
    media: &dyn JournalMedia,
    path: &Path,
    data_bytes: usize,
) -> Result<bool, JournalIoError> {
    let (_, tail, state) = scan_extent_with_media(media, path, None, |_, _| Ok(()))?;
    if state.header.data_bytes == data_bytes {
        return Ok(false);
    }
    if tail.transition_count != 0 || tail.incomplete_tail {
        return Err(JournalIoError::Corrupt);
    }
    let parent = path.parent().ok_or(JournalIoError::Io)?;
    let mut replacement_name = path.file_name().ok_or(JournalIoError::Io)?.to_os_string();
    replacement_name.push(".capacity");
    let replacement = parent.join(replacement_name);
    match media.remove_file(&replacement) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(_) => return Err(JournalIoError::Io),
    }
    let header = ExtentHeader {
        logical: state.header.logical.clone(),
        generation: state
            .header
            .generation
            .checked_add(1)
            .ok_or(JournalIoError::Corrupt)?,
        slot: 0,
        data_bytes,
        revision: 0,
        anchor_position: EXTENT_DATA_OFFSET,
    };
    create_extent_file_with_media(media, &replacement, &header, None)?;
    media
        .rename(&replacement, path)
        .map_err(|_| JournalIoError::Io)?;
    sync_parent_with_media(media, path)?;
    Ok(true)
}

fn sync_parent_with_media(media: &dyn JournalMedia, path: &Path) -> Result<(), JournalIoError> {
    media.sync_parent_data(path).map_err(|_| JournalIoError::Io)
}

/// Selects the current header slot. `exact_len` requires the file to have the
/// full extent length; a sealed extent is trimmed to its frames and footer.
fn read_selected_extent_header(
    file: &mut MediaFile,
    exact_len: bool,
) -> Result<ExtentHeader, JournalIoError> {
    type ExtentHeaderSlotCache =
        [Option<([u8; EXTENT_HEADER_SLOT_BYTES], ExtentHeader)>; EXTENT_HEADER_SLOT_COUNT];
    std::thread_local! {
        static SLOT_CACHE: std::cell::RefCell<ExtentHeaderSlotCache> =
            const { std::cell::RefCell::new([None, None]) };
    }
    let actual_len = usize::try_from(file.len().map_err(|_| JournalIoError::Io)?)
        .map_err(|_| JournalIoError::Corrupt)?;
    if actual_len < EXTENT_DATA_OFFSET {
        return Err(JournalIoError::Corrupt);
    }
    let mut valid = Vec::with_capacity(EXTENT_HEADER_SLOT_COUNT);
    for slot in 0..EXTENT_HEADER_SLOT_COUNT {
        let mut bytes = [0_u8; EXTENT_HEADER_SLOT_BYTES];
        file.read_exact_at(&mut bytes, slot * EXTENT_HEADER_SLOT_BYTES)
            .map_err(|_| JournalIoError::Io)?;
        if bytes.iter().all(|byte| *byte == 0) {
            continue;
        }
        let cached = SLOT_CACHE.with(|cache| {
            cache.borrow()[slot]
                .as_ref()
                .filter(|(cached_bytes, _)| *cached_bytes == bytes)
                .map(|(_, header)| header.clone())
        });
        if let Some(header) = cached {
            valid.push(header);
        } else if let Ok(header) = ExtentHeader::decode(
            &bytes,
            u16::try_from(slot).expect("extent header slot is bounded"),
        ) {
            SLOT_CACHE.with(|cache| {
                cache.borrow_mut()[slot] = Some((bytes, header.clone()));
            });
            valid.push(header);
        }
    }
    valid.sort_by_key(|header| (header.generation, header.revision));
    let selected = valid.pop().ok_or(JournalIoError::Corrupt)?;
    if valid.last().is_some_and(|header| {
        (header.generation, header.revision) == (selected.generation, selected.revision)
            && header != &selected
    }) || (exact_len && actual_len != extent_file_bytes(selected.data_bytes))
        || actual_len > extent_file_bytes(selected.data_bytes)
    {
        return Err(JournalIoError::Corrupt);
    }
    Ok(selected)
}

/// Real-filesystem wrapper retained for this module's unit tests; every
/// production caller routes through the media-parameterized form.
#[cfg(test)]
fn inspect_extent(path: &Path) -> Result<ExtentState, JournalIoError> {
    inspect_extent_with_media(&RealJournalMedia, path)
}

fn inspect_extent_with_media(
    media: &dyn JournalMedia,
    path: &Path,
) -> Result<ExtentState, JournalIoError> {
    let (_, _, state) = scan_extent_with_media(media, path, None, |_, _| Ok(()))?;
    Ok(state)
}

fn scan_extent_journal_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    expected_database: DatabaseId,
    mut visit: impl FnMut(&JournalFrame, Option<StubLocator>) -> Result<(), JournalIoError>,
) -> Result<(JournalFileHeader, JournalScanTail), JournalIoError> {
    let (header, tail, _) =
        scan_extent_with_media(media, path, Some(expected_database), |frame, locator| {
            visit(frame, Some(locator))
        })?;
    Ok((header, tail))
}

/// Scans one extent from its anchor; `visit` receives each complete frame
/// with the locator its history stubs name (ADR-0263 Amendment 3).
fn scan_extent_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    expected_database: Option<DatabaseId>,
    mut visit: impl FnMut(&JournalFrame, StubLocator) -> Result<(), JournalIoError>,
) -> Result<(JournalFileHeader, JournalScanTail, ExtentState), JournalIoError> {
    let mut file = media.open_read(path).map_err(|_| JournalIoError::Io)?;
    let extent = read_selected_extent_header(&mut file, true)?;
    if expected_database.is_some_and(|expected| extent.logical.database_id() != expected) {
        return Err(JournalIoError::Corrupt);
    }
    let file_bytes = extent_file_bytes(extent.data_bytes);
    let (database_id, generation) = (extent.logical.database_id(), extent.generation);
    let walk = walk_extent_frames(
        &mut file,
        &extent,
        ExtentWalk::FromAnchor,
        file_bytes,
        |frame, placement| {
            visit(
                frame,
                StubLocator {
                    database_id,
                    generation,
                    placement,
                },
            )
        },
    )?;
    if walk.footer {
        // A sealed footer is never part of an active or recovering extent.
        return Err(JournalIoError::Corrupt);
    }
    let logical = extent.logical.clone();
    let position = walk.tail.complete_bytes;
    Ok((
        logical,
        walk.tail,
        ExtentState {
            header: extent,
            next_position: position,
        },
    ))
}

/// Where a frame walk starts and which chain point it verifies against.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ExtentWalk {
    /// Recovery: from the anchor, chained from the header's checkpoint, and
    /// bounded by the suffix ceilings.
    FromAnchor,
    /// Sealing and retained reads: every frame from the data offset, chained
    /// from the first frame's own predecessor, bounded only by the file.
    FromOrigin,
}

/// Physical placement of one complete frame inside an extent.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct FramePlacement {
    pub(crate) position: usize,
    pub(crate) padded_len: usize,
    pub(crate) frame_hash: [u8; HASH_BYTES],
}

/// The chain point one retained extent's first frame continues from.
type ChainPoint = (
    Option<CommitSequence>,
    Option<AdministrationSequence>,
    [u8; HASH_BYTES],
);

struct ExtentWalkResult {
    tail: JournalScanTail,
    /// The chain point the first frame continued from (origin walks only).
    origin: Option<ChainPoint>,
    /// A sealed footer begins at `tail.complete_bytes`.
    footer: bool,
}

/// Validates one complete padded physical frame read at `position` of an
/// extent of `generation`. `None` means its footer is not current: a torn tail.
fn decode_physical_frame(
    physical: &[u8],
    generation: u64,
    position: usize,
    encoded_len: usize,
    proven: Option<&[u8; HASH_BYTES]>,
    retain_mutations: bool,
) -> Result<Option<(JournalFrame, [u8; HASH_BYTES])>, JournalIoError> {
    let padded_len = physical.len();
    let frame_footer = padded_len
        .checked_sub(EXTENT_FRAME_FOOTER_BYTES)
        .filter(|footer| *footer >= EXTENT_FRAME_HEADER_BYTES + encoded_len)
        .ok_or(JournalIoError::Corrupt)?;
    let footer_is_current = physical[frame_footer..frame_footer + 8] == EXTENT_FRAME_FOOTER_MAGIC
        && read_u64(physical, frame_footer + 8).ok() == Some(generation)
        && usize::try_from(read_u64(physical, frame_footer + 16).unwrap_or(0)).ok()
            == Some(position)
        && physical[frame_footer + 24..frame_footer + 56] == physical[36..68]
        && physical[frame_footer + 56..frame_footer + 64]
            .iter()
            .all(|byte| *byte == 0);
    if !footer_is_current {
        return Ok(None);
    }
    if physical[100..EXTENT_FRAME_HEADER_BYTES]
        .iter()
        .any(|byte| *byte != 0)
        || physical[EXTENT_FRAME_HEADER_BYTES + encoded_len..frame_footer]
            .iter()
            .any(|byte| *byte != 0)
        || ((proven.is_none() || cfg!(test))
            && extent_frame_checksum(physical).as_slice() != &physical[68..100])
    {
        return Err(JournalIoError::Corrupt);
    }
    let logical = &physical[EXTENT_FRAME_HEADER_BYTES..EXTENT_FRAME_HEADER_BYTES + encoded_len];
    let admitted = if proven.is_none() {
        recovery_memory::admit_physical_recovery(
            logical,
            &read_array::<HASH_BYTES>(physical, 36).map_err(|_| JournalIoError::Corrupt)?,
        )?
    } else {
        None
    };
    let (frame, frame_hash) = match (proven, admitted) {
        (Some(proven), _) if !retain_mutations => {
            JournalFrame::decode_proven_header_only(logical, proven).map(|frame| (frame, *proven))
        }
        (Some(proven), _) => {
            JournalFrame::decode_proven(logical, proven).map(|frame| (frame, *proven))
        }
        (None, Some(admitted)) => JournalFrame::decode_admitted(admitted),
        (None, None) => JournalFrame::decode(logical),
    }
    .map_err(|_| JournalIoError::Corrupt)?;
    if frame_hash.as_slice() != &physical[36..68] {
        return Err(JournalIoError::Corrupt);
    }
    Ok(Some((frame, frame_hash)))
}

/// Reads the one retained frame a history stub names (ADR-0263 Amendment 3):
/// the extent of `generation` at any of its names, the complete physical frame
/// at `position`, validated like a scan and required to hash to `frame_hash`.
pub(crate) fn read_retained_frame_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
    database_id: DatabaseId,
    placement: FramePlacement,
    generation: u64,
) -> Result<JournalFrame, JournalIoError> {
    read_retained_frame_from_with_media(
        media,
        &[
            sealed_journal_path(database_path, generation),
            journal_path(database_path),
            checkpoint_journal_path(database_path),
            sealing_journal_path(database_path),
        ],
        database_id,
        placement,
        generation,
    )
}

/// [`read_retained_frame_with_media`] over explicit candidate extent files,
/// such as a backup's artifacts; the first of `generation` is read.
pub(crate) fn read_retained_frame_from_with_media(
    media: &dyn JournalMedia,
    candidates: &[PathBuf],
    database_id: DatabaseId,
    placement: FramePlacement,
    generation: u64,
) -> Result<JournalFrame, JournalIoError> {
    read_retained_frame_from_with_admission(
        media,
        candidates,
        database_id,
        placement,
        generation,
        |_| Ok(()),
    )
    .map(|(frame, ())| frame)
}

fn decode_physical_history_summary(
    physical: &[u8],
    generation: u64,
    position: usize,
    encoded_len: usize,
    frame_hash: &[u8; HASH_BYTES],
) -> Result<Option<(crate::changelog_v3::ValidatedReceiptSummaryV3, DatabaseId)>, JournalIoError> {
    let padded_len = physical.len();
    let frame_footer = padded_len
        .checked_sub(EXTENT_FRAME_FOOTER_BYTES)
        .filter(|footer| *footer >= EXTENT_FRAME_HEADER_BYTES + encoded_len)
        .ok_or(JournalIoError::Corrupt)?;
    let footer_is_current = physical[frame_footer..frame_footer + 8] == EXTENT_FRAME_FOOTER_MAGIC
        && read_u64(physical, frame_footer + 8).ok() == Some(generation)
        && usize::try_from(read_u64(physical, frame_footer + 16).unwrap_or(0)).ok()
            == Some(position)
        && physical[frame_footer + 24..frame_footer + 56] == physical[36..68]
        && physical[frame_footer + 56..frame_footer + 64]
            .iter()
            .all(|byte| *byte == 0);
    if !footer_is_current {
        return Ok(None);
    }
    if physical[100..EXTENT_FRAME_HEADER_BYTES]
        .iter()
        .any(|byte| *byte != 0)
        || physical[EXTENT_FRAME_HEADER_BYTES + encoded_len..frame_footer]
            .iter()
            .any(|byte| *byte != 0)
    {
        return Err(JournalIoError::Corrupt);
    }
    #[cfg(test)]
    if extent_frame_checksum(physical).as_slice() != &physical[68..100] {
        return Err(JournalIoError::Corrupt);
    }
    if frame_hash.as_slice() != &physical[36..68] {
        return Err(JournalIoError::Corrupt);
    }
    let logical = &physical[EXTENT_FRAME_HEADER_BYTES..EXTENT_FRAME_HEADER_BYTES + encoded_len];
    let (frame_db, summary) = JournalFrame::decode_proven_history_summary(logical, frame_hash)
        .map_err(|_| JournalIoError::Corrupt)?;
    Ok(Some((summary, frame_db)))
}

pub(crate) fn read_retained_frame_from_with_cached_fs(
    media: &dyn JournalMedia,
    candidates: &[PathBuf],
    database_id: DatabaseId,
    placement: FramePlacement,
    generation: u64,
    cached_fs: &mut Option<File>,
    physical_buf: &mut Vec<u8>,
) -> Result<crate::changelog_v3::ValidatedReceiptSummaryV3, JournalIoError> {
    let maximum = extent_frame_bytes(MAX_JOURNAL_FRAME_BYTES).ok_or(JournalIoError::Corrupt)?;
    if placement.padded_len < EXTENT_FRAME_HEADER_BYTES + EXTENT_FRAME_FOOTER_BYTES
        || placement.padded_len > maximum
        || placement.position < EXTENT_DATA_OFFSET
    {
        return Err(JournalIoError::Corrupt);
    }
    if let Some(file) = cached_fs.as_mut() {
        physical_buf.resize(placement.padded_len, 0);
        let physical = physical_buf.as_mut_slice();
        if read_exact_at(file, physical, placement.position).is_ok()
            && physical[..8] == EXTENT_FRAME_MAGIC
            && read_u64(physical, 12).ok() == Some(generation)
            && read_u16(physical, 8).ok() == Some(EXTENT_FRAME_VERSION)
            && usize::try_from(read_u64(physical, 20).unwrap_or(0)).ok() == Some(placement.position)
            && usize::try_from(read_u32(physical, 32).unwrap_or(0)).ok()
                == Some(placement.padded_len)
            && let Ok(raw_encoded_len) = read_u32(physical, 28)
            && let Ok(encoded_len) = usize::try_from(raw_encoded_len)
            && let Some(logical_end) = EXTENT_FRAME_HEADER_BYTES.checked_add(encoded_len)
            && physical
                .get(EXTENT_FRAME_HEADER_BYTES..logical_end)
                .is_some()
            && let Ok(Some((summary, frame_db))) = decode_physical_history_summary(
                physical,
                generation,
                placement.position,
                encoded_len,
                &placement.frame_hash,
            )
            && frame_db == database_id
        {
            return Ok(summary);
        }
        *cached_fs = None;
    }
    for path in candidates.iter().chain(candidates) {
        #[cfg(test)]
        retention_rotation_race_tests::pause_before_candidate_open(path)?;
        let physical_bytes = placement
            .padded_len
            .checked_add(EXTENT_DATA_OFFSET)
            .ok_or(JournalIoError::Corrupt)?;
        #[cfg(test)]
        source_read::before_source_candidate_open_for_test(path)?;
        let mut file = match media.open_owned_retained_frame_read(path, physical_bytes) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(_) => return Err(JournalIoError::Io),
        };
        let extent = read_selected_extent_header(&mut file, false)?;
        if extent.generation != generation {
            file.finish_retained_frame_read()
                .map_err(|_| JournalIoError::Io)?;
            continue;
        }
        if extent.logical.database_id() != database_id {
            return Err(JournalIoError::Corrupt);
        }
        physical_buf.resize(placement.padded_len, 0);
        let physical = physical_buf.as_mut_slice();
        file.read_exact_at(physical, placement.position)
            .map_err(|_| JournalIoError::Corrupt)?;
        if physical[..8] != EXTENT_FRAME_MAGIC
            || read_u64(physical, 12).ok() != Some(generation)
            || read_u16(physical, 8).ok() != Some(EXTENT_FRAME_VERSION)
            || usize::try_from(read_u64(physical, 20).unwrap_or(0)).ok() != Some(placement.position)
            || usize::try_from(read_u32(physical, 32).unwrap_or(0)).ok()
                != Some(placement.padded_len)
        {
            return Err(JournalIoError::Corrupt);
        }
        let encoded_len =
            usize::try_from(read_u32(physical, 28).map_err(|_| JournalIoError::Corrupt)?)
                .map_err(|_| JournalIoError::Corrupt)?;
        let logical_end = EXTENT_FRAME_HEADER_BYTES
            .checked_add(encoded_len)
            .ok_or(JournalIoError::Corrupt)?;
        if physical
            .get(EXTENT_FRAME_HEADER_BYTES..logical_end)
            .is_none()
        {
            return Err(JournalIoError::Corrupt);
        }
        let (summary, frame_db) = decode_physical_history_summary(
            physical,
            generation,
            placement.position,
            encoded_len,
            &placement.frame_hash,
        )?
        .ok_or(JournalIoError::Corrupt)?;
        if frame_db != database_id {
            return Err(JournalIoError::Corrupt);
        }
        file.finish_retained_frame_read()
            .map_err(|_| JournalIoError::Io)?;
        if let MediaFile::Fs(fs_file) = file {
            *cached_fs = Some(fs_file);
        }
        return Ok(summary);
    }
    Err(JournalIoError::Corrupt)
}

pub(crate) fn read_retained_commits_value_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
    database_id: DatabaseId,
    placement: FramePlacement,
    generation: u64,
    commits_key: &[u8],
) -> Result<Option<Vec<u8>>, JournalIoError> {
    read_retained_commits_value_from_with_media(
        media,
        &[
            sealed_journal_path(database_path, generation),
            journal_path(database_path),
            checkpoint_journal_path(database_path),
            sealing_journal_path(database_path),
        ],
        database_id,
        placement,
        generation,
        commits_key,
    )
}

pub(crate) fn read_retained_commits_value_from_with_media(
    media: &dyn JournalMedia,
    candidates: &[PathBuf],
    database_id: DatabaseId,
    placement: FramePlacement,
    generation: u64,
    commits_key: &[u8],
) -> Result<Option<Vec<u8>>, JournalIoError> {
    read_retained_frame_from_with_decoder(
        media,
        candidates,
        database_id,
        placement,
        generation,
        |_| Ok(()),
        |physical, encoded_len, verified_sealed| {
            let padded_len = physical.len();
            let frame_footer = padded_len
                .checked_sub(EXTENT_FRAME_FOOTER_BYTES)
                .filter(|footer| *footer >= EXTENT_FRAME_HEADER_BYTES + encoded_len)
                .ok_or(JournalIoError::Corrupt)?;
            let footer_is_current = physical[frame_footer..frame_footer + 8]
                == EXTENT_FRAME_FOOTER_MAGIC
                && read_u64(physical, frame_footer + 8).ok() == Some(generation)
                && usize::try_from(read_u64(physical, frame_footer + 16).unwrap_or(0)).ok()
                    == Some(placement.position)
                && physical[frame_footer + 24..frame_footer + 56] == physical[36..68]
                && physical[frame_footer + 56..frame_footer + 64]
                    .iter()
                    .all(|byte| *byte == 0);
            if !footer_is_current {
                return Ok(None);
            }
            if physical[100..EXTENT_FRAME_HEADER_BYTES]
                .iter()
                .any(|byte| *byte != 0)
                || physical[EXTENT_FRAME_HEADER_BYTES + encoded_len..frame_footer]
                    .iter()
                    .any(|byte| *byte != 0)
            {
                return Err(JournalIoError::Corrupt);
            }
            #[cfg(test)]
            if extent_frame_checksum(physical).as_slice() != &physical[68..100] {
                return Err(JournalIoError::Corrupt);
            }
            let logical =
                &physical[EXTENT_FRAME_HEADER_BYTES..EXTENT_FRAME_HEADER_BYTES + encoded_len];
            let (frame_db, value) = JournalFrame::decode_proven_commits_value_with_options(
                logical,
                &placement.frame_hash,
                commits_key,
                verified_sealed,
            )
            .map_err(|_| JournalIoError::Corrupt)?;
            if placement.frame_hash.as_slice() != &physical[36..68] {
                return Err(JournalIoError::Corrupt);
            }
            Ok(Some((value, placement.frame_hash, frame_db)))
        },
    )
    .map(|(value, ())| value)
}

pub(crate) fn read_retained_history_summary_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
    database_id: DatabaseId,
    placement: FramePlacement,
    generation: u64,
) -> Result<crate::changelog_v3::ValidatedReceiptSummaryV3, JournalIoError> {
    read_retained_history_summary_from_with_media(
        media,
        &[
            sealed_journal_path(database_path, generation),
            journal_path(database_path),
            checkpoint_journal_path(database_path),
            sealing_journal_path(database_path),
        ],
        database_id,
        placement,
        generation,
    )
}

pub(crate) fn read_retained_history_summary_from_with_media(
    media: &dyn JournalMedia,
    candidates: &[PathBuf],
    database_id: DatabaseId,
    placement: FramePlacement,
    generation: u64,
) -> Result<crate::changelog_v3::ValidatedReceiptSummaryV3, JournalIoError> {
    read_retained_frame_from_with_decoder(
        media,
        candidates,
        database_id,
        placement,
        generation,
        |_| Ok(()),
        |physical, encoded_len, verified_sealed| {
            let padded_len = physical.len();
            let frame_footer = padded_len
                .checked_sub(EXTENT_FRAME_FOOTER_BYTES)
                .filter(|footer| *footer >= EXTENT_FRAME_HEADER_BYTES + encoded_len)
                .ok_or(JournalIoError::Corrupt)?;
            let footer_is_current = physical[frame_footer..frame_footer + 8]
                == EXTENT_FRAME_FOOTER_MAGIC
                && read_u64(physical, frame_footer + 8).ok() == Some(generation)
                && usize::try_from(read_u64(physical, frame_footer + 16).unwrap_or(0)).ok()
                    == Some(placement.position)
                && physical[frame_footer + 24..frame_footer + 56] == physical[36..68]
                && physical[frame_footer + 56..frame_footer + 64]
                    .iter()
                    .all(|byte| *byte == 0);
            if !footer_is_current {
                return Ok(None);
            }
            if physical[100..EXTENT_FRAME_HEADER_BYTES]
                .iter()
                .any(|byte| *byte != 0)
                || physical[EXTENT_FRAME_HEADER_BYTES + encoded_len..frame_footer]
                    .iter()
                    .any(|byte| *byte != 0)
            {
                return Err(JournalIoError::Corrupt);
            }
            #[cfg(test)]
            if extent_frame_checksum(physical).as_slice() != &physical[68..100] {
                return Err(JournalIoError::Corrupt);
            }
            let logical =
                &physical[EXTENT_FRAME_HEADER_BYTES..EXTENT_FRAME_HEADER_BYTES + encoded_len];
            let (frame_db, summary) = JournalFrame::decode_proven_history_summary_with_options(
                logical,
                &placement.frame_hash,
                verified_sealed,
            )
            .map_err(|_| JournalIoError::Corrupt)?;
            if placement.frame_hash.as_slice() != &physical[36..68] {
                return Err(JournalIoError::Corrupt);
            }
            Ok(Some((summary, placement.frame_hash, frame_db)))
        },
    )
    .map(|(summary, ())| summary)
}

#[cfg(all(unix, not(test)))]
std::thread_local! {
    static VALIDATE_ROWS_FS_ACTIVE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static VALIDATE_ROWS_FS_CACHE: std::cell::RefCell<Option<(PathBuf, u64, DatabaseId, std::fs::File)>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(all(unix, not(test)))]
pub(crate) struct ScopedValidateRowsFsCache;

#[cfg(all(unix, not(test)))]
impl ScopedValidateRowsFsCache {
    pub(crate) fn enter() -> Self {
        VALIDATE_ROWS_FS_ACTIVE.with(|active| active.set(true));
        VALIDATE_ROWS_FS_CACHE.with(|cache| {
            *cache.borrow_mut() = None;
        });
        Self
    }
}

#[cfg(all(unix, not(test)))]
impl Drop for ScopedValidateRowsFsCache {
    fn drop(&mut self) {
        VALIDATE_ROWS_FS_ACTIVE.with(|active| active.set(false));
        VALIDATE_ROWS_FS_CACHE.with(|cache| {
            let _ = cache.borrow_mut().take();
        });
    }
}

#[cfg(all(unix, not(test)))]
pub(crate) fn copy_retained_logical_frame_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
    database_id: DatabaseId,
    placement: FramePlacement,
    generation: u64,
    out: &mut Vec<u8>,
) -> Result<bool, JournalIoError> {
    std::thread_local! {
        static SEALED_PATH_CACHE: std::cell::RefCell<Option<(PathBuf, u64, PathBuf)>> = const { std::cell::RefCell::new(None) };
    }
    let mut cached_entry = SEALED_PATH_CACHE.with(|cache| cache.borrow_mut().take());
    let sealed_path = match cached_entry.as_mut() {
        Some((cached_db, cached_gen, cached_path))
            if cached_db == database_path && *cached_gen == generation =>
        {
            std::mem::take(cached_path)
        }
        _ => sealed_journal_path(database_path, generation),
    };
    let fast_res = copy_retained_logical_frame_from_with_media(
        media,
        std::slice::from_ref(&sealed_path),
        database_id,
        placement,
        generation,
        out,
    );
    if let Ok(verified_sealed) = fast_res {
        SEALED_PATH_CACHE.with(|cache| {
            let mut slot = cache.borrow_mut();
            match cached_entry {
                Some((mut cached_db, _, _)) => {
                    if cached_db != database_path {
                        cached_db.clear();
                        cached_db.push(database_path);
                    }
                    *slot = Some((cached_db, generation, sealed_path));
                }
                None => {
                    *slot = Some((database_path.to_path_buf(), generation, sealed_path));
                }
            }
        });
        return Ok(verified_sealed);
    }
    copy_retained_logical_frame_from_with_media(
        media,
        &[
            sealed_path,
            journal_path(database_path),
            checkpoint_journal_path(database_path),
            sealing_journal_path(database_path),
        ],
        database_id,
        placement,
        generation,
        out,
    )
}

#[cfg(all(unix, not(test)))]
pub(crate) fn copy_retained_logical_frame_from_with_media(
    media: &dyn JournalMedia,
    candidates: &[PathBuf],
    database_id: DatabaseId,
    placement: FramePlacement,
    generation: u64,
    out: &mut Vec<u8>,
) -> Result<bool, JournalIoError> {
    let start_len = out.len();
    let res = read_retained_frame_from_with_decoder(
        media,
        candidates,
        database_id,
        placement,
        generation,
        |_| Ok(()),
        |physical, encoded_len, verified_sealed| {
            out.truncate(start_len);
            let padded_len = physical.len();
            let frame_footer = padded_len
                .checked_sub(EXTENT_FRAME_FOOTER_BYTES)
                .filter(|footer| *footer >= EXTENT_FRAME_HEADER_BYTES + encoded_len)
                .ok_or(JournalIoError::Corrupt)?;
            let footer_is_current = physical[frame_footer..frame_footer + 8]
                == EXTENT_FRAME_FOOTER_MAGIC
                && read_u64(physical, frame_footer + 8).ok() == Some(generation)
                && usize::try_from(read_u64(physical, frame_footer + 16).unwrap_or(0)).ok()
                    == Some(placement.position)
                && physical[frame_footer + 24..frame_footer + 56] == physical[36..68]
                && physical[frame_footer + 56..frame_footer + 64]
                    .iter()
                    .all(|byte| *byte == 0);
            if !footer_is_current {
                return Ok(None);
            }
            if (!verified_sealed || cfg!(test))
                && (physical[100..EXTENT_FRAME_HEADER_BYTES]
                    .iter()
                    .any(|byte| *byte != 0)
                    || physical[EXTENT_FRAME_HEADER_BYTES + encoded_len..frame_footer]
                        .iter()
                        .any(|byte| *byte != 0))
            {
                return Err(JournalIoError::Corrupt);
            }
            if placement.frame_hash.as_slice() != &physical[36..68] {
                return Err(JournalIoError::Corrupt);
            }
            let logical =
                &physical[EXTENT_FRAME_HEADER_BYTES..EXTENT_FRAME_HEADER_BYTES + encoded_len];
            let frame_db = read_array::<16>(logical, 10)
                .ok()
                .and_then(|bytes| DatabaseId::from_bytes(bytes).ok())
                .ok_or(JournalIoError::Corrupt)?;
            out.extend_from_slice(logical);
            Ok(Some((verified_sealed, placement.frame_hash, frame_db)))
        },
    )
    .map(|(verified_sealed, ())| verified_sealed);
    if res.is_err() {
        out.truncate(start_len);
    }
    res
}

#[path = "journal_source_read.rs"]
mod source_read;
#[cfg(test)]
pub(crate) use source_read::install_source_frame_pause_for_test;
pub(crate) use source_read::{
    read_source_command_retained_frame_v1, read_source_retained_frame_v1,
};

pub(crate) fn read_provider_retained_frame_v1(
    media: &dyn JournalMedia,
    candidates: &[PathBuf],
    database_id: DatabaseId,
    placement: FramePlacement,
    generation: u64,
    budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
) -> Result<
    (
        JournalFrame,
        riffdb_types::exact_provider_budget_v1::Reservation,
    ),
    JournalIoError,
> {
    let _physical_work = budget
        .reserve(source_read::physical_work_bound(placement)?)
        .map_err(|_| JournalIoError::Capacity)?;
    read_retained_frame_from_with_admission(
        media,
        candidates,
        database_id,
        placement,
        generation,
        |logical| {
            budget
                .reserve(source_read::logical_work_bound(logical)?)
                .map_err(|_| JournalIoError::Capacity)
        },
    )
}

fn read_retained_frame_from_with_admission<R>(
    media: &dyn JournalMedia,
    candidates: &[PathBuf],
    database_id: DatabaseId,
    placement: FramePlacement,
    generation: u64,
    admit: impl FnMut(&[u8]) -> Result<R, JournalIoError>,
) -> Result<(JournalFrame, R), JournalIoError> {
    read_retained_frame_from_with_decoder(
        media,
        candidates,
        database_id,
        placement,
        generation,
        admit,
        |physical, encoded_len, _verified_sealed| {
            Ok(decode_physical_frame(
                physical,
                generation,
                placement.position,
                encoded_len,
                Some(&placement.frame_hash),
                true,
            )?
            .map(|(frame, frame_hash)| {
                let db = frame.database_id();
                (frame, frame_hash, db)
            }))
        },
    )
}

fn read_retained_frame_from_with_decoder<R, T>(
    media: &dyn JournalMedia,
    candidates: &[PathBuf],
    database_id: DatabaseId,
    placement: FramePlacement,
    generation: u64,
    mut admit: impl FnMut(&[u8]) -> Result<R, JournalIoError>,
    mut decode: impl FnMut(
        &[u8],
        usize,
        bool,
    ) -> Result<Option<(T, [u8; HASH_BYTES], DatabaseId)>, JournalIoError>,
) -> Result<(T, R), JournalIoError> {
    std::thread_local! {
        static PHYSICAL_SCRATCH: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
    }
    let maximum = extent_frame_bytes(MAX_JOURNAL_FRAME_BYTES).ok_or(JournalIoError::Corrupt)?;
    if placement.padded_len < EXTENT_FRAME_HEADER_BYTES + EXTENT_FRAME_FOOTER_BYTES
        || placement.padded_len > maximum
    {
        return Err(JournalIoError::Corrupt);
    }
    let mut physical = PHYSICAL_SCRATCH.with(|cell| std::mem::take(&mut *cell.borrow_mut()));
    let return_scratch = |mut buf: Vec<u8>| {
        if buf.capacity() <= 2 * 1024 * 1024 {
            buf.clear();
            PHYSICAL_SCRATCH.with(|cell| {
                *cell.borrow_mut() = buf;
            });
        }
    };
    // A retained generation moves monotonically active -> checkpoint ->
    // sealing -> sealed. The sealed name is tried first, so a complete first
    // miss can race its final rename after that first lookup. Retry the fixed
    // inventory once: a generation missed at every earlier name is now sealed.
    // Malformed content, custody and I/O errors still return immediately.
    for path in candidates.iter().chain(candidates) {
        #[cfg(test)]
        retention_rotation_race_tests::pause_before_candidate_open(path)?;
        let physical_bytes = placement
            .padded_len
            .checked_add(EXTENT_DATA_OFFSET)
            .ok_or(JournalIoError::Corrupt)?;
        #[cfg(test)]
        source_read::before_source_candidate_open_for_test(path)?;
        #[cfg(all(unix, not(test)))]
        let cached_hit = if VALIDATE_ROWS_FS_ACTIVE.with(std::cell::Cell::get) {
            VALIDATE_ROWS_FS_CACHE.with(|cache| {
                let mut slot = cache.borrow_mut();
                if slot.as_ref().is_some_and(|(p, g, db, _)| {
                    p == path && *g == generation && *db == database_id
                }) {
                    slot.take().map(|(_, _, _, f)| MediaFile::Fs(f))
                } else {
                    None
                }
            })
        } else {
            None
        };
        #[cfg(not(all(unix, not(test))))]
        let cached_hit: Option<MediaFile> = None;
        let is_cached_hit = cached_hit.is_some();
        let mut file = match cached_hit {
            Some(file) => file,
            None => match media.open_owned_retained_frame_read(path, physical_bytes) {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(_) => {
                    return_scratch(physical);
                    return Err(JournalIoError::Io);
                }
            },
        };
        let mut verified_sealed = false;
        if is_cached_hit {
            if placement.position < EXTENT_DATA_OFFSET {
                return_scratch(physical);
                return Err(JournalIoError::Corrupt);
            }
        } else if let Some(verified_gen) = file.verified_sealed_generation() {
            if verified_gen != generation {
                file.finish_retained_frame_read()
                    .map_err(|_| JournalIoError::Io)?;
                continue;
            }
            if placement.position < EXTENT_DATA_OFFSET {
                return_scratch(physical);
                return Err(JournalIoError::Corrupt);
            }
            verified_sealed = true;
        } else {
            let extent = match read_selected_extent_header(&mut file, false) {
                Ok(extent) => extent,
                Err(err) => {
                    return_scratch(physical);
                    return Err(err);
                }
            };
            if extent.generation != generation {
                file.finish_retained_frame_read()
                    .map_err(|_| JournalIoError::Io)?;
                continue;
            }
            // The anchor may lag a materialized frame until the extent is sealed;
            // the frame hash, not the anchor, proves the stub's frame.
            if extent.logical.database_id() != database_id
                || placement.position < EXTENT_DATA_OFFSET
            {
                return_scratch(physical);
                return Err(JournalIoError::Corrupt);
            }
        }
        physical.resize(placement.padded_len, 0);
        if file
            .read_exact_at(&mut physical, placement.position)
            .is_err()
        {
            return_scratch(physical);
            return Err(JournalIoError::Corrupt);
        }
        if physical[..8] != EXTENT_FRAME_MAGIC
            || read_u64(&physical, 12).ok() != Some(generation)
            || read_u16(&physical, 8).ok() != Some(EXTENT_FRAME_VERSION)
            || usize::try_from(read_u64(&physical, 20).unwrap_or(0)).ok()
                != Some(placement.position)
            || usize::try_from(read_u32(&physical, 32).unwrap_or(0)).ok()
                != Some(placement.padded_len)
        {
            return_scratch(physical);
            return Err(JournalIoError::Corrupt);
        }
        let encoded_len = match read_u32(&physical, 28)
            .ok()
            .and_then(|v| usize::try_from(v).ok())
        {
            Some(v) => v,
            None => {
                return_scratch(physical);
                return Err(JournalIoError::Corrupt);
            }
        };
        let Some(logical_end) = EXTENT_FRAME_HEADER_BYTES.checked_add(encoded_len) else {
            return_scratch(physical);
            return Err(JournalIoError::Corrupt);
        };
        let Some(logical) = physical.get(EXTENT_FRAME_HEADER_BYTES..logical_end) else {
            return_scratch(physical);
            return Err(JournalIoError::Corrupt);
        };
        let admitted = match admit(logical) {
            Ok(admitted) => admitted,
            Err(err) => {
                return_scratch(physical);
                return Err(err);
            }
        };
        let (decoded, frame_hash, frame_database_id) =
            match decode(&physical, encoded_len, verified_sealed) {
                Ok(Some(v)) => v,
                Ok(None) => {
                    return_scratch(physical);
                    return Err(JournalIoError::Corrupt);
                }
                Err(err) => {
                    return_scratch(physical);
                    return Err(err);
                }
            };
        if frame_hash != placement.frame_hash || frame_database_id != database_id {
            return_scratch(physical);
            return Err(JournalIoError::Corrupt);
        }
        return_scratch(physical);
        file.finish_retained_frame_read()
            .map_err(|_| JournalIoError::Io)?;
        #[cfg(all(unix, not(test)))]
        if VALIDATE_ROWS_FS_ACTIVE.with(std::cell::Cell::get)
            && let MediaFile::Fs(fs_file) = file
        {
            VALIDATE_ROWS_FS_CACHE.with(|cache| {
                let _ =
                    cache
                        .borrow_mut()
                        .replace((path.clone(), generation, database_id, fs_file));
            });
        }
        return Ok((decoded, admitted));
    }
    return_scratch(physical);
    Err(JournalIoError::Corrupt)
}

fn walk_extent_frames(
    file: &mut MediaFile,
    extent: &ExtentHeader,
    walk: ExtentWalk,
    file_bytes: usize,
    visit: impl FnMut(&JournalFrame, FramePlacement) -> Result<(), JournalIoError>,
) -> Result<ExtentWalkResult, JournalIoError> {
    walk_extent_frames_with_limits(file, extent, walk, file_bytes, false, visit)
}

fn walk_extent_frames_with_limits(
    file: &mut MediaFile,
    extent: &ExtentHeader,
    walk: ExtentWalk,
    file_bytes: usize,
    online_source: bool,
    mut visit: impl FnMut(&JournalFrame, FramePlacement) -> Result<(), JournalIoError>,
) -> Result<ExtentWalkResult, JournalIoError> {
    let mut previous_hash = extent.logical.checkpoint_frame_hash();
    let mut previous_sequence = extent.logical.checkpoint_sequence();
    let mut previous_administration_sequence = extent.logical.checkpoint_administration_sequence();
    let mut position = match walk {
        ExtentWalk::FromAnchor => extent.anchor_position,
        ExtentWalk::FromOrigin => EXTENT_DATA_OFFSET,
    };
    let mut origin = None;
    let mut footer = false;
    let mut transition_count = 0_usize;
    let mut command_count = 0_usize;
    let mut audit_count = 0_usize;
    let mut encoded_byte_count = 0_usize;
    let mut incomplete_tail = false;
    let mut origin_physical = Vec::new();
    while position < file_bytes {
        let mut physical_header = [0_u8; EXTENT_FRAME_HEADER_BYTES];
        file.read_exact_at(&mut physical_header, position)
            .map_err(|_| JournalIoError::Io)?;
        if physical_header.iter().all(|byte| *byte == 0) {
            break;
        }
        if physical_header[..8] == SEALED_FOOTER_MAGIC {
            footer = true;
            break;
        }
        if physical_header[..8] != EXTENT_FRAME_MAGIC {
            incomplete_tail = true;
            break;
        }
        let generation = read_u64(&physical_header, 12).map_err(|_| JournalIoError::Corrupt)?;
        if generation < extent.generation {
            break;
        }
        if generation != extent.generation
            || read_u16(&physical_header, 8).map_err(|_| JournalIoError::Corrupt)?
                != EXTENT_FRAME_VERSION
            || usize::from(read_u16(&physical_header, 10).map_err(|_| JournalIoError::Corrupt)?)
                != EXTENT_FRAME_HEADER_BYTES
            || usize::try_from(read_u64(&physical_header, 20).map_err(|_| JournalIoError::Corrupt)?)
                .ok()
                != Some(position)
        {
            return Err(JournalIoError::Corrupt);
        }
        let encoded_len =
            usize::try_from(read_u32(&physical_header, 28).map_err(|_| JournalIoError::Corrupt)?)
                .map_err(|_| JournalIoError::Corrupt)?;
        let padded_len =
            usize::try_from(read_u32(&physical_header, 32).map_err(|_| JournalIoError::Corrupt)?)
                .map_err(|_| JournalIoError::Corrupt)?;
        let minimum = EXTENT_FRAME_HEADER_BYTES
            .checked_add(encoded_len)
            .and_then(|value| value.checked_add(EXTENT_FRAME_FOOTER_BYTES))
            .ok_or(JournalIoError::Corrupt)?;
        if encoded_len == 0
            || encoded_len > MAX_JOURNAL_FRAME_BYTES
            || padded_len < minimum
            || padded_len % EXTENT_FRAME_ALIGNMENT != 0
            || position
                .checked_add(padded_len)
                .filter(|end| *end <= file_bytes)
                .is_none()
        {
            return Err(JournalIoError::Corrupt);
        }
        // Source admission proves a much smaller suffix before taking it.
        // Recheck raw-media lengths before any payload allocation or decode;
        // corrupt headers cannot turn that proof into an extent-sized read.
        if online_source
            && (transition_count >= SOURCE_SUFFIX_TRANSITIONS
                || encoded_byte_count
                    .checked_add(encoded_len)
                    .is_none_or(|bytes| bytes > SOURCE_SUFFIX_BYTES)
                || extent_frame_bytes(encoded_len).is_none_or(|maximum| padded_len > maximum))
        {
            return Err(JournalIoError::Corrupt);
        }
        let recorded =
            read_array::<HASH_BYTES>(&physical_header, 36).map_err(|_| JournalIoError::Corrupt)?;
        let proven = (walk == ExtentWalk::FromOrigin).then_some(&recorded);
        let retain_mutations = walk != ExtentWalk::FromOrigin;
        let decoded = if walk == ExtentWalk::FromOrigin {
            origin_physical.resize(padded_len, 0);
            file.read_exact_at(&mut origin_physical, position)
                .map_err(|_| JournalIoError::Io)?;
            decode_physical_frame(
                &origin_physical,
                extent.generation,
                position,
                encoded_len,
                proven,
                retain_mutations,
            )?
        } else {
            let mut physical = vec![0_u8; padded_len];
            file.read_exact_at(&mut physical, position)
                .map_err(|_| JournalIoError::Io)?;
            // Recovery re-derives every frame fully. Sealing and retained reads
            // check each frame's bytes against the hash its header recorded when
            // it was written and validated, and skip re-decoding its segments.
            let decoded = decode_physical_frame(
                &physical,
                extent.generation,
                position,
                encoded_len,
                proven,
                retain_mutations,
            )?;
            // The decoded frame owns its bytes. Release the physical allocation
            // before receipt planning/materialization creates its bounded scratch.
            drop(physical);
            decoded
        };
        let Some((frame, frame_hash)) = decoded else {
            incomplete_tail = true;
            break;
        };
        if walk == ExtentWalk::FromOrigin && origin.is_none() {
            previous_hash = frame.previous_hash();
            previous_sequence = frame.predecessor_sequence();
            previous_administration_sequence = frame.predecessor_administration_sequence();
            origin = Some((
                previous_sequence,
                previous_administration_sequence,
                previous_hash,
            ));
        }
        // A direct commit between two journaled frames advances the frontier
        // without a frame; the hash chain stays unbroken. Recovery walks from an
        // anchor the drain re-established, so its frames chain exactly; a walk
        // from the origin crosses those gaps and accepts only a forward jump.
        let chained = match walk {
            ExtentWalk::FromAnchor => {
                frame.predecessor_sequence() == previous_sequence
                    && frame.predecessor_administration_sequence()
                        == previous_administration_sequence
            }
            ExtentWalk::FromOrigin => {
                frame.predecessor_sequence() >= previous_sequence
                    && frame.predecessor_administration_sequence()
                        >= previous_administration_sequence
            }
        };
        if frame_hash.as_slice() != &physical_header[36..68]
            || frame.database_id() != extent.logical.database_id()
            || frame.previous_hash() != previous_hash
            || !chained
        {
            return Err(JournalIoError::Corrupt);
        }
        transition_count = transition_count
            .checked_add(usize::from(frame.transition_count()))
            .ok_or(JournalIoError::Corrupt)?;
        command_count = command_count
            .checked_add(usize::from(frame.command_count()))
            .ok_or(JournalIoError::Corrupt)?;
        audit_count = audit_count
            .checked_add(usize::from(frame.audit_count()))
            .ok_or(JournalIoError::Corrupt)?;
        encoded_byte_count = encoded_byte_count
            .checked_add(encoded_len)
            .ok_or(JournalIoError::Corrupt)?;
        if walk == ExtentWalk::FromAnchor
            && (transition_count
                > if online_source {
                    SOURCE_SUFFIX_TRANSITIONS
                } else {
                    MAX_JOURNAL_SUFFIX_TRANSITIONS
                }
                || encoded_byte_count
                    > if online_source {
                        SOURCE_SUFFIX_BYTES
                    } else {
                        MAX_JOURNAL_SUFFIX_BYTES
                    })
        {
            return Err(JournalIoError::Corrupt);
        }
        visit(
            &frame,
            FramePlacement {
                position,
                padded_len,
                frame_hash,
            },
        )?;
        previous_sequence = frame.covered_sequence();
        previous_administration_sequence = frame.covered_administration_sequence();
        previous_hash = frame_hash;
        position = position
            .checked_add(padded_len)
            .ok_or(JournalIoError::Corrupt)?;
    }
    Ok(ExtentWalkResult {
        tail: JournalScanTail {
            last_sequence: previous_sequence,
            last_administration_sequence: previous_administration_sequence,
            last_hash: previous_hash,
            incomplete_tail,
            complete_bytes: position,
            transition_count,
            command_count,
            audit_count,
        },
        origin,
        footer,
    })
}

pub(crate) fn scan_journal(
    path: &Path,
    expected_database: DatabaseId,
    visit: impl FnMut(&JournalFrame) -> Result<(), JournalIoError>,
) -> Result<Option<(JournalFileHeader, JournalScanTail)>, JournalIoError> {
    scan_journal_with_media(&RealJournalMedia, path, expected_database, visit)
}

pub(crate) fn scan_journal_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    expected_database: DatabaseId,
    mut visit: impl FnMut(&JournalFrame) -> Result<(), JournalIoError>,
) -> Result<Option<(JournalFileHeader, JournalScanTail)>, JournalIoError> {
    scan_located_journal_with_media(media, path, expected_database, |frame, _| visit(frame))
}

/// [`scan_journal_with_media`], also giving each frame of an extent journal
/// the locator its history stubs name. A legacy journal is refused.
pub(crate) fn scan_located_journal_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    expected_database: DatabaseId,
    visit: impl FnMut(&JournalFrame, Option<StubLocator>) -> Result<(), JournalIoError>,
) -> Result<Option<(JournalFileHeader, JournalScanTail)>, JournalIoError> {
    let mut file = match media.open_read(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(JournalIoError::Io),
    };
    let mut magic = [0_u8; 8];
    file.read_exact(&mut magic)
        .map_err(|_| JournalIoError::Corrupt)?;
    if magic == EXTENT_MAGIC {
        return scan_extent_journal_with_media(media, path, expected_database, visit).map(Some);
    }
    if magic == FILE_MAGIC {
        return Err(JournalIoError::LegacyFormat);
    }
    Err(JournalIoError::Corrupt)
}

/// Restores one bounded journal epoch before any structural startup evidence is
/// collected. The only accepted redb positions are the exact checkpoint in the
/// file header or the complete journal tail left by a crash after checkpoint
/// and before reclamation.
/// Real-filesystem wrapper retained for this module's unit tests; every
/// production caller routes through the media-parameterized form.
#[cfg(test)]
pub(crate) fn recover_journal(
    database: &Database,
    database_path: &Path,
    database_id: DatabaseId,
) -> Result<(), JournalIoError> {
    recover_journal_path(database, &journal_path(database_path), database_id)
}

pub(crate) fn recover_journal_with_media(
    media: &dyn JournalMedia,
    database: &Database,
    database_path: &Path,
    database_id: DatabaseId,
) -> Result<(), JournalIoError> {
    recover_journal_path_with_media(media, database, &journal_path(database_path), database_id)
}

/// Real-filesystem wrapper retained for this module's unit tests; every
/// production caller routes through the media-parameterized form.
#[cfg(test)]
pub(crate) fn recover_journal_path(
    database: &Database,
    path: &Path,
    database_id: DatabaseId,
) -> Result<(), JournalIoError> {
    recover_journal_path_with_media(&RealJournalMedia, database, path, database_id)
}

pub(crate) fn recover_journal_path_with_media(
    media: &dyn JournalMedia,
    database: &Database,
    path: &Path,
    database_id: DatabaseId,
) -> Result<(), JournalIoError> {
    offline_integrity::inspect_journal_with_media(media, database, path, database_id, true)
}

/// The same complete recovery plan, without replay or journal mutation.
/// Complete V3 history validation attached to the exact owned read snapshot.
/// This has no serialized representation, mutation authority or public selector.
pub(crate) struct VerifiedMaterializedHistory {
    read: ReadTransaction,
    restore: Option<crate::restore_history::CompleteRestoreHistory>,
}

impl VerifiedMaterializedHistory {
    pub(crate) fn capture(read: ReadTransaction) -> Result<Option<Self>, JournalIoError> {
        if !crate::changelog_v3_journal::has_recovery_roots(&read)
            .map_err(|_| JournalIoError::Corrupt)?
        {
            return Ok(None);
        }
        crate::changelog_v3_roots::validate_retained_history(&read)
            .map_err(|_| JournalIoError::Corrupt)?
            .ok_or(JournalIoError::Corrupt)?;
        Ok(Some(Self {
            read,
            restore: None,
        }))
    }

    pub(crate) fn capture_owned_restore(
        read: ReadTransaction,
        binding: &crate::maintenance::RestoreIntegrityBinding,
        resolver: &crate::history_stub::HistoryResolver,
    ) -> Result<Option<Self>, JournalIoError> {
        let Some(restore) = crate::restore_history::CompleteRestoreHistory::capture_with_resolver(
            &read,
            binding,
            Some(resolver),
        )
        .map_err(|_| JournalIoError::Corrupt)?
        else {
            return Ok(None);
        };
        Ok(Some(Self {
            read,
            restore: Some(restore),
        }))
    }

    pub(crate) fn reuse_owned_restore(
        read: ReadTransaction,
        binding: &crate::maintenance::RestoreIntegrityBinding,
        restore: crate::restore_history::CompleteRestoreHistory,
    ) -> Result<Option<Self>, JournalIoError> {
        restore
            .verify_read(&read, binding)
            .map_err(|_| JournalIoError::Corrupt)?;
        Ok(Some(Self {
            read,
            restore: Some(restore),
        }))
    }

    pub(crate) fn take_restore_history(
        &mut self,
    ) -> Option<crate::restore_history::CompleteRestoreHistory> {
        self.restore.take()
    }

    pub(crate) fn verify_journal(
        &self,
        media: &dyn JournalMedia,
        path: &Path,
        database_id: DatabaseId,
    ) -> Result<(), JournalIoError> {
        recovery_stream::inspect_materialized_snapshot(media, &self.read, path, database_id)
    }

    pub(crate) fn into_read(self) -> ReadTransaction {
        self.read
    }
}

pub(crate) fn verify_materialized_journal_with_media(
    media: &dyn JournalMedia,
    database: &Database,
    path: &Path,
    database_id: DatabaseId,
) -> Result<(), JournalIoError> {
    offline_integrity::inspect_journal_with_media(media, database, path, database_id, false)
}

fn read_redb_frontier(
    database: &Database,
) -> Result<(Option<CommitSequence>, Option<AdministrationSequence>), JournalIoError> {
    let transaction = database.begin_read().map_err(|_| JournalIoError::Io)?;
    read_redb_frontier_from_snapshot(&transaction)
}

fn read_redb_frontier_from_snapshot(
    transaction: &ReadTransaction,
) -> Result<(Option<CommitSequence>, Option<AdministrationSequence>), JournalIoError> {
    let commit = transaction
        .open_table(COMMITS)
        .map_err(|_| JournalIoError::Corrupt)?;
    let (mut commit_sequence, command_audit_sequence) =
        match commit.last().map_err(|_| JournalIoError::Corrupt)? {
            None => (None, None),
            Some((key, value)) => {
                let physical = decode_application_sequence_key(key.value())
                    .map_err(|_| JournalIoError::Corrupt)?;
                match crate::history_stub::decode_segment_value(value.value()) {
                    Ok(segment) => {
                        let segment = segment.value();
                        if segment.first_commit_sequence() != physical {
                            return Err(JournalIoError::Corrupt);
                        }
                        let terminal = segment
                            .commands()
                            .last()
                            .ok_or(JournalIoError::Corrupt)?
                            .base()
                            .terminal_audit()
                            .administration_sequence();
                        (Some(segment.last_commit_sequence()), Some(terminal))
                    }
                    // Non-segment current and historical commit rows are resolved
                    // by their physical sequence. If bytes claim to be a damaged
                    // segment, a multi-command journal frontier cannot match this
                    // conservative first-sequence fallback; a singleton remains
                    // subject to the complete startup structural decoder.
                    Err(_) => (Some(physical), None),
                }
            }
        };
    if commit_sequence.is_none() {
        commit_sequence = crate::retention::load_watermark(transaction)
            .map_err(|_| JournalIoError::Corrupt)?
            .and_then(|watermark| CommitSequence::new(watermark.watermark_sequence()));
    }
    let audit = transaction
        .open_table(AUDIT)
        .map_err(|_| JournalIoError::Corrupt)?;
    let physical_audit_sequence = audit
        .last()
        .map_err(|_| JournalIoError::Corrupt)?
        .map(|(key, _)| decode_audit_key(key.value()))
        .transpose()
        .map_err(|_| JournalIoError::Corrupt)?;
    let administration_sequence = match (physical_audit_sequence, command_audit_sequence) {
        (Some(physical), Some(command)) if physical == command => {
            return Err(JournalIoError::Corrupt);
        }
        (Some(physical), Some(command)) => Some(physical.max(command)),
        (Some(sequence), None) | (None, Some(sequence)) => Some(sequence),
        (None, None) => None,
    };
    Ok((commit_sequence, administration_sequence))
}

/// Storage-internal proof that ordinary recovery left no journal suffix for
/// offline retention to race or discard (ADR-0085 Amendment 4).
pub(crate) struct RetentionJournalRebaseWitness {
    _database_id: DatabaseId,
    _application_frontier: Option<CommitSequence>,
    _administration_frontier: Option<AdministrationSequence>,
    _terminal_frame_hash: [u8; HASH_BYTES],
    _selected_generation: Option<u64>,
}

pub(crate) fn verify_retention_journal_rebase_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
    database_id: DatabaseId,
    application_frontier: Option<CommitSequence>,
    administration_frontier: Option<AdministrationSequence>,
) -> Result<RetentionJournalRebaseWitness, JournalIoError> {
    for non_authoritative in [
        checkpoint_journal_path(database_path),
        spare_journal_path(database_path),
    ] {
        if media
            .try_exists(&non_authoritative)
            .map_err(|_| JournalIoError::Io)?
        {
            return Err(JournalIoError::Corrupt);
        }
    }
    let active = journal_path(database_path);
    if !media.try_exists(&active).map_err(|_| JournalIoError::Io)? {
        return Ok(RetentionJournalRebaseWitness {
            _database_id: database_id,
            _application_frontier: application_frontier,
            _administration_frontier: administration_frontier,
            _terminal_frame_hash: [0; HASH_BYTES],
            _selected_generation: None,
        });
    }
    let (header, tail, state) =
        scan_extent_with_media(media, &active, Some(database_id), |_, _| Ok(()))?;
    if header.checkpoint_sequence() != application_frontier
        || header.checkpoint_administration_sequence() != administration_frontier
        || tail.last_sequence != application_frontier
        || tail.last_administration_sequence != administration_frontier
        || tail.last_hash != header.checkpoint_frame_hash()
        || tail.incomplete_tail
        || tail.transition_count != 0
        || tail.command_count != 0
        || tail.audit_count != 0
    {
        return Err(JournalIoError::Corrupt);
    }
    Ok(RetentionJournalRebaseWitness {
        _database_id: database_id,
        _application_frontier: application_frontier,
        _administration_frontier: administration_frontier,
        _terminal_frame_hash: tail.last_hash,
        _selected_generation: Some(state.header.generation),
    })
}

/// Verifies the final clean-close journal boundary and returns the SHA-256 of
/// the selected extent's complete canonical encoded header slot (ADR-0157).
pub(crate) fn verify_clean_close_header_digest_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
    database_id: DatabaseId,
    application_frontier: Option<CommitSequence>,
    administration_frontier: Option<AdministrationSequence>,
) -> Result<[u8; HASH_BYTES], JournalIoError> {
    for non_authoritative in [
        checkpoint_journal_path(database_path),
        spare_journal_path(database_path),
    ] {
        if media
            .try_exists(&non_authoritative)
            .map_err(|_| JournalIoError::Io)?
        {
            return Err(JournalIoError::Corrupt);
        }
    }
    let active = journal_path(database_path);
    if !media.try_exists(&active).map_err(|_| JournalIoError::Io)? {
        return Err(JournalIoError::Corrupt);
    }
    let (header, tail, state) =
        scan_extent_with_media(media, &active, Some(database_id), |_, _| Ok(()))?;
    if header.checkpoint_sequence() != application_frontier
        || header.checkpoint_administration_sequence() != administration_frontier
        || tail.last_sequence != application_frontier
        || tail.last_administration_sequence != administration_frontier
        || tail.last_hash != header.checkpoint_frame_hash()
        || tail.incomplete_tail
        || tail.transition_count != 0
        || tail.command_count != 0
        || tail.audit_count != 0
    {
        return Err(JournalIoError::Corrupt);
    }
    Ok(digest(&state.header.encode()))
}

#[cfg(test)]
fn replay_frames(
    database: &Database,
    frames: &[JournalFrame],
    locators: &[Option<StubLocator>],
) -> Result<(), JournalIoError> {
    replay_frames_for_path(database, Path::new(""), None, frames, locators)
}

fn replay_frames_for_path(
    database: &Database,
    path: &Path,
    last_sequence: Option<CommitSequence>,
    frames: &[JournalFrame],
    locators: &[Option<StubLocator>],
) -> Result<(), JournalIoError> {
    if frames.len() != locators.len() {
        return Err(JournalIoError::Corrupt);
    }
    let mut transaction = database.begin_write().map_err(|_| JournalIoError::Io)?;
    transaction.set_two_phase_commit(true);
    transaction.set_quick_repair(true);
    transaction
        .set_durability(Durability::Immediate)
        .map_err(|_| JournalIoError::Io)?;
    let mut chain = crate::changelog_v3_journal::ChainedFrameMaterialization::default();
    for (frame, locator) in frames.iter().zip(locators) {
        if crate::changelog_v3_journal::has_receipt_source(frame) {
            chain
                .materialize(&transaction, frame, *locator)
                .map_err(|_| JournalIoError::Corrupt)?;
        } else {
            chain
                .break_chain(&transaction)
                .map_err(|_| JournalIoError::Corrupt)?;
            for mutation in frame.mutations() {
                apply_located_mutation(&transaction, mutation, *locator)?;
            }
        }
    }
    chain
        .finish(&transaction)
        .map_err(|_| JournalIoError::Corrupt)?;
    if let Some(max_seq) = last_sequence
        && let Some(derived_path) = crate::derived::checkpoint::derived_path_for_journal_path(path)
        && derived_path.is_file()
        && let Ok(derived_db) = redb::Database::open(&derived_path)
        && let Ok(derived_read) = derived_db.begin_read()
    {
        crate::derived::checkpoint::flush_optional_derived_for_recovery(
            &derived_read,
            &transaction,
            max_seq,
        )
        .map_err(|_| JournalIoError::Io)?;
    }
    #[cfg(test)]
    crate::changelog_v3_journal::recovery_crash_edge("staged");
    transaction.commit().map_err(|_| JournalIoError::Io)?;
    #[cfg(test)]
    crate::changelog_v3_journal::recovery_crash_edge("committed");
    Ok(())
}

/// Applies one mutation of a recovered or drained frame. With the frame's
/// locator, a command segment it freshly inserts is written as its history
/// stub (ADR-0263 Amendment 3); every other mutation is applied as recorded.
pub(crate) fn apply_located_mutation(
    transaction: &redb::WriteTransaction,
    mutation: &JournalMutation,
    locator: Option<StubLocator>,
) -> Result<(), JournalIoError> {
    if let (Some(locator), JournalTable::Commits, Some(value), None) = (
        locator,
        mutation.table(),
        mutation.value(),
        mutation.expected_hash(),
    ) && let Some(stub) = locator
        .segment_stub(value)
        .map_err(|_| JournalIoError::Corrupt)?
    {
        return apply_byte_mutation_parts(transaction, COMMITS, mutation.key(), Some(&stub), None);
    }
    apply_mutation(transaction, mutation)
}

pub(crate) fn apply_mutation(
    transaction: &redb::WriteTransaction,
    mutation: &JournalMutation,
) -> Result<(), JournalIoError> {
    match mutation.table() {
        JournalTable::Meta => apply_meta_mutation(transaction, mutation),
        JournalTable::Entities => apply_byte_mutation(transaction, ENTITIES, mutation),
        JournalTable::SecondaryIndexes => {
            apply_byte_mutation(transaction, SECONDARY_INDEXES, mutation)
        }
        JournalTable::IndexEpochs => apply_byte_mutation(transaction, INDEX_EPOCHS, mutation),
        JournalTable::Idempotency => apply_byte_mutation(transaction, IDEMPOTENCY, mutation),
        JournalTable::IdempotencyLocators => {
            apply_byte_mutation(transaction, crate::layout::IDEMPOTENCY_LOCATORS, mutation)
        }
        JournalTable::ProvenanceLocators => {
            apply_byte_mutation(transaction, crate::layout::PROVENANCE_LOCATORS, mutation)
        }
        JournalTable::AuditByRequestLocators => apply_byte_mutation(
            transaction,
            crate::layout::AUDIT_BY_REQUEST_LOCATORS,
            mutation,
        ),
        JournalTable::IdempotencyPending => {
            apply_byte_mutation(transaction, IDEMPOTENCY_PENDING, mutation)
        }
        JournalTable::HistoryTombstones => {
            apply_byte_mutation(transaction, crate::layout::HISTORY_TOMBSTONES, mutation)
        }
        JournalTable::OutboxStatus => {
            apply_byte_mutation(transaction, crate::layout::OUTBOX_STATUS, mutation)
        }
        JournalTable::ApplicationInstallationCampaigns => saga_frame::apply_saga_put(
            transaction,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        JournalTable::Events => apply_byte_mutation(transaction, EVENTS, mutation),
        JournalTable::EventRoutes => apply_byte_mutation(transaction, EVENT_ROUTES, mutation),
        JournalTable::Outbox => apply_byte_mutation(transaction, crate::layout::OUTBOX, mutation),
        JournalTable::Provenance => apply_byte_mutation(transaction, PROVENANCE, mutation),
        JournalTable::Commits => apply_byte_mutation(transaction, COMMITS, mutation),
        JournalTable::Audit => apply_byte_mutation(transaction, AUDIT, mutation),
        JournalTable::AuditByRequest => {
            apply_byte_mutation(transaction, AUDIT_BY_REQUEST, mutation)
        }
        JournalTable::EntityChainHeads => {
            apply_byte_mutation(transaction, ENTITY_CHAIN_HEADS, mutation)
        }
        JournalTable::VectorEvidence => apply_byte_mutation(transaction, VECTOR_EVIDENCE, mutation),
        JournalTable::VectorObservations => {
            apply_byte_mutation(transaction, VECTOR_OBSERVATIONS, mutation)
        }
        JournalTable::VectorEvidenceIndex => {
            apply_byte_mutation(transaction, VECTOR_EVIDENCE_INDEX, mutation)
        }
    }
}

/// Applies one mutation already validated by the live composite staging path.
///
/// This is a same-process checkpoint materialization boundary. It preserves
/// the transaction-current before-image check, but deliberately does not
/// decode or hash the durable journal frame again. Recovery and startup never
/// call this function.
pub(crate) fn apply_validated_composite_mutation(
    transaction: &redb::WriteTransaction,
    mutation: &riffdb_storage_api::CompositeMutationV1,
) -> Result<(), JournalIoError> {
    use riffdb_storage_api::CompositeTableV1;

    match mutation.table() {
        CompositeTableV1::Meta => apply_meta_mutation_parts(
            transaction,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::HistoryTombstones => apply_byte_mutation_parts(
            transaction,
            crate::layout::HISTORY_TOMBSTONES,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::ApplicationInstallationCampaigns => saga_frame::apply_saga_put(
            transaction,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::OutboxStatus => apply_byte_mutation_parts(
            transaction,
            crate::layout::OUTBOX_STATUS,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::IdempotencyLocators => apply_byte_mutation_parts(
            transaction,
            crate::layout::IDEMPOTENCY_LOCATORS,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::ProvenanceLocators => apply_byte_mutation_parts(
            transaction,
            crate::layout::PROVENANCE_LOCATORS,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::AuditByRequestLocators => apply_byte_mutation_parts(
            transaction,
            crate::layout::AUDIT_BY_REQUEST_LOCATORS,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::Entities => apply_byte_mutation_parts(
            transaction,
            ENTITIES,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::SecondaryIndexes => apply_byte_mutation_parts(
            transaction,
            SECONDARY_INDEXES,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::IndexEpochs => apply_byte_mutation_parts(
            transaction,
            INDEX_EPOCHS,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::Idempotency => apply_byte_mutation_parts(
            transaction,
            IDEMPOTENCY,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::IdempotencyPending => apply_byte_mutation_parts(
            transaction,
            IDEMPOTENCY_PENDING,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::Events => apply_byte_mutation_parts(
            transaction,
            EVENTS,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::EventRoutes => apply_byte_mutation_parts(
            transaction,
            EVENT_ROUTES,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::Outbox => apply_byte_mutation_parts(
            transaction,
            crate::layout::OUTBOX,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::Provenance => apply_byte_mutation_parts(
            transaction,
            PROVENANCE,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::Commits => apply_byte_mutation_parts(
            transaction,
            COMMITS,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::Audit => apply_byte_mutation_parts(
            transaction,
            AUDIT,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::AuditByRequest => apply_byte_mutation_parts(
            transaction,
            AUDIT_BY_REQUEST,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::EntityChainHeads => apply_byte_mutation_parts(
            transaction,
            ENTITY_CHAIN_HEADS,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::VectorEvidence => apply_byte_mutation_parts(
            transaction,
            VECTOR_EVIDENCE,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::VectorObservations => apply_byte_mutation_parts(
            transaction,
            VECTOR_OBSERVATIONS,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
        CompositeTableV1::VectorEvidenceIndex => apply_byte_mutation_parts(
            transaction,
            VECTOR_EVIDENCE_INDEX,
            mutation.key(),
            mutation.value(),
            mutation.expected_hash(),
        ),
    }
}

fn apply_meta_mutation(
    transaction: &redb::WriteTransaction,
    mutation: &JournalMutation,
) -> Result<(), JournalIoError> {
    apply_meta_mutation_parts(
        transaction,
        mutation.key(),
        mutation.value(),
        mutation.expected_hash(),
    )
}

fn apply_meta_mutation_parts(
    transaction: &redb::WriteTransaction,
    key: &[u8],
    value: Option<&[u8]>,
    expected_hash: Option<[u8; 32]>,
) -> Result<(), JournalIoError> {
    let key = std::str::from_utf8(key).map_err(|_| JournalIoError::Corrupt)?;
    match key {
        crate::layout::META_APPLICATION_SEQUENCE | crate::layout::META_ADMINISTRATION_SEQUENCE => {}
        crate::layout::META_RETENTION_WATERMARK => {
            let bytes = value.ok_or(JournalIoError::Corrupt)?;
            riffdb_storage_api::decode_retention_watermark_v1(bytes)
                .map_err(|_| JournalIoError::Corrupt)?;
        }
        crate::layout::META_VALIDATED_PREFIX_CHECKPOINT
            if value.is_none() && expected_hash.is_some() => {}
        _ => return Err(JournalIoError::Corrupt),
    }
    let mut table = transaction
        .open_table(META)
        .map_err(|_| JournalIoError::Corrupt)?;
    let current = table
        .get(key)
        .map_err(|_| JournalIoError::Corrupt)?
        .map(|value| value.value().to_vec());
    validate_before_image_parts(current.as_deref(), expected_hash)?;
    match value {
        Some(value) => {
            table
                .insert(key, value)
                .map_err(|_| JournalIoError::Corrupt)?;
        }
        None => {
            table.remove(key).map_err(|_| JournalIoError::Corrupt)?;
        }
    }
    Ok(())
}

fn apply_byte_mutation(
    transaction: &redb::WriteTransaction,
    definition: TableDefinition<&[u8], &[u8]>,
    mutation: &JournalMutation,
) -> Result<(), JournalIoError> {
    apply_byte_mutation_parts(
        transaction,
        definition,
        mutation.key(),
        mutation.value(),
        mutation.expected_hash(),
    )
}

pub(crate) fn apply_byte_mutation_parts(
    transaction: &redb::WriteTransaction,
    definition: TableDefinition<&[u8], &[u8]>,
    key: &[u8],
    value: Option<&[u8]>,
    expected_hash: Option<[u8; 32]>,
) -> Result<(), JournalIoError> {
    let mut table = transaction
        .open_table(definition)
        .map_err(|_| JournalIoError::Corrupt)?;
    {
        let current = table.get(key).map_err(|_| JournalIoError::Corrupt)?;
        let stored = current.as_ref().map(|row| row.value());
        let resolved = if redb::TableHandle::name(&definition) == redb::TableHandle::name(&COMMITS)
        {
            // Hash a stub's resolved segment (ADR-0263 C3); ordinary rows
            // remain borrowed from the engine throughout the before-image check.
            stored
                .map(crate::history_stub::resolve_commits_value)
                .transpose()
                .map_err(|_| JournalIoError::Corrupt)?
        } else {
            stored.map(std::borrow::Cow::Borrowed)
        };
        validate_before_image_parts(resolved.as_deref(), expected_hash)?;
    }
    match value {
        Some(value) => {
            table
                .insert(key, value)
                .map_err(|_| JournalIoError::Corrupt)?;
        }
        None => {
            table.remove(key).map_err(|_| JournalIoError::Corrupt)?;
        }
    }
    Ok(())
}

fn validate_before_image_parts(
    current: Option<&[u8]>,
    expected_hash: Option<[u8; 32]>,
) -> Result<(), JournalIoError> {
    match (current, expected_hash) {
        (None, None) => Ok(()),
        (Some(value), Some(expected)) if digest(value) == expected => Ok(()),
        _ => Err(JournalIoError::Corrupt),
    }
}

thread_local! {
    /// Per-thread `open_table` / `get` / value-copy nanoseconds for the last
    /// point-read window, in that order.
    ///
    /// A thread-local avoids threading a profile through
    /// `CompositeViewBase::read_base`, whose signature is fixed by
    /// `riffdb-storage-api`. Only the diagnostic path writes it, and one query
    /// execute runs entirely on one thread.
    static POINT_READ_SUBSTAGES: std::cell::Cell<[u64; 3]> = const { std::cell::Cell::new([0; 3]) };
}

/// Clears the point-read sub-stage accumulator before one timed window.
#[cfg(test)]
pub(crate) fn reset_point_read_substages() {
    POINT_READ_SUBSTAGES.with(|cell| cell.set([0; 3]));
}

/// Returns `open_table`, `get` and value-copy nanoseconds since the last reset.
#[cfg(test)]
pub(crate) fn point_read_substages() -> [u64; 3] {
    POINT_READ_SUBSTAGES.with(std::cell::Cell::get)
}

pub(crate) fn charge_point_read_substage(index: usize, started: Instant) {
    let elapsed = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
    POINT_READ_SUBSTAGES.with(|cell| {
        let mut current = cell.get();
        current[index] = current[index].saturating_add(elapsed);
        cell.set(current);
    });
}

fn read_value_inner_bounded(
    transaction: &redb::ReadTransaction,
    table: JournalTable,
    key: &[u8],
    limit: usize,
) -> Result<Option<Vec<u8>>, JournalIoError> {
    let copy = |bytes: &[u8]| {
        if bytes.len() <= limit {
            Ok(bytes.to_vec())
        } else {
            Err(JournalIoError::Capacity)
        }
    };
    if table == JournalTable::Meta {
        let key = std::str::from_utf8(key).map_err(|_| JournalIoError::Corrupt)?;
        return transaction
            .open_table(META)
            .map_err(|_| JournalIoError::Corrupt)?
            .get(key)
            .map_err(|_| JournalIoError::Corrupt)
            .and_then(|value| value.map(|value| copy(value.value())).transpose());
    }
    let definition = match table {
        JournalTable::Meta => unreachable!("meta returned above"),
        JournalTable::IdempotencyLocators => crate::layout::IDEMPOTENCY_LOCATORS,
        JournalTable::ProvenanceLocators => crate::layout::PROVENANCE_LOCATORS,
        JournalTable::AuditByRequestLocators => crate::layout::AUDIT_BY_REQUEST_LOCATORS,
        JournalTable::HistoryTombstones => crate::layout::HISTORY_TOMBSTONES,
        JournalTable::OutboxStatus => crate::layout::OUTBOX_STATUS,
        JournalTable::ApplicationInstallationCampaigns => {
            crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS
        }
        JournalTable::Entities => ENTITIES,
        JournalTable::SecondaryIndexes => SECONDARY_INDEXES,
        JournalTable::IndexEpochs => INDEX_EPOCHS,
        JournalTable::Idempotency => IDEMPOTENCY,
        JournalTable::IdempotencyPending => IDEMPOTENCY_PENDING,
        JournalTable::Events => EVENTS,
        JournalTable::EventRoutes => EVENT_ROUTES,
        JournalTable::Outbox => crate::layout::OUTBOX,
        JournalTable::Provenance => PROVENANCE,
        JournalTable::Commits => COMMITS,
        JournalTable::Audit => AUDIT,
        JournalTable::AuditByRequest => AUDIT_BY_REQUEST,
        JournalTable::EntityChainHeads => ENTITY_CHAIN_HEADS,
        JournalTable::VectorEvidence => VECTOR_EVIDENCE,
        JournalTable::VectorObservations => VECTOR_OBSERVATIONS,
        JournalTable::VectorEvidenceIndex => VECTOR_EVIDENCE_INDEX,
    };
    transaction
        .open_table(definition)
        .map_err(|_| JournalIoError::Corrupt)?
        .get(key)
        .map_err(|_| JournalIoError::Corrupt)
        .and_then(|value| value.map(|value| copy(value.value())).transpose())
}

pub(crate) fn read_write_value(
    transaction: &redb::WriteTransaction,
    table: JournalTable,
    key: &[u8],
) -> Result<Option<Vec<u8>>, JournalIoError> {
    if table == JournalTable::Meta {
        let key = std::str::from_utf8(key).map_err(|_| JournalIoError::Corrupt)?;
        return transaction
            .open_table(META)
            .map_err(|_| JournalIoError::Corrupt)?
            .get(key)
            .map_err(|_| JournalIoError::Corrupt)
            .map(|value| value.map(|value| value.value().to_vec()));
    }
    let definition = match table {
        JournalTable::Meta => unreachable!("meta returned above"),
        JournalTable::IdempotencyLocators => crate::layout::IDEMPOTENCY_LOCATORS,
        JournalTable::ProvenanceLocators => crate::layout::PROVENANCE_LOCATORS,
        JournalTable::AuditByRequestLocators => crate::layout::AUDIT_BY_REQUEST_LOCATORS,
        JournalTable::HistoryTombstones => crate::layout::HISTORY_TOMBSTONES,
        JournalTable::OutboxStatus => crate::layout::OUTBOX_STATUS,
        JournalTable::ApplicationInstallationCampaigns => {
            crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS
        }
        JournalTable::Entities => ENTITIES,
        JournalTable::SecondaryIndexes => SECONDARY_INDEXES,
        JournalTable::IndexEpochs => INDEX_EPOCHS,
        JournalTable::Idempotency => IDEMPOTENCY,
        JournalTable::IdempotencyPending => IDEMPOTENCY_PENDING,
        JournalTable::Events => EVENTS,
        JournalTable::EventRoutes => EVENT_ROUTES,
        JournalTable::Outbox => crate::layout::OUTBOX,
        JournalTable::Provenance => PROVENANCE,
        JournalTable::Commits => COMMITS,
        JournalTable::Audit => AUDIT,
        JournalTable::AuditByRequest => AUDIT_BY_REQUEST,
        JournalTable::EntityChainHeads => ENTITY_CHAIN_HEADS,
        JournalTable::VectorEvidence => VECTOR_EVIDENCE,
        JournalTable::VectorObservations => VECTOR_OBSERVATIONS,
        JournalTable::VectorEvidenceIndex => VECTOR_EVIDENCE_INDEX,
    };
    transaction
        .open_table(definition)
        .map_err(|_| JournalIoError::Corrupt)?
        .get(key)
        .map_err(|_| JournalIoError::Corrupt)
        .map(|value| value.map(|value| value.value().to_vec()))
}

pub(crate) const fn byte_table_definition(
    table: JournalTable,
) -> Option<TableDefinition<'static, &'static [u8], &'static [u8]>> {
    match table {
        JournalTable::Meta => None,
        JournalTable::IdempotencyLocators => Some(crate::layout::IDEMPOTENCY_LOCATORS),
        JournalTable::ProvenanceLocators => Some(crate::layout::PROVENANCE_LOCATORS),
        JournalTable::AuditByRequestLocators => Some(crate::layout::AUDIT_BY_REQUEST_LOCATORS),
        JournalTable::HistoryTombstones => Some(crate::layout::HISTORY_TOMBSTONES),
        JournalTable::OutboxStatus => Some(crate::layout::OUTBOX_STATUS),
        JournalTable::ApplicationInstallationCampaigns => {
            Some(crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS)
        }
        JournalTable::Entities => Some(ENTITIES),
        JournalTable::SecondaryIndexes => Some(SECONDARY_INDEXES),
        JournalTable::IndexEpochs => Some(INDEX_EPOCHS),
        JournalTable::Idempotency => Some(IDEMPOTENCY),
        JournalTable::IdempotencyPending => Some(IDEMPOTENCY_PENDING),
        JournalTable::Events => Some(EVENTS),
        JournalTable::EventRoutes => Some(EVENT_ROUTES),
        JournalTable::Outbox => Some(crate::layout::OUTBOX),
        JournalTable::Provenance => Some(PROVENANCE),
        JournalTable::Commits => Some(COMMITS),
        JournalTable::Audit => Some(AUDIT),
        JournalTable::AuditByRequest => Some(AUDIT_BY_REQUEST),
        JournalTable::EntityChainHeads => Some(ENTITY_CHAIN_HEADS),
        JournalTable::VectorEvidence => Some(VECTOR_EVIDENCE),
        JournalTable::VectorObservations => Some(VECTOR_OBSERVATIONS),
        JournalTable::VectorEvidenceIndex => Some(VECTOR_EVIDENCE_INDEX),
    }
}

/// Advances the extent's checkpoint anchor to its complete tail, keeping every
/// frame before it in place as retained history (ADR-0263).
///
/// `header` names the checkpoint the anchor now binds: its hash must be the
/// tail frame's, and its frontiers at or after the tail's, since direct engine
/// writes can advance the engine frontier without a frame. An anchor that is
/// already exact writes nothing, so a read-only open leaves the selected header
/// (and any clean-close certificate over it, ADR-0157) unchanged. Otherwise the
/// other slot is written at the next revision and synced; a crash leaves the
/// previous header selected, and recovery rescans the older suffix.
pub(crate) fn advance_journal_anchor_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    header: &JournalFileHeader,
) -> Result<(), JournalIoError> {
    let (_, tail, state) =
        scan_extent_with_media(media, path, Some(header.database_id()), |_, _| Ok(()))?;
    if header.checkpoint_frame_hash() != tail.last_hash
        || header.checkpoint_sequence() < tail.last_sequence
        || header.checkpoint_administration_sequence() < tail.last_administration_sequence
    {
        return Err(JournalIoError::Corrupt);
    }
    if state.header.logical == *header
        && state.header.anchor_position == tail.complete_bytes
        && !tail.incomplete_tail
    {
        return Ok(());
    }
    let anchored = state.header.anchored(header.clone(), tail.complete_bytes)?;
    let mut file = media
        .open_read_write(path)
        .map_err(|_| JournalIoError::Io)?;
    if tail.incomplete_tail {
        // One native flush may have placed later same-generation frames on
        // media after the first incomplete frame. Clear the discarded suffix
        // before clearing its first header. Until then a crash must still stop
        // at that incomplete frame and repeat this cleanup on the next open.
        let extent_end = extent_file_bytes(state.header.data_bytes);
        let mut offset = tail.complete_bytes + EXTENT_FRAME_HEADER_BYTES;
        let zeros = vec![0_u8; EXTENT_ZERO_FILL_SYNC_BYTES];
        while offset < extent_end {
            let count = zeros.len().min(extent_end - offset);
            file.write_all_at(&zeros[..count], offset)
                .and_then(|()| file.sync_data())
                .map_err(|_| JournalIoError::Io)?;
            offset += count;
        }
        file.write_all_at(&[0_u8; EXTENT_FRAME_HEADER_BYTES], tail.complete_bytes)
            .and_then(|()| file.sync_data())
            .map_err(|_| JournalIoError::Io)?;
    }
    file.write_all_at(
        &anchored.encode(),
        usize::from(anchored.slot) * EXTENT_HEADER_SLOT_BYTES,
    )
    .and_then(|()| file.sync_data())
    .map_err(|_| JournalIoError::Io)
}

/// Where an in-place checkpoint cut the active extent's published suffix
/// (ADR-0417 decision 4): the batch's last frame, its generation, and the
/// frontier and hash the anchored header names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct InPlaceCut {
    pub(crate) header: JournalFileHeader,
    pub(crate) generation: u64,
    pub(crate) last_frame: FramePlacement,
    /// What started the checkpoint, for its census and kill points.
    pub(crate) trigger: InPlaceTrigger,
}

impl InPlaceCut {
    /// The physical position just past the batch's last frame.
    pub(crate) fn end_position(&self) -> Option<usize> {
        self.last_frame
            .position
            .checked_add(self.last_frame.padded_len)
    }
}

/// Advances the active extent's anchor to an in-place checkpoint's cut once
/// its batch is durable in redb (ADR-0417 decision 5). The batch's last frame
/// is read back and checked against the cut, a mismatch being corruption;
/// then the anchored header is written to the slot not holding the current
/// one and synced. Writers keep appending to the data region meanwhile; this
/// is the only header write while the checkpoint slot is owned (decision 6),
/// and a torn write leaves the previous slot selected.
pub(crate) fn advance_journal_anchor_to_cut_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    cut: &InPlaceCut,
) -> Result<(), JournalIoError> {
    let end = cut.end_position().ok_or(JournalIoError::Corrupt)?;
    let database_id = cut.header.database_id();
    let frame = read_retained_frame_from_with_media(
        media,
        &[path.to_path_buf()],
        database_id,
        cut.last_frame,
        cut.generation,
    )?;
    if frame.database_id() != database_id
        || frame.covered_sequence() != cut.header.checkpoint_sequence()
        || frame.covered_administration_sequence()
            != cut.header.checkpoint_administration_sequence()
        || cut.last_frame.frame_hash != cut.header.checkpoint_frame_hash()
    {
        return Err(JournalIoError::Corrupt);
    }
    let mut file = media
        .open_read_write(path)
        .map_err(|_| JournalIoError::Io)?;
    let current = read_selected_extent_header(&mut file, false)?;
    if current.generation != cut.generation || current.logical.database_id() != database_id {
        return Err(JournalIoError::Corrupt);
    }
    if current.logical == cut.header && current.anchor_position == end {
        return Ok(());
    }
    let anchored = current.anchored(cut.header.clone(), end)?;
    file.write_all_at(
        &anchored.encode(),
        usize::from(anchored.slot) * EXTENT_HEADER_SLOT_BYTES,
    )
    .map_err(|_| JournalIoError::Io)?;
    reach_in_place_anchor_point(InPlaceAnchorPoint::DuringHeader, cut.trigger);
    file.sync_data().map_err(|_| JournalIoError::Io)
}

pub(crate) fn reset_journal(path: &Path, header: &JournalFileHeader) -> Result<(), JournalIoError> {
    reset_journal_with_media(&RealJournalMedia, path, header)
}

pub(crate) fn reset_journal_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    header: &JournalFileHeader,
) -> Result<(), JournalIoError> {
    reset_journal_after_generation_with_media(media, path, header, None)
}

/// Creates the active extent that a crash left absent while an extent waits at
/// the sealing name: one generation after it, continuing its anchored header.
/// A fresh generation-one extent would later seal under a name a retained
/// extent already holds (ADR-0263).
#[cfg(test)]
pub(crate) fn recreate_missing_active_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
) -> Result<(), JournalIoError> {
    recreate_missing_active_with_media_and_capacity(media, database_path, EXTENT_DATA_BYTES)
}

pub(crate) fn recreate_missing_active_with_media_and_capacity(
    media: &dyn JournalMedia,
    database_path: &Path,
    data_bytes: usize,
) -> Result<(), JournalIoError> {
    let active = journal_path(database_path);
    let sealing = sealing_journal_path(database_path);
    if media.try_exists(&active).map_err(|_| JournalIoError::Io)?
        || !media.try_exists(&sealing).map_err(|_| JournalIoError::Io)?
    {
        return Ok(());
    }
    let predecessor = inspect_extent_with_media(media, &sealing)?;
    reset_journal_after_with_media_and_capacity(
        media,
        &active,
        &predecessor.header.logical,
        &sealing,
        data_bytes,
    )?;
    sync_parent_with_media(media, &active)
}

/// Gives the active extent the configured capacity once its recovered suffix
/// is empty. An extent that retains materialized frames is retired to the
/// sealing name instead of replaced, because history stubs name its frames.
pub(crate) fn normalize_active_capacity_with_media_to(
    media: &dyn JournalMedia,
    database_path: &Path,
    database_id: DatabaseId,
    data_bytes: usize,
) -> Result<(), JournalIoError> {
    normalize_active_capacity_to(media, database_path, database_id, data_bytes)
}

fn normalize_active_capacity_to(
    media: &dyn JournalMedia,
    database_path: &Path,
    database_id: DatabaseId,
    data_bytes: usize,
) -> Result<(), JournalIoError> {
    let active = journal_path(database_path);
    if !media.try_exists(&active).map_err(|_| JournalIoError::Io)? {
        return Ok(());
    }
    let (_, tail, state) =
        scan_extent_with_media(media, &active, Some(database_id), |_, _| Ok(()))?;
    if state.header.data_bytes == data_bytes {
        return Ok(());
    }
    if state.header.anchor_position == EXTENT_DATA_OFFSET {
        return normalize_extent_capacity_to(media, &active, data_bytes).map(drop);
    }
    if tail.transition_count != 0 || tail.incomplete_tail {
        return Err(JournalIoError::Corrupt);
    }
    // Finish any earlier seal so the sealing name is free, then retire this
    // extent exactly as a rotation would, successor first made durable.
    seal_extent_with_media(media, database_path, database_id)?;
    let sealing = sealing_journal_path(database_path);
    media
        .rename(&active, &sealing)
        .map_err(|_| JournalIoError::Io)?;
    sync_parent_with_media(media, &sealing)?;
    recreate_missing_active_with_media_and_capacity(media, database_path, data_bytes)
}

/// Prepares one recyclable extent whose generation is strictly newer than the
/// selected generation of `predecessor_path`.
///
/// The spare extent is deliberately non-authoritative and recovery may remove
/// it. Recreating an absent spare at generation one would let the next
/// checkpoint swap a lower generation over a much older active extent. Bind
/// preparation to the current active generation so path recycling preserves
/// ADR-0103's monotonic stale-residue fence across process recovery.
#[cfg(test)]
pub(crate) fn reset_journal_after_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    header: &JournalFileHeader,
    predecessor_path: &Path,
) -> Result<(), JournalIoError> {
    reset_journal_after_with_media_and_capacity(
        media,
        path,
        header,
        predecessor_path,
        EXTENT_DATA_BYTES,
    )
}

pub(crate) fn reset_journal_after_with_media_and_capacity(
    media: &dyn JournalMedia,
    path: &Path,
    header: &JournalFileHeader,
    predecessor_path: &Path,
    data_bytes: usize,
) -> Result<(), JournalIoError> {
    let mut predecessor_file = media
        .open_read(predecessor_path)
        .map_err(|_| JournalIoError::Io)?;
    let predecessor = read_selected_extent_header(&mut predecessor_file, true)?;
    if predecessor.logical.database_id() != header.database_id() {
        return Err(JournalIoError::Corrupt);
    }
    reset_journal_after_generation_with_media_and_capacity(
        media,
        path,
        header,
        Some(predecessor.generation),
        data_bytes,
    )
}

/// Re-issues the fully checkpointed extent at `path`, empty and with the same
/// anchored header, at a generation above `floor` when its own is not. A
/// restored database whose history is hydrated names none of its frames, and
/// its future seals must never reach a generation a retained extent beside
/// the configured database already holds (ADR-0263).
pub(crate) fn renew_extent_above_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    floor: u64,
) -> Result<(), JournalIoError> {
    let (_, tail, state) = scan_extent_with_media(media, path, None, |_, _| Ok(()))?;
    if state.header.generation > floor {
        return Ok(());
    }
    if tail.transition_count != 0 || tail.incomplete_tail {
        return Err(JournalIoError::Corrupt);
    }
    reset_journal_after_generation_with_media(
        media,
        path,
        &state.header.logical,
        Some(floor.max(state.header.generation)),
    )
}

/// Only after complete private history hydration has removed every reference
/// to these frames. The unpublished stage keeps its original journal inode;
/// a failed conversion cannot become a validated or published artifact.
pub(crate) fn renew_hydrated_restore_extent_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    floor: u64,
) -> Result<(), JournalIoError> {
    if extent_uses_configured_capacity_with_media(media, path)? {
        return renew_extent_above_with_media(media, path, floor);
    }
    let (_, tail, state) = scan_extent_with_media(media, path, None, |_, _| Ok(()))?;
    if tail.transition_count != 0 || tail.incomplete_tail {
        return Err(JournalIoError::Corrupt);
    }
    let mut successor = state.header.successor(state.header.logical.clone())?;
    successor.generation = successor
        .generation
        .max(floor.checked_add(1).ok_or(JournalIoError::Corrupt)?);
    successor.data_bytes = EXTENT_DATA_BYTES;
    let mut file = media
        .open_read_write(path)
        .map_err(|_| JournalIoError::Io)?;
    let selected = read_selected_extent_header(&mut file, true)?;
    if selected.encode() != state.header.encode() {
        return Err(JournalIoError::Corrupt);
    }
    let length = extent_file_bytes(EXTENT_DATA_BYTES);
    file.set_len(u64::try_from(length).map_err(|_| JournalIoError::Corrupt)?)
        .map_err(|e| classify_extent_creation_error(&e))?;
    let zeroes = [0; 64 * 1024];
    let mut position = EXTENT_DATA_OFFSET;
    let mut unsynced = 0;
    while position < length {
        let count = zeroes.len().min(length - position);
        file.write_all_at(&zeroes[..count], position)
            .map_err(|e| classify_extent_creation_error(&e))?;
        position += count;
        unsynced += count;
        if unsynced >= EXTENT_ZERO_FILL_SYNC_BYTES {
            file.sync_data()
                .map_err(|e| classify_extent_creation_error(&e))?;
            #[cfg(test)]
            if std::env::var_os("RIFFDB_TEST_PRIVATE_CAPACITY_ABORT").is_some() {
                crate::hooks::abort_without_core_dump();
            }
            unsynced = 0;
        }
    }
    file.write_all_at(
        &successor.encode(),
        usize::from(successor.slot) * EXTENT_HEADER_SLOT_BYTES,
    )
    .and_then(|()| file.sync_all())
    .map_err(|e| classify_extent_creation_error(&e))?;
    let checked = read_selected_extent_header(&mut file, true)?;
    if checked.encode() != successor.encode() {
        return Err(JournalIoError::Corrupt);
    }
    sync_parent_with_media(media, path)
}

/// Eligibility only: private deferred-history preparation must not require a
/// capacity rotation that creates a new sealed source. Complete copying and
/// hydration remain available for other supported capacities.
pub(crate) fn extent_uses_configured_capacity_with_media(
    media: &dyn JournalMedia,
    path: &Path,
) -> Result<bool, JournalIoError> {
    let mut file = match media.open_read(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(_) => return Err(JournalIoError::Io),
    };
    let mut magic = [0; 8];
    file.read_exact_at(&mut magic, 0)
        .map_err(|_| JournalIoError::Corrupt)?;
    if magic != EXTENT_MAGIC {
        return Ok(false);
    }
    Ok(read_selected_extent_header(&mut file, false)?.data_bytes == EXTENT_DATA_BYTES)
}

/// Reads the checksummed `DatabaseId` from a live database's `.riffjournal` header
/// without opening `redb` or acquiring any database file lock (`ADR-0353`).
pub fn read_live_journal_database_id(
    database_path: impl AsRef<Path>,
) -> Result<DatabaseId, riffdb_storage_api::StorageError> {
    let journal = journal_path(database_path.as_ref());
    let file = RealJournalMedia.open_read(&journal).map_err(|_| {
        crate::error::storage_error(riffdb_storage_api::StorageErrorKind::Unavailable)
    })?;
    read_journal_header_database_id(file)
}

/// The `DatabaseId` named by the live journal header beside `database_path`,
/// or by its sealing extent after a crash between retiring the active extent
/// and creating its successor; `None` when neither exists. It reads only.
pub(crate) fn probe_journal_database_id(
    database_path: &Path,
) -> Result<Option<DatabaseId>, riffdb_storage_api::StorageError> {
    for journal in [
        journal_path(database_path),
        sealing_journal_path(database_path),
    ] {
        match RealJournalMedia.open_read(&journal) {
            Ok(file) => return read_journal_header_database_id(file).map(Some),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => {
                return Err(crate::error::storage_error(
                    riffdb_storage_api::StorageErrorKind::Unavailable,
                ));
            }
        }
    }
    Ok(None)
}

/// Writes a live journal header naming `database_id` beside `database_path`.
#[cfg(test)]
pub(crate) fn write_test_journal_header(database_path: &Path, database_id: DatabaseId) {
    let header = JournalFileHeader::new(database_id, None, [0; HASH_BYTES]);
    initialize_or_validate_file(&journal_path(database_path), &header).expect("journal header");
}

fn read_journal_header_database_id(
    mut file: MediaFile,
) -> Result<DatabaseId, riffdb_storage_api::StorageError> {
    let mut magic = [0; 8];
    file.read_exact_at(&mut magic, 0).map_err(|_| {
        crate::error::storage_error(riffdb_storage_api::StorageErrorKind::CorruptData)
    })?;
    if magic == EXTENT_MAGIC {
        let header = read_selected_extent_header(&mut file, false).map_err(|_| {
            crate::error::storage_error(riffdb_storage_api::StorageErrorKind::CorruptData)
        })?;
        return Ok(header.logical.database_id());
    }
    if magic == FILE_MAGIC {
        // A legacy journal is another release's format; its header is never
        // decoded (`ADR-0407` decision 4, `ADR-0399` decision 3).
        return Err(crate::store::legacy_journal_error());
    }
    Err(crate::error::storage_error(
        riffdb_storage_api::StorageErrorKind::CorruptData,
    ))
}

#[cfg(test)]
pub(crate) fn prepare_foreign_capacity_restore_fixture(
    database: &Path,
    database_id: DatabaseId,
) -> Result<(), JournalIoError> {
    let active = journal_path(database);
    let sealing = sealing_journal_path(database);
    RealJournalMedia
        .rename(&active, &sealing)
        .map_err(|_| JournalIoError::Io)?;
    recreate_missing_active_with_media(&RealJournalMedia, database)?;
    seal_extent_with_media(&RealJournalMedia, database, database_id)?;
    normalize_extent_capacity_to(&RealJournalMedia, &active, PRODUCTION_EXTENT_DATA_BYTES)?;
    Ok(())
}

/// The generation of the extent at `path`, if one exists. A legacy journal
/// is another release's format and is refused, never given a generation.
pub(crate) fn extent_generation_with_media(
    media: &dyn JournalMedia,
    path: &Path,
) -> Result<Option<u64>, JournalIoError> {
    let mut file = match media.open_read(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(JournalIoError::Io),
    };
    let mut magic = [0_u8; 8];
    file.read_exact(&mut magic)
        .map_err(|_| JournalIoError::Corrupt)?;
    if magic == FILE_MAGIC {
        return Err(JournalIoError::LegacyFormat);
    }
    read_selected_extent_header(&mut file, false).map(|extent| Some(extent.generation))
}

fn reset_journal_after_generation_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    header: &JournalFileHeader,
    predecessor_generation: Option<u64>,
) -> Result<(), JournalIoError> {
    reset_journal_after_generation_with_media_and_capacity(
        media,
        path,
        header,
        predecessor_generation,
        EXTENT_DATA_BYTES,
    )
}

fn reset_journal_after_generation_with_media_and_capacity(
    media: &dyn JournalMedia,
    path: &Path,
    header: &JournalFileHeader,
    predecessor_generation: Option<u64>,
    data_bytes: usize,
) -> Result<(), JournalIoError> {
    let mut file = match media.open_read_write(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let mut initial = ExtentHeader::initial_with_capacity(header.clone(), data_bytes);
            if let Some(predecessor) = predecessor_generation {
                initial.generation = predecessor.checked_add(1).ok_or(JournalIoError::Corrupt)?;
            }
            return create_extent_file_with_media(media, path, &initial, None);
        }
        Err(_) => return Err(JournalIoError::Io),
    };
    let mut magic = [0_u8; 8];
    file.read_exact(&mut magic)
        .map_err(|_| JournalIoError::Corrupt)?;
    if magic == FILE_MAGIC {
        return Err(JournalIoError::LegacyFormat);
    }
    if magic != EXTENT_MAGIC {
        return Err(JournalIoError::Corrupt);
    }
    let current = read_selected_extent_header(&mut file, true)?;
    if current.logical.database_id() != header.database_id() {
        return Err(JournalIoError::Corrupt);
    }
    if current.data_bytes != data_bytes {
        let length = usize::try_from(file.len().map_err(|_| JournalIoError::Io)?)
            .map_err(|_| JournalIoError::Corrupt)?;
        let full = extent_file_bytes(data_bytes);
        let zeros = [0_u8; 64 * 1024];
        let mut offset = length.min(full);
        let mut unsynced = 0_usize;
        while offset < full {
            let bytes = zeros.len().min(full - offset);
            file.write_all_at(&zeros[..bytes], offset)
                .map_err(|_| JournalIoError::Io)?;
            offset += bytes;
            unsynced += bytes;
            if unsynced >= EXTENT_ZERO_FILL_SYNC_BYTES {
                file.sync_data().map_err(|_| JournalIoError::Io)?;
                unsynced = 0;
            }
        }
        file.set_len(u64::try_from(full).map_err(|_| JournalIoError::Corrupt)?)
            .map_err(|_| JournalIoError::Io)?;
    }
    let mut successor = current.successor(header.clone())?;
    successor.data_bytes = data_bytes;
    if let Some(predecessor) = predecessor_generation {
        successor.generation = successor
            .generation
            .max(predecessor.checked_add(1).ok_or(JournalIoError::Corrupt)?);
    }
    file.write_all_at(
        &successor.encode(),
        usize::from(successor.slot) * EXTENT_HEADER_SLOT_BYTES,
    )
    .and_then(|()| file.sync_data())
    .map_err(|_| JournalIoError::Io)
}

#[cfg(unix)]
pub(crate) fn write_all_at(
    file: &mut File,
    mut bytes: &[u8],
    mut offset: usize,
) -> std::io::Result<()> {
    while !bytes.is_empty() {
        let written = file.write_at(
            bytes,
            u64::try_from(offset).map_err(|_| std::io::Error::other("journal offset overflow"))?,
        )?;
        if written == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "zero-length positional journal write",
            ));
        }
        offset = offset
            .checked_add(written)
            .ok_or_else(|| std::io::Error::other("journal offset overflow"))?;
        bytes = &bytes[written..];
    }
    Ok(())
}

#[cfg(not(unix))]
pub(crate) fn write_all_at(file: &mut File, bytes: &[u8], offset: usize) -> std::io::Result<()> {
    file.seek(SeekFrom::Start(
        u64::try_from(offset).map_err(|_| std::io::Error::other("journal offset overflow"))?,
    ))?;
    file.write_all(bytes)
}

#[cfg(unix)]
pub(crate) fn read_exact_at(
    file: &mut File,
    mut bytes: &mut [u8],
    mut offset: usize,
) -> std::io::Result<()> {
    while !bytes.is_empty() {
        let read = file.read_at(
            bytes,
            u64::try_from(offset).map_err(|_| std::io::Error::other("journal offset overflow"))?,
        )?;
        if read == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "short positional journal read",
            ));
        }
        offset = offset
            .checked_add(read)
            .ok_or_else(|| std::io::Error::other("journal offset overflow"))?;
        bytes = &mut bytes[read..];
    }
    Ok(())
}

#[cfg(not(unix))]
pub(crate) fn read_exact_at(
    file: &mut File,
    bytes: &mut [u8],
    offset: usize,
) -> std::io::Result<()> {
    file.seek(SeekFrom::Start(
        u64::try_from(offset).map_err(|_| std::io::Error::other("journal offset overflow"))?,
    ))?;
    file.read_exact(bytes)
}

fn validate_component(bytes: &[u8]) -> Result<(), JournalCodecError> {
    if bytes.is_empty() || bytes.len() > MAX_JOURNAL_FRAME_BYTES {
        return Err(JournalCodecError::LimitExceeded);
    }
    Ok(())
}

/// The journal's SHA-256 content digest, for storage encodings that must not
/// take their own hashing dependency (history stubs, ADR-0263).
pub(crate) fn content_digest(bytes: &[u8]) -> [u8; HASH_BYTES] {
    digest(bytes)
}

fn digest(bytes: &[u8]) -> [u8; HASH_BYTES] {
    Sha256::digest(bytes).into()
}

#[cfg(test)]
thread_local! {
    static LOGICAL_FRAME_HASH_PASSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn logical_frame_digest(bytes: &[u8]) -> [u8; HASH_BYTES] {
    #[cfg(test)]
    LOGICAL_FRAME_HASH_PASSES.with(|passes| passes.set(passes.get() + 1));
    digest(bytes)
}

fn read_array<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N], JournalCodecError> {
    bytes
        .get(offset..offset.checked_add(N).ok_or(JournalCodecError::Truncated)?)
        .ok_or(JournalCodecError::Truncated)?
        .try_into()
        .map_err(|_| JournalCodecError::Truncated)
}

fn read_u16(bytes: &[u8], offset: usize) -> Result<u16, JournalCodecError> {
    Ok(u16::from_be_bytes(read_array(bytes, offset)?))
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32, JournalCodecError> {
    Ok(u32::from_be_bytes(read_array(bytes, offset)?))
}

fn read_u64(bytes: &[u8], offset: usize) -> Result<u64, JournalCodecError> {
    Ok(u64::from_be_bytes(read_array(bytes, offset)?))
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;
    use std::io::Write;

    use super::*;

    mod zero_fill_tests;

    /// Whole-directory scope: `.0` and every side file it grows (journal,
    /// checkpoint, spare, rewrite, …) live in one
    /// [`crate::test_path::ScopedDirectory`] removed on drop — pass, fail,
    /// or panic — so cleanup never depends on a hand-maintained file list.
    /// This retires the stale `target/journal-tests` root.
    struct TestPath(
        PathBuf,
        // Held only so `Drop` removes the whole scope.
        #[expect(
            dead_code,
            reason = "RAII guard keeps scoped test directory alive until Drop"
        )]
        crate::test_path::ScopedDirectory,
    );

    impl TestPath {
        fn new(label: &str) -> Self {
            let scope = crate::test_path::ScopedDirectory::new(label);
            Self(scope.join("db.journal"), scope)
        }
    }

    fn database_id(seed: u8) -> DatabaseId {
        DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [seed; 10])
            .expect("database ID")
    }

    fn sequence(value: u64) -> CommitSequence {
        CommitSequence::new(value).expect("nonzero sequence")
    }

    // req: STO-030, REC-001, END-008
    #[cfg(unix)]
    #[test]
    fn retired_append_owner_cannot_reacquire_physical_write_ownership() {
        let path = TestPath::new("retired-append-owner");
        let header = JournalFileHeader::new(database_id(92), None, [0; HASH_BYTES]);
        let mut lane = JournalLane::open(&path.0, &header).unwrap();
        let state = inspect_extent_with_media(&RealJournalMedia, &path.0).unwrap();
        let physical = extent_used_bytes(state.next_position);
        assert!(
            lane.can_reuse_cursor(&RealJournalMedia, &path.0, &header, physical)
                .unwrap()
        );
        drop(lane.sender.take());
        lane.worker.take().unwrap().join().unwrap();
        assert!(
            !lane
                .can_reuse_cursor(&RealJournalMedia, &path.0, &header, physical)
                .unwrap()
        );
    }

    fn sample_frame() -> JournalFrame {
        JournalFrame::new(
            database_id(3),
            sequence(8),
            sequence(9),
            2,
            [0x44; HASH_BYTES],
            vec![
                JournalMutation::put(JournalTable::Entities, vec![1], vec![2, 3]).expect("put"),
                JournalMutation::delete_matching(JournalTable::SecondaryIndexes, vec![4], &[9])
                    .expect("delete"),
                JournalMutation::put(JournalTable::Commits, vec![8], vec![8]).expect("commit"),
                JournalMutation::put(JournalTable::Commits, vec![9], vec![9]).expect("commit"),
            ],
        )
        .expect("frame")
    }

    #[test]
    fn validated_checkpoint_handoff_preserves_transaction_current_checks() {
        let database_path = TestPath::new("validated-checkpoint-handoff");
        let database = create_database(&database_path.0);
        let insert = riffdb_storage_api::CompositeMutationV1::put(
            riffdb_storage_api::CompositeTableV1::Entities,
            [0x10].as_slice(),
            [0x20].as_slice(),
        )
        .expect("validated insert");
        let transaction = database.begin_write().expect("begin checkpoint apply");
        apply_validated_composite_mutation(&transaction, &insert).expect("apply validated insert");
        transaction.commit().expect("commit validated insert");

        let replace = riffdb_storage_api::CompositeMutationV1::replace(
            riffdb_storage_api::CompositeTableV1::Entities,
            [0x10].as_slice(),
            [0x20].as_slice(),
            [0x30].as_slice(),
        )
        .expect("validated replacement");
        let transaction = database.begin_write().expect("begin replacement");
        apply_validated_composite_mutation(&transaction, &replace)
            .expect("apply validated replacement");
        transaction.commit().expect("commit replacement");

        let stale = riffdb_storage_api::CompositeMutationV1::replace(
            riffdb_storage_api::CompositeTableV1::Entities,
            [0x10].as_slice(),
            [0x20].as_slice(),
            [0x40].as_slice(),
        )
        .expect("stale replacement");
        let transaction = database.begin_write().expect("begin stale replacement");
        assert_eq!(
            apply_validated_composite_mutation(&transaction, &stale),
            Err(JournalIoError::Corrupt),
            "the handoff never bypasses the redb before-image check"
        );
        transaction.abort().expect("abort stale replacement");

        let transaction = database.begin_read().expect("read final value");
        assert_eq!(
            transaction
                .open_table(ENTITIES)
                .expect("entities")
                .get([0x10].as_slice())
                .expect("read entity")
                .map(|value| value.value().to_vec()),
            Some(vec![0x30])
        );
    }

    #[test]
    fn decoded_journal_frame_converts_to_the_shared_overlay_descriptor() {
        let frame = sample_frame();
        let composite = frame.composite().expect("composite frame");
        assert_eq!(
            composite.kind(),
            riffdb_storage_api::CompositeFrameKindV1::Command
        );
    }

    #[test]
    fn service_audit_frame_round_trips_dual_frontier_and_rejects_open_tables() {
        let mutations = vec![
            JournalMutation::put(JournalTable::Audit, vec![1], vec![11]).expect("audit one"),
            JournalMutation::put(JournalTable::Audit, vec![2], vec![12]).expect("audit two"),
            JournalMutation::put(JournalTable::AuditByRequest, vec![3], vec![13])
                .expect("request one"),
            JournalMutation::put(JournalTable::AuditByRequest, vec![4], vec![14])
                .expect("request two"),
            JournalMutation::replace(
                JournalTable::Meta,
                crate::layout::META_ADMINISTRATION_SEQUENCE
                    .as_bytes()
                    .to_vec(),
                &[21],
                vec![22],
            )
            .expect("allocator"),
        ];
        let frame = JournalFrame::service_audit(
            database_id(4),
            Some(sequence(7)),
            None,
            AdministrationSequence::new(2),
            2,
            [0x55; HASH_BYTES],
            mutations.clone(),
        )
        .expect("service-audit frame");
        let encoded = frame.encode().expect("encode service-audit frame");
        let (decoded, _) = JournalFrame::decode(encoded.as_bytes()).expect("decode frame");
        assert_eq!(decoded, frame);
        assert_eq!(decoded.kind(), JournalFrameKind::ServiceAudit);
        assert_eq!(decoded.predecessor_sequence(), Some(sequence(7)));
        assert_eq!(decoded.covered_sequence(), Some(sequence(7)));
        assert_eq!(
            decoded.covered_administration_sequence(),
            AdministrationSequence::new(2)
        );

        let mut open_mutations = mutations;
        open_mutations.push(
            JournalMutation::put(JournalTable::Entities, vec![9], vec![9])
                .expect("open-table mutation"),
        );
        assert_eq!(
            JournalFrame::service_audit(
                database_id(4),
                Some(sequence(7)),
                None,
                AdministrationSequence::new(2),
                2,
                [0x55; HASH_BYTES],
                open_mutations,
            ),
            Err(JournalCodecError::InvalidValue)
        );
    }

    fn create_database(path: &Path) -> Database {
        let database = redb::Builder::new().create(path).expect("create database");
        let mut transaction = database.begin_write().expect("begin initialize");
        transaction.set_two_phase_commit(true);
        transaction
            .set_durability(Durability::Immediate)
            .expect("set durability");
        crate::layout::create_all_tables(&transaction).expect("create tables");
        transaction.commit().expect("commit initialize");
        database
    }

    fn recovery_frame(database_id: DatabaseId) -> JournalFrame {
        JournalFrame::new(
            database_id,
            sequence(1),
            sequence(1),
            1,
            [0; HASH_BYTES],
            vec![
                JournalMutation::put(
                    JournalTable::Commits,
                    crate::keys::encode_application_sequence_key(sequence(1)).to_vec(),
                    vec![0x41],
                )
                .expect("commit mutation"),
                JournalMutation::put(JournalTable::Entities, vec![0x10], vec![0x20])
                    .expect("entity mutation"),
            ],
        )
        .expect("recovery frame")
    }

    fn write_recovery_journal(
        database_path: &Path,
        database_id: DatabaseId,
        frame: &EncodedJournalFrame,
        torn_tail: Option<&EncodedJournalFrame>,
    ) {
        let path = journal_path(database_path);
        let header = JournalFileHeader::new(database_id, None, [0; HASH_BYTES]);
        initialize_or_validate_file(&path, &header).expect("initialize recovery journal");
        write_physical_frame(&path, frame, false);
        if let Some(tail) = torn_tail {
            write_physical_frame(&path, tail, true);
        }
    }

    fn write_physical_frame(path: &Path, frame: &EncodedJournalFrame, torn: bool) {
        let state = inspect_extent(path).expect("inspect extent");
        let physical =
            EncodedExtentFrame::encode(state.header.generation, state.next_position, frame)
                .expect("encode physical frame");
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .expect("open recovery journal");
        let bytes = if torn {
            &physical.bytes[..physical.bytes.len() / 2]
        } else {
            physical.bytes.as_slice()
        };
        write_all_at(&mut file, bytes, physical.position).expect("write physical frame");
        file.sync_data().expect("sync recovery journal");
    }

    // req: REC-006, STO-031
    #[test]
    fn sealed_full_reader_refuses_footer_tail_beyond_index_limit() {
        let database_path = TestPath::new("sealed-footer-allocation-bound");
        let database_id = database_id(87);
        let active = journal_path(&database_path.0);
        reset_journal(
            &active,
            &JournalFileHeader::new(database_id, None, [0; HASH_BYTES]),
        )
        .expect("empty journal");
        std::fs::rename(&active, sealing_journal_path(&database_path.0)).expect("sealing journal");
        let sealed = seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
            .expect("seal empty journal")
            .expect("sealed path");
        assert!(read_sealed_extent_with_media(&RealJournalMedia, &sealed, database_id).is_ok());
        assert!(read_sealed_index_with_media(&RealJournalMedia, &sealed, database_id).is_ok());
        // A sealed extent now holds every frame since its rotation, so the
        // reader's bound is the per-extent footer entry ceiling (ADR-0417
        // decision 3), not one checkpoint's suffix.
        let maximum = SealedExtentFooter::encoded_len(MAX_SEALED_FOOTER_ENTRIES)
            .and_then(|bytes| align_up(bytes, EXTENT_FRAME_ALIGNMENT))
            .expect("bounded footer ceiling");
        let oversized = EXTENT_DATA_OFFSET + maximum + EXTENT_FRAME_ALIGNMENT;
        assert!(oversized < extent_file_bytes(LEGACY_EXTENT_DATA_BYTES));
        let file = OpenOptions::new()
            .write(true)
            .open(&sealed)
            .expect("owned sealed file");
        file.set_len(oversized as u64)
            .expect("append bounded zero padding");
        file.sync_all().expect("sync test corruption");
        assert!(matches!(
            read_sealed_index_with_media(&RealJournalMedia, &sealed, database_id),
            Err(JournalIoError::Corrupt)
        ));
        assert!(
            matches!(
                read_sealed_extent_with_media(&RealJournalMedia, &sealed, database_id),
                Err(JournalIoError::Corrupt)
            ),
            "full reader must refuse an oversized footer before allocation"
        );
        assert_eq!(
            std::fs::metadata(&sealed).expect("preserved source").len(),
            oversized as u64
        );
    }

    #[test]
    fn frame_round_trips_and_hash_binds_every_byte() {
        let frame = sample_frame();
        let encoded = frame.encode().expect("encode");
        let (decoded, hash) = JournalFrame::decode(encoded.as_bytes()).expect("decode");
        assert_eq!(decoded, frame);
        assert_eq!(hash, encoded.frame_hash());

        let mut substituted = encoded.as_bytes().to_vec();
        substituted[FRAME_HEADER_BYTES + MUTATION_HEADER_BYTES] ^= 1;
        assert_eq!(
            JournalFrame::decode(&substituted),
            Err(JournalCodecError::Checksum)
        );
    }

    #[test]
    fn buffered_writer_is_byte_identical_to_the_closed_frame_encoder() {
        let frame = sample_frame();
        let expected = frame.encode().expect("closed encoder");
        let mut mutations = JournalMutationBuffer::default();
        mutations
            .extend(sample_frame().mutations)
            .expect("buffer mutations");
        let actual = JournalFrame::encode_buffered_command(
            database_id(3),
            Some(sequence(7)),
            Some(sequence(9)),
            None,
            None,
            2,
            [0x44; HASH_BYTES],
            mutations,
            None,
        )
        .expect("buffered encoder");
        assert_eq!(actual.as_bytes(), expected.as_bytes());
        assert_eq!(actual.frame_hash(), expected.frame_hash());
    }

    #[test]
    fn typed_command_segment_append_preserves_mutation_bytes_and_proven_counts() {
        let key = vec![0x31, 0x32];
        let value = vec![0x41, 0x42, 0x43];

        let mut ordinary = JournalMutationBuffer::default();
        ordinary
            .extend([
                JournalMutation::put(JournalTable::Commits, key.clone(), value.clone())
                    .expect("ordinary commit put"),
            ])
            .expect("buffer ordinary put");

        let mut typed = JournalMutationBuffer::default();
        let raw_envelope_bytes = value.len();
        typed
            .push_command_segment(key, value, 2, raw_envelope_bytes)
            .expect("buffer typed segment put");

        assert_eq!(typed.bytes, ordinary.bytes);
        assert_eq!(typed.mutation_count, ordinary.mutation_count);
        assert_eq!(typed.logical_command_put_count, 2);
        assert_eq!(typed.command_audit_count, 4);
    }

    #[test]
    fn typed_command_segment_carries_exact_raw_equivalent_frame_charge() {
        let key = vec![0x31, 0x32];
        let value = vec![0x41, 0x42, 0x43];
        let selected = value.len();
        let raw = selected + 101;
        let mut buffer = JournalMutationBuffer::default();
        buffer
            .push_command_segment(key, value, 2, raw)
            .expect("buffer compact segment");
        let frame = JournalFrame::encode_buffered_command(
            database_id(4),
            None,
            Some(sequence(2)),
            None,
            AdministrationSequence::new(4),
            2,
            [0x22; HASH_BYTES],
            buffer,
            None,
        )
        .expect("encode compact frame");
        assert_eq!(frame.selected_command_segment_bytes(), selected);
        assert_eq!(frame.raw_command_segment_bytes(), raw);
        assert_eq!(
            frame.raw_equivalent_frame_bytes(),
            frame.as_bytes().len() + raw - selected
        );
    }

    // req: REC-001, REC-006, REC-007
    #[test]
    fn historical_locator_frame_tags_remain_byte_exact_across_supported_versions() {
        // These are frozen historical tags, not a new writer configuration.
        // Build independently of the retired variants so this test also
        // compiles against the decoder that accidentally removed them.
        for version in [
            FRAME_VERSION_V2,
            FRAME_VERSION_V3,
            FRAME_VERSION_V4,
            FRAME_VERSION_V5,
        ] {
            for historical_tag in [18_u8, 19, 20] {
                let encoded = sample_frame().encode_as(version).unwrap();
                let mut bytes = encoded.as_bytes().to_vec();
                let header = if version == FRAME_VERSION_V2 {
                    FRAME_HEADER_BYTES_V2
                } else {
                    FRAME_HEADER_BYTES
                };
                bytes[header] = historical_tag;
                let footer = bytes.len() - FRAME_FOOTER_BYTES;
                let hash = digest(&bytes[..footer]);
                bytes[footer + 16..].copy_from_slice(&hash);
                let (frame, actual_hash) = JournalFrame::decode(&bytes)
                    .expect("already acknowledged locator-bearing frames remain supported");
                assert_eq!(frame.mutations()[0].table() as u8, historical_tag);
                assert_eq!(actual_hash, hash);
                assert_eq!(frame.encode().unwrap().as_bytes(), bytes);
                let mutations = frame
                    .mutations()
                    .iter()
                    .map(JournalMutation::composite)
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                assert_eq!(mutations.len(), frame.mutations().len());
                assert_eq!(mutations[0].key(), frame.mutations()[0].key());
                assert_eq!(mutations[0].value(), frame.mutations()[0].value());
                // Unknown tags and corruption retain their existing refusals.
                bytes[header] = 0xff;
                let hash = digest(&bytes[..footer]);
                bytes[footer + 16..].copy_from_slice(&hash);
                assert_eq!(
                    JournalFrame::decode(&bytes),
                    Err(JournalCodecError::UnknownTable)
                );
            }
        }
    }

    #[test]
    fn frame_rejects_torn_tail_unknown_table_and_sequence_mismatch() {
        let frame = sample_frame();
        let encoded = frame.encode().expect("encode");
        assert_eq!(
            JournalFrame::decode(&encoded.as_bytes()[..encoded.as_bytes().len() - 1]),
            Err(JournalCodecError::Truncated)
        );

        let mut unknown = encoded.as_bytes().to_vec();
        unknown[FRAME_HEADER_BYTES] = 0xff;
        let footer = unknown.len() - FRAME_FOOTER_BYTES;
        let hash = digest(&unknown[..footer]);
        unknown[footer + 16..].copy_from_slice(&hash);
        assert_eq!(
            JournalFrame::decode(&unknown),
            Err(JournalCodecError::UnknownTable)
        );

        assert_eq!(
            JournalFrame::new(
                database_id(3),
                sequence(8),
                sequence(10),
                2,
                [0; 32],
                vec![
                    JournalMutation::delete_matching(JournalTable::Entities, vec![1], &[9],)
                        .expect("delete")
                ],
            ),
            Err(JournalCodecError::InvalidValue)
        );
    }

    #[test]
    fn journal_bounds_keep_one_frame_and_unpublished_prefix_independent() {
        assert_eq!(MAX_JOURNAL_TRANSITIONS, 256);
        assert_eq!(MAX_JOURNAL_FRAME_BYTES, 16 * 1024 * 1024);
        assert_eq!(MAX_JOURNAL_SUFFIX_TRANSITIONS, 65_536);
        assert_eq!(MAX_JOURNAL_SUFFIX_BYTES, 256 * 1024 * 1024);
        assert_eq!(PRODUCTION_EXTENT_DATA_BYTES, 320 * 1024 * 1024);
        assert_eq!(LEGACY_EXTENT_DATA_BYTES, 40 * 1024 * 1024);
        assert_eq!(EXTENT_DATA_BYTES, LEGACY_EXTENT_DATA_BYTES, "test builds");
        let maximum_physical_frame =
            extent_frame_bytes(MAX_JOURNAL_FRAME_BYTES).expect("maximum frame fits extent");
        assert!(maximum_physical_frame > MAX_JOURNAL_FRAME_BYTES);
        assert!(maximum_physical_frame < LEGACY_EXTENT_DATA_BYTES);
        // Decision 7's extent holds its 256 MiB suffix ceiling plus one maximum
        // padded frame, so a full suffix never forces an early checkpoint.
        assert!(MAX_JOURNAL_SUFFIX_BYTES + maximum_physical_frame <= PRODUCTION_EXTENT_DATA_BYTES);
    }

    #[test]
    fn lane_groups_ready_frames_behind_fewer_durable_flushes() {
        let path = TestPath::new("grouped");
        let database_id = database_id(9);
        let header = JournalFileHeader::new(database_id, None, [0; 32]);
        let lane = JournalLane::open(&path.0, &header).expect("open lane");
        let mut receipts = Vec::new();
        let mut previous_hash = [0; 32];
        for ordinal in 1..=100_u64 {
            let frame = JournalFrame::new(
                database_id,
                sequence(ordinal),
                sequence(ordinal),
                1,
                previous_hash,
                vec![
                    JournalMutation::put(
                        JournalTable::Commits,
                        ordinal.to_be_bytes().to_vec(),
                        vec![0x55; 512],
                    )
                    .expect("mutation"),
                ],
            )
            .expect("frame")
            .encode()
            .expect("encode frame");
            previous_hash = frame.frame_hash();
            receipts.push(lane.submit(frame).expect("submit frame"));
        }
        for (index, receipt) in receipts.into_iter().enumerate() {
            assert_eq!(
                receipt.wait().expect("durable frame").covered_sequence,
                Some(sequence(u64::try_from(index + 1).expect("bounded index")))
            );
        }
        assert!(lane.durable_flushes() < 100);
    }

    #[test]
    fn cloned_receipts_observe_one_idempotent_durability_result() {
        let path = TestPath::new("shared-receipt");
        let database_id = database_id(10);
        let header = JournalFileHeader::new(database_id, None, [0; 32]);
        let lane = JournalLane::open(&path.0, &header).expect("open lane");
        let frame = JournalFrame::new(
            database_id,
            sequence(1),
            sequence(1),
            1,
            [0; 32],
            vec![JournalMutation::put(JournalTable::Commits, vec![1], vec![2]).expect("put")],
        )
        .expect("frame")
        .encode()
        .expect("encode");
        let first = lane.submit(frame).expect("submit");
        let second = first.clone();

        let expected = first.wait().expect("first receipt");
        assert_eq!(second.wait(), Ok(expected));
        assert_eq!(first.try_wait(), Ok(Some(expected)));
    }

    #[test]
    fn lane_rejects_a_cross_database_existing_header() {
        let path = TestPath::new("cross-database");
        let first = JournalFileHeader::new(database_id(1), None, [0; 32]);
        drop(JournalLane::open(&path.0, &first).expect("open first lane"));
        let second = JournalFileHeader::new(database_id(2), None, [0; 32]);
        assert!(matches!(
            JournalLane::open(&path.0, &second),
            Err(JournalIoError::Corrupt)
        ));
    }

    #[test]
    fn extent_header_recycle_advances_generation_without_zeroing_stale_frames() {
        let path = TestPath::new("extent-recycle");
        let database_id = database_id(21);
        let header = JournalFileHeader::new(database_id, None, [0; 32]);
        initialize_or_validate_file(&path.0, &header).expect("initialize extent");
        let frame = JournalFrame::new(
            database_id,
            sequence(1),
            sequence(1),
            1,
            [0; 32],
            vec![JournalMutation::put(JournalTable::Commits, vec![1], vec![2]).expect("put")],
        )
        .expect("frame")
        .encode()
        .expect("encode");
        write_physical_frame(&path.0, &frame, false);
        let before = inspect_extent(&path.0).expect("inspect first generation");
        assert_eq!(before.header.generation, 1);
        assert!(before.next_position > EXTENT_DATA_OFFSET);

        reset_journal(&path.0, &header).expect("recycle extent");
        let after = inspect_extent(&path.0).expect("inspect recycled generation");
        assert_eq!(after.header.generation, 2);
        assert_eq!(after.header.slot, 1);
        assert_eq!(after.next_position, EXTENT_DATA_OFFSET);
        let (_, tail) = scan_journal(&path.0, database_id, |_| Ok(()))
            .expect("scan recycled extent")
            .expect("extent exists");
        assert_eq!(tail.transition_count, 0);
        assert!(!tail.incomplete_tail);
    }

    #[test]
    fn recreated_spare_generation_stays_ahead_of_recovered_active_extent() {
        let active = TestPath::new("active-generation-predecessor");
        let spare = TestPath::new("recreated-spare-generation");
        let header = JournalFileHeader::new(database_id(44), None, [0; HASH_BYTES]);
        initialize_or_validate_file(&active.0, &header).expect("initialize active extent");
        for _ in 0..32 {
            reset_journal(&active.0, &header).expect("advance active generation");
        }
        let active_generation = inspect_extent(&active.0)
            .expect("inspect active generation")
            .header
            .generation;

        reset_journal_after_with_media(&RealJournalMedia, &spare.0, &header, &active.0)
            .expect("recreate spare after active generation");
        let first_spare_generation = inspect_extent(&spare.0)
            .expect("inspect recreated spare")
            .header
            .generation;
        assert!(first_spare_generation > active_generation);

        reset_journal_after_with_media(&RealJournalMedia, &spare.0, &header, &active.0)
            .expect("prepare existing spare again");
        let second_spare_generation = inspect_extent(&spare.0)
            .expect("inspect advanced spare")
            .header
            .generation;
        assert!(second_spare_generation > first_spare_generation);
    }

    #[test]
    fn shorter_recycled_suffix_writes_a_zero_tail_over_stale_frame_interior() {
        let path = TestPath::new("shorter-recycled-suffix");
        let database_id = database_id(24);
        let header = JournalFileHeader::new(database_id, None, [0; 32]);
        initialize_or_validate_file(&path.0, &header).expect("initialize extent");
        let stale = JournalFrame::new(
            database_id,
            sequence(1),
            sequence(1),
            1,
            [0; 32],
            vec![
                JournalMutation::put(JournalTable::Commits, vec![1], vec![7; 12_000])
                    .expect("stale put"),
            ],
        )
        .expect("stale frame")
        .encode()
        .expect("encode stale");
        write_physical_frame(&path.0, &stale, false);
        reset_journal(&path.0, &header).expect("recycle extent");

        let current = JournalFrame::new(
            database_id,
            sequence(1),
            sequence(1),
            1,
            [0; 32],
            vec![JournalMutation::put(JournalTable::Commits, vec![2], vec![8]).expect("put")],
        )
        .expect("current frame")
        .encode()
        .expect("encode current");
        {
            let lane = JournalLane::open(&path.0, &header).expect("open recycled lane");
            lane.submit(current)
                .expect("submit current")
                .wait()
                .expect("fence current");
        }

        let mut visited = 0;
        let (_, tail) = scan_journal(&path.0, database_id, |_| {
            visited += 1;
            Ok(())
        })
        .expect("scan current suffix")
        .expect("extent exists");
        assert_eq!(visited, 1);
        assert_eq!(tail.transition_count, 1);
        assert!(!tail.incomplete_tail);
    }

    #[test]
    fn current_generation_overwrite_cannot_join_stale_residue() {
        let path = TestPath::new("stale-residue");
        let database_id = database_id(22);
        let header = JournalFileHeader::new(database_id, None, [0; 32]);
        initialize_or_validate_file(&path.0, &header).expect("initialize extent");
        let stale = JournalFrame::new(
            database_id,
            sequence(1),
            sequence(1),
            1,
            [0; 32],
            vec![
                JournalMutation::put(JournalTable::Commits, vec![1], vec![7; 12_000])
                    .expect("stale put"),
            ],
        )
        .expect("stale frame")
        .encode()
        .expect("encode stale");
        write_physical_frame(&path.0, &stale, false);
        reset_journal(&path.0, &header).expect("recycle extent");

        let current = JournalFrame::new(
            database_id,
            sequence(1),
            sequence(1),
            1,
            [0; 32],
            vec![JournalMutation::put(JournalTable::Commits, vec![2], vec![8]).expect("put")],
        )
        .expect("current frame")
        .encode()
        .expect("encode current");
        write_physical_frame(&path.0, &current, true);

        let mut visited = 0;
        let (_, tail) = scan_journal(&path.0, database_id, |_| {
            visited += 1;
            Ok(())
        })
        .expect("scan torn current frame")
        .expect("extent exists");
        assert_eq!(visited, 0);
        assert_eq!(tail.transition_count, 0);
        assert!(tail.incomplete_tail);
    }

    // req: REC-005
    #[test]
    fn a_capacity_change_retires_an_extent_that_retains_frames_instead_of_replacing_it() {
        let database_path = TestPath::new("capacity-retained");
        let database_id = database_id(32);
        let (first, second) = sealing_extent(&database_path.0, database_id);
        let active = journal_path(&database_path.0);
        let sealing = sealing_journal_path(&database_path.0);
        std::fs::rename(&sealing, &active).expect("back to the active name");
        let (_, tail) = scan_journal(&active, database_id, |_| Ok(()))
            .expect("scan")
            .expect("extent exists");
        let anchored = JournalFileHeader::with_frontiers(
            database_id,
            tail.last_sequence,
            tail.last_administration_sequence,
            tail.last_hash,
        );
        advance_journal_anchor_with_media(&RealJournalMedia, &active, &anchored)
            .expect("materialized frames stay behind the anchor");
        let generation = inspect_extent(&active).expect("active").header.generation;

        normalize_active_capacity_to(
            &RealJournalMedia,
            &database_path.0,
            database_id,
            PRODUCTION_EXTENT_DATA_BYTES,
        )
        .expect("retire the retained extent");
        let retired = inspect_extent(&sealing).expect("retired extent");
        assert_eq!(retired.header.generation, generation);
        let successor = inspect_extent(&active).expect("successor");
        assert_eq!(successor.header.generation, generation + 1);
        assert_eq!(successor.header.logical, anchored, "the chain continues");
        assert_eq!(successor.next_position, EXTENT_DATA_OFFSET);

        // History stubs naming the retired frames still resolve, before and
        // after the retired extent is sealed.
        let placement =
            frame_placement_after(frame_physical_bytes(&first), &second).expect("placement");
        for _ in 0..2 {
            let frame = read_retained_frame_with_media(
                &RealJournalMedia,
                &database_path.0,
                database_id,
                placement,
                generation,
            )
            .expect("retained frame");
            assert_eq!(frame.covered_sequence(), Some(sequence(2)));
            seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id).expect("seal");
        }
        assert!(sealed_journal_path(&database_path.0, generation).exists());
    }

    // req: REC-005
    #[test]
    fn a_renewed_extent_rises_above_every_retained_generation_and_keeps_its_anchor() {
        let database_path = TestPath::new("renew-above");
        let database_id = database_id(35);
        let _ = sealing_extent(&database_path.0, database_id);
        let active = journal_path(&database_path.0);
        std::fs::rename(sealing_journal_path(&database_path.0), &active).expect("activate");
        let (_, tail) = scan_journal(&active, database_id, |_| Ok(()))
            .expect("scan")
            .expect("extent exists");
        let anchored = JournalFileHeader::with_frontiers(
            database_id,
            tail.last_sequence,
            tail.last_administration_sequence,
            tail.last_hash,
        );
        advance_journal_anchor_with_media(&RealJournalMedia, &active, &anchored).expect("anchor");
        let before = inspect_extent(&active).expect("before");

        renew_extent_above_with_media(&RealJournalMedia, &active, 0).expect("already above");
        assert_eq!(inspect_extent(&active).expect("unchanged"), before);

        let floor = before.header.generation + 5;
        renew_extent_above_with_media(&RealJournalMedia, &active, floor).expect("renew");
        let renewed = inspect_extent(&active).expect("renewed");
        assert_eq!(renewed.header.generation, floor + 1);
        assert_eq!(renewed.header.logical, anchored, "the chain continues");
        assert_eq!(
            renewed.next_position, EXTENT_DATA_OFFSET,
            "no retained prefix"
        );
        assert_eq!(
            extent_generation_with_media(&RealJournalMedia, &active).expect("generation"),
            Some(floor + 1)
        );
    }

    // req: REC-005
    #[test]
    fn a_missing_active_extent_is_recreated_after_the_extent_waiting_to_seal() {
        let database_path = TestPath::new("missing-active");
        let database_id = database_id(33);
        let _ = sealing_extent(&database_path.0, database_id);
        let sealing = sealing_journal_path(&database_path.0);
        let predecessor = inspect_extent(&sealing).expect("sealing extent");
        let active = journal_path(&database_path.0);
        assert!(!active.exists());

        recreate_missing_active_with_media(&RealJournalMedia, &database_path.0)
            .expect("recreate the active extent");
        let recreated = inspect_extent(&active).expect("recreated");
        assert_eq!(
            recreated.header.generation,
            predecessor.header.generation + 1,
            "never a generation a retained extent can hold"
        );
        assert_eq!(recreated.header.logical, predecessor.header.logical);
        recreate_missing_active_with_media(&RealJournalMedia, &database_path.0)
            .expect("an existing active extent is left alone");
        assert_eq!(inspect_extent(&active).expect("unchanged"), recreated);
    }

    // req: REC-005
    #[test]
    fn a_legacy_capacity_extent_is_replaced_at_the_configured_capacity_only_when_empty() {
        let path = TestPath::new("capacity-empty");
        let database_id = database_id(31);
        let header = JournalFileHeader::new(database_id, Some(sequence(9)), [0x31; 32]);
        initialize_or_validate_file(&path.0, &header).expect("initialize legacy extent");
        assert_eq!(
            inspect_extent(&path.0).expect("legacy").header.data_bytes,
            LEGACY_EXTENT_DATA_BYTES
        );

        assert!(
            normalize_extent_capacity_to(&RealJournalMedia, &path.0, PRODUCTION_EXTENT_DATA_BYTES)
                .expect("replace empty legacy extent")
        );
        let replaced = inspect_extent(&path.0).expect("replaced extent");
        assert_eq!(replaced.header.data_bytes, PRODUCTION_EXTENT_DATA_BYTES);
        assert_eq!(replaced.header.generation, 2);
        assert_eq!(
            replaced.header.logical, header,
            "the checkpoint anchor carries over"
        );
        assert_eq!(replaced.next_position, EXTENT_DATA_OFFSET);
        assert_eq!(
            usize::try_from(std::fs::metadata(&path.0).expect("metadata").len())
                .expect("bounded file length"),
            extent_file_bytes(PRODUCTION_EXTENT_DATA_BYTES)
        );
        assert!(
            !normalize_extent_capacity_to(&RealJournalMedia, &path.0, PRODUCTION_EXTENT_DATA_BYTES)
                .expect("already configured"),
            "an extent at the configured capacity is left alone"
        );

        let nonempty = TestPath::new("capacity-nonempty");
        let header = JournalFileHeader::new(database_id, None, [0; 32]);
        initialize_or_validate_file(&nonempty.0, &header).expect("initialize legacy extent");
        let frame = JournalFrame::new(
            database_id,
            sequence(1),
            sequence(1),
            1,
            [0; 32],
            vec![JournalMutation::put(JournalTable::Commits, vec![1], vec![7]).expect("put")],
        )
        .expect("frame")
        .encode()
        .expect("encode");
        write_physical_frame(&nonempty.0, &frame, false);
        assert_eq!(
            normalize_extent_capacity_to(
                &RealJournalMedia,
                &nonempty.0,
                PRODUCTION_EXTENT_DATA_BYTES
            ),
            Err(JournalIoError::Corrupt),
            "a suffix that recovery has not re-anchored is never dropped"
        );
        assert_eq!(
            inspect_extent(&nonempty.0)
                .expect("unchanged")
                .header
                .data_bytes,
            LEGACY_EXTENT_DATA_BYTES
        );
    }

    // req: REC-005
    #[test]
    fn an_extent_header_with_an_unknown_capacity_is_refused() {
        let path = TestPath::new("capacity-unknown");
        let header = JournalFileHeader::new(database_id(32), None, [0; 32]);
        let state = initialize_or_validate_file(&path.0, &header).expect("initialize extent");
        let mut bytes = state.header.encode();
        bytes[96..104].copy_from_slice(&(48_u64 * 1024 * 1024).to_be_bytes());
        let checksum = digest(&bytes[..EXTENT_HEADER_CHECKSUM_OFFSET]);
        bytes[EXTENT_HEADER_CHECKSUM_OFFSET..].copy_from_slice(&checksum);
        assert_eq!(
            ExtentHeader::decode(&bytes, 0),
            Err(JournalCodecError::UnknownVersion)
        );
    }

    fn sample_changelog_binding() -> FrameChangelogBinding {
        FrameChangelogBinding {
            history_incarnation: 7,
            predecessor: riffdb_storage_api::ChangelogTransactionSequence::new(41),
            sequence: riffdb_storage_api::ChangelogTransactionSequence::new(42).expect("nonzero"),
            prior_history_hash: [0x5a; HASH_BYTES],
            catalog_digest: [0xc3; HASH_BYTES],
        }
    }

    // req: REC-005
    #[test]
    fn a_version_3_frame_round_trips_its_changelog_binding_and_version_2_carries_none() {
        let binding = sample_changelog_binding();
        let frame = sample_frame().with_changelog(Some(binding));
        let encoded = frame.encode().expect("encode v3");
        assert_eq!(
            read_u16(encoded.as_bytes(), 8).expect("version"),
            FORMAT_VERSION
        );
        let (decoded, hash) = JournalFrame::decode(encoded.as_bytes()).expect("decode v3");
        assert_eq!(hash, encoded.frame_hash());
        assert_eq!(decoded.changelog(), Some(&binding));
        assert_eq!(decoded, frame);

        let unbound = sample_frame();
        let (decoded, _) = JournalFrame::decode(unbound.encode().expect("encode").as_bytes())
            .expect("decode unbound v3");
        assert_eq!(decoded.changelog(), None);
        let legacy = unbound.encode_version_2().expect("encode v2");
        assert_eq!(
            legacy.as_bytes().len() + FRAME_BINDING_BYTES,
            unbound.encode().expect("encode").as_bytes().len()
        );
        let (decoded, _) = JournalFrame::decode(legacy.as_bytes()).expect("decode v2");
        assert_eq!(decoded.changelog(), None);
        assert_eq!(
            decoded,
            JournalFrame {
                format_version: FRAME_VERSION_V2,
                ..unbound
            }
        );
    }

    fn hex_bytes(text: &str) -> Vec<u8> {
        let text = text.trim();
        (0..text.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&text[index..index + 2], 16).expect("hex fixture"))
            .collect()
    }

    fn lower_hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    // req: STO-030, STO-032, REC-005
    #[test]
    fn retention_frame_version_preserves_frozen_prior_readers() {
        assert_eq!(
            FRAME_VERSION_V4, 4,
            "the frozen pruning format remains distinct"
        );
        for fixture in [
            include_str!("../../../fixtures/compatibility/journal-frame-v2.hex"),
            include_str!("../../../fixtures/compatibility/journal-frame-v3.hex"),
        ] {
            let bytes = hex_bytes(fixture);
            let (decoded, hash) =
                JournalFrame::decode(&bytes).expect("frozen prior frame remains readable");
            let round_trip = decoded.encode().expect("preserve original version");
            assert_eq!(round_trip.as_bytes(), bytes);
            assert_eq!(round_trip.frame_hash(), hash);
        }
    }

    // req: REC-005
    #[test]
    fn journal_frame_encodings_match_their_compatibility_fixtures() {
        let v2 = include_str!("../../../fixtures/compatibility/journal-frame-v2.hex");
        let v3 = include_str!("../../../fixtures/compatibility/journal-frame-v3.hex");
        let unbound = sample_frame();
        let bound = sample_frame().with_changelog(Some(sample_changelog_binding()));
        let encoded_v2 = unbound.encode_version_2().expect("encode v2");
        let encoded_v3 = bound.encode_as(FRAME_VERSION_V3).expect("encode v3");
        if std::env::var_os("RIFFDB_REGENERATE_JOURNAL_FRAME_FIXTURES").is_some() {
            let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/compatibility");
            std::fs::write(
                root.join("journal-frame-v2.hex"),
                lower_hex(encoded_v2.as_bytes()) + "\n",
            )
            .expect("write v2 fixture");
            std::fs::write(
                root.join("journal-frame-v3.hex"),
                lower_hex(encoded_v3.as_bytes()) + "\n",
            )
            .expect("write v3 fixture");
            return;
        }
        assert_eq!(lower_hex(encoded_v2.as_bytes()), v2.trim());
        assert_eq!(lower_hex(encoded_v3.as_bytes()), v3.trim());
        assert_eq!(
            JournalFrame::decode(&hex_bytes(v2)).expect("decode v2").0,
            JournalFrame {
                format_version: FRAME_VERSION_V2,
                ..unbound
            }
        );
        let (decoded, _) = JournalFrame::decode(&hex_bytes(v3)).expect("decode v3");
        assert_eq!(
            decoded,
            JournalFrame {
                format_version: FRAME_VERSION_V3,
                ..bound
            }
        );
        assert_eq!(decoded.changelog(), Some(&sample_changelog_binding()));
    }

    fn sample_extent_header(version: u16) -> [u8; EXTENT_HEADER_SLOT_BYTES] {
        let logical = JournalFileHeader::new(database_id(33), Some(sequence(9)), [0x33; 32]);
        let header = ExtentHeader::initial(logical.clone());
        if version == EXTENT_HEADER_VERSION_V3 {
            let mut bytes = header.encode();
            bytes[8..10].copy_from_slice(&EXTENT_HEADER_VERSION_V3.to_be_bytes());
            bytes[104..120].fill(0);
            let checksum = digest(&bytes[..EXTENT_HEADER_CHECKSUM_OFFSET]);
            bytes[EXTENT_HEADER_CHECKSUM_OFFSET..].copy_from_slice(&checksum);
            return bytes;
        }
        header
            .anchored(logical, EXTENT_DATA_OFFSET + 3 * EXTENT_FRAME_ALIGNMENT)
            .expect("anchored header")
            .encode()
    }

    // req: STO-032, REC-001
    #[test]
    fn a_sealed_footer_at_the_maximum_entry_count_fits_its_compiled_bounds() {
        // Every frame of a full Standard extent starts below the rotation
        // threshold, one per 4 KiB alignment unit at most.
        let standard = (PRODUCTION_EXTENT_DATA_BYTES - MAX_JOURNAL_FRAME_BYTES)
            .div_ceil(EXTENT_FRAME_ALIGNMENT);
        assert!(standard <= MAX_SEALED_FOOTER_ENTRIES);
        let compact = JournalExtentProfile::Compact
            .rotation_threshold_bytes()
            .unwrap();
        assert!(compact.div_ceil(EXTENT_FRAME_ALIGNMENT) <= MAX_SEALED_FOOTER_ENTRIES);
        // The largest footer passes the reader's preflight bound, and an
        // aligned footer one entry larger does not.
        let largest = align_up(
            SealedExtentFooter::encoded_len(MAX_SEALED_FOOTER_ENTRIES).unwrap(),
            EXTENT_FRAME_ALIGNMENT,
        )
        .unwrap();
        let anchor = EXTENT_FRAME_ALIGNMENT * MAX_SEALED_FOOTER_ENTRIES;
        assert_eq!(
            bounded_sealed_footer_bytes(anchor + largest, anchor).unwrap(),
            largest
        );
        let beyond = largest + 1;
        assert!(bounded_sealed_footer_bytes(anchor + beyond, anchor).is_err());
        let first = recovery_frame(database_id(40));
        let footer = SealedExtentFooter {
            generation: 7,
            origin: (None, None, [0; HASH_BYTES]),
            entries: vec![
                SealedFrameEntry::from_frame(
                    &first,
                    FramePlacement {
                        position: EXTENT_DATA_OFFSET,
                        padded_len: EXTENT_FRAME_ALIGNMENT,
                        frame_hash: [0x31; HASH_BYTES],
                    },
                );
                MAX_SEALED_FOOTER_ENTRIES
            ],
        };
        let encoded = footer.encode().unwrap();
        assert_eq!(encoded.len(), largest);
        // The seal walk holds its index and the encoding at once: under
        // 32 MiB for the largest footer.
        let seal_memory =
            MAX_SEALED_FOOTER_ENTRIES * std::mem::size_of::<SealedFrameEntry>() + encoded.len();
        assert!(seal_memory < 32 * 1024 * 1024, "{seal_memory}");
    }

    // req: REC-005
    #[test]
    fn sealed_footer_encoding_matches_its_compatibility_fixture() {
        let fixture = include_str!("../../../fixtures/compatibility/journal-sealed-footer-v1.hex");
        let first =
            recovery_frame(database_id(40)).with_changelog(Some(sample_changelog_binding()));
        let second = recovery_frame(database_id(40));
        let footer = SealedExtentFooter {
            generation: 7,
            origin: (None, None, [0; HASH_BYTES]),
            entries: vec![
                SealedFrameEntry::from_frame(
                    &first,
                    FramePlacement {
                        position: EXTENT_DATA_OFFSET,
                        padded_len: EXTENT_FRAME_ALIGNMENT,
                        frame_hash: [0x31; HASH_BYTES],
                    },
                ),
                SealedFrameEntry::from_frame(
                    &second,
                    FramePlacement {
                        position: EXTENT_DATA_OFFSET + EXTENT_FRAME_ALIGNMENT,
                        padded_len: 2 * EXTENT_FRAME_ALIGNMENT,
                        frame_hash: [0x32; HASH_BYTES],
                    },
                ),
            ],
        };
        let encoded = footer.encode().expect("encode footer");
        if std::env::var_os("RIFFDB_REGENERATE_JOURNAL_FRAME_FIXTURES").is_some() {
            let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/compatibility");
            std::fs::write(
                root.join("journal-sealed-footer-v1.hex"),
                lower_hex(&encoded) + "\n",
            )
            .expect("write sealed footer fixture");
            return;
        }
        assert_eq!(lower_hex(&encoded), fixture.trim());
        assert_eq!(
            SealedExtentFooter::decode(&hex_bytes(fixture)).expect("decode fixture"),
            footer
        );
    }

    // req: REC-005
    #[test]
    fn extent_header_encodings_match_their_compatibility_fixtures() {
        let v3 = include_str!("../../../fixtures/compatibility/journal-extent-header-v3.hex");
        let v4 = include_str!("../../../fixtures/compatibility/journal-extent-header-v4.hex");
        let encoded_v3 = sample_extent_header(EXTENT_HEADER_VERSION_V3);
        let encoded_v4 = sample_extent_header(EXTENT_FORMAT_VERSION);
        if std::env::var_os("RIFFDB_REGENERATE_JOURNAL_FRAME_FIXTURES").is_some() {
            let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/compatibility");
            std::fs::write(
                root.join("journal-extent-header-v3.hex"),
                lower_hex(&encoded_v3) + "\n",
            )
            .expect("write v3 header fixture");
            std::fs::write(
                root.join("journal-extent-header-v4.hex"),
                lower_hex(&encoded_v4) + "\n",
            )
            .expect("write v4 header fixture");
            return;
        }
        assert_eq!(lower_hex(&encoded_v3), v3.trim());
        assert_eq!(lower_hex(&encoded_v4), v4.trim());
        let legacy = ExtentHeader::decode(&hex_bytes(v3), 0).expect("decode v3 header");
        assert_eq!(
            (legacy.revision, legacy.anchor_position),
            (0, EXTENT_DATA_OFFSET)
        );
        let current = ExtentHeader::decode(&hex_bytes(v4), 1).expect("decode v4 header");
        assert_eq!(
            (current.revision, current.anchor_position),
            (1, EXTENT_DATA_OFFSET + 3 * EXTENT_FRAME_ALIGNMENT)
        );
        assert_eq!(current.generation, legacy.generation);
        assert_eq!(current.logical, legacy.logical);
    }

    // req: REC-005
    #[test]
    fn a_non_canonical_changelog_binding_block_is_refused() {
        let mut valid = FrameChangelogBinding::encode(Some(&sample_changelog_binding()));
        assert!(
            FrameChangelogBinding::decode(&valid)
                .expect("valid")
                .is_some()
        );
        let mutations: [fn(&mut [u8; FRAME_BINDING_BYTES]); 5] = [
            |bytes| bytes[0] = 2,
            |bytes| bytes[3] = 1,
            |bytes| bytes[24..32].copy_from_slice(&0_u64.to_be_bytes()),
            |bytes| bytes[24..32].copy_from_slice(&43_u64.to_be_bytes()),
            |bytes| bytes[8..16].copy_from_slice(&0_u64.to_be_bytes()),
        ];
        for mutate in mutations {
            let mut bytes = valid;
            mutate(&mut bytes);
            assert_eq!(
                FrameChangelogBinding::decode(&bytes),
                Err(JournalCodecError::InvalidValue)
            );
        }
        valid = [0; FRAME_BINDING_BYTES];
        valid[40] = 1;
        assert_eq!(
            FrameChangelogBinding::decode(&valid),
            Err(JournalCodecError::InvalidValue),
            "an absent binding is all zero"
        );
    }

    #[test]
    fn torn_inactive_header_falls_back_to_the_complete_generation() {
        let path = TestPath::new("torn-recycle-header");
        let database_id = database_id(23);
        let header = JournalFileHeader::new(database_id, None, [0; 32]);
        let state = initialize_or_validate_file(&path.0, &header).expect("initialize extent");
        let successor = state
            .header
            .successor(header.clone())
            .expect("successor header")
            .encode();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path.0)
            .expect("open extent");
        write_all_at(
            &mut file,
            &successor[..successor.len() / 2],
            EXTENT_HEADER_SLOT_BYTES,
        )
        .expect("write torn inactive header");
        file.sync_data().expect("sync torn header");
        let selected = inspect_extent(&path.0).expect("select complete header");
        assert_eq!(selected.header.generation, 1);
        assert_eq!(selected.header.slot, 0);
    }

    #[test]
    fn legacy_journal_is_refused_empty_or_not_and_never_migrated() {
        let empty = TestPath::new("legacy-empty");
        let database_id = database_id(24);
        let header = JournalFileHeader::new(database_id, None, [0; 32]);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&empty.0)
            .expect("create legacy empty journal");
        file.write_all(&header.encode())
            .expect("write legacy header");
        file.sync_data().expect("sync legacy header");
        drop(file);
        let before = std::fs::read(&empty.0).expect("read legacy empty journal");
        assert_eq!(
            initialize_or_validate_file(&empty.0, &header),
            Err(JournalIoError::LegacyFormat)
        );
        assert_eq!(
            std::fs::read(&empty.0).expect("reread legacy empty journal"),
            before,
            "an empty legacy journal must never be migrated"
        );

        let nonempty = TestPath::new("legacy-nonempty");
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&nonempty.0)
            .expect("create legacy nonempty journal");
        file.write_all(&header.encode())
            .expect("write legacy header");
        let frame = JournalFrame::new(
            database_id,
            sequence(1),
            sequence(1),
            1,
            [0; 32],
            vec![JournalMutation::put(JournalTable::Commits, vec![1], vec![2]).expect("put")],
        )
        .expect("legacy frame")
        .encode_version_2()
        .expect("encode legacy frame");
        file.write_all(frame.as_bytes())
            .expect("write legacy suffix");
        file.sync_data().expect("sync legacy suffix");
        drop(file);
        assert_eq!(
            initialize_or_validate_file(&nonempty.0, &header),
            Err(JournalIoError::LegacyFormat)
        );
    }

    #[test]
    fn extent_preflight_maps_only_storage_exhaustion_to_capacity() {
        assert_eq!(
            classify_extent_creation_error(&io::Error::from(io::ErrorKind::StorageFull)),
            JournalIoError::Capacity
        );
        assert_eq!(
            classify_extent_creation_error(&io::Error::other("injected non-capacity failure")),
            JournalIoError::Io
        );
    }

    #[test]
    fn incomplete_preallocation_is_rejected_before_lane_readiness() {
        let path = TestPath::new("short-extent");
        let database_id = database_id(25);
        let header = JournalFileHeader::new(database_id, None, [0; 32]);
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path.0)
            .expect("create short extent");
        file.write_all(&ExtentHeader::initial(header.clone()).encode())
            .expect("write extent header");
        file.set_len(u64::try_from(EXTENT_DATA_OFFSET).expect("bounded offset"))
            .expect("truncate extent");
        file.sync_data().expect("sync short extent");
        drop(file);
        assert!(matches!(
            JournalLane::open(&path.0, &header),
            Err(JournalIoError::Corrupt)
        ));
    }

    #[test]
    fn scanner_visits_a_gap_free_chain_and_reports_the_exact_tail() {
        let path = TestPath::new("scan-complete");
        let database_id = database_id(10);
        let header = JournalFileHeader::new(database_id, None, [0; 32]);
        initialize_or_validate_file(&path.0, &header).expect("initialize journal");

        let first = JournalFrame::new(
            database_id,
            sequence(1),
            sequence(1),
            1,
            [0; 32],
            vec![
                JournalMutation::put(JournalTable::Commits, vec![1], vec![2])
                    .expect("first mutation"),
            ],
        )
        .expect("first frame")
        .encode()
        .expect("encode first");
        let second = JournalFrame::new(
            database_id,
            sequence(2),
            sequence(2),
            1,
            first.frame_hash(),
            vec![
                JournalMutation::put(JournalTable::Commits, vec![3], vec![4])
                    .expect("second mutation"),
            ],
        )
        .expect("second frame")
        .encode()
        .expect("encode second");
        write_physical_frame(&path.0, &first, false);
        write_physical_frame(&path.0, &second, false);

        let mut visited = Vec::new();
        let (actual_header, tail) = scan_journal(&path.0, database_id, |frame| {
            visited.push((frame.predecessor_sequence(), frame.covered_sequence()));
            Ok(())
        })
        .expect("scan")
        .expect("journal exists");
        assert_eq!(actual_header, header);
        assert_eq!(
            visited,
            vec![
                (None, Some(sequence(1))),
                (Some(sequence(1)), Some(sequence(2)))
            ]
        );
        assert_eq!(tail.last_sequence, Some(sequence(2)));
        assert_eq!(tail.last_hash, second.frame_hash());
        assert!(!tail.incomplete_tail);
    }

    #[test]
    fn scanner_ignores_only_an_incomplete_terminal_frame() {
        let path = TestPath::new("scan-torn-tail");
        let database_id = database_id(11);
        let header = JournalFileHeader::new(database_id, None, [0; 32]);
        initialize_or_validate_file(&path.0, &header).expect("initialize journal");
        let first = JournalFrame::new(
            database_id,
            sequence(1),
            sequence(1),
            1,
            [0; 32],
            vec![
                JournalMutation::put(JournalTable::Commits, vec![1], vec![2])
                    .expect("first mutation"),
            ],
        )
        .expect("first frame")
        .encode()
        .expect("encode first");
        let second = JournalFrame::new(
            database_id,
            sequence(2),
            sequence(2),
            1,
            first.frame_hash(),
            vec![
                JournalMutation::put(JournalTable::Commits, vec![3], vec![4])
                    .expect("second mutation"),
            ],
        )
        .expect("second frame")
        .encode()
        .expect("encode second");
        write_physical_frame(&path.0, &first, false);
        write_physical_frame(&path.0, &second, true);

        let mut visited = 0;
        let (_, tail) = scan_journal(&path.0, database_id, |_| {
            visited += 1;
            Ok(())
        })
        .expect("scan")
        .expect("journal exists");
        assert_eq!(visited, 1);
        assert_eq!(tail.last_sequence, Some(sequence(1)));
        assert_eq!(tail.last_hash, first.frame_hash());
        assert!(tail.incomplete_tail);
    }

    #[test]
    fn scanner_rejects_a_complete_reordered_frame() {
        let path = TestPath::new("scan-reordered");
        let database_id = database_id(12);
        let header = JournalFileHeader::new(database_id, None, [0; 32]);
        initialize_or_validate_file(&path.0, &header).expect("initialize journal");
        let frame = JournalFrame::new(
            database_id,
            sequence(2),
            sequence(2),
            1,
            [0; 32],
            vec![JournalMutation::put(JournalTable::Commits, vec![1], vec![2]).expect("mutation")],
        )
        .expect("frame")
        .encode()
        .expect("encode");
        write_physical_frame(&path.0, &frame, false);

        assert_eq!(
            scan_journal(&path.0, database_id, |_| Ok(())),
            Err(JournalIoError::Corrupt)
        );
    }

    // req: REC-001, REC-002, REC-005, REC-008
    #[test]
    fn offline_journal_verification_requires_exact_materialization_without_replay_or_reanchor() {
        let path = TestPath::new("offline-materialized-journal");
        let database = create_database(&path.0);
        let database_id = database_id(0x69);
        let frame = recovery_frame(database_id);
        let encoded = frame.encode().unwrap();
        write_recovery_journal(&path.0, database_id, &encoded, None);
        let journal = journal_path(&path.0);
        let before = std::fs::read(&journal).unwrap();
        assert_eq!(
            verify_materialized_journal_with_media(
                &RealJournalMedia,
                &database,
                &journal,
                database_id,
            ),
            Err(JournalIoError::Io)
        );
        assert_eq!(std::fs::read(&journal).unwrap(), before);
        assert_eq!(read_redb_frontier(&database).unwrap(), (None, None));
        replay_frames(&database, std::slice::from_ref(&frame), &[None]).unwrap();
        verify_materialized_journal_with_media(&RealJournalMedia, &database, &journal, database_id)
            .unwrap();
        assert_eq!(std::fs::read(&journal).unwrap(), before);
        assert_eq!(read_redb_frontier(&database).unwrap().0, Some(sequence(1)));
        let write = database.begin_write().unwrap();
        write
            .open_table(ENTITIES)
            .unwrap()
            .insert([0x10].as_slice(), [0x21].as_slice())
            .unwrap();
        write.commit().unwrap();
        assert_eq!(
            verify_materialized_journal_with_media(
                &RealJournalMedia,
                &database,
                &journal,
                database_id,
            ),
            Err(JournalIoError::Corrupt)
        );
        assert_eq!(std::fs::read(&journal).unwrap(), before);
    }

    // req: REC-005
    #[test]
    fn recovery_replays_a_complete_suffix_and_anchors_after_it() {
        let database_path = TestPath::new("recovery-replay");
        let database = create_database(&database_path.0);
        let database_id = database_id(13);
        let frame = recovery_frame(database_id).encode().expect("encode frame");
        write_recovery_journal(&database_path.0, database_id, &frame, None);

        recover_journal(&database, &database_path.0, database_id).expect("recover journal");
        let transaction = database.begin_read().expect("begin read");
        let entities = transaction.open_table(ENTITIES).expect("open entities");
        assert_eq!(
            entities
                .get([0x10].as_slice())
                .expect("read entity")
                .map(|value| value.value().to_vec()),
            Some(vec![0x20])
        );
        let (_, tail) = scan_journal(&journal_path(&database_path.0), database_id, |_| Ok(()))
            .expect("scan anchored journal")
            .expect("journal exists");
        assert_eq!(tail.last_sequence, Some(sequence(1)));
        assert_eq!(tail.command_count, 0, "no suffix remains after the anchor");
        assert!(!tail.incomplete_tail);
        let anchored = inspect_extent(&journal_path(&database_path.0)).expect("anchored extent");
        assert_eq!(
            anchored.header.anchor_position,
            EXTENT_DATA_OFFSET + frame_physical_bytes(&frame),
            "the replayed frame is retained before the anchor"
        );
        assert_eq!(anchored.header.revision, 1);
        recover_journal(&database, &database_path.0, database_id).expect("recover again");
        assert_eq!(
            inspect_extent(&journal_path(&database_path.0)).expect("unchanged"),
            anchored,
            "an exact anchor is not rewritten"
        );
    }

    // req: REC-005
    #[test]
    fn frames_appended_after_an_anchor_are_retained_through_a_second_recovery() {
        let database_path = TestPath::new("recovery-anchor-twice");
        let database = create_database(&database_path.0);
        let database_id = database_id(16);
        let first = recovery_frame(database_id).encode().expect("encode first");
        write_recovery_journal(&database_path.0, database_id, &first, None);
        recover_journal(&database, &database_path.0, database_id).expect("first recovery");
        let path = journal_path(&database_path.0);
        let first_anchor = inspect_extent(&path).expect("first anchor").header;

        let second = JournalFrame::new(
            database_id,
            sequence(2),
            sequence(2),
            1,
            first.frame_hash(),
            vec![
                JournalMutation::put(
                    JournalTable::Commits,
                    crate::keys::encode_application_sequence_key(sequence(2)).to_vec(),
                    vec![0x42],
                )
                .expect("commit mutation"),
                JournalMutation::put(JournalTable::Entities, vec![0x11], vec![0x21])
                    .expect("entity mutation"),
            ],
        )
        .expect("second frame")
        .encode()
        .expect("encode second");
        write_physical_frame(&path, &second, false);
        recover_journal(&database, &database_path.0, database_id).expect("second recovery");

        let anchored = inspect_extent(&path).expect("second anchor").header;
        assert_eq!(
            anchored.generation, first_anchor.generation,
            "no generation bump"
        );
        assert_eq!(anchored.revision, first_anchor.revision + 1);
        assert_eq!(
            anchored.anchor_position,
            first_anchor.anchor_position + frame_physical_bytes(&second),
            "both frames stay in the extent, before the anchor"
        );
        assert_eq!(anchored.logical.checkpoint_sequence(), Some(sequence(2)));
        let transaction = database.begin_read().expect("begin read");
        let entities = transaction.open_table(ENTITIES).expect("open entities");
        assert!(entities.get([0x11].as_slice()).expect("read").is_some());
    }

    // req: REC-005
    #[test]
    fn a_torn_anchored_header_falls_back_to_the_previous_revision() {
        let database_path = TestPath::new("torn-anchor-header");
        let database = create_database(&database_path.0);
        let database_id = database_id(17);
        let frame = recovery_frame(database_id).encode().expect("encode frame");
        write_recovery_journal(&database_path.0, database_id, &frame, None);
        let path = journal_path(&database_path.0);
        let before = inspect_extent(&path).expect("before").header;
        let anchored = before
            .anchored(
                JournalFileHeader::with_frontiers(
                    database_id,
                    Some(sequence(1)),
                    None,
                    frame.frame_hash(),
                ),
                EXTENT_DATA_OFFSET + frame_physical_bytes(&frame),
            )
            .expect("anchored")
            .encode();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .expect("open extent");
        write_all_at(
            &mut file,
            &anchored[..anchored.len() / 2],
            EXTENT_HEADER_SLOT_BYTES,
        )
        .expect("write torn anchored header");
        file.sync_data().expect("sync");
        drop(file);
        assert_eq!(inspect_extent(&path).expect("fallback").header, before);
        recover_journal(&database, &database_path.0, database_id)
            .expect("recovery replays the frame the torn anchor would have covered");
        assert_eq!(
            inspect_extent(&path)
                .expect("anchored")
                .header
                .anchor_position,
            EXTENT_DATA_OFFSET + frame_physical_bytes(&frame)
        );
    }

    /// A two-frame extent at the sealing name, as an installed checkpoint
    /// leaves it, plus the two encoded frames.
    fn sealing_extent(
        database_path: &Path,
        database_id: DatabaseId,
    ) -> (EncodedJournalFrame, EncodedJournalFrame) {
        let first = recovery_frame(database_id)
            .with_changelog(Some(sample_changelog_binding()))
            .encode()
            .expect("encode first");
        write_recovery_journal(database_path, database_id, &first, None);
        let second = JournalFrame::new(
            database_id,
            sequence(2),
            sequence(2),
            1,
            first.frame_hash(),
            vec![
                JournalMutation::put(
                    JournalTable::Commits,
                    crate::keys::encode_application_sequence_key(sequence(2)).to_vec(),
                    vec![0x42],
                )
                .expect("commit mutation"),
            ],
        )
        .expect("second frame")
        .encode()
        .expect("encode second");
        write_physical_frame(&journal_path(database_path), &second, false);
        std::fs::rename(
            journal_path(database_path),
            sealing_journal_path(database_path),
        )
        .expect("move to the sealing name");
        (first, second)
    }

    // req: REC-005
    #[test]
    fn a_sealed_extent_can_exceed_the_online_retention_step_bound() {
        let database_path = TestPath::new("seal-retention-bound");
        let database_id = database_id(37);
        let first = recovery_frame(database_id).encode().expect("first frame");
        write_recovery_journal(&database_path.0, database_id, &first, None);
        let mut previous_hash = first.frame_hash();
        let count = crate::retention::ONLINE_RETENTION_STEP_SEQUENCES + 1;
        for ordinal in 2..=count {
            let frame = JournalFrame::new(
                database_id,
                sequence(ordinal),
                sequence(ordinal),
                1,
                previous_hash,
                vec![
                    JournalMutation::put(
                        JournalTable::Commits,
                        crate::keys::encode_application_sequence_key(sequence(ordinal)).to_vec(),
                        vec![0x42],
                    )
                    .expect("commit mutation"),
                ],
            )
            .expect("bounded frame")
            .encode()
            .expect("encoded frame");
            write_physical_frame(&journal_path(&database_path.0), &frame, false);
            previous_hash = frame.frame_hash();
        }
        std::fs::rename(
            journal_path(&database_path.0),
            sealing_journal_path(&database_path.0),
        )
        .expect("installed checkpoint extent");
        let sealed = seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
            .expect("legal extent seals")
            .expect("sealed extent");
        let footer = read_sealed_extent_with_media(&RealJournalMedia, &sealed, database_id)
            .expect("every frame and footer validates");
        assert_eq!(footer.entries.len(), usize::try_from(count).expect("count"));
        assert_eq!(footer.entries[0].predecessor_sequence, None);
        assert_eq!(
            footer.entries.last().unwrap().covered_sequence,
            Some(sequence(count))
        );
        assert!(count > crate::retention::ONLINE_RETENTION_STEP_SEQUENCES);
    }

    // req: STO-032
    #[test]
    fn recycled_extent_preserves_allocated_frames_but_fences_every_stale_byte() {
        let database_path = TestPath::new("reuse-sealed-extent");
        let database_id = database_id(38);
        let (first, second) = sealing_extent(&database_path.0, database_id);
        let sealed = seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
            .unwrap()
            .unwrap();
        let prior = read_sealed_extent_with_media(&RealJournalMedia, &sealed, database_id).unwrap();
        let old = std::fs::read(&sealed).unwrap();
        let index = read_sealed_index_with_media(&RealJournalMedia, &sealed, database_id).unwrap();
        assert_eq!(index, prior);
        std::fs::rename(&sealed, recycled_journal_path(&database_path.0)).unwrap();
        let header = JournalFileHeader::new(database_id, Some(sequence(2)), second.frame_hash());
        assert!(
            prepare_spare_extent_with_media(
                &RealJournalMedia,
                &database_path.0,
                &header,
                &std::sync::Mutex::new(())
            )
            .unwrap()
        );
        let spare = spare_journal_path(&database_path.0);
        let state = inspect_extent(&spare).unwrap();
        assert!(state.header.generation > prior.generation);
        assert_eq!(state.header.anchor_position, EXTENT_DATA_OFFSET);
        let (_, tail) = scan_journal(&spare, database_id, |_| panic!("stale frame replayed"))
            .unwrap()
            .unwrap();
        assert_eq!(tail.transition_count, 0);
        assert!(!tail.incomplete_tail);
        let reused = std::fs::read(&spare).unwrap();
        let first_end = EXTENT_DATA_OFFSET + extent_frame_bytes(first.as_bytes().len()).unwrap();
        assert_eq!(
            &reused[EXTENT_DATA_OFFSET..first_end],
            &old[EXTENT_DATA_OFFSET..first_end]
        );
        assert_eq!(reused.len(), extent_file_bytes(EXTENT_DATA_BYTES));
        assert!(!recycled_journal_path(&database_path.0).exists());
        assert!(!preparing_spare_journal_path(&database_path.0).exists());
    }

    // req: REC-005
    #[test]
    fn sealing_writes_a_footer_indexing_every_retained_frame_and_trims_the_extent() {
        let database_path = TestPath::new("seal-extent");
        let database_id = database_id(18);
        let (first, second) = sealing_extent(&database_path.0, database_id);
        let generation = inspect_extent(&sealing_journal_path(&database_path.0))
            .expect("sealing extent")
            .header
            .generation;

        let sealed = seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
            .expect("seal")
            .expect("an extent was waiting");
        assert_eq!(sealed, sealed_journal_path(&database_path.0, generation));
        assert!(!sealing_journal_path(&database_path.0).exists());
        let footer =
            read_sealed_extent_with_media(&RealJournalMedia, &sealed, database_id).expect("read");
        assert_eq!(footer.generation, generation);
        assert_eq!(footer.entries.len(), 2);
        assert_eq!(footer.entries[0].placement.position, EXTENT_DATA_OFFSET);
        assert_eq!(footer.entries[0].placement.frame_hash, first.frame_hash());
        assert_eq!(
            footer.entries[0].changelog,
            Some(sample_changelog_binding())
        );
        assert_eq!(footer.entries[1].placement.frame_hash, second.frame_hash());
        assert_eq!(footer.entries[1].covered_sequence, Some(sequence(2)));
        assert_eq!(footer.origin, (None, None, [0; HASH_BYTES]));
        let tail =
            EXTENT_DATA_OFFSET + frame_physical_bytes(&first) + frame_physical_bytes(&second);
        assert_eq!(
            usize::try_from(std::fs::metadata(&sealed).expect("metadata").len()).expect("len"),
            tail + footer.encode().expect("encode footer").len(),
            "the sealed extent keeps only its frames and footer"
        );
        assert_eq!(
            seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
                .expect("nothing waiting"),
            None
        );
    }

    // req: REC-005
    #[test]
    fn sealing_resumes_from_every_crash_point_to_the_same_sealed_extent() {
        let reference = TestPath::new("seal-reference");
        let database_id = database_id(19);
        sealing_extent(&reference.0, database_id);
        let generation = inspect_extent(&sealing_journal_path(&reference.0))
            .expect("sealing extent")
            .header
            .generation;
        let expected = std::fs::read(
            seal_extent_with_media(&RealJournalMedia, &reference.0, database_id)
                .expect("seal")
                .expect("sealed"),
        )
        .expect("read sealed");

        for stop_after in ["anchor", "footer", "trim"] {
            let database_path = TestPath::new(&format!("seal-resume-{stop_after}"));
            sealing_extent(&database_path.0, database_id);
            let path = sealing_journal_path(&database_path.0);
            // Replay the seal's first steps by hand, then stop as a crash would.
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .expect("open");
            let state = inspect_extent_with_media(&RealJournalMedia, &path);
            assert!(state.is_ok());
            let reference_sealed = sealed_journal_path(&reference.0, generation);
            let footer =
                read_sealed_extent_with_media(&RealJournalMedia, &reference_sealed, database_id)
                    .expect("reference footer");
            let tail = footer
                .entries
                .last()
                .map(|entry| entry.placement.position + entry.placement.padded_len);
            let tail = tail.expect("frames");
            let mut header = [0_u8; EXTENT_HEADER_SLOT_BYTES];
            let reference_file = std::fs::read(&reference_sealed).expect("reference bytes");
            let anchored_slot = (0..EXTENT_HEADER_SLOT_COUNT)
                .map(|slot| {
                    ExtentHeader::decode(
                        &reference_file[slot * EXTENT_HEADER_SLOT_BYTES
                            ..(slot + 1) * EXTENT_HEADER_SLOT_BYTES],
                        u16::try_from(slot).expect("slot"),
                    )
                })
                .filter_map(Result::ok)
                .max_by_key(|header| header.revision)
                .expect("anchored header");
            header.copy_from_slice(&anchored_slot.encode());
            write_all_at(
                &mut file,
                &header,
                usize::from(anchored_slot.slot) * EXTENT_HEADER_SLOT_BYTES,
            )
            .expect("anchor");
            if stop_after != "anchor" {
                write_all_at(&mut file, &footer.encode().expect("footer"), tail).expect("footer");
            }
            if stop_after == "trim" {
                file.set_len(u64::try_from(reference_file.len()).expect("len"))
                    .expect("trim");
            }
            file.sync_all().expect("sync");
            drop(file);
            let sealed = seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
                .expect("resume seal")
                .expect("sealed");
            assert_eq!(
                std::fs::read(&sealed).expect("read"),
                expected,
                "resuming after the {stop_after} step reaches the same sealed extent"
            );
        }
    }

    // req: REC-005
    #[test]
    fn a_proven_frame_decodes_only_under_the_hash_it_was_recorded_with() {
        let encoded = recovery_frame(database_id(34)).encode().expect("encode");
        let (full, hash) = JournalFrame::decode(encoded.as_bytes()).expect("full decode");
        assert_eq!(
            JournalFrame::decode_proven(encoded.as_bytes(), &hash).expect("proven decode"),
            full
        );
        let mut other = hash;
        other[0] ^= 1;
        assert_eq!(
            JournalFrame::decode_proven(encoded.as_bytes(), &other),
            Err(JournalCodecError::Checksum),
            "a frame is never accepted under another frame's hash"
        );
    }

    // req: REC-001, REC-005, REC-006
    #[test]
    fn physical_recovery_admission_hashes_the_same_logical_bytes_once() {
        let frame =
            recovery_frame(database_id(34)).with_changelog(Some(sample_changelog_binding()));
        let encoded = frame.encode().unwrap();
        let physical = EncodedExtentFrame::encode(1, EXTENT_DATA_OFFSET, &encoded).unwrap();
        LOGICAL_FRAME_HASH_PASSES.with(|passes| passes.set(0));
        let (decoded, hash) = decode_physical_frame(
            &physical.bytes,
            1,
            EXTENT_DATA_OFFSET,
            encoded.as_bytes().len(),
            None,
            true,
        )
        .unwrap()
        .unwrap();
        assert_eq!(decoded, frame);
        assert_eq!(hash, encoded.frame_hash());
        assert_eq!(
            LOGICAL_FRAME_HASH_PASSES.with(|passes| passes.get()),
            1,
            "admission and complete decoding share one checked immutable logical buffer"
        );
    }

    // req: REC-001, REC-005, REC-006
    #[test]
    fn physical_recovery_admission_preserves_complete_semantic_count_validation() {
        let frame =
            recovery_frame(database_id(35)).with_changelog(Some(sample_changelog_binding()));
        let mut encoded = frame.encode().unwrap();
        // A correct checksum does not prove the claimed command count: replace
        // its only commit mutation by a different, correctly framed namespace.
        std::sync::Arc::make_mut(&mut encoded.bytes)[FRAME_HEADER_BYTES] =
            JournalTable::Entities as u8;
        let footer = encoded.bytes.len() - FRAME_FOOTER_BYTES;
        let hash = digest(&encoded.bytes[..footer]);
        std::sync::Arc::make_mut(&mut encoded.bytes)[footer + 16..footer + 16 + HASH_BYTES]
            .copy_from_slice(&hash);
        encoded.frame_hash = hash;
        assert!(matches!(
            JournalFrame::decode(encoded.as_bytes()),
            Err(JournalCodecError::InvalidValue)
        ));
        let physical = EncodedExtentFrame::encode(1, EXTENT_DATA_OFFSET, &encoded).unwrap();
        assert!(matches!(
            decode_physical_frame(
                &physical.bytes,
                1,
                EXTENT_DATA_OFFSET,
                encoded.as_bytes().len(),
                None,
                true,
            ),
            Err(JournalIoError::Corrupt)
        ));
    }

    // req: REC-001, REC-005, REC-006
    #[test]
    fn physical_recovery_admission_cannot_be_rebound_to_another_buffer() {
        let frame =
            recovery_frame(database_id(36)).with_changelog(Some(sample_changelog_binding()));
        let encoded = frame.encode().unwrap();
        let admitted =
            recovery_memory::admit_physical_recovery(encoded.as_bytes(), &encoded.frame_hash())
                .unwrap()
                .unwrap();
        let other = encoded.as_bytes().to_vec();
        assert_eq!(JournalFrame::decode(&other).unwrap().0, frame);
        assert!(matches!(
            JournalFrame::decode_with(&other, None, Some(admitted), true),
            Err(JournalCodecError::InvalidValue)
        ));
        let mut damaged = other;
        damaged[FRAME_HEADER_BYTES + MUTATION_HEADER_BYTES] ^= 1;
        assert!(matches!(
            recovery_memory::admit_physical_recovery(&damaged, &encoded.frame_hash()),
            Err(JournalIoError::Corrupt)
        ));
    }

    // req: REC-005
    #[test]
    fn a_sealed_footer_round_trips_an_origin_that_continues_an_earlier_extent() {
        // Every extent after the first continues a real frame hash, whose
        // final bytes must not be mistaken for the reserved field after it.
        let footer = SealedExtentFooter {
            generation: 7,
            origin: (Some(sequence(9)), None, [0xa5; HASH_BYTES]),
            entries: Vec::new(),
        };
        let encoded = footer.encode().expect("encode");
        assert_eq!(
            SealedExtentFooter::decode(&encoded).expect("decode"),
            footer
        );

        let mut reserved = encoded.clone();
        reserved[72] = 1;
        let body_len = SEALED_FOOTER_HEADER_BYTES;
        let checksum = digest(&reserved[..body_len]);
        reserved[body_len..body_len + HASH_BYTES].copy_from_slice(&checksum);
        assert_eq!(
            SealedExtentFooter::decode(&reserved),
            Err(JournalIoError::Corrupt),
            "a nonzero reserved byte is refused even under a valid checksum"
        );
    }

    /// Writes `first` and a second frame starting at `second_first` that
    /// continues its hash chain, and moves the extent to the sealing name.
    fn sealing_extent_with_second_at(
        database_path: &Path,
        database_id: DatabaseId,
        second_first: u64,
    ) {
        let first = recovery_frame(database_id).encode().expect("encode first");
        write_recovery_journal(database_path, database_id, &first, None);
        let second_sequence = sequence(second_first);
        let second = JournalFrame::new(
            database_id,
            second_sequence,
            second_sequence,
            1,
            first.frame_hash(),
            vec![
                JournalMutation::put(
                    JournalTable::Commits,
                    crate::keys::encode_application_sequence_key(second_sequence).to_vec(),
                    vec![0x42],
                )
                .expect("commit mutation"),
            ],
        )
        .expect("second frame")
        .encode()
        .expect("encode second");
        write_physical_frame(&journal_path(database_path), &second, false);
        std::fs::rename(
            journal_path(database_path),
            sealing_journal_path(database_path),
        )
        .expect("move to the sealing name");
    }

    // req: REC-005
    #[test]
    fn sealing_crosses_a_direct_commit_between_frames_but_never_a_backward_step() {
        // Commit 2 was direct: frame two continues the hash chain at commit 3.
        let database_path = TestPath::new("seal-gap");
        let database_id = database_id(36);
        sealing_extent_with_second_at(&database_path.0, database_id, 3);
        let sealed = seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
            .expect("a forward gap seals")
            .expect("an extent was waiting");
        let footer =
            read_sealed_extent_with_media(&RealJournalMedia, &sealed, database_id).expect("read");
        assert_eq!(footer.entries.len(), 2);
        assert_eq!(footer.entries[1].predecessor_sequence, Some(sequence(2)));

        // A frame that steps back behind its predecessor is never history.
        let backward = TestPath::new("seal-backward");
        sealing_extent_with_second_at(&backward.0, database_id, 1);
        assert_eq!(
            seal_extent_with_media(&RealJournalMedia, &backward.0, database_id),
            Err(JournalIoError::Corrupt)
        );
    }

    // req: REC-005
    #[test]
    fn sealing_never_overwrites_an_existing_sealed_extent() {
        let database_path = TestPath::new("seal-collision");
        let database_id = database_id(20);
        sealing_extent(&database_path.0, database_id);
        let generation = inspect_extent(&sealing_journal_path(&database_path.0))
            .expect("sealing extent")
            .header
            .generation;
        std::fs::write(
            sealed_journal_path(&database_path.0, generation),
            b"occupied",
        )
        .expect("occupy the sealed name");
        assert_eq!(
            seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id),
            Err(JournalIoError::Corrupt)
        );
        assert_eq!(
            std::fs::read(sealed_journal_path(&database_path.0, generation)).expect("read"),
            b"occupied"
        );
    }

    fn frame_physical_bytes(frame: &EncodedJournalFrame) -> usize {
        extent_frame_bytes(frame.as_bytes().len()).expect("frame fits an extent")
    }

    #[test]
    fn retention_witness_requires_the_recovered_empty_extent_and_no_scratch_name() {
        let database_path = TestPath::new("retention-rebase-witness");
        let database = create_database(&database_path.0);
        let database_id = database_id(27);
        let frame = recovery_frame(database_id).encode().expect("encode frame");
        write_recovery_journal(&database_path.0, database_id, &frame, None);

        assert!(matches!(
            verify_retention_journal_rebase_with_media(
                &RealJournalMedia,
                &database_path.0,
                database_id,
                Some(sequence(1)),
                None,
            ),
            Err(JournalIoError::Corrupt)
        ));

        recover_journal(&database, &database_path.0, database_id).expect("recover and rebase");
        let witness = verify_retention_journal_rebase_with_media(
            &RealJournalMedia,
            &database_path.0,
            database_id,
            Some(sequence(1)),
            None,
        )
        .expect("empty successor extent proves preparation");
        assert!(witness._selected_generation.is_some());

        let active = journal_path(&database_path.0);
        reset_journal_after_with_media(
            &RealJournalMedia,
            &spare_journal_path(&database_path.0),
            &JournalFileHeader::with_frontiers(
                database_id,
                Some(sequence(1)),
                None,
                witness._terminal_frame_hash,
            ),
            &active,
        )
        .expect("prepare scratch extent");
        assert!(matches!(
            verify_retention_journal_rebase_with_media(
                &RealJournalMedia,
                &database_path.0,
                database_id,
                Some(sequence(1)),
                None,
            ),
            Err(JournalIoError::Corrupt)
        ));
    }

    #[test]
    fn recovery_accepts_checkpoint_before_reclamation_only_after_exact_tail_verification() {
        let database_path = TestPath::new("recovery-verify");
        let database = create_database(&database_path.0);
        let database_id = database_id(14);
        let frame = recovery_frame(database_id);
        let encoded = frame.encode().expect("encode frame");
        write_recovery_journal(&database_path.0, database_id, &encoded, None);
        replay_frames(&database, std::slice::from_ref(&frame), &[None])
            .expect("simulate checkpoint");

        recover_journal(&database, &database_path.0, database_id)
            .expect("verify checkpointed tail");

        let corrupt_path = TestPath::new("recovery-verify-corrupt");
        let corrupt_database = create_database(&corrupt_path.0);
        let mut transaction = corrupt_database
            .begin_write()
            .expect("begin corrupting write");
        transaction
            .set_durability(Durability::Immediate)
            .expect("set durability");
        for mutation in frame.mutations() {
            apply_mutation(&transaction, mutation).expect("apply original mutation");
        }
        transaction
            .open_table(ENTITIES)
            .expect("open entities")
            .insert([0x10].as_slice(), [0x21].as_slice())
            .expect("replace entity");
        transaction.commit().expect("commit replacement");
        write_recovery_journal(&corrupt_path.0, database_id, &encoded, None);
        assert_eq!(
            recover_journal(&corrupt_database, &corrupt_path.0, database_id),
            Err(JournalIoError::Corrupt)
        );
    }

    #[test]
    fn recovery_reanchors_an_empty_extent_behind_the_redb_checkpoint() {
        let database_path = TestPath::new("recovery-empty-reanchor");
        let database = create_database(&database_path.0);
        let database_id = database_id(26);
        let frame = recovery_frame(database_id);
        replay_frames(&database, std::slice::from_ref(&frame), &[None])
            .expect("advance redb checkpoint");
        let path = journal_path(&database_path.0);
        initialize_or_validate_file(
            &path,
            &JournalFileHeader::new(database_id, None, [0; HASH_BYTES]),
        )
        .expect("create stale empty extent");

        recover_journal(&database, &database_path.0, database_id)
            .expect("reanchor stale empty extent");
        let (header, tail) = scan_journal(&path, database_id, |_| Ok(()))
            .expect("scan reanchored extent")
            .expect("extent exists");
        assert_eq!(header.checkpoint_sequence(), Some(sequence(1)));
        assert_eq!(tail.last_sequence, Some(sequence(1)));
        assert_eq!(tail.transition_count, 0);
    }

    #[test]
    fn recovery_discards_only_a_torn_terminal_tail() {
        let database_path = TestPath::new("recovery-torn");
        let database = create_database(&database_path.0);
        let database_id = database_id(15);
        let frame = recovery_frame(database_id).encode().expect("encode frame");
        let torn = recovery_frame(database_id)
            .encode()
            .expect("encode torn frame");
        write_recovery_journal(&database_path.0, database_id, &frame, Some(&torn));

        recover_journal(&database, &database_path.0, database_id).expect("recover complete prefix");
        let (_, tail) = scan_journal(&journal_path(&database_path.0), database_id, |_| Ok(()))
            .expect("scan anchored journal")
            .expect("journal exists");
        assert_eq!(tail.command_count, 0);
        assert!(
            !tail.incomplete_tail,
            "the torn frame is fenced before the anchor names it"
        );
        assert_eq!(
            inspect_extent(&journal_path(&database_path.0))
                .expect("anchored extent")
                .header
                .anchor_position,
            EXTENT_DATA_OFFSET + frame_physical_bytes(&frame)
        );
    }

    #[test]
    fn sealed_extent_verified_sha_cache_invalidates_on_digest_change_and_bounds_capacity() {
        let sha1 =
            riffdb_storage_api::BackupIntegrityChecksumV1::new(vec![0x11; 32]).expect("sha1");
        let sha2 =
            riffdb_storage_api::BackupIntegrityChecksumV1::new(vec![0x22; 32]).expect("sha2");
        let mut cache: BoundedSealedFooterCache<SealedExtentShaCacheKey> =
            BoundedSealedFooterCache::new();
        let footer = SealedExtentFooter {
            generation: 7,
            origin: (None, None, [0; 32]),
            entries: Vec::new(),
        };
        let db = database_id(42);
        let key1 = (sha1.clone(), db, 7, 4096, 512 * 1024);
        cache.insert(key1.clone(), footer.clone());
        assert_eq!(cache.get(&key1), Some(footer.clone()));

        // Any content mutation alters the verified SHA-256 digest and misses.
        assert_eq!(cache.get(&(sha2.clone(), db, 7, 4096, 512 * 1024)), None);

        // Capacity stays bounded at 64 entries with FIFO eviction.
        for generation in 0..80_u64 {
            cache.insert(
                (sha2.clone(), db, generation, 4096, 512 * 1024),
                footer.clone(),
            );
        }
        assert_eq!(cache.entries.len(), 64);
        assert_eq!(cache.get(&(sha2.clone(), db, 0, 4096, 512 * 1024)), None);
        assert_eq!(cache.get(&(sha2, db, 79, 4096, 512 * 1024)), Some(footer));
    }
}

#[cfg(test)]
#[path = "journal_retention_rotation_race_tests.rs"]
mod retention_rotation_race_tests;
