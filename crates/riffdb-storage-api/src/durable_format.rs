//! Closed release-level durable-format identity and compatibility decisions (`ADR-0353`).

use std::error::Error;
use std::fmt;
use std::num::NonZeroU32;

use riffdb_proto::envelope::{RecordSchema, STORAGE_FORMAT_VERSION_V1, STORAGE_FORMAT_VERSION_V2};
use riffdb_types::SchemaHash;
use sha2::{Digest, Sha256};

use crate::{
    BackupManifestVersion, FormatRefusalCause, FormatRemedy, StorageError, StorageFormatVersion,
};

/// Current logical writer-journal frame format.
/// Version 5 adds closed source reclamation (ADR-0278).
/// Versions 2, 3 and 4 remain readable.
pub const DURABILITY_JOURNAL_FRAME_VERSION: u16 = 5;
/// Journal frame version for Standard saga transitions.
pub const SAGA_JOURNAL_FRAME_VERSION: u16 = 6;
/// Journal frame version for Standard outbox and event-consumer transitions
/// (ADR-0418 decision 2).
pub const TRANSITION_JOURNAL_FRAME_VERSION: u16 = 7;
/// Journal frame version for Standard follower received V3 receipts
/// (ADR-0422 decision 2).
pub const RECEIVED_RECEIPTS_JOURNAL_FRAME_VERSION: u16 = 8;
/// Reader version required after the first Standard saga frame is enabled.
pub const SAGA_JOURNAL_MIN_READER_VERSION: DurableFormatReaderVersion =
    DurableFormatReaderVersion(NonZeroU32::MIN.saturating_add(1));
/// Reader version required once a store records its instance identity in
/// `replication_follower_state/v3` (ADR-0398 decision 2). Every store this
/// binary makes records it, so its marker carries this floor from creation and
/// an older binary stops at format preflight instead of rewriting the record
/// without the field.
pub const STORE_INSTANCE_MIN_READER_VERSION: DurableFormatReaderVersion =
    DurableFormatReaderVersion(NonZeroU32::MIN.saturating_add(2));
/// Fenced retention-prune frame format, still read during recovery.
pub const DURABILITY_JOURNAL_FRAME_VERSION_V4: u16 = 4;
/// Changelog-bound logical frame format, still read during recovery.
pub const DURABILITY_JOURNAL_FRAME_VERSION_V3: u16 = 3;
/// Previous logical frame format, still read during recovery.
pub const DURABILITY_JOURNAL_FRAME_VERSION_V2: u16 = 2;
/// Current preallocated writer-journal extent format. Version 4 adds a header
/// revision and a checkpoint anchor, so an extent retains its materialized
/// frames (ADR-0263); version 3 extents remain readable.
pub const DURABILITY_JOURNAL_EXTENT_VERSION: u16 = 4;
/// Previous extent format, still read during recovery.
pub const DURABILITY_JOURNAL_EXTENT_VERSION_V3: u16 = 3;
/// Byte-frozen create/restore maintenance receipt format.
pub const OFFLINE_MAINTENANCE_RECEIPT_VERSION_V1: u32 = 1;
/// Retire-only maintenance receipt format.
pub const OFFLINE_MAINTENANCE_RECEIPT_VERSION_V2: u32 = 2;
/// Archive-only restore receipt format.
pub const OFFLINE_MAINTENANCE_RECEIPT_VERSION_V3: u32 = 3;
/// Storage-scrub-only receipt format (ADR-0203 Amendment 1).
pub const OFFLINE_MAINTENANCE_RECEIPT_VERSION_V4: u32 = 4;
/// Latest offline maintenance receipt format; V1/V2/V3 retain their operation-specific writers.
pub const OFFLINE_MAINTENANCE_RECEIPT_VERSION: u32 = OFFLINE_MAINTENANCE_RECEIPT_VERSION_V4;
/// Current checked contract-migration receipt format.
pub const CONTRACT_MIGRATION_CHECK_RECEIPT_VERSION: u32 = 2;
/// Current checksummed offline durable-format upgrade receipt format.
pub const DURABLE_FORMAT_UPGRADE_RECEIPT_VERSION: u16 = 1;
/// Current compact durable-record registry format.
pub const DURABLE_RECORD_REGISTRY_VERSION: u32 = 2;
/// Current concrete redb table/key layout generation.
pub const REDB_LAYOUT_VERSION: u16 = 1;

/// Read-only legacy `.riffdb-format-v1` marker encoding version (`epoch-1` recognition).
pub const DURABLE_FORMAT_MARKER_VERSION_V1: u16 = 1;
/// Exact byte length of one legacy `.riffdb-format-v1` marker sidecar.
pub const DURABLE_FORMAT_MARKER_V1_BYTES: usize = 8 + 2 + 4 + 4 + 32 + 32 + 32;
/// Current fixed `.riffdb-format-v2` encoding version (`ADR-0353`).
pub const DURABLE_FORMAT_MARKER_VERSION: u16 = 2;
/// Exact byte length of one `.riffdb-format-v2` marker sidecar (`8 + 2 + 4 + 2 + 4 + 4 + 32 = 56`).
pub const DURABLE_FORMAT_MARKER_BYTES: usize = 8 + 2 + 4 + 2 + 4 + 4 + 32;

/// Minimum reader version required to decode records emitted by this binary.
pub const CURRENT_MIN_READER_VERSION: u32 = 1;
/// Maximum reader version understood by this binary.
pub const CURRENT_BINARY_READER_VERSION: u32 = 1;

const DURABLE_FORMAT_MARKER_V1_MAGIC: [u8; 8] = *b"RDBFMT01";
const DURABLE_FORMAT_MARKER_V2_MAGIC: [u8; 8] = *b"RDBFMT02";

const READABLE_STORAGE_VERSIONS: &[u32] = &[STORAGE_FORMAT_VERSION_V1, STORAGE_FORMAT_VERSION_V2];
const WRITABLE_STORAGE_VERSIONS: &[u32] = &[StorageFormatVersion::V2.get()];
const READABLE_REDB_LAYOUT_VERSIONS: &[u16] = &[REDB_LAYOUT_VERSION];
const WRITABLE_REDB_LAYOUT_VERSIONS: &[u16] = &[REDB_LAYOUT_VERSION];
const READABLE_REGISTRY_VERSIONS: &[u32] = &[DURABLE_RECORD_REGISTRY_VERSION];
const WRITABLE_REGISTRY_VERSIONS: &[u32] = &[DURABLE_RECORD_REGISTRY_VERSION];
const READABLE_JOURNAL_FRAME_VERSIONS: &[u16] = &[
    DURABILITY_JOURNAL_FRAME_VERSION_V2,
    DURABILITY_JOURNAL_FRAME_VERSION_V3,
    DURABILITY_JOURNAL_FRAME_VERSION_V4,
    DURABILITY_JOURNAL_FRAME_VERSION,
    SAGA_JOURNAL_FRAME_VERSION,
    TRANSITION_JOURNAL_FRAME_VERSION,
    RECEIVED_RECEIPTS_JOURNAL_FRAME_VERSION,
];
const WRITABLE_JOURNAL_FRAME_VERSIONS: &[u16] = &[
    DURABILITY_JOURNAL_FRAME_VERSION,
    SAGA_JOURNAL_FRAME_VERSION,
    TRANSITION_JOURNAL_FRAME_VERSION,
    RECEIVED_RECEIPTS_JOURNAL_FRAME_VERSION,
];
const READABLE_JOURNAL_EXTENT_VERSIONS: &[u16] = &[
    DURABILITY_JOURNAL_EXTENT_VERSION_V3,
    DURABILITY_JOURNAL_EXTENT_VERSION,
];
const WRITABLE_JOURNAL_EXTENT_VERSIONS: &[u16] = &[DURABILITY_JOURNAL_EXTENT_VERSION];
const READABLE_BACKUP_VERSIONS: &[u32] = &[BackupManifestVersion::V1.get()];
const WRITABLE_BACKUP_VERSIONS: &[u32] = &[BackupManifestVersion::V1.get()];
const READABLE_RECEIPT_VERSIONS: &[u32] = &[
    OFFLINE_MAINTENANCE_RECEIPT_VERSION_V1,
    OFFLINE_MAINTENANCE_RECEIPT_VERSION_V2,
    OFFLINE_MAINTENANCE_RECEIPT_VERSION_V3,
    OFFLINE_MAINTENANCE_RECEIPT_VERSION_V4,
];
const WRITABLE_RECEIPT_VERSIONS: &[u32] = READABLE_RECEIPT_VERSIONS;
const READABLE_OFFLINE_MAINTENANCE_RECEIPT_VERSIONS: &[u32] = &[
    OFFLINE_MAINTENANCE_RECEIPT_VERSION_V1,
    OFFLINE_MAINTENANCE_RECEIPT_VERSION_V2,
    OFFLINE_MAINTENANCE_RECEIPT_VERSION_V3,
    OFFLINE_MAINTENANCE_RECEIPT_VERSION_V4,
];
const WRITABLE_OFFLINE_MAINTENANCE_RECEIPT_VERSIONS: &[u32] =
    READABLE_OFFLINE_MAINTENANCE_RECEIPT_VERSIONS;
const READABLE_CONTRACT_MIGRATION_CHECK_RECEIPT_VERSIONS: &[u32] =
    &[CONTRACT_MIGRATION_CHECK_RECEIPT_VERSION];
const WRITABLE_CONTRACT_MIGRATION_CHECK_RECEIPT_VERSIONS: &[u32] =
    READABLE_CONTRACT_MIGRATION_CHECK_RECEIPT_VERSIONS;
const READABLE_FORMAT_UPGRADE_RECEIPT_VERSIONS: &[u16] = &[DURABLE_FORMAT_UPGRADE_RECEIPT_VERSION];
const WRITABLE_FORMAT_UPGRADE_RECEIPT_VERSIONS: &[u16] = READABLE_FORMAT_UPGRADE_RECEIPT_VERSIONS;
const READABLE_FORMAT_MARKER_VERSIONS: &[u16] = &[
    DURABLE_FORMAT_MARKER_VERSION_V1,
    DURABLE_FORMAT_MARKER_VERSION,
];
const WRITABLE_FORMAT_MARKER_VERSIONS: &[u16] = &[DURABLE_FORMAT_MARKER_VERSION];

const COMPATIBILITY_FIXTURE_INVENTORY: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/fixtures/durable-fixture-inventory-v1.txt"
));

/// A nonzero physical-format epoch (`StorageFormatEpoch`).
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct AlphaFormatEpoch(NonZeroU32);

/// Canonical `ADR-0353` alias for [`AlphaFormatEpoch`].
pub type StorageFormatEpoch = AlphaFormatEpoch;

impl AlphaFormatEpoch {
    /// Reconstructs a nonzero storage format epoch.
    #[must_use]
    pub const fn new(value: u32) -> Option<Self> {
        match NonZeroU32::new(value) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    /// Returns the numeric epoch.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0.get()
    }
}

/// The monotonically assigned writer identity within one format epoch (`FormatWriter`).
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DurableFormatWriter(u32);

/// Canonical `ADR-0353` alias for [`DurableFormatWriter`].
pub type FormatWriter = DurableFormatWriter;

impl DurableFormatWriter {
    /// Reconstructs a writer identity within one storage format epoch.
    #[must_use]
    pub const fn new(value: u32) -> Self {
        Self(value)
    }

    /// Returns the numeric writer identity.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

/// Nonzero minimum/maximum durable reader version tracked in `.riffdb-format-v2`.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DurableFormatReaderVersion(NonZeroU32);

impl DurableFormatReaderVersion {
    /// Reconstructs a nonzero reader version.
    #[must_use]
    pub const fn new(value: u32) -> Option<Self> {
        match NonZeroU32::new(value) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    /// Returns the numeric reader version.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0.get()
    }
}

/// The bounded immutable identity read before a database may be changed.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DurableFormatIdentity {
    epoch: AlphaFormatEpoch,
    writer: DurableFormatWriter,
}

impl DurableFormatIdentity {
    /// Constructs an exact epoch/writer pair.
    #[must_use]
    pub const fn new(epoch: AlphaFormatEpoch, writer: DurableFormatWriter) -> Self {
        Self { epoch, writer }
    }

    /// Returns the storage format epoch.
    #[must_use]
    pub const fn epoch(self) -> AlphaFormatEpoch {
        self.epoch
    }

    /// Returns the writer within that epoch.
    #[must_use]
    pub const fn writer(self) -> DurableFormatWriter {
        self.writer
    }

    /// Whether this decoded identity was written by a release newer than
    /// `binary`: a greater storage epoch, or an equal epoch and a greater
    /// active writer (`ADR-0401` decision 1).
    #[must_use]
    pub const fn is_newer_than(self, binary: Self) -> bool {
        self.epoch.get() > binary.epoch.get()
            || (self.epoch.get() == binary.epoch.get() && self.writer.get() > binary.writer.get())
    }
}

/// SHA-256 digest of the complete compatibility fixture inventory.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CompatibilityFixtureDigest([u8; 32]);

impl CompatibilityFixtureDigest {
    /// Reconstructs an exact fixture digest.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Borrows the digest bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

/// SemVer-decoupled `.riffdb-format-v2` pre-open marker paired with one physical database (`ADR-0353`).
///
/// Binds `(storage_epoch, physical_layout_version, min_reader_version, active_writer_version)`
/// without coupling on-disk compatibility to SemVer release-pair strings or unactivated
/// additive record schemas (`AFC-013`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DurableFormatMarker {
    storage_epoch: StorageFormatEpoch,
    physical_layout_version: u16,
    min_reader_version: DurableFormatReaderVersion,
    active_writer_version: FormatWriter,
}

/// Canonical `ADR-0353` alias for [`DurableFormatMarker`].
pub type DurableFormatMarkerV2 = DurableFormatMarker;

impl DurableFormatMarker {
    /// Constructs an exact `.riffdb-format-v2` marker.
    #[must_use]
    pub const fn new(
        storage_epoch: StorageFormatEpoch,
        physical_layout_version: u16,
        min_reader_version: DurableFormatReaderVersion,
        active_writer_version: FormatWriter,
    ) -> Self {
        Self {
            storage_epoch,
            physical_layout_version,
            min_reader_version,
            active_writer_version,
        }
    }

    /// Returns the physical storage epoch.
    #[must_use]
    pub const fn storage_epoch(self) -> StorageFormatEpoch {
        self.storage_epoch
    }

    /// Returns the concrete `redb` physical table/key layout version.
    #[must_use]
    pub const fn physical_layout_version(self) -> u16 {
        self.physical_layout_version
    }

    /// Returns the minimum reader version required to decode records in this store.
    #[must_use]
    pub const fn min_reader_version(self) -> DurableFormatReaderVersion {
        self.min_reader_version
    }

    /// Returns the active writer version within `storage_epoch`.
    #[must_use]
    pub const fn active_writer_version(self) -> FormatWriter {
        self.active_writer_version
    }

    /// Returns `(storage_epoch, active_writer_version)`.
    #[must_use]
    pub const fn identity(self) -> DurableFormatIdentity {
        DurableFormatIdentity::new(self.storage_epoch, self.active_writer_version)
    }
}

/// Read-only legacy `.riffdb-format-v1` marker retained only to classify retired `epoch-1` stores.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DurableFormatMarkerV1 {
    identity: DurableFormatIdentity,
    registry_digest: SchemaHash,
    compatibility_fixture_digest: CompatibilityFixtureDigest,
}

impl DurableFormatMarkerV1 {
    /// Constructs an exact legacy v1 marker.
    #[must_use]
    pub const fn new(
        identity: DurableFormatIdentity,
        registry_digest: SchemaHash,
        compatibility_fixture_digest: CompatibilityFixtureDigest,
    ) -> Self {
        Self {
            identity,
            registry_digest,
            compatibility_fixture_digest,
        }
    }

    /// Returns its release format identity.
    #[must_use]
    pub const fn identity(self) -> DurableFormatIdentity {
        self.identity
    }

    /// Returns the legacy record-registry digest.
    #[must_use]
    pub const fn registry_digest(self) -> SchemaHash {
        self.registry_digest
    }

    /// Returns the legacy compatibility corpus digest.
    #[must_use]
    pub const fn compatibility_fixture_digest(self) -> CompatibilityFixtureDigest {
        self.compatibility_fixture_digest
    }
}

/// Closed failures for the fixed, checksummed format-marker encoding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DurableFormatMarkerError {
    /// The marker length, magic, or numeric identity is malformed.
    Malformed,
    /// The marker encoding version is unknown.
    UnknownVersion,
    /// The marker checksum does not cover its exact prefix.
    ChecksumMismatch,
    /// The marker decodes but differs from this release's marker in some
    /// field: another release or build wrote it (`ADR-0399` decision 2).
    ManifestMismatch,
}

impl fmt::Display for DurableFormatMarkerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::Malformed => formatter.write_str("durable format marker is malformed"),
            Self::UnknownVersion => {
                formatter.write_str("durable format marker version is unsupported")
            }
            Self::ChecksumMismatch => {
                formatter.write_str("durable format marker checksum does not match")
            }
            Self::ManifestMismatch => {
                formatter.write_str("durable format marker does not match this release's format")
            }
        }
    }
}

impl Error for DurableFormatMarkerError {}

/// Encodes one `.riffdb-format-v2` marker in its fixed canonical 56-byte representation.
#[must_use]
pub fn encode_durable_format_marker(
    marker: DurableFormatMarker,
) -> [u8; DURABLE_FORMAT_MARKER_BYTES] {
    let mut encoded = [0_u8; DURABLE_FORMAT_MARKER_BYTES];
    encoded[..8].copy_from_slice(&DURABLE_FORMAT_MARKER_V2_MAGIC);
    encoded[8..10].copy_from_slice(&DURABLE_FORMAT_MARKER_VERSION.to_be_bytes());
    encoded[10..14].copy_from_slice(&marker.storage_epoch().get().to_be_bytes());
    encoded[14..16].copy_from_slice(&marker.physical_layout_version().to_be_bytes());
    encoded[16..20].copy_from_slice(&marker.min_reader_version().get().to_be_bytes());
    encoded[20..24].copy_from_slice(&marker.active_writer_version().get().to_be_bytes());
    let checksum: [u8; 32] = Sha256::digest(&encoded[..24]).into();
    encoded[24..].copy_from_slice(&checksum);
    encoded
}

/// Decodes and checks one exact `.riffdb-format-v2` marker without opening storage.
pub fn decode_durable_format_marker(
    encoded: &[u8],
) -> Result<DurableFormatMarker, DurableFormatMarkerError> {
    if encoded.len() != DURABLE_FORMAT_MARKER_BYTES
        || encoded[..8] != DURABLE_FORMAT_MARKER_V2_MAGIC
    {
        return Err(DurableFormatMarkerError::Malformed);
    }
    if u16::from_be_bytes([encoded[8], encoded[9]]) != DURABLE_FORMAT_MARKER_VERSION {
        return Err(DurableFormatMarkerError::UnknownVersion);
    }
    let checksum: [u8; 32] = Sha256::digest(&encoded[..24]).into();
    if encoded[24..] != checksum {
        return Err(DurableFormatMarkerError::ChecksumMismatch);
    }
    let epoch = u32::from_be_bytes(
        encoded[10..14]
            .try_into()
            .map_err(|_| DurableFormatMarkerError::Malformed)?,
    );
    let Some(storage_epoch) = StorageFormatEpoch::new(epoch) else {
        return Err(DurableFormatMarkerError::Malformed);
    };
    let physical_layout_version = u16::from_be_bytes([encoded[14], encoded[15]]);
    if physical_layout_version == 0 {
        return Err(DurableFormatMarkerError::Malformed);
    }
    let min_reader = u32::from_be_bytes(
        encoded[16..20]
            .try_into()
            .map_err(|_| DurableFormatMarkerError::Malformed)?,
    );
    let Some(min_reader_version) = DurableFormatReaderVersion::new(min_reader) else {
        return Err(DurableFormatMarkerError::Malformed);
    };
    let active_writer = u32::from_be_bytes(
        encoded[20..24]
            .try_into()
            .map_err(|_| DurableFormatMarkerError::Malformed)?,
    );
    Ok(DurableFormatMarker::new(
        storage_epoch,
        physical_layout_version,
        min_reader_version,
        FormatWriter::new(active_writer),
    ))
}

/// Encodes one legacy `.riffdb-format-v1` marker (used in refusal tests).
#[must_use]
pub fn encode_durable_format_marker_v1(
    marker: DurableFormatMarkerV1,
) -> [u8; DURABLE_FORMAT_MARKER_V1_BYTES] {
    let mut encoded = [0_u8; DURABLE_FORMAT_MARKER_V1_BYTES];
    encoded[..8].copy_from_slice(&DURABLE_FORMAT_MARKER_V1_MAGIC);
    encoded[8..10].copy_from_slice(&DURABLE_FORMAT_MARKER_VERSION_V1.to_be_bytes());
    encoded[10..14].copy_from_slice(&marker.identity().epoch().get().to_be_bytes());
    encoded[14..18].copy_from_slice(&marker.identity().writer().get().to_be_bytes());
    encoded[18..50].copy_from_slice(marker.registry_digest().as_bytes());
    encoded[50..82].copy_from_slice(marker.compatibility_fixture_digest().as_bytes());
    let checksum: [u8; 32] = Sha256::digest(&encoded[..82]).into();
    encoded[82..].copy_from_slice(&checksum);
    encoded
}

/// Decodes and checks one legacy `.riffdb-format-v1` marker without opening storage.
pub fn decode_durable_format_marker_v1(
    encoded: &[u8],
) -> Result<DurableFormatMarkerV1, DurableFormatMarkerError> {
    if encoded.len() != DURABLE_FORMAT_MARKER_V1_BYTES
        || encoded[..8] != DURABLE_FORMAT_MARKER_V1_MAGIC
    {
        return Err(DurableFormatMarkerError::Malformed);
    }
    if u16::from_be_bytes([encoded[8], encoded[9]]) != DURABLE_FORMAT_MARKER_VERSION_V1 {
        return Err(DurableFormatMarkerError::UnknownVersion);
    }
    let checksum: [u8; 32] = Sha256::digest(&encoded[..82]).into();
    if encoded[82..] != checksum {
        return Err(DurableFormatMarkerError::ChecksumMismatch);
    }
    let epoch = u32::from_be_bytes(
        encoded[10..14]
            .try_into()
            .map_err(|_| DurableFormatMarkerError::Malformed)?,
    );
    let Some(epoch) = AlphaFormatEpoch::new(epoch) else {
        return Err(DurableFormatMarkerError::Malformed);
    };
    let writer = u32::from_be_bytes(
        encoded[14..18]
            .try_into()
            .map_err(|_| DurableFormatMarkerError::Malformed)?,
    );
    let registry_digest = SchemaHash::from_bytes(
        encoded[18..50]
            .try_into()
            .map_err(|_| DurableFormatMarkerError::Malformed)?,
    );
    let compatibility_fixture_digest = CompatibilityFixtureDigest::from_bytes(
        encoded[50..82]
            .try_into()
            .map_err(|_| DurableFormatMarkerError::Malformed)?,
    );
    Ok(DurableFormatMarkerV1::new(
        DurableFormatIdentity::new(epoch, DurableFormatWriter(writer)),
        registry_digest,
        compatibility_fixture_digest,
    ))
}

/// The only operator actions a format comparison may prescribe.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum SafeFormatCommand {
    /// Keep the earlier binary to read the old data and create a new
    /// database with this release (`ADR-0399` decision 3); before 1.0 no
    /// release opens another release's format.
    CreateNewDatabase,
    /// Use the binary named by the database's retained manifest.
    UseMatchingBinary,
    /// This release's own inventory is incomplete or ambiguous, as an
    /// interrupted restore or initialization leaves it (AFC-003): rerun that
    /// operation with this release, or have an operator review the inventory.
    RerunInterruptedOperation,
    /// A newer release wrote the store, backup or archive (`ADR-0401`): run
    /// that release or a later one. The data is current; nothing was changed.
    UseNewerRelease,
}

impl SafeFormatCommand {
    /// Returns stable public-safe operator guidance.
    #[must_use]
    pub const fn render(self) -> &'static str {
        match self {
            Self::CreateNewDatabase => "create a new database with this release",
            Self::UseMatchingBinary => {
                "run the RiffDB binary matching the database format manifest"
            }
            Self::RerunInterruptedOperation => {
                "rerun the interrupted restore or initialization with this release, or have an operator review the database's marker files"
            }
            Self::UseNewerRelease => {
                "run the RiffDB release that wrote this database, or a later one"
            }
        }
    }
}

/// A positively selected compatible action. There is deliberately no force,
/// ignore, reset, best-effort, or caller-chosen decoder arm, and before 1.0
/// no transition from another release's format (`ADR-0399` decision 7).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DurableFormatAction {
    /// The database already matches this binary's active writer and layout.
    OpenCurrent,
}

/// One supported source-to-target release edge.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DurableFormatReleaseEdge {
    source_release: &'static str,
    target_release: &'static str,
    source: DurableFormatIdentity,
    target: DurableFormatIdentity,
    action: DurableFormatAction,
}

impl DurableFormatReleaseEdge {
    /// Returns the source binary release label retained for this edge.
    #[must_use]
    pub const fn source_release(self) -> &'static str {
        self.source_release
    }

    /// Returns the target binary release label that owns this edge.
    #[must_use]
    pub const fn target_release(self) -> &'static str {
        self.target_release
    }

    /// Returns the source identity.
    #[must_use]
    pub const fn source(self) -> DurableFormatIdentity {
        self.source
    }

    /// Returns the target identity.
    #[must_use]
    pub const fn target(self) -> DurableFormatIdentity {
        self.target
    }

    /// Returns the only supported action for this edge.
    #[must_use]
    pub const fn action(self) -> DurableFormatAction {
        self.action
    }
}

// ADR-0399 decision 5 (ADR-0384 decision 13), as ADR-0392 decision 8 advances
// it: the identity is the v2 marker at epoch 2, layout 1, writer 10, minimum
// reader 10, beside the permanent v1 fence marker at epoch 2, writer 10 with
// zero digests. The `<db>.derived` sidecar binding record (decision 9) and
// follower sidecar projection generations (decision 10) advance the writer
// identity above ADR-0422's writer 9, so every writer-9 or earlier store is
// refused. A release opens only this exact pair (ADR-0399 decision 2).
const CURRENT_EPOCH: AlphaFormatEpoch = AlphaFormatEpoch(NonZeroU32::MIN.saturating_add(1));
const CURRENT_WRITER: DurableFormatWriter = DurableFormatWriter(10);
const CURRENT_MIN_READER: DurableFormatReaderVersion =
    DurableFormatReaderVersion(NonZeroU32::MIN.saturating_add(9));
const CURRENT_BINARY_READER: DurableFormatReaderVersion = CURRENT_MIN_READER;
// A store records its instance identity from creation (ADR-0398 decision 2),
// so the current minimum reader already covers that floor.
const _: () = assert!(CURRENT_MIN_READER.0.get() >= STORE_INSTANCE_MIN_READER_VERSION.0.get());

const CURRENT_RELEASE: &str = env!("CARGO_PKG_VERSION");
const CURRENT_IDENTITY: DurableFormatIdentity =
    DurableFormatIdentity::new(CURRENT_EPOCH, CURRENT_WRITER);

// ADR-0399 decision 7: the release-pair table declares no edge; before 1.0 no
// release opens or advances another release's store.
const RELEASE_EDGES: &[DurableFormatReleaseEdge] = &[];

/// Exact generated durable-format statement carried by one release artifact.
#[derive(Clone, Copy, Debug)]
pub struct DurableFormatManifest {
    identity: DurableFormatIdentity,
    physical_layout_version: u16,
    min_reader_version: DurableFormatReaderVersion,
    binary_reader_version: DurableFormatReaderVersion,
    release: &'static str,
    release_edges: &'static [DurableFormatReleaseEdge],
    registry_digest: SchemaHash,
    compatibility_fixture_digest: CompatibilityFixtureDigest,
}

impl DurableFormatManifest {
    /// Returns the exact epoch/writer identity.
    #[must_use]
    pub const fn identity(self) -> DurableFormatIdentity {
        self.identity
    }

    /// Returns the storage format epoch.
    #[must_use]
    pub const fn epoch(self) -> AlphaFormatEpoch {
        self.identity.epoch()
    }

    /// Returns the writer identity.
    #[must_use]
    pub const fn writer(self) -> DurableFormatWriter {
        self.identity.writer()
    }

    /// Returns the concrete `redb` physical layout version.
    #[must_use]
    pub const fn physical_layout_version(self) -> u16 {
        self.physical_layout_version
    }

    /// Returns the minimum reader version required for records written by this binary.
    #[must_use]
    pub const fn min_reader_version(self) -> DurableFormatReaderVersion {
        self.min_reader_version
    }

    /// Returns the maximum reader version understood by this binary.
    #[must_use]
    pub const fn binary_reader_version(self) -> DurableFormatReaderVersion {
        self.binary_reader_version
    }

    /// Returns the release version that owns the manifest.
    #[must_use]
    pub const fn release(self) -> &'static str {
        self.release
    }

    /// Returns readable semantic storage versions.
    #[must_use]
    pub const fn readable_storage_versions(self) -> &'static [u32] {
        READABLE_STORAGE_VERSIONS
    }

    /// Returns writable semantic storage versions.
    #[must_use]
    pub const fn writable_storage_versions(self) -> &'static [u32] {
        WRITABLE_STORAGE_VERSIONS
    }

    /// Returns readable concrete redb layout generations.
    #[must_use]
    pub const fn readable_redb_layout_versions(self) -> &'static [u16] {
        READABLE_REDB_LAYOUT_VERSIONS
    }

    /// Returns writable concrete redb layout generations.
    #[must_use]
    pub const fn writable_redb_layout_versions(self) -> &'static [u16] {
        WRITABLE_REDB_LAYOUT_VERSIONS
    }

    /// Returns readable registry versions.
    #[must_use]
    pub const fn readable_registry_versions(self) -> &'static [u32] {
        READABLE_REGISTRY_VERSIONS
    }

    /// Returns writable registry versions.
    #[must_use]
    pub const fn writable_registry_versions(self) -> &'static [u32] {
        WRITABLE_REGISTRY_VERSIONS
    }

    /// Returns readable journal-frame versions.
    #[must_use]
    pub const fn readable_journal_frame_versions(self) -> &'static [u16] {
        READABLE_JOURNAL_FRAME_VERSIONS
    }

    /// Returns writable journal-frame versions.
    #[must_use]
    pub const fn writable_journal_frame_versions(self) -> &'static [u16] {
        WRITABLE_JOURNAL_FRAME_VERSIONS
    }

    /// Returns readable journal-extent versions.
    #[must_use]
    pub const fn readable_journal_extent_versions(self) -> &'static [u16] {
        READABLE_JOURNAL_EXTENT_VERSIONS
    }

    /// Returns writable journal-extent versions.
    #[must_use]
    pub const fn writable_journal_extent_versions(self) -> &'static [u16] {
        WRITABLE_JOURNAL_EXTENT_VERSIONS
    }

    /// Returns readable backup-manifest versions.
    #[must_use]
    pub const fn readable_backup_versions(self) -> &'static [u32] {
        READABLE_BACKUP_VERSIONS
    }

    /// Returns writable backup-manifest versions.
    #[must_use]
    pub const fn writable_backup_versions(self) -> &'static [u32] {
        WRITABLE_BACKUP_VERSIONS
    }

    /// Returns readable maintenance-receipt versions.
    #[must_use]
    pub const fn readable_receipt_versions(self) -> &'static [u32] {
        READABLE_RECEIPT_VERSIONS
    }

    /// Returns writable maintenance-receipt versions.
    #[must_use]
    pub const fn writable_receipt_versions(self) -> &'static [u32] {
        WRITABLE_RECEIPT_VERSIONS
    }

    /// Returns readable offline-maintenance receipt versions.
    #[must_use]
    pub const fn readable_offline_maintenance_receipt_versions(self) -> &'static [u32] {
        READABLE_OFFLINE_MAINTENANCE_RECEIPT_VERSIONS
    }

    /// Returns writable offline-maintenance receipt versions.
    #[must_use]
    pub const fn writable_offline_maintenance_receipt_versions(self) -> &'static [u32] {
        WRITABLE_OFFLINE_MAINTENANCE_RECEIPT_VERSIONS
    }

    /// Returns readable contract-migration check-receipt versions.
    #[must_use]
    pub const fn readable_contract_migration_check_receipt_versions(self) -> &'static [u32] {
        READABLE_CONTRACT_MIGRATION_CHECK_RECEIPT_VERSIONS
    }

    /// Returns writable contract-migration check-receipt versions.
    #[must_use]
    pub const fn writable_contract_migration_check_receipt_versions(self) -> &'static [u32] {
        WRITABLE_CONTRACT_MIGRATION_CHECK_RECEIPT_VERSIONS
    }

    /// Returns readable offline format-upgrade receipt versions.
    #[must_use]
    pub const fn readable_format_upgrade_receipt_versions(self) -> &'static [u16] {
        READABLE_FORMAT_UPGRADE_RECEIPT_VERSIONS
    }

    /// Returns writable offline format-upgrade receipt versions.
    #[must_use]
    pub const fn writable_format_upgrade_receipt_versions(self) -> &'static [u16] {
        WRITABLE_FORMAT_UPGRADE_RECEIPT_VERSIONS
    }

    /// Returns readable pre-open marker versions.
    #[must_use]
    pub const fn readable_format_marker_versions(self) -> &'static [u16] {
        READABLE_FORMAT_MARKER_VERSIONS
    }

    /// Returns writable pre-open marker versions.
    #[must_use]
    pub const fn writable_format_marker_versions(self) -> &'static [u16] {
        WRITABLE_FORMAT_MARKER_VERSIONS
    }

    /// Returns every accepted durable record schema.
    #[must_use]
    pub const fn readable_records(self) -> &'static [RecordSchema<'static>] {
        &riffdb_proto::durable::READABLE_RECORD_SCHEMAS
    }

    /// Returns every current writable durable record schema.
    #[must_use]
    pub const fn writable_records(self) -> &'static [RecordSchema<'static>] {
        &riffdb_proto::durable::WRITABLE_RECORD_SCHEMAS
    }

    /// Returns the exact current emitted record-registry digest.
    #[must_use]
    pub const fn registry_digest(self) -> SchemaHash {
        self.registry_digest
    }

    /// Returns every supported release transition.
    #[must_use]
    pub const fn release_edges(self) -> &'static [DurableFormatReleaseEdge] {
        self.release_edges
    }

    /// Returns the oldest retained source-release label accepted by this
    /// binary: only its own (`ADR-0399` decision 2).
    #[must_use]
    pub const fn minimum_supported_source_release(self) -> &'static str {
        CURRENT_RELEASE
    }

    /// Returns the newest source-release label accepted by this binary.
    #[must_use]
    pub const fn maximum_supported_source_release(self) -> &'static str {
        CURRENT_RELEASE
    }

    /// Returns the digest of the complete compatibility fixture inventory.
    #[must_use]
    pub const fn compatibility_fixture_digest(self) -> CompatibilityFixtureDigest {
        self.compatibility_fixture_digest
    }

    /// Physical writer downgrade remains unsupported.
    #[must_use]
    pub const fn downgrade_supported(self) -> bool {
        false
    }
}

/// Returns this binary's exact generated durable-format manifest.
#[must_use]
pub fn current_durable_format_manifest() -> DurableFormatManifest {
    let compatibility_fixture_digest = CompatibilityFixtureDigest::from_bytes(
        Sha256::digest(COMPATIBILITY_FIXTURE_INVENTORY).into(),
    );
    DurableFormatManifest {
        identity: CURRENT_IDENTITY,
        physical_layout_version: REDB_LAYOUT_VERSION,
        min_reader_version: CURRENT_MIN_READER,
        binary_reader_version: CURRENT_BINARY_READER,
        release: CURRENT_RELEASE,
        release_edges: RELEASE_EDGES,
        registry_digest: riffdb_proto::durable::record_registry_digest(),
        compatibility_fixture_digest,
    }
}

/// Returns the `.riffdb-format-v2` marker an initialized database written by this binary retains.
#[must_use]
pub fn current_durable_format_marker() -> DurableFormatMarker {
    let manifest = current_durable_format_manifest();
    DurableFormatMarker::new(
        manifest.epoch(),
        manifest.physical_layout_version(),
        manifest.min_reader_version(),
        manifest.writer(),
    )
}

/// Returns the permanent `.riffdb-format-v1` fence marker this release writes
/// first beside every store and backup (`ADR-0399` decision 5, CVT-013): the
/// current epoch and writer with zero registry and compatibility digests, so
/// a release that reads only v1 markers refuses the store.
#[must_use]
pub fn current_durable_format_fence_marker() -> DurableFormatMarkerV1 {
    DurableFormatMarkerV1::new(
        CURRENT_IDENTITY,
        SchemaHash::from_bytes([0; 32]),
        CompatibilityFixtureDigest::from_bytes([0; 32]),
    )
}

/// Verifies a `.riffdb-format-v2` marker against this binary's exact
/// `(epoch, layout, reader, writer)` (`ADR-0399` decision 2): only an equal
/// marker opens, and no marker is advanced.
pub fn preflight_durable_format_marker(
    marker: DurableFormatMarker,
) -> Result<DurableFormatAction, DurableFormatMarkerError> {
    preflight_marker_for_manifest(marker, current_durable_format_manifest())
}

/// Evaluates a `.riffdb-format-v2` marker against an explicit manifest: the
/// marker opens only when every field equals the manifest's.
pub fn preflight_marker_for_manifest(
    marker: DurableFormatMarker,
    manifest: DurableFormatManifest,
) -> Result<DurableFormatAction, DurableFormatMarkerError> {
    if marker.storage_epoch() == manifest.epoch()
        && marker.physical_layout_version() == manifest.physical_layout_version()
        && marker.min_reader_version() == manifest.min_reader_version()
        && marker.active_writer_version() == manifest.writer()
    {
        Ok(DurableFormatAction::OpenCurrent)
    } else {
        Err(DurableFormatMarkerError::ManifestMismatch)
    }
}

/// Typed, redacted incompatibility returned before any database mutation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DurableFormatPreflightError {
    current: DurableFormatIdentity,
    binary: DurableFormatIdentity,
    next_command: SafeFormatCommand,
}

impl DurableFormatPreflightError {
    /// The typed unsupported-format refusal of a store, backup or archive
    /// whose decoded retained identity `current` is not this binary's
    /// (`ADR-0399` decision 3). A newer identity names the newer release
    /// (`ADR-0401`); every other identity names a new database.
    #[must_use]
    pub fn unsupported_format(current: DurableFormatIdentity) -> Self {
        Self::refusal(current, current_durable_format_manifest().identity())
    }

    fn refusal(current: DurableFormatIdentity, binary: DurableFormatIdentity) -> Self {
        Self {
            current,
            binary,
            next_command: if current.is_newer_than(binary) {
                SafeFormatCommand::UseNewerRelease
            } else {
                SafeFormatCommand::CreateNewDatabase
            },
        }
    }

    /// Whether a newer release than this binary wrote the retained identity.
    #[must_use]
    pub const fn is_newer_release(self) -> bool {
        matches!(self.next_command, SafeFormatCommand::UseNewerRelease)
    }

    /// The closed storage remedy this refusal names.
    #[must_use]
    pub const fn remedy(self) -> FormatRemedy {
        if self.is_newer_release() {
            FormatRemedy::UseNewerRelease
        } else {
            FormatRemedy::CreateNewDatabase
        }
    }

    /// The typed storage refusal carrying this refusal's remedy and cause.
    #[must_use]
    pub const fn storage_error(self) -> StorageError {
        StorageError::unsupported_format(
            self,
            self.remedy(),
            if self.is_newer_release() {
                FormatRefusalCause::NewerRelease
            } else {
                FormatRefusalCause::EarlierRelease
            },
        )
    }

    /// Returns the retained database identity.
    #[must_use]
    pub const fn current(self) -> DurableFormatIdentity {
        self.current
    }

    /// Returns this binary's identity.
    #[must_use]
    pub const fn binary(self) -> DurableFormatIdentity {
        self.binary
    }

    /// Returns the only safe next action.
    #[must_use]
    pub const fn next_command(self) -> SafeFormatCommand {
        self.next_command
    }
}

impl fmt::Display for DurableFormatPreflightError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let remedy = self.remedy();
        if self.is_newer_release() {
            write!(
                formatter,
                "unsupported_format: {}; retained=alpha-{}.{} binary=alpha-{}.{}; action={}; fix={}; next: {}",
                remedy.safe_message(),
                self.current.epoch().get(),
                self.current.writer().get(),
                self.binary.epoch().get(),
                self.binary.writer().get(),
                remedy.as_str(),
                remedy.fix(),
                self.next_command.render()
            )
        } else {
            write!(
                formatter,
                "unsupported_format: this release does not open data written by another release; retained=alpha-{}.{} binary=alpha-{}.{}; action={}; next: {}",
                self.current.epoch().get(),
                self.current.writer().get(),
                self.binary.epoch().get(),
                self.binary.writer().get(),
                remedy.as_str(),
                self.next_command.render()
            )
        }
    }
}

impl Error for DurableFormatPreflightError {}

/// Selects only a manifest-declared action for one retained identity.
pub fn preflight_durable_format(
    current: DurableFormatIdentity,
) -> Result<DurableFormatAction, DurableFormatPreflightError> {
    preflight_for_manifest(current, current_durable_format_manifest())
}

fn preflight_for_manifest(
    current: DurableFormatIdentity,
    manifest: DurableFormatManifest,
) -> Result<DurableFormatAction, DurableFormatPreflightError> {
    let binary = manifest.identity();
    if current == binary {
        return Ok(DurableFormatAction::OpenCurrent);
    }
    Err(DurableFormatPreflightError::refusal(current, binary))
}

/// Fixed canonical byte length of one `<db>.derived` sidecar binding record (`ADR-0392` Decision 9).
///
/// Layout: `b"RDBSCB01"` (8B) | `version: u16 BE = 1` (2B) | `reserved: u16 BE = 0` (2B)
/// | `database_id: [u8; 16]` (16B) | `history_incarnation: u64 BE` (8B) | `sha256` (32B) = 68 bytes.
pub const SIDECAR_BINDING_V1_BYTES: usize = 68;
const SIDECAR_BINDING_V1_MAGIC: [u8; 8] = *b"RDBSCB01";
const SIDECAR_BINDING_V1_VERSION: u16 = 1;

/// Durable binding stored inside `<db>.derived` linking the sidecar to one
/// primary database identity and allocation-history incarnation (`ADR-0392` Decision 9).
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct StoredSidecarBindingV1 {
    database_id: riffdb_types::DatabaseId,
    history_incarnation: u64,
}

impl StoredSidecarBindingV1 {
    /// Constructs a validated sidecar binding (`history_incarnation >= 1`).
    pub fn new(
        database_id: riffdb_types::DatabaseId,
        history_incarnation: u64,
    ) -> Result<Self, DurableFormatMarkerError> {
        if history_incarnation < crate::HISTORY_INCARNATION_INITIAL {
            return Err(DurableFormatMarkerError::Malformed);
        }
        Ok(Self {
            database_id,
            history_incarnation,
        })
    }

    /// Returns the bound primary database identifier.
    #[must_use]
    pub const fn database_id(self) -> riffdb_types::DatabaseId {
        self.database_id
    }

    /// Returns the bound allocation-history incarnation.
    #[must_use]
    pub const fn history_incarnation(self) -> u64 {
        self.history_incarnation
    }
}

/// Encodes one `<db>.derived` sidecar binding record (`ADR-0392` Decision 9).
#[must_use]
pub fn encode_sidecar_binding_v1(
    binding: StoredSidecarBindingV1,
) -> [u8; SIDECAR_BINDING_V1_BYTES] {
    let mut encoded = [0_u8; SIDECAR_BINDING_V1_BYTES];
    encoded[..8].copy_from_slice(&SIDECAR_BINDING_V1_MAGIC);
    encoded[8..10].copy_from_slice(&SIDECAR_BINDING_V1_VERSION.to_be_bytes());
    encoded[10..12].copy_from_slice(&0_u16.to_be_bytes());
    encoded[12..28].copy_from_slice(binding.database_id.as_bytes());
    encoded[28..36].copy_from_slice(&binding.history_incarnation.to_be_bytes());
    let checksum: [u8; 32] = Sha256::digest(&encoded[..36]).into();
    encoded[36..].copy_from_slice(&checksum);
    encoded
}

/// Decodes and authenticates one `<db>.derived` sidecar binding record (`ADR-0392` Decision 9).
pub fn decode_sidecar_binding_v1(
    encoded: &[u8],
) -> Result<StoredSidecarBindingV1, DurableFormatMarkerError> {
    if encoded.len() != SIDECAR_BINDING_V1_BYTES || encoded[..8] != SIDECAR_BINDING_V1_MAGIC {
        return Err(DurableFormatMarkerError::Malformed);
    }
    if u16::from_be_bytes([encoded[8], encoded[9]]) != SIDECAR_BINDING_V1_VERSION {
        return Err(DurableFormatMarkerError::UnknownVersion);
    }
    if u16::from_be_bytes([encoded[10], encoded[11]]) != 0 {
        return Err(DurableFormatMarkerError::Malformed);
    }
    let checksum: [u8; 32] = Sha256::digest(&encoded[..36]).into();
    if encoded[36..] != checksum {
        return Err(DurableFormatMarkerError::ChecksumMismatch);
    }
    let raw_id: [u8; 16] = encoded[12..28]
        .try_into()
        .map_err(|_| DurableFormatMarkerError::Malformed)?;
    let database_id = riffdb_types::DatabaseId::from_bytes(raw_id)
        .map_err(|_| DurableFormatMarkerError::Malformed)?;
    let history_incarnation = u64::from_be_bytes(
        encoded[28..36]
            .try_into()
            .map_err(|_| DurableFormatMarkerError::Malformed)?,
    );
    StoredSidecarBindingV1::new(database_id, history_incarnation)
}

#[cfg(test)]
mod format_v2_tests {
    use super::*;

    // req: PRJ-004, REC-003
    #[test]
    fn sidecar_binding_v1_round_trips_matches_frozen_fixture_and_refuses_tampering() {
        let frozen = include_str!("../../../fixtures/compatibility/sidecar-binding-v1.hex");
        let line = frozen
            .lines()
            .find(|line| !line.starts_with('#') && !line.is_empty())
            .expect("frozen sidecar binding line");
        let db_id = riffdb_types::DatabaseId::from_bytes([
            0x01, 0x8f, 0x6a, 0x00, 0x00, 0x00, 0x70, 0x11, 0x80, 0x22, 0x33, 0x44, 0x55, 0x66,
            0x77, 0x88,
        ])
        .unwrap();
        let binding = StoredSidecarBindingV1::new(db_id, 1).unwrap();
        let encoded = encode_sidecar_binding_v1(binding);
        assert_eq!(hex(&encoded), line);
        assert_eq!(decode_sidecar_binding_v1(&encoded), Ok(binding));

        let mut tampered = encoded;
        tampered[35] ^= 0x01;
        assert_eq!(
            decode_sidecar_binding_v1(&tampered),
            Err(DurableFormatMarkerError::ChecksumMismatch)
        );
        assert_eq!(
            StoredSidecarBindingV1::new(db_id, 0),
            Err(DurableFormatMarkerError::Malformed)
        );
        let mut unknown_ver = encoded;
        unknown_ver[9] = 2;
        assert_eq!(
            decode_sidecar_binding_v1(&unknown_ver),
            Err(DurableFormatMarkerError::UnknownVersion)
        );
        assert_eq!(
            decode_sidecar_binding_v1(&encoded[..67]),
            Err(DurableFormatMarkerError::Malformed)
        );
    }

    // req: AFC-001, AFC-002, AFC-013, CVT-013, REC-005, REC-006, REC-007, STO-030, STO-032
    #[test]
    fn marker_v2_is_semver_decoupled_and_opens_only_the_exact_release_pair() {
        let manifest = current_durable_format_manifest();
        assert_eq!(manifest.epoch(), StorageFormatEpoch::new(2).unwrap());
        assert_eq!(manifest.writer(), FormatWriter::new(10));
        assert_eq!(manifest.min_reader_version().get(), 10);
        assert!(manifest.release_edges().is_empty());

        // The frozen release pair (ADR-0399 decision 5, CVT-013).
        let frozen = include_str!("../../../fixtures/compatibility/release-format-markers-v1.hex");
        let mut lines = frozen
            .lines()
            .filter(|line| !line.starts_with('#') && !line.is_empty());
        let fence = encode_durable_format_marker_v1(current_durable_format_fence_marker());
        assert_eq!(Some(hex(&fence).as_str()), lines.next());
        let current = current_durable_format_marker();
        let encoded = encode_durable_format_marker(current);
        assert_eq!(Some(hex(&encoded).as_str()), lines.next());
        assert_eq!(
            decode_durable_format_marker_v1(&fence),
            Ok(current_durable_format_fence_marker())
        );
        assert_eq!(decode_durable_format_marker(&encoded), Ok(current));
        assert_eq!(
            preflight_durable_format_marker(current),
            Ok(DurableFormatAction::OpenCurrent)
        );

        // Every other field value is refused: no advance and no upgrade.
        for (epoch, layout, min_reader, writer) in [
            (1, REDB_LAYOUT_VERSION, 1, 5),
            (2, REDB_LAYOUT_VERSION, 1, 0),
            (2, REDB_LAYOUT_VERSION, 1, 1),
            (2, REDB_LAYOUT_VERSION, 1, 2),
            (2, REDB_LAYOUT_VERSION, 2, 3),
            (2, REDB_LAYOUT_VERSION, 4, 4),
            (2, REDB_LAYOUT_VERSION, 5, 5),
            // Earlier identities (ADR-0039 Amendment 2 decision 7, ADR-0420, ADR-0422, ADR-0392).
            (2, REDB_LAYOUT_VERSION, 6, 6),
            (2, REDB_LAYOUT_VERSION, 7, 7),
            (2, REDB_LAYOUT_VERSION, 8, 8),
            (2, REDB_LAYOUT_VERSION, 9, 9),
            (2, REDB_LAYOUT_VERSION, 9, 10),
            (2, REDB_LAYOUT_VERSION, 11, 10),
            (2, REDB_LAYOUT_VERSION, 10, 11),
            (2, REDB_LAYOUT_VERSION + 1, 10, 10),
            (3, REDB_LAYOUT_VERSION, 10, 10),
        ] {
            let other = DurableFormatMarker::new(
                StorageFormatEpoch::new(epoch).unwrap(),
                layout,
                DurableFormatReaderVersion::new(min_reader).unwrap(),
                FormatWriter::new(writer),
            );
            assert_eq!(
                preflight_durable_format_marker(other),
                Err(DurableFormatMarkerError::ManifestMismatch)
            );
            if other.identity() != current.identity() {
                let error = preflight_durable_format(other.identity()).unwrap_err();
                let text = error.to_string();
                assert!(text.contains("unsupported_format"), "{text}");
                // ADR-0401: (2, 10, 11) and (3, 10, 10) are newer than the binary.
                let newer = (epoch, writer) == (2, 11) || epoch == 3;
                if newer {
                    assert_eq!(error.next_command(), SafeFormatCommand::UseNewerRelease);
                    assert_eq!(error.remedy(), FormatRemedy::UseNewerRelease);
                    assert!(text.contains("action=use_newer_release"), "{text}");
                    assert!(!text.contains("create"), "{text}");
                } else {
                    assert_eq!(error.next_command(), SafeFormatCommand::CreateNewDatabase);
                    assert_eq!(error.remedy(), FormatRemedy::CreateNewDatabase);
                    assert!(text.contains("action=create_new_database"), "{text}");
                }
            }
        }
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }
    // req: AFC-001, AFC-002, AFC-013
    #[test]
    fn marker_v2_and_legacy_v1_reject_corruption_and_truncation() {
        let current = current_durable_format_marker();
        let encoded = encode_durable_format_marker(current);
        assert_eq!(
            decode_durable_format_marker(&encoded[..encoded.len() - 1]),
            Err(DurableFormatMarkerError::Malformed)
        );
        let mut flipped = encoded;
        flipped[DURABLE_FORMAT_MARKER_BYTES - 1] ^= 1;
        assert_eq!(
            decode_durable_format_marker(&flipped),
            Err(DurableFormatMarkerError::ChecksumMismatch)
        );
        let mut bad_ver = encoded;
        bad_ver[8..10].copy_from_slice(&99_u16.to_be_bytes());
        assert_eq!(
            decode_durable_format_marker(&bad_ver),
            Err(DurableFormatMarkerError::UnknownVersion)
        );

        let v1 = DurableFormatMarkerV1::new(
            DurableFormatIdentity::new(StorageFormatEpoch::new(1).unwrap(), FormatWriter::new(4)),
            SchemaHash::from_bytes([0x11; 32]),
            CompatibilityFixtureDigest::from_bytes([0x22; 32]),
        );
        let v1_bytes = encode_durable_format_marker_v1(v1);
        assert_eq!(decode_durable_format_marker_v1(&v1_bytes), Ok(v1));
        assert_eq!(
            decode_durable_format_marker(&v1_bytes),
            Err(DurableFormatMarkerError::Malformed)
        );
    }
}
