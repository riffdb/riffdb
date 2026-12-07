#![expect(
    clippy::expect_used,
    reason = "the fixed durable-format digest key identifier is nonzero"
)]

//! Source-free durable-format comparison before redb may open for mutation
//! (`ADR-0399` decision 2): a store opens only when its marker pair equals
//! this binary's exactly; every other inventory is refused unchanged.

use std::error::Error;
use std::ffi::OsString;
use std::fmt;
use std::path::{Path, PathBuf};

use crate::media::{JournalMedia, RealJournalMedia};
use riffdb_storage_api::{
    DURABLE_FORMAT_MARKER_BYTES, DURABLE_FORMAT_MARKER_V1_BYTES, DurableFormatIdentity,
    DurableFormatMarker, DurableFormatMarkerError, DurableFormatMarkerV1,
    DurableFormatPreflightError, SafeFormatCommand, current_durable_format_fence_marker,
    current_durable_format_manifest, current_durable_format_marker, decode_durable_format_marker,
    decode_durable_format_marker_v1, encode_durable_format_marker, encode_durable_format_marker_v1,
};

const MARKER_SUFFIX: &str = ".riffdb-format-v2";
const MARKER_STAGING_SUFFIX: &str = ".riffdb-format-v2.staging";
const FENCE_MARKER_SUFFIX: &str = ".riffdb-format-v1";
const FENCE_MARKER_STAGING_SUFFIX: &str = ".riffdb-format-v1.staging";

/// Closed pre-open state for one redb database path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RedbDurableFormatPreflight {
    /// No database exists and the markers are absent or this release's own
    /// interrupted initialization; Fresh V3 creation is allowed.
    InitializeCurrent,
    /// The exact current marker pair is present and checked.
    OpenCurrent,
}

/// Safe pre-open failures that retain no filesystem path or data value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RedbDurableFormatPreflightError {
    /// Filesystem metadata or bounded reads were unavailable.
    Unavailable,
    /// Database/marker presence was ambiguous and cannot authorize creation.
    AmbiguousInventory,
    /// The marker was malformed, corrupt, or of an unknown encoding version.
    Marker(DurableFormatMarkerError),
    /// The typed unsupported-format refusal (`ADR-0399` decision 3): another
    /// release or build wrote the store, and this release opens only its own.
    Unsupported(DurableFormatPreflightError),
    /// The store's markers are this release's but its durability journal is
    /// the legacy (pre-extent) encoding of an earlier release, empty or not
    /// (`ADR-0407` decision 4). Never migrated; the retained identity is not
    /// decodable from the journal, so only the binary's is named.
    EarlierJournalEncoding,
    /// The database path holds a file with no format marker that is not a
    /// redb container at all, so no release of RiffDB wrote it. It is the
    /// unsupported-format refusal (CVT-012) with reason `not_a_store`, and no
    /// retained identity is guessed for it (AFC-003).
    NotAStore,
}

impl RedbDurableFormatPreflightError {
    /// Returns the retained identity when it was decoded and refused as
    /// another release's format. Corrupt or ambiguous bytes deliberately
    /// remain `None` rather than exposing a guessed identity.
    #[must_use]
    pub const fn current_identity(self) -> Option<DurableFormatIdentity> {
        match self {
            Self::Unsupported(error) => Some(error.current()),
            Self::Unavailable
            | Self::AmbiguousInventory
            | Self::Marker(_)
            | Self::EarlierJournalEncoding
            | Self::NotAStore => None,
        }
    }

    /// Returns this binary's exact immutable format identity.
    #[must_use]
    pub fn binary_identity(self) -> DurableFormatIdentity {
        current_durable_format_manifest().identity()
    }

    /// Returns the sole safe recovery command without admitting force/reset.
    #[must_use]
    pub const fn next_command(self) -> SafeFormatCommand {
        match self {
            Self::Unsupported(error) => error.next_command(),
            Self::AmbiguousInventory => SafeFormatCommand::RerunInterruptedOperation,
            Self::EarlierJournalEncoding | Self::NotAStore => SafeFormatCommand::CreateNewDatabase,
            Self::Unavailable | Self::Marker(_) => SafeFormatCommand::UseMatchingBinary,
        }
    }
}

impl fmt::Display for RedbDurableFormatPreflightError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::Unavailable => formatter.write_str("durable format preflight is unavailable"),
            Self::AmbiguousInventory => {
                formatter.write_str("database and durable format marker inventory is ambiguous")
            }
            Self::Marker(error) => error.fmt(formatter),
            Self::Unsupported(error) => return error.fmt(formatter),
            Self::EarlierJournalEncoding => {
                let binary = self.binary_identity();
                return write!(
                    formatter,
                    "unsupported_format: this release does not read a durability journal written by an earlier release; reason=earlier_journal_encoding binary=alpha-{}.{}; action=create_new_database; next: {}",
                    binary.epoch().get(),
                    binary.writer().get(),
                    self.next_command().render()
                );
            }
            Self::NotAStore => {
                let binary = self.binary_identity();
                return write!(
                    formatter,
                    "unsupported_format: the file at the database path is not a RiffDB store; reason=not_a_store binary=alpha-{}.{}; action=create_new_database; next: {}",
                    binary.epoch().get(),
                    binary.writer().get(),
                    self.next_command().render()
                );
            }
        }?;
        let binary = self.binary_identity();
        write!(
            formatter,
            "; current=unknown binary=alpha-{}.{}; next: {}",
            binary.epoch().get(),
            binary.writer().get(),
            self.next_command().render()
        )
    }
}

impl Error for RedbDurableFormatPreflightError {}

/// Returns the fixed `.riffdb-format-v2` sibling marker path for backup and startup inventory.
#[must_use]
pub fn durable_format_marker_path(database_path: &Path) -> PathBuf {
    sibling_with_suffix(database_path, MARKER_SUFFIX)
}

/// Returns the `.riffdb-format-v1` sibling path: the permanent fence marker
/// of this release's stores, or the marker of an epoch-1 store.
#[must_use]
pub fn durable_format_fence_marker_path(database_path: &Path) -> PathBuf {
    sibling_with_suffix(database_path, FENCE_MARKER_SUFFIX)
}

/// Compares immutable path/marker identity without opening redb.
pub fn preflight_durable_format_path(
    database_path: &Path,
) -> Result<RedbDurableFormatPreflight, RedbDurableFormatPreflightError> {
    preflight_durable_format_path_with_media(&RealJournalMedia, database_path)
}

/// Media-parameterized preflight so a simulated open is simulated from its
/// first filesystem touch (ADR-0113 Phase 1 item 2).
///
/// `ADR-0399` decision 2: no store, or only this release's interrupted
/// initialization, admits Fresh V3 creation; a store opens only when both
/// markers equal this release's; every other decodable inventory is the typed
/// unsupported-format refusal; corrupt, empty or ambiguous markers keep their
/// AFC-003 refusals. Nothing is written.
pub(crate) fn preflight_durable_format_path_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
) -> Result<RedbDurableFormatPreflight, RedbDurableFormatPreflightError> {
    let marker_path = durable_format_marker_path(database_path);
    let fence_path = durable_format_fence_marker_path(database_path);
    let database = metadata_state(media, database_path)?;
    let marker_state = metadata_state(media, &marker_path)?;
    let fence_state = metadata_state(media, &fence_path)?;
    let marker = match marker_state {
        FileState::Absent | FileState::Empty => None,
        FileState::Present => Some(read_marker(media, &marker_path)?),
    };
    let fence = match fence_state {
        FileState::Absent | FileState::Empty => None,
        FileState::Present => Some(read_legacy_v1_marker(media, &fence_path)?),
    };
    let current_marker = marker.is_none_or(|marker| marker == current_durable_format_marker());
    let current_fence = fence.is_none_or(|fence| fence == current_durable_format_fence_marker());
    if !(current_marker && current_fence) {
        // Any decoded marker of another release or build refuses, whatever
        // else is present, an empty partner marker included.
        return Err(unsupported(marker, fence));
    }
    if marker_state == FileState::Empty || fence_state == FileState::Empty {
        return Err(RedbDurableFormatPreflightError::AmbiguousInventory);
    }
    match (database, marker.is_some(), fence.is_some()) {
        // Creation writes the fence first, then the v2 marker, then the
        // container: no store, or the fence alone, resumes it.
        (FileState::Absent | FileState::Empty, _, true)
        | (FileState::Absent | FileState::Empty, false, false) => {
            Ok(RedbDurableFormatPreflight::InitializeCurrent)
        }
        (FileState::Present, true, true) => {
            if crate::journal::journal_is_legacy_encoding(media, database_path) {
                return Err(RedbDurableFormatPreflightError::EarlierJournalEncoding);
            }
            Ok(RedbDurableFormatPreflight::OpenCurrent)
        }
        // A redb store no marker describes is an earlier release's (writer
        // 0); a file that is not a redb container is no release's store.
        (FileState::Present, false, false) => {
            if is_redb_container(media, database_path)? {
                Err(unsupported(None, None))
            } else {
                Err(RedbDurableFormatPreflightError::NotAStore)
            }
        }
        // Only this release's markers, but not its pair: an interrupted
        // restore or publication cut before the v2 marker, or a v2 marker
        // whose fence is gone. Never another release's (AFC-003).
        (_, true, false) | (FileState::Present, false, true) => {
            Err(RedbDurableFormatPreflightError::AmbiguousInventory)
        }
    }
}

/// Checks a staged sibling database: its v2 marker must be this release's,
/// and a fence beside it, when the stage's own open wrote one, must be this
/// release's too. Publication replaces only the target's v2 marker; the
/// target carries, or is given, this release's fence.
pub(crate) fn preflight_staged_durable_format_path(
    stage: &Path,
) -> Result<RedbDurableFormatPreflight, RedbDurableFormatPreflightError> {
    let media = &RealJournalMedia;
    let marker_path = durable_format_marker_path(stage);
    let fence_path = durable_format_fence_marker_path(stage);
    if metadata_state(media, stage)? != FileState::Present
        || metadata_state(media, &marker_path)? != FileState::Present
    {
        return Err(RedbDurableFormatPreflightError::AmbiguousInventory);
    }
    let fence = match metadata_state(media, &fence_path)? {
        FileState::Absent => None,
        FileState::Present => Some(read_legacy_v1_marker(media, &fence_path)?),
        FileState::Empty => return Err(RedbDurableFormatPreflightError::AmbiguousInventory),
    };
    let marker = read_marker(media, &marker_path)?;
    if marker == current_durable_format_marker()
        && fence.is_none_or(|fence| fence == current_durable_format_fence_marker())
    {
        Ok(RedbDurableFormatPreflight::OpenCurrent)
    } else {
        Err(unsupported(Some(marker), fence))
    }
}

/// The retained identity a refusal names: the v2 marker's, else the v1
/// marker's, else the unmarked writer 0 of the current epoch.
fn unsupported(
    marker: Option<DurableFormatMarker>,
    fence: Option<DurableFormatMarkerV1>,
) -> RedbDurableFormatPreflightError {
    let retained = marker
        .map(DurableFormatMarker::identity)
        .or_else(|| fence.map(DurableFormatMarkerV1::identity))
        .unwrap_or_else(|| {
            DurableFormatIdentity::new(
                current_durable_format_manifest().epoch(),
                riffdb_storage_api::DurableFormatWriter::new(0),
            )
        });
    RedbDurableFormatPreflightError::Unsupported(DurableFormatPreflightError::unsupported_format(
        retained,
    ))
}

/// Publishes current initialization intent before redb may create a container.
#[cfg(test)]
pub(crate) fn publish_initialized_current_marker(
    database_path: &Path,
    preflight: RedbDurableFormatPreflight,
) -> Result<(), RedbDurableFormatPreflightError> {
    publish_initialized_current_marker_with_media(&RealJournalMedia, database_path, preflight)
}

/// Writes the fence marker first, then the v2 marker (`ADR-0399` decision 5),
/// each idempotently over this release's own interrupted initialization.
pub(crate) fn publish_initialized_current_marker_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
    preflight: RedbDurableFormatPreflight,
) -> Result<(), RedbDurableFormatPreflightError> {
    if preflight != RedbDurableFormatPreflight::InitializeCurrent {
        return Err(RedbDurableFormatPreflightError::AmbiguousInventory);
    }
    ensure_current_fence_with_media(media, database_path)?;
    publish_marker_bytes(media, database_path, current_durable_format_marker(), None)
}

/// Ensures the permanent fence marker beside `database_path` is this
/// release's: an absent fence is written durably, an equal one is kept and
/// any other refuses unchanged. Every path that places a store at a new
/// location calls it before its v2 marker exists (CVT-013).
pub(crate) fn ensure_current_fence(
    database_path: &Path,
) -> Result<(), RedbDurableFormatPreflightError> {
    ensure_current_fence_with_media(&RealJournalMedia, database_path)
}

pub(crate) fn ensure_current_fence_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
) -> Result<(), RedbDurableFormatPreflightError> {
    let fence_path = durable_format_fence_marker_path(database_path);
    let expected = current_durable_format_fence_marker();
    match metadata_state(media, &fence_path)? {
        FileState::Present => {
            let observed = read_legacy_v1_marker(media, &fence_path)?;
            return if observed == expected {
                Ok(())
            } else {
                Err(unsupported(None, Some(observed)))
            };
        }
        FileState::Empty => return Err(RedbDurableFormatPreflightError::AmbiguousInventory),
        FileState::Absent => {}
    }
    let staging_path = sibling_with_suffix(database_path, FENCE_MARKER_STAGING_SUFFIX);
    write_staged_then_rename(
        media,
        &staging_path,
        &fence_path,
        &encode_durable_format_marker_v1(expected),
        true,
    )
}

/// Qualifies the reader floor before the Standard writer can emit a saga
/// frame. This release's minimum reader (4) is above the saga journal's (2),
/// so the check only confirms the exact current marker and syncs its
/// directory; it never writes a marker.
pub(crate) fn fence_saga_journal_reader(
    media: &dyn JournalMedia,
    database_path: &Path,
) -> Result<(), RedbDurableFormatPreflightError> {
    let marker_path = durable_format_marker_path(database_path);
    let current = read_marker(media, &marker_path)?;
    if current != current_durable_format_marker()
        || current.min_reader_version() < riffdb_storage_api::SAGA_JOURNAL_MIN_READER_VERSION
    {
        return Err(RedbDurableFormatPreflightError::AmbiguousInventory);
    }
    // A previous process may have stopped after rename and before syncing
    // the directory. Qualify this floor before the first append in this process.
    media
        .sync_parent_all(&marker_path)
        .map_err(|_| RedbDurableFormatPreflightError::Unavailable)
}

fn publish_marker_bytes(
    media: &dyn JournalMedia,
    database_path: &Path,
    target_marker: DurableFormatMarker,
    expected_witness: Option<RedbDurableFormatPreflight>,
) -> Result<(), RedbDurableFormatPreflightError> {
    let marker_path = durable_format_marker_path(database_path);
    if media
        .try_exists(&marker_path)
        .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?
    {
        let observed = read_marker(media, &marker_path)?;
        if observed == target_marker {
            return Ok(());
        }
        if expected_witness.is_none() {
            return Err(RedbDurableFormatPreflightError::AmbiguousInventory);
        }
    }
    replace_marker_bytes(
        media,
        database_path,
        target_marker,
        expected_witness.is_some(),
    )
}

fn replace_marker_bytes(
    media: &dyn JournalMedia,
    database_path: &Path,
    target_marker: DurableFormatMarker,
    replace: bool,
) -> Result<(), RedbDurableFormatPreflightError> {
    write_staged_then_rename(
        media,
        &sibling_with_suffix(database_path, MARKER_STAGING_SUFFIX),
        &durable_format_marker_path(database_path),
        &encode_durable_format_marker(target_marker),
        replace,
    )
}

fn write_staged_then_rename(
    media: &dyn JournalMedia,
    staging_path: &Path,
    target_path: &Path,
    encoded: &[u8],
    replace_staging: bool,
) -> Result<(), RedbDurableFormatPreflightError> {
    if replace_staging
        && media
            .try_exists(staging_path)
            .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?
    {
        media
            .remove_file(staging_path)
            .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
    }
    let mut staging = media
        .create_new_write_only(staging_path)
        .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
    let result = (|| {
        staging
            .write_all(encoded)
            .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
        staging
            .sync_all()
            .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
        drop(staging);
        media
            .rename(staging_path, target_path)
            .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
        media
            .sync_parent_all(target_path)
            .map_err(|_| RedbDurableFormatPreflightError::Unavailable)
    })();
    if result.is_err() {
        let _ = media.remove_file(staging_path);
    }
    result
}

pub(crate) fn read_marker(
    media: &dyn JournalMedia,
    marker_path: &Path,
) -> Result<DurableFormatMarker, RedbDurableFormatPreflightError> {
    let metadata = media
        .metadata(marker_path)
        .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
    if metadata.len != u64::try_from(DURABLE_FORMAT_MARKER_BYTES).expect("marker length fits u64") {
        return Err(RedbDurableFormatPreflightError::Marker(
            DurableFormatMarkerError::Malformed,
        ));
    }
    let mut file = media
        .open_read(marker_path)
        .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
    let mut encoded = [0_u8; DURABLE_FORMAT_MARKER_BYTES];
    file.read_exact(&mut encoded)
        .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
    decode_durable_format_marker(&encoded).map_err(RedbDurableFormatPreflightError::Marker)
}

pub(crate) fn read_legacy_v1_marker(
    media: &dyn JournalMedia,
    marker_path: &Path,
) -> Result<DurableFormatMarkerV1, RedbDurableFormatPreflightError> {
    let metadata = media
        .metadata(marker_path)
        .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
    if metadata.len
        != u64::try_from(DURABLE_FORMAT_MARKER_V1_BYTES).expect("v1 marker length fits u64")
    {
        return Err(RedbDurableFormatPreflightError::Marker(
            DurableFormatMarkerError::Malformed,
        ));
    }
    let mut file = media
        .open_read(marker_path)
        .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
    let mut encoded = [0_u8; DURABLE_FORMAT_MARKER_V1_BYTES];
    file.read_exact(&mut encoded)
        .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
    decode_durable_format_marker_v1(&encoded).map_err(RedbDurableFormatPreflightError::Marker)
}

/// The fixed leading bytes of every redb container file.
const REDB_FILE_MAGIC: [u8; 9] = [b'r', b'e', b'd', b'b', 0x1A, 0x0A, 0xA9, 0x0D, 0x0A];

/// Whether `path` begins with the redb container magic. Reads at most its
/// first nine bytes and writes nothing.
fn is_redb_container(
    media: &dyn JournalMedia,
    path: &Path,
) -> Result<bool, RedbDurableFormatPreflightError> {
    let mut file = media
        .open_read(path)
        .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
    let mut magic = [0_u8; REDB_FILE_MAGIC.len()];
    match file.read_exact(&mut magic) {
        Ok(()) => Ok(magic == REDB_FILE_MAGIC),
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => Ok(false),
        Err(_) => Err(RedbDurableFormatPreflightError::Unavailable),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FileState {
    Absent,
    Empty,
    Present,
}

fn metadata_state(
    media: &dyn JournalMedia,
    path: &Path,
) -> Result<FileState, RedbDurableFormatPreflightError> {
    match media.metadata(path) {
        Ok(metadata) if !metadata.is_file => {
            Err(RedbDurableFormatPreflightError::AmbiguousInventory)
        }
        Ok(metadata) if metadata.len == 0 => Ok(FileState::Empty),
        Ok(_) => Ok(FileState::Present),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(FileState::Absent),
        Err(_) => Err(RedbDurableFormatPreflightError::Unavailable),
    }
}

fn sibling_with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut value: OsString = path.as_os_str().to_owned();
    value.push(suffix);
    PathBuf::from(value)
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    use riffdb_storage_api::{
        AlphaFormatEpoch, CompatibilityFixtureDigest, DurableFormatMarkerV1,
        DurableFormatReaderVersion, DurableFormatWriter, REDB_LAYOUT_VERSION,
        current_durable_format_marker, encode_durable_format_marker,
        encode_durable_format_marker_v1,
    };
    use riffdb_types::SchemaHash;

    use super::*;

    static NEXT: AtomicU64 = AtomicU64::new(1);

    fn root(label: &str) -> PathBuf {
        let ordinal = NEXT.fetch_add(1, Ordering::Relaxed);
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/durable-format-preflight")
            .join(format!("{label}-{}-{ordinal}", std::process::id()));
        if root.exists() {
            fs::remove_dir_all(&root).expect("remove exact prior test root");
        }
        fs::create_dir_all(&root).expect("create test root");
        root
    }

    fn fence_bytes() -> Vec<u8> {
        encode_durable_format_marker_v1(current_durable_format_fence_marker()).to_vec()
    }

    fn marker_bytes() -> Vec<u8> {
        encode_durable_format_marker(current_durable_format_marker()).to_vec()
    }

    // req: AFC-013, CVT-012
    #[test]
    fn only_no_store_or_the_exact_release_pair_is_admitted() {
        let root = root("current");
        let database = root.join("app.redb");
        assert_eq!(
            preflight_durable_format_path(&database),
            Ok(RedbDurableFormatPreflight::InitializeCurrent)
        );
        fs::write(&database, b"nonempty database placeholder").expect("write database");
        // An unmarked file that is not a redb container is no release's store.
        assert_eq!(
            preflight_durable_format_path(&database),
            Err(RedbDurableFormatPreflightError::NotAStore)
        );
        // Every storage-error surface (offline retention, compaction) names
        // the same cause and remedy, and no retained identity or release.
        let storage = crate::store::format_preflight_storage_error(
            RedbDurableFormatPreflightError::NotAStore,
        );
        assert_eq!(
            storage.kind(),
            riffdb_storage_api::StorageErrorKind::IncompatibleFormat
        );
        assert_eq!(
            storage.remedy(),
            Some(riffdb_storage_api::FormatRemedy::CreateNewDatabase)
        );
        assert_eq!(
            storage.format_cause(),
            Some(riffdb_storage_api::FormatRefusalCause::NotAStore)
        );
        assert_eq!(storage.format_refusal(), None);
        assert_eq!(
            storage.to_string(),
            "stored data uses an incompatible format; unsupported_format: the file at the database path is not a RiffDB store; reason=not_a_store; action=create_new_database"
        );
        let mut unmarked_redb = REDB_FILE_MAGIC.to_vec();
        unmarked_redb.extend_from_slice(b"nonempty database placeholder");
        fs::write(&database, unmarked_redb).expect("write database");
        // An unmarked redb store is another release's.
        assert!(matches!(
            preflight_durable_format_path(&database),
            Err(RedbDurableFormatPreflightError::Unsupported(_))
        ));
        fs::write(durable_format_fence_marker_path(&database), fence_bytes()).unwrap();
        fs::write(durable_format_marker_path(&database), marker_bytes()).unwrap();
        assert_eq!(
            preflight_durable_format_path(&database),
            Ok(RedbDurableFormatPreflight::OpenCurrent)
        );
        // Either of this release's markers alone is not the pair, and not
        // another release's store: it is ambiguous (AFC-003), names no
        // retained identity and prescribes a rerun or review, never a new
        // database.
        for missing in [
            durable_format_fence_marker_path(&database),
            durable_format_marker_path(&database),
        ] {
            let kept = fs::read(&missing).unwrap();
            fs::remove_file(&missing).unwrap();
            let error = preflight_durable_format_path(&database).expect_err("partial pair");
            assert_eq!(error, RedbDurableFormatPreflightError::AmbiguousInventory);
            assert_eq!(error.current_identity(), None);
            assert_eq!(
                error.next_command(),
                SafeFormatCommand::RerunInterruptedOperation
            );
            let text = error.to_string();
            assert!(text.contains("ambiguous"), "{text}");
            assert!(!text.contains("unsupported_format"), "{text}");
            assert!(!text.contains("another release"), "{text}");
            assert!(!text.contains("create a new database"), "{text}");
            fs::write(&missing, kept).unwrap();
        }
    }

    // req: AFC-002, AFC-013, CVT-012
    #[test]
    fn every_other_marker_is_refused_typed_without_changing_any_file() {
        let root = root("refusal");
        let database = root.join("app.redb");
        let database_bytes = b"do not mutate this database";
        fs::write(&database, database_bytes).expect("write database");
        let marker_path = durable_format_marker_path(&database);
        let fence_path = durable_format_fence_marker_path(&database);
        let reader = |value| DurableFormatReaderVersion::new(value).unwrap();
        for (epoch, min_reader, writer) in [
            (2, 1, 1),
            (2, 1, 2),
            (2, 2, 3),
            (2, 5, 4),
            (2, 5, 5),
            (2, 6, 6),
            (2, 7, 7),
            (3, 4, 4),
        ] {
            let other = DurableFormatMarker::new(
                AlphaFormatEpoch::new(epoch).unwrap(),
                REDB_LAYOUT_VERSION,
                reader(min_reader),
                DurableFormatWriter::new(writer),
            );
            let other_bytes = encode_durable_format_marker(other);
            fs::write(&marker_path, other_bytes).unwrap();
            for fence in [false, true] {
                if fence {
                    fs::write(&fence_path, fence_bytes()).unwrap();
                } else {
                    let _ = fs::remove_file(&fence_path);
                }
                let error = preflight_durable_format_path(&database).expect_err("refused");
                assert_eq!(error.current_identity(), Some(other.identity()));
                assert_eq!(
                    error.binary_identity(),
                    current_durable_format_manifest().identity()
                );
                // ADR-0401: only the epoch-3 marker is newer than the binary.
                let expected = if epoch == 3 {
                    SafeFormatCommand::UseNewerRelease
                } else {
                    SafeFormatCommand::CreateNewDatabase
                };
                assert_eq!(error.next_command(), expected);
                assert!(error.to_string().contains("unsupported_format"));
                assert_eq!(fs::read(&database).unwrap(), database_bytes);
                assert_eq!(fs::read(&marker_path).unwrap(), other_bytes);
            }
        }

        // v0.2.5's epoch-1 marker alone, and a foreign fence beside the
        // current v2 marker, are refused the same way.
        let v1 = DurableFormatMarkerV1::new(
            DurableFormatIdentity::new(
                AlphaFormatEpoch::new(1).unwrap(),
                DurableFormatWriter::new(5),
            ),
            SchemaHash::from_bytes([0x44; 32]),
            CompatibilityFixtureDigest::from_bytes([0x55; 32]),
        );
        let v1_bytes = encode_durable_format_marker_v1(v1);
        fs::remove_file(&marker_path).unwrap();
        fs::write(&fence_path, v1_bytes).unwrap();
        let error = preflight_durable_format_path(&database).expect_err("epoch 1");
        assert_eq!(error.current_identity(), Some(v1.identity()));
        fs::write(&marker_path, marker_bytes()).unwrap();
        assert!(matches!(
            preflight_durable_format_path(&database),
            Err(RedbDurableFormatPreflightError::Unsupported(_))
        ));
        assert_eq!(fs::read(&database).unwrap(), database_bytes);
        assert_eq!(fs::read(&fence_path).unwrap(), v1_bytes);

        // Corrupt and empty markers keep their AFC-003 refusals.
        fs::write(&fence_path, fence_bytes()).unwrap();
        fs::write(&marker_path, b"short").unwrap();
        assert_eq!(
            preflight_durable_format_path(&database),
            Err(RedbDurableFormatPreflightError::Marker(
                DurableFormatMarkerError::Malformed
            ))
        );
        fs::write(&marker_path, b"").unwrap();
        assert_eq!(
            preflight_durable_format_path(&database),
            Err(RedbDurableFormatPreflightError::AmbiguousInventory)
        );
    }

    /// ADR-0401 decision 1: over decoded identities only, an equal identity
    /// opens (or, with another reader floor, keeps `create_new_database`), an
    /// earlier one keeps `create_new_database`, and a greater epoch, or an
    /// equal epoch with a greater writer, names the newer release. Corrupt,
    /// empty and ambiguous inventories keep their AFC-003 refusals and name
    /// no identity. No case changes any file.
    // req: AFC-015, AFC-009, AFC-013
    #[test]
    fn newer_than_the_binary_is_classified_only_over_decoded_identities() {
        use riffdb_storage_api::{FormatRefusalCause, FormatRemedy, NEWER_RELEASE_DIAGNOSTIC};
        let root = root("newer-matrix");
        let database = root.join("app.redb");
        let database_bytes = b"do not mutate this database";
        fs::write(&database, database_bytes).unwrap();
        let marker_path = durable_format_marker_path(&database);
        let fence_path = durable_format_fence_marker_path(&database);
        fs::write(&fence_path, fence_bytes()).unwrap();
        let binary = current_durable_format_manifest().identity();
        let current = current_durable_format_marker();
        let (epoch, writer) = (binary.epoch().get(), binary.writer().get());
        let marker = |epoch: u32, writer: u32, min_reader: u32| {
            DurableFormatMarker::new(
                AlphaFormatEpoch::new(epoch).unwrap(),
                REDB_LAYOUT_VERSION,
                DurableFormatReaderVersion::new(min_reader).unwrap(),
                DurableFormatWriter::new(writer),
            )
        };
        let reader = current.min_reader_version().get();

        // Equal: the exact pair opens.
        fs::write(&marker_path, marker_bytes()).unwrap();
        assert_eq!(
            preflight_durable_format_path(&database),
            Ok(RedbDurableFormatPreflight::OpenCurrent)
        );

        for (case, retained, newer) in [
            // An equal identity under another reader floor is not newer.
            ("equal-identity", marker(epoch, writer, reader + 1), false),
            ("earlier-writer", marker(epoch, writer - 1, reader), false),
            (
                "earlier-epoch",
                marker(epoch - 1, writer + 7, reader),
                false,
            ),
            ("newer-epoch", marker(epoch + 1, 1, reader), true),
            ("newer-epoch-lower-writer", marker(epoch + 1, 0, 1), true),
            ("newer-writer", marker(epoch, writer + 1, reader), true),
        ] {
            let bytes = encode_durable_format_marker(retained);
            fs::write(&marker_path, bytes).unwrap();
            let error = preflight_durable_format_path(&database).expect_err(case);
            let RedbDurableFormatPreflightError::Unsupported(refusal) = error else {
                panic!("{case}: {error:?}");
            };
            assert_eq!(
                error.current_identity(),
                Some(retained.identity()),
                "{case}"
            );
            assert_eq!(error.binary_identity(), binary, "{case}");
            assert_eq!(refusal.is_newer_release(), newer, "{case}");
            let storage = crate::store::format_preflight_storage_error(error);
            let text = error.to_string();
            if newer {
                assert_eq!(error.next_command(), SafeFormatCommand::UseNewerRelease);
                assert_eq!(storage.remedy(), Some(FormatRemedy::UseNewerRelease));
                assert_eq!(
                    storage.format_cause(),
                    Some(FormatRefusalCause::NewerRelease)
                );
                assert_eq!(
                    text,
                    format!(
                        "unsupported_format: {NEWER_RELEASE_DIAGNOSTIC}; retained=alpha-{}.{} binary=alpha-{epoch}.{writer}; action=use_newer_release; fix=run_the_newer_release_that_wrote_this_database; next: run the RiffDB release that wrote this database, or a later one",
                        retained.identity().epoch().get(),
                        retained.identity().writer().get(),
                    ),
                    "{case}"
                );
                for forbidden in ["create", "force", "reset", "convert", "downgrade"] {
                    assert!(!text.contains(forbidden), "{case}: {text}");
                }
            } else {
                assert_eq!(error.next_command(), SafeFormatCommand::CreateNewDatabase);
                assert_eq!(storage.remedy(), Some(FormatRemedy::CreateNewDatabase));
                assert_eq!(
                    storage.format_cause(),
                    Some(FormatRefusalCause::EarlierRelease)
                );
                assert!(text.contains("action=create_new_database"), "{case}");
                assert!(!text.contains("use_newer_release"), "{case}");
            }
            assert_eq!(fs::read(&database).unwrap(), database_bytes, "{case}");
            assert_eq!(fs::read(&marker_path).unwrap(), bytes, "{case}");
            assert_eq!(fs::read(&fence_path).unwrap(), fence_bytes(), "{case}");
        }

        // A newer v1 fence alone names the newer release too; it was decoded.
        fs::remove_file(&marker_path).unwrap();
        let newer_fence = DurableFormatMarkerV1::new(
            DurableFormatIdentity::new(
                AlphaFormatEpoch::new(epoch + 1).unwrap(),
                DurableFormatWriter::new(1),
            ),
            SchemaHash::from_bytes([0; 32]),
            CompatibilityFixtureDigest::from_bytes([0; 32]),
        );
        fs::write(&fence_path, encode_durable_format_marker_v1(newer_fence)).unwrap();
        assert_eq!(
            preflight_durable_format_path(&database)
                .expect_err("newer fence")
                .next_command(),
            SafeFormatCommand::UseNewerRelease
        );
        // Beside an empty v2 marker, the decoded newer fence still decides.
        fs::write(&marker_path, b"").unwrap();
        assert_eq!(
            preflight_durable_format_path(&database)
                .expect_err("newer fence, empty marker")
                .next_command(),
            SafeFormatCommand::UseNewerRelease
        );
        fs::write(&fence_path, fence_bytes()).unwrap();

        // A decoded foreign v2 marker beside an empty fence is refused as
        // that release's, not as an ambiguous inventory, so nothing may
        // reconcile it first.
        fs::write(&fence_path, b"").unwrap();
        for (case, retained, expected) in [
            (
                "newer-beside-empty-fence",
                marker(epoch + 1, 1, reader),
                SafeFormatCommand::UseNewerRelease,
            ),
            (
                "earlier-beside-empty-fence",
                marker(epoch, writer - 1, reader),
                SafeFormatCommand::CreateNewDatabase,
            ),
        ] {
            fs::write(&marker_path, encode_durable_format_marker(retained)).unwrap();
            let error = preflight_durable_format_path(&database).expect_err(case);
            assert!(
                matches!(error, RedbDurableFormatPreflightError::Unsupported(_)),
                "{case}: {error:?}"
            );
            assert_eq!(
                error.current_identity(),
                Some(retained.identity()),
                "{case}"
            );
            assert_eq!(error.next_command(), expected, "{case}");
            assert!(fs::read(&fence_path).unwrap().is_empty(), "{case}");
        }
        // This release's own v2 marker beside an empty fence stays ambiguous.
        fs::write(&marker_path, marker_bytes()).unwrap();
        assert_eq!(
            preflight_durable_format_path(&database),
            Err(RedbDurableFormatPreflightError::AmbiguousInventory)
        );
        fs::write(&fence_path, fence_bytes()).unwrap();

        // Corrupt, short, unknown-version, empty and partial inventories are
        // never classified: they keep their AFC-003 refusals and no identity,
        // even when the corrupt bytes began as a newer marker.
        let newer_bytes = encode_durable_format_marker(marker(epoch + 1, 1, reader));
        let mut flipped = newer_bytes;
        flipped[DURABLE_FORMAT_MARKER_BYTES - 1] ^= 1;
        let mut unknown = newer_bytes;
        unknown[8..10].copy_from_slice(&99_u16.to_be_bytes());
        for (case, bytes, expected) in [
            (
                "checksum",
                flipped.to_vec(),
                RedbDurableFormatPreflightError::Marker(DurableFormatMarkerError::ChecksumMismatch),
            ),
            (
                "short",
                newer_bytes[..10].to_vec(),
                RedbDurableFormatPreflightError::Marker(DurableFormatMarkerError::Malformed),
            ),
            (
                "unknown-version",
                unknown.to_vec(),
                RedbDurableFormatPreflightError::Marker(DurableFormatMarkerError::UnknownVersion),
            ),
            (
                "empty",
                Vec::new(),
                RedbDurableFormatPreflightError::AmbiguousInventory,
            ),
        ] {
            fs::write(&marker_path, &bytes).unwrap();
            let error = preflight_durable_format_path(&database).expect_err(case);
            assert_eq!(error, expected, "{case}");
            assert_eq!(error.current_identity(), None, "{case}");
            assert_ne!(error.next_command(), SafeFormatCommand::UseNewerRelease);
            assert_ne!(
                crate::store::format_preflight_storage_error(error).remedy(),
                Some(FormatRemedy::UseNewerRelease),
                "{case}"
            );
            assert!(!error.to_string().contains("newer"), "{case}");
            assert_eq!(fs::read(&marker_path).unwrap(), bytes, "{case}");
        }
        // This release's v2 marker without its fence is ambiguous.
        fs::write(&marker_path, marker_bytes()).unwrap();
        fs::remove_file(&fence_path).unwrap();
        assert_eq!(
            preflight_durable_format_path(&database),
            Err(RedbDurableFormatPreflightError::AmbiguousInventory)
        );
        assert_eq!(fs::read(&database).unwrap(), database_bytes);
    }

    // req: AFC-013, CVT-013
    #[test]
    fn initialization_writes_the_fence_first_and_resumes_only_its_own_pair() {
        let root = root("publication");
        let database = root.join("app.redb");
        let witness = preflight_durable_format_path(&database).expect("preflight absent path");
        publish_initialized_current_marker(&database, witness).expect("publish current marker");
        assert_eq!(
            fs::read(durable_format_fence_marker_path(&database)).unwrap(),
            fence_bytes()
        );
        assert_eq!(
            fs::read(durable_format_marker_path(&database)).unwrap(),
            marker_bytes()
        );
        assert_eq!(
            preflight_durable_format_path(&database),
            Ok(RedbDurableFormatPreflight::InitializeCurrent)
        );
        // A crash after the fence alone resumes; this release's v2 marker
        // without its fence is no initialization of ours, nor another
        // release's: it is ambiguous (AFC-003).
        fs::remove_file(durable_format_marker_path(&database)).unwrap();
        assert_eq!(
            preflight_durable_format_path(&database),
            Ok(RedbDurableFormatPreflight::InitializeCurrent)
        );
        publish_initialized_current_marker(&database, witness).expect("resume");
        fs::remove_file(durable_format_fence_marker_path(&database)).unwrap();
        assert_eq!(
            preflight_durable_format_path(&database),
            Err(RedbDurableFormatPreflightError::AmbiguousInventory)
        );
        fs::write(durable_format_fence_marker_path(&database), fence_bytes()).unwrap();
        fs::write(&database, b"container").expect("write container");
        assert_eq!(
            preflight_durable_format_path(&database),
            Ok(RedbDurableFormatPreflight::OpenCurrent)
        );
    }
}
