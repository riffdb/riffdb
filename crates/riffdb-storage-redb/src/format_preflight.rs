#![expect(
    clippy::expect_used,
    reason = "the fixed durable-format digest key identifier is nonzero"
)]

//! Source-free durable-format comparison before redb may open for mutation (`ADR-0353`).

use std::error::Error;
use std::ffi::OsString;
use std::fmt;
use std::path::{Path, PathBuf};

use crate::media::{JournalMedia, RealJournalMedia};
use riffdb_storage_api::{
    DURABLE_FORMAT_MARKER_BYTES, DURABLE_FORMAT_MARKER_V1_BYTES, DurableFormatAction,
    DurableFormatIdentity, DurableFormatMarker, DurableFormatMarkerError, DurableFormatMarkerV1,
    DurableFormatPreflightError, SafeFormatCommand, advanced_marker_for_manifest,
    current_durable_format_manifest, current_durable_format_marker, decode_durable_format_marker,
    decode_durable_format_marker_v1, encode_durable_format_marker, preflight_durable_format,
};

const MARKER_SUFFIX: &str = ".riffdb-format-v2";
const MARKER_STAGING_SUFFIX: &str = ".riffdb-format-v2.staging";
const LEGACY_MARKER_V1_SUFFIX: &str = ".riffdb-format-v1";

/// Closed pre-open state for one redb database path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RedbDurableFormatPreflight {
    /// Neither database nor marker exists; current initialization is allowed.
    InitializeCurrent,
    /// The exact current `.riffdb-format-v2` marker is present and checked.
    OpenCurrent,
    /// Compatible `.riffdb-format-v2` marker (`(storage_epoch, physical_layout_version)` match and
    /// `min_reader_version <= binary_reader_version`); opens directly in place in `<1s` and
    /// atomically advances `.riffdb-format-v2` (`ADR-0353` Decision 1).
    OnlineCompatibleAdvance {
        /// Retained compatible marker on disk before open.
        current: DurableFormatMarker,
        /// Target marker atomically published upon open.
        target: DurableFormatMarker,
    },
    /// A declared offline or loopback-online epoch transition is required before normal startup.
    OfflineUpgradeRequired {
        /// The retained predecessor identity.
        current: DurableFormatIdentity,
        /// This binary's identity.
        binary: DurableFormatIdentity,
        /// The only manifest-declared transition.
        action: DurableFormatAction,
    },
}

/// Safe pre-open failures that retain no filesystem path or data value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RedbDurableFormatPreflightError {
    /// Filesystem metadata or bounded reads were unavailable.
    Unavailable,
    /// Database/marker presence was ambiguous and cannot authorize creation.
    AmbiguousInventory,
    /// The marker was malformed, corrupt, or had an incompatible reader/layout version.
    Marker(DurableFormatMarkerError),
    /// The retained release has no edge to this binary.
    Unsupported(DurableFormatPreflightError),
}

impl RedbDurableFormatPreflightError {
    /// Returns the retained identity when it was decoded and rejected as an
    /// unsupported release edge. Corrupt or ambiguous bytes deliberately
    /// remain `None` rather than exposing a guessed identity.
    #[must_use]
    pub const fn current_identity(self) -> Option<DurableFormatIdentity> {
        match self {
            Self::Unsupported(error) => Some(error.current()),
            Self::Unavailable | Self::AmbiguousInventory | Self::Marker(_) => None,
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
            Self::Unavailable | Self::AmbiguousInventory | Self::Marker(_) => {
                SafeFormatCommand::UseMatchingBinary
            }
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

/// Returns the read-only legacy `.riffdb-format-v1` sibling path (`epoch-1` classification).
#[must_use]
pub(crate) fn legacy_v1_durable_format_marker_path(database_path: &Path) -> PathBuf {
    sibling_with_suffix(database_path, LEGACY_MARKER_V1_SUFFIX)
}

/// Compares immutable path/marker identity without opening redb.
pub fn preflight_durable_format_path(
    database_path: &Path,
) -> Result<RedbDurableFormatPreflight, RedbDurableFormatPreflightError> {
    preflight_durable_format_path_with_media(&RealJournalMedia, database_path)
}

/// Media-parameterized preflight so a simulated open is simulated from its
/// first filesystem touch (ADR-0113 Phase 1 item 2).
pub(crate) fn preflight_durable_format_path_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
) -> Result<RedbDurableFormatPreflight, RedbDurableFormatPreflightError> {
    let marker_path = durable_format_marker_path(database_path);
    let legacy_v1_path = legacy_v1_durable_format_marker_path(database_path);
    let database = metadata_state(media, database_path)?;
    let marker = metadata_state(media, &marker_path)?;
    let legacy_v1 = metadata_state(media, &legacy_v1_path)?;

    if marker != FileState::Absent && legacy_v1 != FileState::Absent {
        return Err(RedbDurableFormatPreflightError::AmbiguousInventory);
    }

    match (database, marker) {
        (FileState::Absent, FileState::Absent) if legacy_v1 == FileState::Absent => {
            Ok(RedbDurableFormatPreflight::InitializeCurrent)
        }
        (FileState::Empty, FileState::Absent) if legacy_v1 == FileState::Absent => {
            Ok(RedbDurableFormatPreflight::InitializeCurrent)
        }
        (FileState::Absent | FileState::Empty, FileState::Absent) => {
            Err(RedbDurableFormatPreflightError::AmbiguousInventory)
        }
        (FileState::Present, FileState::Absent) => match legacy_v1 {
            FileState::Present => preflight_legacy_v1_marker(media, &legacy_v1_path),
            FileState::Empty => Err(RedbDurableFormatPreflightError::AmbiguousInventory),
            FileState::Absent => {
                // Un-marked database files carry no verified `.riffdb-format-v2` proof and
                // therefore require an explicit backup-bound offline stamp before open.
                let manifest = current_durable_format_manifest();
                let current = DurableFormatIdentity::new(
                    manifest.epoch(),
                    riffdb_storage_api::DurableFormatWriter::new(0),
                );
                Ok(RedbDurableFormatPreflight::OfflineUpgradeRequired {
                    current,
                    binary: manifest.identity(),
                    action: DurableFormatAction::OfflineInPlace {
                        backup_required: true,
                        free_space_source_multiples: 2,
                        downtime_required: true,
                        one_way: true,
                        next_command: SafeFormatCommand::Upgrade,
                    },
                })
            }
        },
        (FileState::Present, FileState::Present) => preflight_existing_marker(media, &marker_path),
        (FileState::Present, FileState::Empty) => {
            Err(RedbDurableFormatPreflightError::AmbiguousInventory)
        }
        (FileState::Absent | FileState::Empty, FileState::Present) => {
            match preflight_existing_marker(media, &marker_path)? {
                RedbDurableFormatPreflight::OpenCurrent => {
                    Ok(RedbDurableFormatPreflight::InitializeCurrent)
                }
                RedbDurableFormatPreflight::InitializeCurrent
                | RedbDurableFormatPreflight::OnlineCompatibleAdvance { .. }
                | RedbDurableFormatPreflight::OfflineUpgradeRequired { .. } => {
                    Err(RedbDurableFormatPreflightError::AmbiguousInventory)
                }
            }
        }
        (FileState::Absent | FileState::Empty, FileState::Empty) => {
            Err(RedbDurableFormatPreflightError::AmbiguousInventory)
        }
    }
}

/// Publishes current initialization intent before redb may create a container.
#[cfg(test)]
pub(crate) fn publish_initialized_current_marker(
    database_path: &Path,
    preflight: RedbDurableFormatPreflight,
) -> Result<(), RedbDurableFormatPreflightError> {
    publish_initialized_current_marker_with_media(&RealJournalMedia, database_path, preflight)
}

pub(crate) fn publish_initialized_current_marker_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
    preflight: RedbDurableFormatPreflight,
) -> Result<(), RedbDurableFormatPreflightError> {
    if preflight != RedbDurableFormatPreflight::InitializeCurrent {
        return Err(RedbDurableFormatPreflightError::AmbiguousInventory);
    }
    publish_marker_bytes(media, database_path, current_durable_format_marker(), None)
}

/// Atomically advances `.riffdb-format-v2` during `OnlineCompatibleAdvance` (`ADR-0353`).
pub(crate) fn advance_compatible_current_marker(
    database_path: &Path,
    preflight: RedbDurableFormatPreflight,
) -> Result<(), RedbDurableFormatPreflightError> {
    advance_compatible_current_marker_with_media(&RealJournalMedia, database_path, preflight)
}

pub(crate) fn advance_compatible_current_marker_with_media(
    media: &dyn JournalMedia,
    database_path: &Path,
    preflight: RedbDurableFormatPreflight,
) -> Result<(), RedbDurableFormatPreflightError> {
    let RedbDurableFormatPreflight::OnlineCompatibleAdvance { current, target } = preflight else {
        return Err(RedbDurableFormatPreflightError::AmbiguousInventory);
    };
    let manifest = current_durable_format_manifest();
    if riffdb_storage_api::preflight_durable_format_marker(current)
        != Ok(DurableFormatAction::OnlineCompatibleAdvance)
        || advanced_marker_for_manifest(current, manifest) != target
    {
        return Err(RedbDurableFormatPreflightError::AmbiguousInventory);
    }
    publish_marker_bytes(media, database_path, target, Some(preflight))
}

/// Publishes the current marker only for an explicit offline backup-bound transition.
pub(crate) fn publish_upgraded_current_marker(
    database_path: &Path,
    preflight: RedbDurableFormatPreflight,
) -> Result<(), RedbDurableFormatPreflightError> {
    let RedbDurableFormatPreflight::OfflineUpgradeRequired {
        current,
        binary,
        action,
    } = preflight
    else {
        return Err(RedbDurableFormatPreflightError::AmbiguousInventory);
    };
    let manifest = current_durable_format_manifest();
    if binary != manifest.identity()
        || current.epoch() != manifest.epoch()
        || current.writer() >= manifest.writer()
        || !matches!(action, DurableFormatAction::OfflineInPlace { .. })
    {
        return Err(RedbDurableFormatPreflightError::AmbiguousInventory);
    }
    publish_marker_bytes(
        &RealJournalMedia,
        database_path,
        current_durable_format_marker(),
        Some(preflight),
    )
}

/// Raises the local reader floor before the Standard writer can emit a saga frame.
pub(crate) fn fence_saga_journal_reader(
    media: &dyn JournalMedia,
    database_path: &Path,
) -> Result<(), RedbDurableFormatPreflightError> {
    let marker_path = durable_format_marker_path(database_path);
    let current = read_marker(media, &marker_path)?;
    if riffdb_storage_api::preflight_durable_format_marker(current)
        != Ok(DurableFormatAction::OpenCurrent)
    {
        return Err(RedbDurableFormatPreflightError::AmbiguousInventory);
    }
    let minimum = riffdb_storage_api::SAGA_JOURNAL_MIN_READER_VERSION;
    if current.min_reader_version() >= minimum {
        // A previous process may have stopped after rename and before syncing
        // the directory. Qualify this floor before the first append in this process.
        return media
            .sync_parent_all(&marker_path)
            .map_err(|_| RedbDurableFormatPreflightError::Unavailable);
    }
    let target = DurableFormatMarker::new(
        current.storage_epoch(),
        current.physical_layout_version(),
        minimum,
        current.active_writer_version(),
    );
    replace_marker_bytes(media, database_path, target, true)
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
        match preflight_existing_marker(media, &marker_path)? {
            RedbDurableFormatPreflight::OpenCurrent
                if read_marker(media, &marker_path)? == target_marker =>
            {
                return Ok(());
            }
            observed @ (RedbDurableFormatPreflight::OnlineCompatibleAdvance { .. }
            | RedbDurableFormatPreflight::OfflineUpgradeRequired { .. })
                if Some(observed) == expected_witness => {}
            _ => return Err(RedbDurableFormatPreflightError::AmbiguousInventory),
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
    let marker_path = durable_format_marker_path(database_path);
    let staging_path = sibling_with_suffix(database_path, MARKER_STAGING_SUFFIX);
    if replace
        && media
            .try_exists(&staging_path)
            .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?
    {
        media
            .remove_file(&staging_path)
            .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
    }
    let mut staging = media
        .create_new_write_only(&staging_path)
        .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
    let encoded = encode_durable_format_marker(target_marker);
    let result = (|| {
        staging
            .write_all(&encoded)
            .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
        staging
            .sync_all()
            .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
        drop(staging);
        media
            .rename(&staging_path, &marker_path)
            .map_err(|_| RedbDurableFormatPreflightError::Unavailable)?;
        media
            .sync_parent_all(&marker_path)
            .map_err(|_| RedbDurableFormatPreflightError::Unavailable)
    })();
    if result.is_err() {
        let _ = media.remove_file(&staging_path);
    }
    result
}

fn preflight_existing_marker(
    media: &dyn JournalMedia,
    marker_path: &Path,
) -> Result<RedbDurableFormatPreflight, RedbDurableFormatPreflightError> {
    let marker = read_marker(media, marker_path)?;
    let manifest = current_durable_format_manifest();
    if marker.storage_epoch() > manifest.epoch()
        || (marker.storage_epoch() == manifest.epoch()
            && marker.active_writer_version() > manifest.writer())
    {
        preflight_durable_format(marker.identity())
            .map_err(RedbDurableFormatPreflightError::Unsupported)?;
    }
    let action = riffdb_storage_api::preflight_durable_format_marker(marker)
        .map_err(RedbDurableFormatPreflightError::Marker)?;
    match action {
        DurableFormatAction::OpenCurrent => Ok(RedbDurableFormatPreflight::OpenCurrent),
        DurableFormatAction::OnlineCompatibleAdvance => {
            Ok(RedbDurableFormatPreflight::OnlineCompatibleAdvance {
                current: marker,
                target: advanced_marker_for_manifest(marker, manifest),
            })
        }
        other => Ok(RedbDurableFormatPreflight::OfflineUpgradeRequired {
            current: marker.identity(),
            binary: manifest.identity(),
            action: other,
        }),
    }
}

fn preflight_legacy_v1_marker(
    media: &dyn JournalMedia,
    legacy_v1_path: &Path,
) -> Result<RedbDurableFormatPreflight, RedbDurableFormatPreflightError> {
    let marker = read_legacy_v1_marker(media, legacy_v1_path)?;
    let manifest = current_durable_format_manifest();
    let action = preflight_durable_format(marker.identity())
        .map_err(RedbDurableFormatPreflightError::Unsupported)?;
    Ok(RedbDurableFormatPreflight::OfflineUpgradeRequired {
        current: marker.identity(),
        binary: manifest.identity(),
        action,
    })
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
        DurableFormatReaderVersion, DurableFormatWriter, FormatWriter, REDB_LAYOUT_VERSION,
        StorageFormatEpoch, current_durable_format_marker, encode_durable_format_marker,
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

    // req: AFC-013
    #[test]
    fn missing_current_compatible_advance_and_exact_current_are_distinct() {
        let root = root("current");
        let database = root.join("app.redb");
        assert_eq!(
            preflight_durable_format_path(&database),
            Ok(RedbDurableFormatPreflight::InitializeCurrent)
        );
        fs::write(&database, b"nonempty database placeholder").expect("write database");
        assert!(matches!(
            preflight_durable_format_path(&database),
            Ok(RedbDurableFormatPreflight::OfflineUpgradeRequired { .. })
        ));

        let compatible_predecessor = DurableFormatMarker::new(
            StorageFormatEpoch::new(2).unwrap(),
            REDB_LAYOUT_VERSION,
            DurableFormatReaderVersion::new(1).unwrap(),
            FormatWriter::new(0),
        );
        fs::write(
            durable_format_marker_path(&database),
            encode_durable_format_marker(compatible_predecessor),
        )
        .expect("write compatible predecessor marker");
        let observed = preflight_durable_format_path(&database).expect("preflight");
        assert_eq!(
            observed,
            RedbDurableFormatPreflight::OnlineCompatibleAdvance {
                current: compatible_predecessor,
                target: current_durable_format_marker(),
            }
        );
        advance_compatible_current_marker(&database, observed).expect("advance marker");
        assert_eq!(
            preflight_durable_format_path(&database),
            Ok(RedbDurableFormatPreflight::OpenCurrent)
        );
    }

    // req: AFC-002, AFC-013
    #[test]
    fn unsupported_or_incompatible_reader_marker_refuses_without_changing_either_file() {
        let root = root("refusal");
        let database = root.join("app.redb");
        let database_bytes = b"do not mutate this database";
        fs::write(&database, database_bytes).expect("write database");
        let marker_path = durable_format_marker_path(&database);
        let unsupported = DurableFormatMarker::new(
            AlphaFormatEpoch::new(3).expect("epoch"),
            REDB_LAYOUT_VERSION,
            DurableFormatReaderVersion::new(1).expect("reader"),
            DurableFormatWriter::new(1),
        );
        let marker_bytes = encode_durable_format_marker(unsupported);
        fs::write(&marker_path, marker_bytes).expect("write marker");

        let error = preflight_durable_format_path(&database).expect_err("unsupported marker");
        assert_eq!(error.current_identity(), Some(unsupported.identity()));
        assert_eq!(
            error.binary_identity(),
            current_durable_format_manifest().identity()
        );
        assert_eq!(error.next_command(), SafeFormatCommand::UseMatchingBinary);
        assert_eq!(fs::read(&database).expect("read database"), database_bytes);
        assert_eq!(fs::read(&marker_path).expect("read marker"), marker_bytes);

        // Incompatible reader version in same epoch MUST also fail closed before mutation.
        let future_reader = DurableFormatMarker::new(
            AlphaFormatEpoch::new(2).expect("epoch"),
            REDB_LAYOUT_VERSION,
            DurableFormatReaderVersion::new(4).expect("reader"),
            DurableFormatWriter::new(1),
        );
        let future_reader_bytes = encode_durable_format_marker(future_reader);
        fs::write(&marker_path, future_reader_bytes).expect("write future reader marker");
        let reader_err =
            preflight_durable_format_path(&database).expect_err("future reader must fail closed");
        assert!(matches!(
            reader_err,
            RedbDurableFormatPreflightError::Marker(
                DurableFormatMarkerError::IncompatibleReaderVersion { .. }
            )
        ));
        assert_eq!(fs::read(&database).expect("read database"), database_bytes);
        assert_eq!(
            fs::read(&marker_path).expect("read marker"),
            future_reader_bytes
        );

        // Legacy v1 marker classifies as OnlineEpochUpgrade without mutating bytes.
        fs::remove_file(&marker_path).unwrap();
        let v1 = DurableFormatMarkerV1::new(
            DurableFormatIdentity::new(
                AlphaFormatEpoch::new(1).unwrap(),
                DurableFormatWriter::new(5),
            ),
            SchemaHash::from_bytes([0x44; 32]),
            CompatibilityFixtureDigest::from_bytes([0x55; 32]),
        );
        let v1_path = legacy_v1_durable_format_marker_path(&database);
        let v1_bytes = encode_durable_format_marker_v1(v1);
        fs::write(&v1_path, v1_bytes).unwrap();
        assert_eq!(
            preflight_durable_format_path(&database),
            Ok(RedbDurableFormatPreflight::OfflineUpgradeRequired {
                current: v1.identity(),
                binary: current_durable_format_manifest().identity(),
                action: DurableFormatAction::OnlineEpochUpgrade {
                    backup_required: false,
                    downtime_required: false,
                    next_command: SafeFormatCommand::OnlineUpgrade,
                },
            })
        );
        assert_eq!(fs::read(&database).unwrap(), database_bytes);
        assert_eq!(fs::read(&v1_path).unwrap(), v1_bytes);
    }

    #[test]
    fn current_marker_publication_requires_the_new_container_witness() {
        let root = root("publication");
        let database = root.join("app.redb");
        let witness = preflight_durable_format_path(&database).expect("preflight absent path");
        publish_initialized_current_marker(&database, witness).expect("publish current marker");
        assert_eq!(
            preflight_durable_format_path(&database),
            Ok(RedbDurableFormatPreflight::InitializeCurrent)
        );
        fs::write(&database, b"container").expect("write container");
        assert_eq!(
            preflight_durable_format_path(&database),
            Ok(RedbDurableFormatPreflight::OpenCurrent)
        );
    }
}
