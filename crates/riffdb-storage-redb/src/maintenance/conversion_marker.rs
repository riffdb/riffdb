//! The marker floor of the stopped-node catalog conversion (`ADR-0384`
//! decisions 10 (iv) and 13).
//!
//! Before the first conversion commit the host saves the original marker
//! bytes in `<db>.riffdb-format-original`, written atomically (temporary
//! file, sync, rename, directory sync), then writes the permanent v1 fence
//! marker naming epoch 2, writer 4 (replacing an epoch-1 marker or added
//! beside an epoch-2 one), syncs, and publishes the v2 marker at epoch 2,
//! writer 4, minimum reader 4. v0.2.5 refuses the fence as another epoch and
//! the previous main build refuses two markers as ambiguous, so from the
//! first marker write no earlier binary opens the store.
//!
//! Until the cut commits, a restore puts the saved markers back in reverse
//! order (the v2 marker first, then the v1 marker) and then deletes the
//! saved file. After the cut the saved file is deleted and the directory
//! synced. The saved file is the only source for a restore once the v1 fence
//! has replaced an epoch-1 marker.
use super::*;
use riffdb_storage_api::{
    AlphaFormatEpoch, CompatibilityFixtureDigest, DURABLE_FORMAT_MARKER_BYTES,
    DURABLE_FORMAT_MARKER_V1_BYTES, DurableFormatIdentity, DurableFormatMarker,
    DurableFormatMarkerV1, DurableFormatReaderVersion, DurableFormatWriter, REDB_LAYOUT_VERSION,
    decode_durable_format_marker, decode_durable_format_marker_v1, encode_durable_format_marker,
    encode_durable_format_marker_v1,
};
use riffdb_types::SchemaHash;
use std::ffi::OsString;

const V1_SUFFIX: &str = ".riffdb-format-v1";
const V2_SUFFIX: &str = ".riffdb-format-v2";
const ORIGINAL_SUFFIX: &str = ".riffdb-format-original";
const STAGING_SUFFIX: &str = ".riffdb-format-conversion.staging";

/// The converted store's identity: epoch 2, writer 4, minimum reader 4.
const CONVERTED_WRITER: u32 = 4;
const CONVERTED_MIN_READER: u32 = 4;
// Checked at compile time: a `None` here fails the build, never a run.
const EPOCH_TWO: AlphaFormatEpoch = match AlphaFormatEpoch::new(2) {
    Some(epoch) => epoch,
    None => panic!("epoch 2 is nonzero"),
};
const READER_FOUR: DurableFormatReaderVersion =
    match DurableFormatReaderVersion::new(CONVERTED_MIN_READER) {
        Some(reader) => reader,
        None => panic!("reader 4 is nonzero"),
    };

/// The permanent v1 fence marker every converted store carries: epoch 2,
/// writer 4, with all-zero registry and compatibility digests, since it
/// names an identity no binary opens through the v1 path. Frozen by
/// `fixtures/compatibility/conversion-v1-fence-marker-v1.hex`.
#[must_use]
pub fn conversion_v1_fence_marker() -> [u8; DURABLE_FORMAT_MARKER_V1_BYTES] {
    encode_durable_format_marker_v1(DurableFormatMarkerV1::new(
        DurableFormatIdentity::new(EPOCH_TWO, DurableFormatWriter::new(CONVERTED_WRITER)),
        SchemaHash::from_bytes([0; 32]),
        CompatibilityFixtureDigest::from_bytes([0; 32]),
    ))
}

/// The v2 marker every converted store carries. Frozen with the fence.
#[must_use]
pub fn conversion_v2_marker() -> [u8; DURABLE_FORMAT_MARKER_BYTES] {
    encode_durable_format_marker(DurableFormatMarker::new(
        EPOCH_TWO,
        REDB_LAYOUT_VERSION,
        READER_FOUR,
        DurableFormatWriter::new(CONVERTED_WRITER),
    ))
}

/// The original marker a conversion found: v0.2.5's epoch-1 v1 marker or a
/// main build's epoch-2 v2 marker, as exact bytes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConversionOriginalMarkerV1 {
    /// `.riffdb-format-v1` at epoch 1, writer 5.
    EpochOne(Vec<u8>),
    /// `.riffdb-format-v2` at epoch 2, writer 1 or 2.
    EpochTwo(Vec<u8>),
}

impl ConversionOriginalMarkerV1 {
    fn from_bytes(bytes: Vec<u8>) -> Option<Self> {
        if bytes.len() == DURABLE_FORMAT_MARKER_V1_BYTES {
            let marker = decode_durable_format_marker_v1(&bytes).ok()?;
            let identity = marker.identity();
            (identity.epoch().get() == 1 && identity.writer().get() == 5)
                .then_some(Self::EpochOne(bytes))
        } else if bytes.len() == DURABLE_FORMAT_MARKER_BYTES {
            let marker = decode_durable_format_marker(&bytes).ok()?;
            (marker.storage_epoch().get() == 2
                && marker.physical_layout_version() == REDB_LAYOUT_VERSION
                && matches!(marker.active_writer_version().get(), 1 | 2))
            .then_some(Self::EpochTwo(bytes))
        } else {
            None
        }
    }

    fn bytes(&self) -> &[u8] {
        match self {
            Self::EpochOne(bytes) | Self::EpochTwo(bytes) => bytes,
        }
    }

    /// Whether the original store is v0.2.5's (epoch 1).
    #[must_use]
    pub const fn is_epoch_one(&self) -> bool {
        matches!(self, Self::EpochOne(_))
    }
}

/// The marker inventory of a store under conversion (`ADR-0384` decision 13).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConversionMarkerInventoryV1 {
    /// The original marker alone; a saved copy, if present, equals it.
    Original(ConversionOriginalMarkerV1),
    /// The v1 fence alone, or beside the original v2 marker, with the saved
    /// original: a raise cut part-way.
    PartlyRaised(ConversionOriginalMarkerV1),
    /// The final pair. The saved original is present until the cut's
    /// cleanup removes it; it is absent afterwards.
    Raised(Option<ConversionOriginalMarkerV1>),
    /// Anything else: AFC-012's unknown format.
    Foreign,
}

fn sibling_name(database: &Path, suffix: &str) -> Result<OsString, StorageError> {
    let mut name = database.file_name().ok_or_else(invariant)?.to_owned();
    name.push(suffix);
    Ok(name)
}

impl ConversionStoreV1<'_> {
    fn read_sibling(&self, suffix: &str) -> Result<Option<Vec<u8>>, StorageError> {
        let name = sibling_name(&self.database, suffix)?;
        let Some(length) = self.parent.regular_file_length(&name)? else {
            return Ok(None);
        };
        // Every marker and the saved original are fixed-size; a larger file
        // is foreign and is never read whole.
        if length > DURABLE_FORMAT_MARKER_V1_BYTES as u64 {
            return Ok(Some(Vec::new()));
        }
        // The read is bounded too, so a file that grew since its length was
        // taken is still never read whole; one byte over the bound marks it.
        let file = self.parent.open_file(&name)?;
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(
            &mut std::io::Read::take(file, DURABLE_FORMAT_MARKER_V1_BYTES as u64 + 1),
            &mut bytes,
        )
        .map_err(io_unavailable)?;
        if bytes.len() > DURABLE_FORMAT_MARKER_V1_BYTES {
            return Ok(Some(Vec::new()));
        }
        Ok(Some(bytes))
    }

    /// The held database file's path: the original's, or a dry run's copy.
    #[must_use]
    pub fn database_path(&self) -> &Path {
        &self.database
    }

    /// Classifies the marker inventory without changing a byte.
    pub fn conversion_marker_inventory(&self) -> Result<ConversionMarkerInventoryV1, StorageError> {
        self.owner.verify_path_custody()?;
        let v1 = self.read_sibling(V1_SUFFIX)?;
        let v2 = self.read_sibling(V2_SUFFIX)?;
        let saved = match self.read_sibling(ORIGINAL_SUFFIX)? {
            None => None,
            Some(bytes) => match ConversionOriginalMarkerV1::from_bytes(bytes) {
                Some(original) => Some(original),
                None => return Ok(ConversionMarkerInventoryV1::Foreign),
            },
        };
        let fence = conversion_v1_fence_marker();
        let final_v2 = conversion_v2_marker();
        let is_fence = v1.as_deref() == Some(fence.as_slice());
        let is_final = v2.as_deref() == Some(final_v2.as_slice());
        use ConversionMarkerInventoryV1 as I;
        Ok(match (is_fence, is_final) {
            (true, true) => I::Raised(saved),
            (true, false) => match saved {
                Some(original @ ConversionOriginalMarkerV1::EpochOne(_)) if v2.is_none() => {
                    I::PartlyRaised(original)
                }
                Some(original @ ConversionOriginalMarkerV1::EpochTwo(_))
                    if v2.as_deref() == Some(original.bytes()) =>
                {
                    I::PartlyRaised(original)
                }
                _ => I::Foreign,
            },
            (false, false) => {
                let found = match (v1, v2) {
                    (Some(bytes), None) => ConversionOriginalMarkerV1::from_bytes(bytes)
                        .filter(ConversionOriginalMarkerV1::is_epoch_one),
                    (None, Some(bytes)) => ConversionOriginalMarkerV1::from_bytes(bytes)
                        .filter(|original| !original.is_epoch_one()),
                    _ => None,
                };
                match (found, saved) {
                    (Some(found), None) => I::Original(found),
                    (Some(found), Some(saved)) if saved == found => I::Original(found),
                    _ => I::Foreign,
                }
            }
            (false, true) => I::Foreign,
        })
    }

    /// Replaces one sibling atomically: a new staging file, its sync, a
    /// rename over the target and a directory sync.
    fn replace_sibling(&self, suffix: &str, bytes: &[u8]) -> Result<(), StorageError> {
        self.owner.verify_path_custody()?;
        let staging = sibling_name(&self.database, STAGING_SUFFIX)?;
        self.parent.remove_file_if_present(&staging)?;
        let mut file = self.parent.create_new_file(&staging)?;
        file.write_all(bytes).map_err(io_unavailable)?;
        file.sync_all().map_err(io_unavailable)?;
        drop(file);
        self.parent
            .rename(&staging, &sibling_name(&self.database, suffix)?)?;
        self.parent.sync()
    }

    fn remove_sibling(&self, suffix: &str) -> Result<(), StorageError> {
        self.owner.verify_path_custody()?;
        self.parent
            .remove_file_if_present(&sibling_name(&self.database, suffix)?)?;
        self.parent.sync()
    }

    /// Decision 10 (iv) and 13: saves the original marker atomically, then
    /// writes the v1 fence, then the final v2 marker. Idempotent from every
    /// inventory a cut raise leaves; `edge` is called after each file edge.
    pub fn raise_conversion_marker(&self, edge: &dyn Fn(&'static str)) -> Result<(), StorageError> {
        let original = match self.conversion_marker_inventory()? {
            ConversionMarkerInventoryV1::Original(original)
            | ConversionMarkerInventoryV1::PartlyRaised(original) => original,
            ConversionMarkerInventoryV1::Raised(Some(_)) => return Ok(()),
            ConversionMarkerInventoryV1::Raised(None) | ConversionMarkerInventoryV1::Foreign => {
                return Err(storage_error(StorageErrorKind::IncompatibleFormat));
            }
        };
        if self.read_sibling(ORIGINAL_SUFFIX)?.as_deref() != Some(original.bytes()) {
            self.replace_sibling(ORIGINAL_SUFFIX, original.bytes())?;
        }
        edge("marker-saved");
        self.replace_sibling(V1_SUFFIX, &conversion_v1_fence_marker())?;
        edge("marker-fenced");
        self.replace_sibling(V2_SUFFIX, &conversion_v2_marker())?;
        edge("marker-raised");
        Ok(())
    }

    /// Restores the saved original markers in reverse order (the v2 marker
    /// first, then the v1 marker), then deletes the saved file. Only for a
    /// store still under catalog V2; idempotent.
    pub fn restore_conversion_marker(
        &self,
        edge: &dyn Fn(&'static str),
    ) -> Result<(), StorageError> {
        let original = match self.conversion_marker_inventory()? {
            ConversionMarkerInventoryV1::Original(_) => {
                return self.remove_sibling(ORIGINAL_SUFFIX);
            }
            ConversionMarkerInventoryV1::PartlyRaised(original)
            | ConversionMarkerInventoryV1::Raised(Some(original)) => original,
            ConversionMarkerInventoryV1::Raised(None) | ConversionMarkerInventoryV1::Foreign => {
                return Err(storage_error(StorageErrorKind::IncompatibleFormat));
            }
        };
        match &original {
            ConversionOriginalMarkerV1::EpochOne(bytes) => {
                self.remove_sibling(V2_SUFFIX)?;
                edge("marker-restored-v2");
                self.replace_sibling(V1_SUFFIX, bytes)?;
            }
            ConversionOriginalMarkerV1::EpochTwo(bytes) => {
                self.replace_sibling(V2_SUFFIX, bytes)?;
                edge("marker-restored-v2");
                self.remove_sibling(V1_SUFFIX)?;
            }
        }
        edge("marker-restored-v1");
        self.remove_sibling(ORIGINAL_SUFFIX)?;
        Ok(())
    }

    /// After the cut: deletes the saved original and syncs the directory.
    pub fn remove_saved_original_marker(&self) -> Result<(), StorageError> {
        if !matches!(
            self.conversion_marker_inventory()?,
            ConversionMarkerInventoryV1::Raised(_)
        ) {
            return Err(storage_error(StorageErrorKind::IncompatibleFormat));
        }
        self.remove_sibling(ORIGINAL_SUFFIX)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: CVT-010
    #[test]
    fn the_fence_and_final_markers_match_their_frozen_vectors() {
        let fixture =
            include_str!("../../../../fixtures/compatibility/conversion-v1-fence-marker-v1.hex");
        let mut lines = fixture
            .lines()
            .filter(|line| !line.starts_with('#') && !line.is_empty());
        let encode = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
        assert_eq!(
            lines.next(),
            Some(encode(&conversion_v1_fence_marker()).as_str())
        );
        assert_eq!(lines.next(), Some(encode(&conversion_v2_marker()).as_str()));
        assert_eq!(lines.next(), None);
        let fence = decode_durable_format_marker_v1(&conversion_v1_fence_marker()).unwrap();
        assert_eq!(
            (
                fence.identity().epoch().get(),
                fence.identity().writer().get()
            ),
            (2, 4)
        );
        let marker = decode_durable_format_marker(&conversion_v2_marker()).unwrap();
        assert_eq!(
            (
                marker.storage_epoch().get(),
                marker.min_reader_version().get(),
                marker.active_writer_version().get()
            ),
            (2, 4, 4)
        );
    }
}
