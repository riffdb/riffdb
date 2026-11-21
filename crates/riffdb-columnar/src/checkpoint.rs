//! Durable manifest, segment files, and crash-safe open/recover (D5).

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use riffdb_types::{
    CommitSequence, EntityVersion, FrontierPosition, HashDomain, decode_canonical_value,
    encode_canonical_value, hash,
};

use crate::definition::{DefinitionFingerprint, LAYOUT_VERSION};
use crate::hooks::{ColumnarTestBoundary, ColumnarTestController};
use crate::store::{LiveRow, OrgDelta, OrgKey, PrimaryKeyBytes, Segment, SegmentId, WorkingState};

/// Checkpoint / segment durability failures.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CheckpointError {
    /// Manifest could not be parsed.
    CorruptManifest(&'static str),
    /// Fingerprint does not match the registered definition.
    FingerprintMismatch {
        /// Expected fingerprint from the registered definition.
        expected: DefinitionFingerprint,
        /// Fingerprint recorded in the manifest.
        found: DefinitionFingerprint,
    },
    /// Checkpoint or compaction refused while a supersession holdback window is
    /// open: the working state contains applied-but-unpublished effects, so
    /// flushing it would persist a half-applied commit (ADR-0086 §4). Retry
    /// after the next apply pull resolves the race.
    HoldbackActive {
        /// Published (visible) frontier at refusal time.
        published: FrontierPosition,
        /// Processed frontier at refusal time (leads published during holdback).
        processed: FrontierPosition,
        /// Number of entities waiting for their superseding commit.
        deferred: usize,
    },
    /// Segment file missing or checksum mismatch.
    SegmentIntegrity(&'static str),
    /// Filesystem operation failed.
    Io(String),
}

impl std::fmt::Display for CheckpointError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CorruptManifest(message) => write!(f, "corrupt manifest: {message}"),
            Self::FingerprintMismatch { expected, found } => {
                write!(
                    f,
                    "fingerprint mismatch: expected {expected}, found {found}"
                )
            }
            Self::HoldbackActive {
                published,
                processed,
                deferred,
            } => write!(
                f,
                "holdback active: published {published:?} behind processed {processed:?} \
                 with {deferred} deferred entities; retry after the next apply pull"
            ),
            Self::SegmentIntegrity(message) => write!(f, "segment integrity: {message}"),
            Self::Io(message) => write!(f, "checkpoint I/O: {message}"),
        }
    }
}

impl std::error::Error for CheckpointError {}

impl From<std::io::Error> for CheckpointError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value.to_string())
    }
}

/// One segment listed in the manifest.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SegmentInventoryEntry {
    /// Relative file name.
    pub file_name: String,
    /// Encoded org key.
    pub org: OrgKey,
    /// SHA-256 of file bytes.
    pub checksum: [u8; 32],
}

/// Durable MANIFEST contents (layout version, fingerprint, frontier, inventory).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManifestV1 {
    /// Layout version constant.
    pub layout_version: u32,
    /// Definition fingerprint at checkpoint time.
    pub fingerprint: DefinitionFingerprint,
    /// Durable / recoverable frontier (visible frontier at checkpoint).
    pub durable_frontier: FrontierPosition,
    /// Segment inventory with checksums.
    pub segments: Vec<SegmentInventoryEntry>,
}

const MANIFEST_NAME: &str = "MANIFEST";
const CONTROLLED_MANIFEST_PREFIX: &str = "MANIFEST-V1-";
const MAGIC: &[u8; 4] = b"RCOL";

impl ManifestV1 {
    /// Encodes the manifest to stable bytes.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&self.layout_version.to_be_bytes());
        out.extend_from_slice(self.fingerprint.as_bytes());
        encode_frontier(&mut out, self.durable_frontier);
        out.extend_from_slice(&(self.segments.len() as u32).to_be_bytes());
        for segment in &self.segments {
            encode_bytes(&mut out, segment.file_name.as_bytes());
            encode_bytes(&mut out, segment.org.as_bytes());
            out.extend_from_slice(&segment.checksum);
        }
        out
    }

    /// Positive byte length and SHA-256 selecting this exact encoded manifest.
    #[must_use]
    pub fn artifact_identity(&self) -> (u64, [u8; 32]) {
        let bytes = self.encode();
        (bytes.len() as u64, checksum_bytes(&bytes))
    }

    /// Decodes a manifest from bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, CheckpointError> {
        let mut offset = 0;
        if bytes.len() < 4 || &bytes[0..4] != MAGIC {
            return Err(CheckpointError::CorruptManifest("bad magic"));
        }
        offset += 4;
        let layout_version = read_u32(bytes, &mut offset)?;
        if layout_version != LAYOUT_VERSION {
            return Err(CheckpointError::CorruptManifest("layout version"));
        }
        let mut fingerprint_bytes = [0u8; 32];
        fingerprint_bytes.copy_from_slice(read_exact(bytes, &mut offset, 32)?);
        let fingerprint = DefinitionFingerprint::from_bytes(fingerprint_bytes);
        let durable_frontier = decode_frontier(bytes, &mut offset)?;
        let count = read_u32(bytes, &mut offset)? as usize;
        let mut segments = Vec::with_capacity(count);
        for _ in 0..count {
            let file_name = String::from_utf8(read_bytes(bytes, &mut offset)?)
                .map_err(|_| CheckpointError::CorruptManifest("file name utf8"))?;
            let org = OrgKey(read_bytes(bytes, &mut offset)?);
            let mut checksum = [0u8; 32];
            checksum.copy_from_slice(read_exact(bytes, &mut offset, 32)?);
            segments.push(SegmentInventoryEntry {
                file_name,
                org,
                checksum,
            });
        }
        if offset != bytes.len() {
            return Err(CheckpointError::CorruptManifest("trailing bytes"));
        }
        Ok(Self {
            layout_version,
            fingerprint,
            durable_frontier,
            segments,
        })
    }
}

fn encode_frontier(out: &mut Vec<u8>, frontier: FrontierPosition) {
    match frontier {
        FrontierPosition::BeforeFirst => out.push(0),
        FrontierPosition::AppliedThrough(sequence) => {
            out.push(1);
            out.extend_from_slice(&sequence.get().to_be_bytes());
        }
    }
}

fn decode_frontier(bytes: &[u8], offset: &mut usize) -> Result<FrontierPosition, CheckpointError> {
    let tag = *read_exact(bytes, offset, 1)?
        .first()
        .ok_or(CheckpointError::CorruptManifest("frontier tag"))?;
    match tag {
        0 => Ok(FrontierPosition::BeforeFirst),
        1 => {
            let raw = read_u64(bytes, offset)?;
            let sequence = CommitSequence::new(raw)
                .ok_or(CheckpointError::CorruptManifest("frontier sequence"))?;
            Ok(FrontierPosition::AppliedThrough(sequence))
        }
        _ => Err(CheckpointError::CorruptManifest("frontier tag value")),
    }
}

fn encode_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(bytes);
}

fn read_exact<'a>(
    bytes: &'a [u8],
    offset: &mut usize,
    len: usize,
) -> Result<&'a [u8], CheckpointError> {
    let end = offset
        .checked_add(len)
        .ok_or(CheckpointError::CorruptManifest("overflow"))?;
    if end > bytes.len() {
        return Err(CheckpointError::CorruptManifest("truncated"));
    }
    let slice = &bytes[*offset..end];
    *offset = end;
    Ok(slice)
}

fn read_u32(bytes: &[u8], offset: &mut usize) -> Result<u32, CheckpointError> {
    let raw = read_exact(bytes, offset, 4)?;
    Ok(u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]))
}

fn read_u64(bytes: &[u8], offset: &mut usize) -> Result<u64, CheckpointError> {
    let raw = read_exact(bytes, offset, 8)?;
    Ok(u64::from_be_bytes([
        raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
    ]))
}

fn read_bytes(bytes: &[u8], offset: &mut usize) -> Result<Vec<u8>, CheckpointError> {
    let len = read_u32(bytes, offset)? as usize;
    Ok(read_exact(bytes, offset, len)?.to_vec())
}

/// Writes segment file bytes (length-prefixed rows).
pub(crate) fn encode_segment_rows(
    rows: &BTreeMap<PrimaryKeyBytes, LiveRow>,
) -> Result<Vec<u8>, CheckpointError> {
    let mut out = Vec::new();
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&LAYOUT_VERSION.to_be_bytes());
    out.extend_from_slice(&(rows.len() as u32).to_be_bytes());
    for (key, row) in rows {
        encode_bytes(&mut out, key.as_bytes());
        out.extend_from_slice(&row.entity_version.get().to_be_bytes());
        out.extend_from_slice(&(row.cells.len() as u32).to_be_bytes());
        for cell in &row.cells {
            let encoded = encode_canonical_value(cell)
                .map_err(|_| CheckpointError::SegmentIntegrity("cell encode"))?;
            encode_bytes(&mut out, &encoded);
        }
    }
    Ok(out)
}

/// Reads segment rows from file bytes.
pub(crate) fn decode_segment_rows(
    bytes: &[u8],
) -> Result<BTreeMap<PrimaryKeyBytes, LiveRow>, CheckpointError> {
    let mut offset = 0;
    if bytes.len() < 4 || &bytes[0..4] != MAGIC {
        return Err(CheckpointError::SegmentIntegrity("bad magic"));
    }
    offset += 4;
    let layout = read_u32(bytes, &mut offset)?;
    if layout != LAYOUT_VERSION {
        return Err(CheckpointError::SegmentIntegrity("layout"));
    }
    let count = read_u32(bytes, &mut offset)? as usize;
    let mut rows = BTreeMap::new();
    for _ in 0..count {
        let key = PrimaryKeyBytes::from_entity_key_bytes(read_bytes(bytes, &mut offset)?);
        let version_raw = read_u64(bytes, &mut offset)?;
        let entity_version = EntityVersion::new(version_raw)
            .ok_or(CheckpointError::SegmentIntegrity("entity version"))?;
        let cell_count = read_u32(bytes, &mut offset)? as usize;
        let mut cells = Vec::with_capacity(cell_count);
        for _ in 0..cell_count {
            let encoded = read_bytes(bytes, &mut offset)?;
            let value = decode_canonical_value(&encoded)
                .map_err(|_| CheckpointError::SegmentIntegrity("cell decode"))?;
            cells.push(value);
        }
        rows.insert(
            key,
            LiveRow {
                entity_version,
                cells,
            },
        );
    }
    Ok(rows)
}

pub(crate) fn checksum_bytes(bytes: &[u8]) -> [u8; 32] {
    *hash(HashDomain::CanonicalValue, bytes).as_bytes()
}

/// Cumulative segment-rewrite amplification over one engine's lifetime.
///
/// ADR-0086's acceptance criteria require write/disk amplification evidence for
/// the projection plane. A checkpoint rewrites in full every organization that
/// holds at least one dirty row, so `rows_rewritten` counts *materialized* rows
/// with repetition while `rows_dirty` counts the delta rows that provoked the
/// rewrite. Their ratio is the amplification factor.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ColumnarAmplification {
    /// Checkpoints that reached segment materialization.
    pub checkpoints: u64,
    /// Segment files created (one per rewritten organization).
    pub segments_written: u64,
    /// Rows materialized into new segment files, counted with repetition.
    pub rows_rewritten: u64,
    /// Delta rows that provoked a rewrite, counted without repetition.
    pub rows_dirty: u64,
    /// Encoded segment bytes written and fsynced.
    pub segment_bytes_written: u64,
}

/// Checkpoint directory operations.
pub(crate) struct CheckpointDir {
    root: PathBuf,
    controller: Option<ColumnarTestController>,
    /// Next segment-name generation. Seeded strictly above every generation
    /// present in the directory at open (including orphans from torn
    /// checkpoints), and bumped on every checkpoint attempt, so `create_new`
    /// can never collide with a leftover file.
    next_generation: u64,
    /// Cumulative rewrite amplification observed by this directory.
    amplification: ColumnarAmplification,
    controlled: bool,
}

impl CheckpointDir {
    pub(crate) fn new(root: PathBuf, controlled: bool) -> Result<Self, CheckpointError> {
        fs::create_dir_all(&root)?;
        let mut max_generation = 0u64;
        for entry in fs::read_dir(&root)? {
            let entry = entry?;
            let name = entry.file_name();
            if let Some(generation) = parse_segment_generation(&name.to_string_lossy()) {
                max_generation = max_generation.max(generation);
            }
        }
        Ok(Self {
            root,
            controller: None,
            next_generation: max_generation.saturating_add(1),
            amplification: ColumnarAmplification::default(),
            controlled,
        })
    }

    /// Retains only the already validated immutable V2 directory identity.
    /// No filesystem operation is performed and all mutation entry points are
    /// rejected by the owning query-only engine before reaching this value.
    pub(crate) fn validated_read_only(root: PathBuf) -> Self {
        Self {
            root,
            controller: None,
            next_generation: 0,
            amplification: ColumnarAmplification::default(),
            controlled: true,
        }
    }

    pub(crate) const fn amplification(&self) -> ColumnarAmplification {
        self.amplification
    }

    pub(crate) fn install_controller(&mut self, controller: ColumnarTestController) {
        self.controller = Some(controller);
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    fn hit(&self, boundary: ColumnarTestBoundary) {
        if let Some(controller) = &self.controller {
            controller.hit(boundary);
        }
    }

    /// Loads manifest if present; `None` means empty projection directory.
    pub(crate) fn load_manifest(
        &self,
        selected: Option<(u64, [u8; 32])>,
    ) -> Result<Option<ManifestV1>, CheckpointError> {
        let path = match (self.controlled, selected) {
            (false, _) => self.root.join(MANIFEST_NAME),
            (true, None) => return Ok(None),
            (true, Some((length, checksum))) => {
                self.root.join(controlled_manifest_name(&checksum, length)?)
            }
        };
        if !path.exists() {
            if self.controlled && selected.is_some() {
                return Err(CheckpointError::CorruptManifest(
                    "selected artifact missing",
                ));
            }
            return Ok(None);
        }
        let bytes = fs::read(&path)?;
        if let Some((length, checksum)) = selected
            && (u64::try_from(bytes.len()).ok() != Some(length)
                || checksum_bytes(&bytes) != checksum)
        {
            return Err(CheckpointError::CorruptManifest(
                "selected artifact identity",
            ));
        }
        Ok(Some(ManifestV1::decode(&bytes)?))
    }

    /// Opens segments listed in the manifest, reusing already-verified immutable
    /// `Arc<Segment>` instances from `reusable` when `(file_name, checksum, org)`
    /// matches and the segment file is present on disk (`P-09`).
    pub(crate) fn open_from_manifest_reusing(
        &self,
        manifest: &ManifestV1,
        expected_fingerprint: DefinitionFingerprint,
        reusable: Option<&crate::store::ColumnarSnapshot>,
    ) -> Result<WorkingState, CheckpointError> {
        if manifest.fingerprint != expected_fingerprint {
            return Err(CheckpointError::FingerprintMismatch {
                expected: expected_fingerprint,
                found: manifest.fingerprint,
            });
        }
        let mut working = WorkingState {
            processed: manifest.durable_frontier,
            ..WorkingState::default()
        };
        let mut referenced = BTreeSet::new();
        for entry in &manifest.segments {
            referenced.insert(entry.file_name.clone());
            let path = self.root.join(&entry.file_name);
            if let Some(snapshot) = reusable
                && let Some(existing) = snapshot.segments.iter().find(|segment| {
                    segment.id.0 == entry.file_name
                        && segment.checksum == entry.checksum
                        && segment.org == entry.org
                })
                && path.is_file()
            {
                working.segments.push(std::sync::Arc::clone(existing));
                continue;
            }
            let bytes = fs::read(&path)
                .map_err(|_| CheckpointError::SegmentIntegrity("segment file missing"))?;
            let checksum = checksum_bytes(&bytes);
            if checksum != entry.checksum {
                return Err(CheckpointError::SegmentIntegrity("checksum mismatch"));
            }
            let rows = decode_segment_rows(&bytes)?;
            working.segments.push(std::sync::Arc::new(Segment {
                id: SegmentId(entry.file_name.clone()),
                org: entry.org.clone(),
                rows,
                checksum,
                pruning: None,
            }));
        }
        if !self.controlled {
            self.sweep_unreferenced(&referenced)?;
        }
        Ok(working)
    }

    /// Sweeps stray files in a directory that has no manifest (fresh directory
    /// after a checkpoint torn before the first manifest rename).
    pub(crate) fn sweep_stray_files(&self) -> Result<(), CheckpointError> {
        self.sweep_unreferenced(&BTreeSet::new())
    }

    pub(crate) fn reclaim_controlled_v1_artifacts(
        root: &Path,
        retained: &[(u64, [u8; 32])],
        controller: Option<&ColumnarTestController>,
    ) -> Result<(), CheckpointError> {
        let checkpoint = Self::new(root.to_path_buf(), true)?;
        let mut retained_manifests = BTreeSet::new();
        let mut retained_segments = BTreeSet::new();
        for &(length, checksum) in retained {
            let manifest_name = controlled_manifest_name(&checksum, length)?;
            let manifest = checkpoint.load_manifest(Some((length, checksum)))?.ok_or(
                CheckpointError::CorruptManifest("retained artifact missing"),
            )?;
            retained_manifests.insert(manifest_name);
            retained_segments.extend(
                manifest
                    .segments
                    .into_iter()
                    .map(|segment| segment.file_name),
            );
        }

        let entries = match fs::read_dir(root) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        let mut removed = false;
        for entry in entries {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let retired_manifest = name.starts_with(CONTROLLED_MANIFEST_PREFIX)
                && !retained_manifests.contains(name.as_ref());
            let retired_segment =
                name.starts_with("seg-") && !retained_segments.contains(name.as_ref());
            let torn_manifest_temp = name.starts_with("MANIFEST.") && name.ends_with(".tmp");
            if retired_manifest || retired_segment || torn_manifest_temp {
                fs::remove_file(entry.path())?;
                removed = true;
                if controller.is_some_and(|controller| {
                    controller.hit(ColumnarTestBoundary::AfterV1ArtifactReclaim)
                }) {
                    return Err(CheckpointError::Io(
                        "injected V1 artifact reclamation failure".to_owned(),
                    ));
                }
            }
        }
        if removed {
            File::open(root)?.sync_all()?;
        }
        Ok(())
    }

    fn sweep_unreferenced(&self, referenced: &BTreeSet<String>) -> Result<(), CheckpointError> {
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name == MANIFEST_NAME
                || name.starts_with(CONTROLLED_MANIFEST_PREFIX)
                || name.starts_with('.')
            {
                continue;
            }
            let orphan_segment = name.starts_with("seg-") && !referenced.contains(name.as_ref());
            let torn_manifest_temp = name.starts_with("MANIFEST.") && name.ends_with(".tmp");
            if orphan_segment || torn_manifest_temp {
                let _ = fs::remove_file(entry.path());
            }
        }
        Ok(())
    }

    /// Flushes working delta into new segment files and publishes a new manifest
    /// at `durable_frontier` (must be the race-free visible frontier).
    ///
    /// Each org with delta rows is rewritten to exactly ONE segment holding its
    /// full merged materialization; that org's prior segment references are
    /// dropped (fully superseded), so segment count stays bounded at one per
    /// org instead of growing with checkpoints. Superseded files are not
    /// deleted here — the previous manifest may still reference them until the
    /// rename lands — they are swept on the next open.
    /// Rebuilds the manifest describing the already durable state, writing
    /// nothing.
    ///
    /// Used when a checkpoint would store facts byte-identical to the manifest
    /// already on disk: an empty delta contributes no segment, the retained
    /// inventory is unchanged, and the durable frontier has not advanced.
    pub(crate) fn unchanged_manifest(
        &self,
        working: &WorkingState,
        fingerprint: DefinitionFingerprint,
        durable_frontier: FrontierPosition,
    ) -> ManifestV1 {
        ManifestV1 {
            layout_version: LAYOUT_VERSION,
            fingerprint,
            durable_frontier,
            segments: inventory_from_segments(&working.segments),
        }
    }

    pub(crate) fn checkpoint(
        &mut self,
        working: &mut WorkingState,
        fingerprint: DefinitionFingerprint,
        durable_frontier: FrontierPosition,
    ) -> Result<ManifestV1, CheckpointError> {
        let generation = self.next_generation;
        self.next_generation = self.next_generation.saturating_add(1);

        let delta = std::mem::take(&mut working.delta);
        let masked = std::mem::take(&mut working.segment_masked);
        let mut touched: BTreeSet<OrgKey> = delta.keys().cloned().collect();
        if !masked.is_empty() {
            for segment in &working.segments {
                if segment.rows.keys().any(|key| masked.contains(key)) {
                    touched.insert(segment.org.clone());
                }
            }
        }

        let mut new_segments: Vec<std::sync::Arc<Segment>> = Vec::new();
        if !touched.is_empty() {
            self.amplification.checkpoints = self.amplification.checkpoints.saturating_add(1);
        }
        let empty_delta = OrgDelta::new();
        for (ordinal, org) in touched.iter().enumerate() {
            let org_delta = delta.get(org).unwrap_or(&empty_delta);
            let rows = materialize_org_rows(&working.segments, org, org_delta, &masked);
            if rows.is_empty() {
                continue;
            }
            let file_name = format!("seg-{generation:08}-{ordinal:04}.col");
            let bytes = encode_segment_rows(&rows)?;
            let checksum = checksum_bytes(&bytes);
            let path = self.root.join(&file_name);
            self.amplification.segments_written =
                self.amplification.segments_written.saturating_add(1);
            self.amplification.rows_rewritten = self
                .amplification
                .rows_rewritten
                .saturating_add(rows.len() as u64);
            self.amplification.rows_dirty = self
                .amplification
                .rows_dirty
                .saturating_add(org_delta.len() as u64);
            self.amplification.segment_bytes_written = self
                .amplification
                .segment_bytes_written
                .saturating_add(bytes.len() as u64);

            // write-temp → sync → rename is for the manifest; segment files are
            // written then synced before the manifest names them.
            {
                let mut file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&path)?;
                file.write_all(&bytes)?;
                self.hit(ColumnarTestBoundary::BeforeSegmentSync);
                file.sync_all()?;
            }
            self.hit(ColumnarTestBoundary::AfterSegmentSync);

            new_segments.push(std::sync::Arc::new(Segment {
                id: SegmentId(file_name),
                org: org.clone(),
                rows,
                checksum,
                pruning: None,
            }));
        }

        // Directory fsync so newly created segment files are durable before the
        // manifest names them (D5 write ordering).
        if !new_segments.is_empty() {
            File::open(&self.root)?.sync_all()?;
        }

        // Keep only segments of untouched orgs; each touched org's new
        // materialization fully supersedes its prior segments.
        let mut segments: Vec<std::sync::Arc<Segment>> = working
            .segments
            .iter()
            .filter(|segment| !touched.contains(&segment.org))
            .cloned()
            .collect();
        segments.extend(new_segments);
        working.segments = segments;

        let manifest = ManifestV1 {
            layout_version: LAYOUT_VERSION,
            fingerprint,
            durable_frontier,
            segments: inventory_from_segments(&working.segments),
        };
        self.write_manifest_atomic(&manifest)?;
        Ok(manifest)
    }

    fn write_manifest_atomic(&self, manifest: &ManifestV1) -> Result<(), CheckpointError> {
        let bytes = manifest.encode();
        let digest = checksum_bytes(&bytes);
        let hex = hex32(&digest);
        let final_name = if self.controlled {
            controlled_manifest_name(&digest, bytes.len() as u64)?
        } else {
            MANIFEST_NAME.to_owned()
        };
        let final_path = self.root.join(final_name);
        let mut temporary = final_path.as_os_str().to_owned();
        temporary.push(".");
        temporary.push(&hex);
        temporary.push(".tmp");
        let temporary = PathBuf::from(temporary);

        {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
        }

        self.hit(ColumnarTestBoundary::BeforeManifestRename);
        if self.controlled && final_path.exists() {
            let existing = fs::read(&final_path)?;
            if existing != bytes {
                return Err(CheckpointError::CorruptManifest(
                    "immutable manifest collision",
                ));
            }
            fs::remove_file(&temporary)?;
        } else {
            fs::rename(&temporary, &final_path)?;
        }
        self.hit(ColumnarTestBoundary::AfterManifestRename);

        // Parent directory fsync so the rename is durable.
        let dir = File::open(&self.root)?;
        dir.sync_all()?;
        Ok(())
    }
}

fn controlled_manifest_name(
    checksum: &[u8; 32],
    artifact_length: u64,
) -> Result<String, CheckpointError> {
    if artifact_length == 0 {
        return Err(CheckpointError::CorruptManifest("zero artifact length"));
    }
    Ok(format!("{CONTROLLED_MANIFEST_PREFIX}{}", hex32(checksum)))
}

fn inventory_from_segments(segments: &[std::sync::Arc<Segment>]) -> Vec<SegmentInventoryEntry> {
    segments
        .iter()
        .map(|segment| SegmentInventoryEntry {
            file_name: segment.id.file_name().to_string(),
            org: segment.org.clone(),
            checksum: segment.checksum,
        })
        .collect()
}

/// Parses the generation component of a `seg-{generation}-{ordinal}.col` name.
fn parse_segment_generation(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("seg-")?.strip_suffix(".col")?;
    let (generation, _ordinal) = rest.split_once('-')?;
    generation.parse::<u64>().ok()
}

/// Materializes full org state: merge prior segments (excluding deleted keys)
/// with delta, emit live rows.
fn materialize_org_rows(
    segments: &[std::sync::Arc<Segment>],
    org: &OrgKey,
    delta: &OrgDelta,
    masked: &BTreeSet<PrimaryKeyBytes>,
) -> BTreeMap<PrimaryKeyBytes, LiveRow> {
    let mut merged: BTreeMap<PrimaryKeyBytes, LiveRow> = BTreeMap::new();
    for segment in segments {
        if &segment.org != org {
            continue;
        }
        for (key, row) in &segment.rows {
            if masked.contains(key) {
                continue;
            }
            merged.insert(key.clone(), row.clone());
        }
    }
    for (key, row) in delta {
        let replace = match merged.get(key) {
            None => true,
            Some(existing) => crate::store::supersession_should_replace(
                existing.entity_version.get(),
                row.entity_version.get(),
            ),
        };
        if replace {
            merged.insert(key.clone(), row.clone());
        }
    }
    merged
}

fn hex32(bytes: &[u8; 32]) -> String {
    let mut out = String::with_capacity(64);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}
