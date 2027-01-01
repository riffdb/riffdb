//! In-memory delta, immutable segments, and merged read view (D3).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};

use riffdb_types::{
    CanonicalValue, EntityVersion, FieldId, FrontierPosition, encode_canonical_value,
};

use crate::error::ColumnarError;
use crate::segment_v2::SegmentV2PruningIndex;

/// Opaque org-partition key: canonical encoding of the org scope value.
///
/// Encoding is exactly [`encode_canonical_value`] of the org scope
/// [`CanonicalValue`]. CP2b's org/partition equivalence test must round-trip
/// both this encoding and the aggregate partition key codec over every
/// supported org type — a mismatch is a cross-tenant authorization bypass.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct OrgKey(pub(crate) Vec<u8>);

impl OrgKey {
    /// Builds an org key from a scope value (public CP2b equivalence hook).
    ///
    /// Equivalent to encoding the value with the ADR-0011 canonical value
    /// codec and wrapping the bytes. See crate-level note on partition
    /// equivalence.
    pub fn from_value(value: &CanonicalValue) -> Result<Self, ColumnarError> {
        let bytes = encode_canonical_value(value)
            .map_err(|_| ColumnarError::Projection("org scope value failed canonical encoding"))?;
        Ok(Self(bytes))
    }

    /// Reconstructs an org key from already-encoded canonical bytes.
    ///
    /// Does not re-validate the payload shape; intended solely for CP2b's
    /// cross-crate partition-encoding equivalence proof, which must compare
    /// byte-for-byte against partition codecs. Hidden from the documented API
    /// so [`OrgKey::from_value`] stays the only advertised constructor.
    #[doc(hidden)]
    #[must_use]
    pub fn from_encoded_bytes(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into())
    }

    /// Borrows the encoded bytes (canonical org-scope encoding).
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// Encodes an organization scope value into the partition key used by the
/// columnar engine. Public hook for CP2b's org/partition equivalence proof.
pub fn encode_org_scope_key(value: &CanonicalValue) -> Result<OrgKey, ColumnarError> {
    OrgKey::from_value(value)
}

/// Primary key bytes (entity key envelope bytes).
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PrimaryKeyBytes(pub(crate) Vec<u8>);

impl PrimaryKeyBytes {
    /// Wraps entity key bytes.
    #[must_use]
    pub fn from_entity_key_bytes(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into())
    }

    /// Borrows the key bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// Durable segment file identity within a projection directory.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SegmentId(pub(crate) String);

impl SegmentId {
    pub(crate) fn from_file_name(file_name: String) -> Self {
        Self(file_name)
    }

    /// Segment file name relative to the projection directory.
    #[must_use]
    pub fn file_name(&self) -> &str {
        &self.0
    }
}

/// One live projected row held in the delta or a segment.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LiveRow {
    /// Authoritative entity version that produced this row image.
    pub entity_version: EntityVersion,
    /// Projected cell values aligned with the registered field order.
    pub cells: Vec<CanonicalValue>,
}

/// Per-org mutable delta map (live rows only; deletes do not exist in CP1).
pub type OrgDelta = BTreeMap<PrimaryKeyBytes, LiveRow>;

/// One immutable on-disk segment for a single org partition.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Segment {
    /// Segment identity / file name.
    pub id: SegmentId,
    /// Organization partition key.
    pub org: OrgKey,
    /// Rows sorted by primary key (unique keys within a segment).
    pub rows: BTreeMap<PrimaryKeyBytes, LiveRow>,
    /// SHA-256 checksum of the durable file bytes.
    pub checksum: [u8; 32],
    /// Private pruning facts retained only by a fully validated V2 open.
    pub(crate) pruning: Option<SegmentV2PruningIndex>,
}

/// One separately allocated part of the memory a reader keeps alive by
/// holding a snapshot: an immutable segment, or the delta and masked keys a
/// snapshot owns.
///
/// `identity` names the allocation, so readers that share a part can be
/// charged for it once. It is meaningful only while the part is alive, which
/// holding the snapshot that reported it guarantees.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetainedPart {
    identity: usize,
    bytes: usize,
}

impl RetainedPart {
    /// The allocation this part is; equal for every reader sharing it.
    #[must_use]
    pub const fn identity(&self) -> usize {
        self.identity
    }

    /// Conservative estimate of the part's heap bytes.
    #[must_use]
    pub const fn bytes(&self) -> usize {
        self.bytes
    }
}

/// Per-publication sharing state: the org slices readers took from this
/// snapshot, and this snapshot's retained parts once computed.
///
/// A clone starts empty, since a cloned snapshot may be changed and must not
/// hand out slices of the snapshot it was cloned from.
#[derive(Default)]
pub(crate) struct SnapshotShares {
    /// One cell per org. The map lock is held only to find or add a cell;
    /// each org's slice is built under its own cell's lock, so one org's first
    /// reader never waits on another org's build.
    slices: Mutex<BTreeMap<OrgKey, Arc<Mutex<Weak<ColumnarSnapshot>>>>>,
    retained: OnceLock<Arc<[RetainedPart]>>,
    /// Runs at the start of each slice build, under that org's cell lock, so
    /// a schedule test can hold one build open.
    #[cfg(test)]
    build_hook: Mutex<Option<SliceBuildHook>>,
}

#[cfg(test)]
type SliceBuildHook = Arc<dyn Fn(&OrgKey) + Send + Sync>;

impl Clone for SnapshotShares {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl std::fmt::Debug for SnapshotShares {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SnapshotShares")
            .finish_non_exhaustive()
    }
}

/// Published queryable snapshot (atomic publication unit).
#[derive(Clone, Debug)]
pub struct ColumnarSnapshot {
    /// Immutable segments, oldest first (newer segments override older on merge).
    pub segments: Vec<Arc<Segment>>,
    /// In-memory delta layered above all segments.
    pub delta: BTreeMap<OrgKey, OrgDelta>,
    /// Primary keys deleted (or deleted and recreated) since the segments were
    /// materialized; masked when reading segments until checkpoint compaction.
    pub(crate) segment_masked: BTreeSet<PrimaryKeyBytes>,
    /// Visible frontier guaranteed by this snapshot.
    pub visible_frontier: FrontierPosition,
    /// Org slices and retained parts shared by this snapshot's readers.
    pub(crate) shares: SnapshotShares,
}

impl ColumnarSnapshot {
    /// Empty snapshot before the first publication.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            segments: Vec::new(),
            delta: BTreeMap::new(),
            segment_masked: BTreeSet::new(),
            visible_frontier: FrontierPosition::BeforeFirst,
            shares: SnapshotShares::default(),
        }
    }

    /// Merged live rows for one org at this snapshot.
    #[must_use]
    pub fn merged_org(&self, org: &OrgKey) -> BTreeMap<PrimaryKeyBytes, MergedRow> {
        self.merged_org_bounded(org, usize::MAX)
            .expect("usize::MAX cannot be exceeded by an in-memory map")
    }

    /// Merged live rows for one org, refusing as soon as the retained key set
    /// exceeds a server-owned admission ceiling.
    ///
    /// This avoids materializing an unbounded candidate vector merely to
    /// discover that protected authoritative admission cannot proceed.
    #[must_use]
    pub fn merged_org_bounded(
        &self,
        org: &OrgKey,
        maximum: usize,
    ) -> Option<BTreeMap<PrimaryKeyBytes, MergedRow>> {
        self.merged_org_bounded_with_segment_filter(org, maximum, |_| true)
    }

    pub(crate) fn merged_org_bounded_with_segment_filter(
        &self,
        org: &OrgKey,
        maximum: usize,
        mut include_segment: impl FnMut(&Segment) -> bool,
    ) -> Option<BTreeMap<PrimaryKeyBytes, MergedRow>> {
        let mut merged: BTreeMap<PrimaryKeyBytes, MergedRow> = BTreeMap::new();

        // Segments oldest → newest so later segments overwrite.
        for segment in &self.segments {
            if &segment.org != org || !include_segment(segment) {
                continue;
            }
            for (key, row) in &segment.rows {
                if self.segment_masked.contains(key) {
                    continue;
                }
                merged.insert(
                    key.clone(),
                    MergedRow {
                        entity_version: row.entity_version,
                        cells: row.cells.clone(),
                    },
                );
                if merged.len() > maximum {
                    return None;
                }
            }
        }

        if let Some(delta) = self.delta.get(org) {
            for (key, row) in delta {
                let replace = match merged.get(key) {
                    None => true,
                    Some(existing) => {
                        // Supersession / version mask: newer (or equal) wins.
                        // Equal version is idempotent overwrite for replay.
                        supersession_should_replace(
                            existing.entity_version.get(),
                            row.entity_version.get(),
                        )
                    }
                };
                if replace {
                    merged.insert(
                        key.clone(),
                        MergedRow {
                            entity_version: row.entity_version,
                            cells: row.cells.clone(),
                        },
                    );
                    if merged.len() > maximum {
                        return None;
                    }
                }
            }
        }

        Some(merged)
    }

    /// Borrowing counterpart of [`Self::merged_org_bounded_with_segment_filter`]
    /// for the query read path.
    ///
    /// Produces the same key-ordered, supersession-resolved view, but each entry
    /// borrows the winning row's key and cells from the segment or delta rather
    /// than deep-cloning them. The borrows are valid for the snapshot borrow
    /// `&self`, which every query executor holds for the whole call, so no row
    /// is cloned up front — including rows a predicate later rejects and cells a
    /// query never projects. Only cells actually selected into a result are
    /// cloned, at the point they must outlive the snapshot.
    pub(crate) fn merged_org_ref_bounded_with_segment_filter<'s>(
        &'s self,
        org: &OrgKey,
        maximum: usize,
        mut include_segment: impl FnMut(&Segment) -> bool,
    ) -> Option<BTreeMap<&'s PrimaryKeyBytes, MergedRowRef<'s>>> {
        let mut merged: BTreeMap<&'s PrimaryKeyBytes, MergedRowRef<'s>> = BTreeMap::new();

        // Segments oldest → newest so later segments overwrite.
        for segment in &self.segments {
            if &segment.org != org || !include_segment(segment) {
                continue;
            }
            for (key, row) in &segment.rows {
                if self.segment_masked.contains(key) {
                    continue;
                }
                merged.insert(key, MergedRowRef::from_live(row));
                if merged.len() > maximum {
                    return None;
                }
            }
        }

        if let Some(delta) = self.delta.get(org) {
            for (key, row) in delta {
                let replace = match merged.get(key) {
                    None => true,
                    Some(existing) => supersession_should_replace(
                        existing.entity_version.get(),
                        row.entity_version.get(),
                    ),
                };
                if replace {
                    merged.insert(key, MergedRowRef::from_live(row));
                    if merged.len() > maximum {
                        return None;
                    }
                }
            }
        }

        Some(merged)
    }

    /// Bounded borrowing merge over every segment for one org.
    pub(crate) fn merged_org_ref_bounded<'s>(
        &'s self,
        org: &OrgKey,
        maximum: usize,
    ) -> Option<BTreeMap<&'s PrimaryKeyBytes, MergedRowRef<'s>>> {
        self.merged_org_ref_bounded_with_segment_filter(org, maximum, |_| true)
    }

    /// Visits one org's merged live rows in canonical primary-key order without
    /// allocating an intermediate `BTreeMap` in the common delta-only or
    /// single-unmasked-segment cases. Returns `Ok(false)` if the org exceeds
    /// `maximum` live rows.
    pub(crate) fn visit_merged_org_ref_bounded<'s, E>(
        &'s self,
        org: &OrgKey,
        maximum: usize,
        mut visit: impl FnMut(&'s PrimaryKeyBytes, MergedRowRef<'s>) -> Result<(), E>,
    ) -> Result<bool, E> {
        let mut matching_segments = self.segments.iter().filter(|segment| &segment.org == org);
        let first_segment = matching_segments.next();
        let has_more_segments = matching_segments.next().is_some();
        let delta = self.delta.get(org);
        let delta_empty = delta.is_none_or(BTreeMap::is_empty);

        if first_segment.is_none() {
            if let Some(delta) = delta {
                if delta.len() > maximum {
                    return Ok(false);
                }
                for (key, row) in delta {
                    visit(key, MergedRowRef::from_live(row))?;
                }
            }
            return Ok(true);
        }

        if let Some(segment) = first_segment
            && !has_more_segments
            && delta_empty
            && self.segment_masked.is_empty()
        {
            if segment.rows.len() > maximum {
                return Ok(false);
            }
            for (key, row) in &segment.rows {
                visit(key, MergedRowRef::from_live(row))?;
            }
            return Ok(true);
        }

        let Some(merged) = self.merged_org_ref_bounded(org, maximum) else {
            return Ok(false);
        };
        for (key, row) in merged {
            visit(key, row)?;
        }
        Ok(true)
    }

    /// Looks up one live merged row for `(org, key)` without scanning the
    /// partition. Returns `None` if the row is absent or masked.
    pub(crate) fn lookup_org_row<'s>(
        &'s self,
        org: &OrgKey,
        key: &PrimaryKeyBytes,
    ) -> Option<MergedRowRef<'s>> {
        if let Some(row) = self.delta.get(org).and_then(|rows| rows.get(key)) {
            return Some(MergedRowRef::from_live(row));
        }
        if self.segment_masked.contains(key) {
            return None;
        }
        for segment in self.segments.iter().rev() {
            if &segment.org == org
                && let Some(row) = segment.rows.get(key)
            {
                return Some(MergedRowRef::from_live(row));
            }
        }
        None
    }

    /// Bounded live primary-key extraction for one org without cloning row cells (`P-12`).
    pub fn merged_org_keys_bounded(
        &self,
        org: &OrgKey,
        maximum: usize,
    ) -> Option<Vec<PrimaryKeyBytes>> {
        let merged = self.merged_org_ref_bounded(org, maximum)?;
        Some(merged.into_keys().cloned().collect())
    }

    /// The part of this snapshot that answers queries for one org, at the
    /// same frontier.
    ///
    /// Every query scoped to `org` returns exactly what it returns from the
    /// whole snapshot. The slice shares the org's immutable segments and owns a
    /// copy of only that org's delta and of the masked keys those segments
    /// hold, so a reader that keeps one org's view of a frontier does not keep
    /// every other org's delta alive.
    #[must_use]
    pub fn org_slice(&self, org: &OrgKey) -> Self {
        let segments = self
            .segments
            .iter()
            .filter(|segment| &segment.org == org)
            .cloned()
            .collect::<Vec<_>>();
        let segment_masked = self
            .segment_masked
            .iter()
            .filter(|key| {
                segments
                    .iter()
                    .any(|segment| segment.rows.contains_key(*key))
            })
            .cloned()
            .collect();
        let delta = self
            .delta
            .get(org)
            .map(|delta| BTreeMap::from([(org.clone(), delta.clone())]))
            .unwrap_or_default();
        Self {
            segments,
            delta,
            segment_masked,
            visible_frontier: self.visible_frontier,
            shares: SnapshotShares::default(),
        }
    }

    /// The one org slice every reader of this published snapshot shares.
    ///
    /// While any reader holds the slice for `org`, every later call returns
    /// that same allocation, so many readers of one frontier keep a single
    /// copy of the org's delta and masked keys. A snapshot must not be changed
    /// once it is shared through an `Arc`.
    #[must_use]
    pub fn shared_org_slice(self: &Arc<Self>, org: &OrgKey) -> Arc<Self> {
        let cell = {
            let mut slices = self
                .shares
                .slices
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(cell) = slices.get(org) {
                Arc::clone(cell)
            } else {
                // Forget orgs whose slice no reader holds and whose cell no
                // build is using.
                slices.retain(|_, cell| {
                    Arc::strong_count(cell) > 1
                        || !matches!(cell.try_lock(), Ok(slice) if slice.strong_count() == 0)
                });
                let cell = Arc::new(Mutex::new(Weak::new()));
                slices.insert(org.clone(), Arc::clone(&cell));
                cell
            }
        };
        let mut shared = cell.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(slice) = shared.upgrade() {
            return slice;
        }
        #[cfg(test)]
        {
            let hook = self
                .shares
                .build_hook
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            if let Some(hook) = hook {
                hook(org);
            }
        }
        let slice = Arc::new(self.org_slice(org));
        *shared = Arc::downgrade(&slice);
        slice
    }

    /// Every separately allocated part a holder of this snapshot keeps alive:
    /// each segment, and the delta and masked keys this snapshot owns.
    /// Computed once per snapshot allocation.
    #[must_use]
    pub fn retained_parts(self: &Arc<Self>) -> Arc<[RetainedPart]> {
        Arc::clone(self.shares.retained.get_or_init(|| {
            let owned = RetainedPart {
                identity: Arc::as_ptr(self).addr(),
                bytes: self.owned_bytes_estimate(),
            };
            std::iter::once(owned)
                .chain(self.segments.iter().map(|segment| RetainedPart {
                    identity: Arc::as_ptr(segment).addr(),
                    bytes: segment.rows_bytes_estimate(),
                }))
                .collect()
        }))
    }

    /// Conservative estimate of the heap bytes this snapshot owns outright:
    /// its delta rows, its masked keys and its segment handles. Segment rows
    /// are immutable and shared with every other snapshot that references the
    /// segment, so they are not counted.
    #[must_use]
    pub fn owned_bytes_estimate(&self) -> usize {
        const KEY_OVERHEAD: usize = 32;
        const SEGMENT_HANDLE: usize = 16;
        let mut total = self.segments.len().saturating_mul(SEGMENT_HANDLE);
        for (org, delta) in &self.delta {
            total = total
                .saturating_add(org.as_bytes().len())
                .saturating_add(KEY_OVERHEAD)
                .saturating_add(rows_bytes_estimate(delta));
        }
        for key in &self.segment_masked {
            total = total
                .saturating_add(key.as_bytes().len())
                .saturating_add(KEY_OVERHEAD);
        }
        total
    }
}

impl Segment {
    /// Conservative estimate of the heap bytes this segment's rows hold.
    #[must_use]
    pub fn rows_bytes_estimate(&self) -> usize {
        rows_bytes_estimate(&self.rows)
            .saturating_add(self.id.file_name().len())
            .saturating_add(self.org.as_bytes().len())
            .saturating_add(128)
    }
}

/// Conservative heap byte estimate of a key-ordered row map.
fn rows_bytes_estimate(rows: &BTreeMap<PrimaryKeyBytes, LiveRow>) -> usize {
    const ROW_OVERHEAD: usize = 64;
    const CELL_OVERHEAD: usize = 32;
    rows.iter().fold(0_usize, |total, (key, row)| {
        row.cells.iter().fold(
            total
                .saturating_add(key.as_bytes().len())
                .saturating_add(ROW_OVERHEAD),
            |total, cell| {
                total
                    .saturating_add(riffdb_types::canonical_value_encoded_len(cell).unwrap_or(64))
                    .saturating_add(CELL_OVERHEAD)
            },
        )
    })
}

/// One row after merge (live only).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MergedRow {
    /// Entity version of the surviving image.
    pub entity_version: EntityVersion,
    /// Projected cells.
    pub cells: Vec<CanonicalValue>,
}

/// A borrowed merged row for the query read path.
///
/// Mirrors [`MergedRow`] but borrows its cells from the snapshot's segment or
/// delta instead of owning a cloned `Vec`. Field names match `MergedRow` so the
/// `row.cells[idx]` / `row.entity_version` access shape is identical at every
/// consumer. The lifetime `'s` is the snapshot borrow held for the whole query.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct MergedRowRef<'s> {
    /// Entity version of the surviving image.
    pub entity_version: EntityVersion,
    /// Projected cells borrowed from the winning segment or delta row.
    pub cells: &'s [CanonicalValue],
}

impl<'s> MergedRowRef<'s> {
    #[inline]
    fn from_live(row: &'s LiveRow) -> Self {
        Self {
            entity_version: row.entity_version,
            cells: &row.cells,
        }
    }
}

/// Working (unpublished) state mutated by apply; published via Arc swap.
#[derive(Clone, Debug)]
pub(crate) struct WorkingState {
    /// Segments referenced by the working set (includes published + pending merges).
    pub segments: Vec<Arc<Segment>>,
    /// Working delta including unpublished commit effects.
    pub delta: BTreeMap<OrgKey, OrgDelta>,
    /// Keys deleted since existing segments were materialized; cleared on checkpoint compaction.
    pub segment_masked: BTreeSet<PrimaryKeyBytes>,
    /// Processed commit position (may lead published).
    pub processed: FrontierPosition,
}

impl Default for WorkingState {
    fn default() -> Self {
        Self {
            segments: Vec::new(),
            delta: BTreeMap::new(),
            segment_masked: BTreeSet::new(),
            processed: FrontierPosition::BeforeFirst,
        }
    }
}

impl WorkingState {
    /// Upserts a live row into the delta. Superseded older images for the same
    /// key are masked at read time by the version comparison in
    /// [`supersession_should_replace`] or `segment_masked` after a delete.
    pub(crate) fn upsert_live(&mut self, org: OrgKey, key: PrimaryKeyBytes, row: LiveRow) {
        self.delta.entry(org).or_default().insert(key, row);
    }

    /// Retracts a deleted entity from the working delta and masks any copy held
    /// in immutable segments until checkpoint compaction rewrites that org.
    pub(crate) fn delete(&mut self, key: &PrimaryKeyBytes) {
        self.delta.retain(|_, org_delta| {
            org_delta.remove(key);
            !org_delta.is_empty()
        });
        if !self.segments.is_empty() {
            self.segment_masked.insert(key.clone());
        }
    }

    /// Snapshot clone of segments + delta at a frontier (for publication).
    #[must_use]
    pub(crate) fn to_snapshot(&self, visible_frontier: FrontierPosition) -> ColumnarSnapshot {
        ColumnarSnapshot {
            segments: self.segments.clone(),
            delta: self.delta.clone(),
            segment_masked: self.segment_masked.clone(),
            visible_frontier,
            shares: SnapshotShares::default(),
        }
    }
}

/// Whether an incoming live row supersedes an existing merged row.
///
/// Extracted so falsifiability can neuter supersession masking in one place.
#[inline]
pub(crate) fn supersession_should_replace(existing_version: u64, incoming_version: u64) -> bool {
    incoming_version >= existing_version
}

/// Extracts projected cells + org value from a field map.
///
/// `fields` is a [`riffdb_types::CanonicalRecord`] field slice, which is guaranteed to be in
/// strictly increasing stable-`FieldId` order with no duplicates. That lets each
/// projected field be located with a binary search rather than a linear scan,
/// so projection is O(projected × log fields) instead of O(projected × fields)
/// per record on the apply, rebuild, and generation-build paths.
pub(crate) fn project_cells(
    fields: &[(FieldId, CanonicalValue)],
    projected: &[FieldId],
    org_field: FieldId,
    null_fill: &[FieldId],
) -> Result<(CanonicalValue, Vec<CanonicalValue>), ColumnarError> {
    let normalized = riffdb_query_ir::normalize_absent_fields_v1(fields, projected, null_fill)
        .map_err(|_| ColumnarError::Projection("projected field missing from entity"))?;
    let cells = normalized.into_iter().map(|(_, value)| value).collect();
    let org = riffdb_query_ir::normalize_absent_fields_v1(fields, &[org_field], &[])
        .map_err(|_| ColumnarError::Projection("org scope field missing from entity"))?
        .into_iter()
        .next()
        .map(|(_, value)| value)
        .ok_or(ColumnarError::Projection(
            "org scope field missing from entity",
        ))?;
    Ok((org, cells))
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffdb_types::EntityVersion;

    fn pk(n: u8) -> PrimaryKeyBytes {
        PrimaryKeyBytes::from_entity_key_bytes(vec![n])
    }

    fn live(v: u64, cell: u64) -> LiveRow {
        LiveRow {
            entity_version: EntityVersion::new(v).expect("v"),
            cells: vec![CanonicalValue::U64(cell)],
        }
    }

    /// A snapshot whose delta holds one row for each of orgs 1 and 2, with
    /// `hook` run at the start of every slice build.
    fn two_org_snapshot(hook: SliceBuildHook) -> Arc<ColumnarSnapshot> {
        let mut snapshot = ColumnarSnapshot::empty();
        for org in [1, 2] {
            snapshot
                .delta
                .insert(OrgKey(vec![org]), BTreeMap::from([(pk(org), live(1, 1))]));
        }
        *snapshot
            .shares
            .build_hook
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(hook);
        Arc::new(snapshot)
    }

    /// Two readers released together for one org get the same slice, built
    /// once.
    #[test]
    fn concurrent_first_readers_of_one_org_share_one_slice() {
        let builds = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&builds);
        let snapshot = two_org_snapshot(Arc::new(move |_| {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }));
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let readers = (0..2)
            .map(|_| {
                let (snapshot, barrier) = (Arc::clone(&snapshot), Arc::clone(&barrier));
                std::thread::spawn(move || {
                    barrier.wait();
                    snapshot.shared_org_slice(&OrgKey(vec![1]))
                })
            })
            .collect::<Vec<_>>();
        let slices = readers
            .into_iter()
            .map(|reader| reader.join().expect("reader"))
            .collect::<Vec<_>>();
        assert!(Arc::ptr_eq(&slices[0], &slices[1]));
        assert_eq!(builds.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(slices[0].delta.len(), 1);
        assert!(slices[0].delta.contains_key(&OrgKey(vec![1])));
    }

    /// While one org's slice build is held open, another org's first reader
    /// builds and returns its own slice: org builds never serialise.
    #[test]
    fn one_orgs_slice_build_never_blocks_another_orgs_reader() {
        let (building, entered) = std::sync::mpsc::channel::<()>();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let building = Mutex::new(building);
        let released = Mutex::new(released);
        let (held_open, outcome) = std::sync::mpsc::channel::<bool>();
        let held_open = Mutex::new(held_open);
        let snapshot = two_org_snapshot(Arc::new(move |org| {
            if org == &OrgKey(vec![1]) {
                let _ = building.lock().expect("building").send(());
                // A bounded wait detects a serialised build as a failure
                // instead of a hang; the release is the synchronisation.
                let in_time = released
                    .lock()
                    .expect("released")
                    .recv_timeout(std::time::Duration::from_secs(30))
                    .is_ok();
                let _ = held_open.lock().expect("held open").send(in_time);
            }
        }));
        let reader = {
            let snapshot = Arc::clone(&snapshot);
            std::thread::spawn(move || snapshot.shared_org_slice(&OrgKey(vec![1])))
        };
        entered.recv().expect("org 1's build starts");
        let other = snapshot.shared_org_slice(&OrgKey(vec![2]));
        release.send(()).expect("release org 1's build");
        assert!(
            outcome.recv().expect("org 1's build finishes"),
            "org 2's reader returned while org 1's build was held open"
        );
        let first = reader.join().expect("reader");
        assert!(other.delta.contains_key(&OrgKey(vec![2])));
        assert!(first.delta.contains_key(&OrgKey(vec![1])));
        assert!(!Arc::ptr_eq(&first, &other));
    }

    #[test]
    fn newer_live_masks_older_segment_row() {
        let org = OrgKey(vec![1]);
        let segment = Arc::new(Segment {
            id: SegmentId("s1".into()),
            org: org.clone(),
            rows: BTreeMap::from([(pk(1), live(1, 10))]),
            checksum: [0; 32],
            pruning: None,
        });
        let mut snapshot = ColumnarSnapshot::empty();
        snapshot.segments.push(segment);
        snapshot
            .delta
            .insert(org.clone(), BTreeMap::from([(pk(1), live(2, 20))]));
        let merged = snapshot.merged_org(&org);
        assert_eq!(merged[&pk(1)].cells, vec![CanonicalValue::U64(20)]);
        assert_eq!(merged[&pk(1)].entity_version.get(), 2);
    }

    #[test]
    fn older_delta_row_does_not_mask_newer_segment_row() {
        let org = OrgKey(vec![1]);
        let segment = Arc::new(Segment {
            id: SegmentId("s1".into()),
            org: org.clone(),
            rows: BTreeMap::from([(pk(1), live(3, 30))]),
            checksum: [0; 32],
            pruning: None,
        });
        let mut snapshot = ColumnarSnapshot::empty();
        snapshot.segments.push(segment);
        snapshot
            .delta
            .insert(org.clone(), BTreeMap::from([(pk(1), live(2, 20))]));
        let merged = snapshot.merged_org(&org);
        assert_eq!(merged[&pk(1)].cells, vec![CanonicalValue::U64(30)]);
        assert_eq!(merged[&pk(1)].entity_version.get(), 3);
    }

    // req: OQ-019
    #[test]
    fn borrowed_merge_preserves_precedence_bounds_and_snapshot_backing() {
        let org = OrgKey(vec![1]);
        let other = OrgKey(vec![2]);
        let mut snapshot = ColumnarSnapshot::empty();
        for (name, organization, rows) in [
            ("old", org.clone(), vec![(1, 8, 80), (2, 1, 10), (3, 1, 10)]),
            ("other", other.clone(), vec![(1, 99, 990)]),
            ("new", org.clone(), vec![(1, 3, 30), (2, 2, 20), (4, 4, 40)]),
        ] {
            snapshot.segments.push(Arc::new(Segment {
                id: SegmentId(name.into()),
                org: organization,
                rows: rows
                    .into_iter()
                    .map(|(key, version, cell)| (pk(key), live(version, cell)))
                    .collect(),
                checksum: [0; 32],
                pruning: None,
            }));
        }
        snapshot.delta.insert(
            org.clone(),
            BTreeMap::from([
                (pk(1), live(2, 20)),
                (pk(2), live(2, 20)),
                (pk(3), live(9, 333)),
                (pk(5), live(1, 555)),
            ]),
        );
        snapshot
            .delta
            .insert(other.clone(), BTreeMap::from([(pk(6), live(1, 666))]));

        let merged = snapshot
            .merged_org_ref_bounded(&org, 5)
            .expect("exact bound");
        assert_eq!(
            merged
                .iter()
                .map(|(key, row)| (
                    key.as_bytes()[0],
                    row.entity_version.get(),
                    row.cells[0].clone()
                ))
                .collect::<Vec<_>>(),
            vec![
                (1, 3, CanonicalValue::U64(30)),
                (2, 2, CanonicalValue::U64(20)),
                (3, 9, CanonicalValue::U64(333)),
                (4, 4, CanonicalValue::U64(40)),
                (5, 1, CanonicalValue::U64(555)),
            ]
        );
        // A later segment wins by segment order. Older delta versions do not
        // replace it; equal and newer versions borrow the delta's actual cells.
        assert!(std::ptr::eq(
            merged[&pk(1)].cells,
            snapshot.segments[2].rows[&pk(1)].cells.as_slice()
        ));
        for key in [2, 3, 5] {
            assert!(std::ptr::eq(
                merged[&pk(key)].cells,
                snapshot.delta[&org][&pk(key)].cells.as_slice()
            ));
        }

        for organization in [&org, &other, &OrgKey(vec![3])] {
            for maximum in 0..=6 {
                for omit_new in [false, true] {
                    let include = |segment: &Segment| !omit_new || segment.id.file_name() != "new";
                    let owned = snapshot.merged_org_bounded_with_segment_filter(
                        organization,
                        maximum,
                        include,
                    );
                    let borrowed = snapshot
                        .merged_org_ref_bounded_with_segment_filter(organization, maximum, include)
                        .map(|rows| {
                            rows.into_iter()
                                .map(|(key, row)| {
                                    (
                                        key.clone(),
                                        MergedRow {
                                            entity_version: row.entity_version,
                                            cells: row.cells.to_vec(),
                                        },
                                    )
                                })
                                .collect::<BTreeMap<_, _>>()
                        });
                    assert_eq!(borrowed, owned);
                }
            }
        }
    }

    // req: PRJ-004
    #[test]
    fn projection_lookup_uses_canonical_field_order_and_preserves_missing_field_errors() {
        let first = FieldId::new(1).expect("field");
        let org = FieldId::new(255).expect("field");
        let next = FieldId::new(256).expect("field");
        let last = FieldId::new(u32::MAX).expect("field");
        let missing = FieldId::new(2).expect("field");
        let record = riffdb_types::CanonicalRecord::new(vec![
            (last, CanonicalValue::U64(4)),
            (next, CanonicalValue::U64(3)),
            (first, CanonicalValue::U64(1)),
            (org, CanonicalValue::U64(2)),
        ])
        .expect("canonical record normalizes shuffled fields");
        assert_eq!(
            project_cells(record.fields(), &[last, first, next], org, &[]).expect("project"),
            (
                CanonicalValue::U64(2),
                vec![
                    CanonicalValue::U64(4),
                    CanonicalValue::U64(1),
                    CanonicalValue::U64(3)
                ]
            )
        );
        assert_eq!(
            project_cells(record.fields(), &[first, missing], org, &[missing])
                .expect("lineage-proven absent optional field reads as null"),
            (
                CanonicalValue::U64(2),
                vec![CanonicalValue::U64(1), CanonicalValue::Null]
            )
        );
        assert!(matches!(
            project_cells(record.fields(), &[missing], missing, &[]),
            Err(ColumnarError::Projection(
                "projected field missing from entity"
            ))
        ));
        assert!(matches!(
            project_cells(record.fields(), &[first], missing, &[]),
            Err(ColumnarError::Projection(
                "org scope field missing from entity"
            ))
        ));
    }
}
