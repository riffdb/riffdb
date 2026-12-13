#![expect(
    clippy::expect_used,
    reason = "validated snapshots retain required observations and their bounded counts fit canonical encodings"
)]

//! Owned command snapshots, observations, and canonical read dependencies.

mod indexed_selection;
pub use indexed_selection::{
    IndexedSelectionRequest, MAX_MUTATE_ANY_CANDIDATE_WINDOW_V1,
    MAX_SELECTION_POLICY_INSPECTIONS_V1,
};

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};

#[cfg(test)]
use riffdb_types::IndexEpoch;
use riffdb_types::{
    CanonicalRecord, CommitSequence, Date, EntityKey, EntityTypeId, EntityVersion, EnumVariantId,
    IndexEntryKey, IndexEntryKeyBuilder, IndexEpochPosition, IndexId, KeyEncodingError,
    MAX_KEY_BYTES, PartitionKey, Timestamp, encode_canonical_record,
};

use crate::{
    AffectedIndexEpochTargets, ExecutablePlanRef, MAX_COMMAND_READ_TARGETS, MAX_READ_DEPENDENCIES,
    MAX_READ_SNAPSHOT_BYTES, MAX_SCAN_PAGE_BYTES, MAX_SCAN_PAGE_ENTRIES, StorageError,
    StorageErrorKind, StorageValueError, StoredEntityRecordV1, UniqueIndexTarget,
    canonical_codec_storage_error,
};

/// One complete canonical entity identity.
#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct EntityTarget {
    entity_type_id: EntityTypeId,
    key: EntityKey,
}

impl EntityTarget {
    /// Constructs a target whose explicit type matches its key envelope.
    pub fn new(entity_type_id: EntityTypeId, key: EntityKey) -> Result<Self, StorageValueError> {
        if key.entity_type_id() != entity_type_id {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(Self {
            entity_type_id,
            key,
        })
    }

    /// Returns the stable entity type.
    #[must_use]
    pub const fn entity_type_id(&self) -> EntityTypeId {
        self.entity_type_id
    }

    /// Borrows the complete canonical key.
    #[must_use]
    pub const fn key(&self) -> &EntityKey {
        &self.key
    }

    pub(crate) fn canonical_target_key(&self) -> Vec<u8> {
        let mut output = Vec::with_capacity(1 + 4 + 4 + self.key.as_bytes().len());
        output.push(0x01);
        output.extend_from_slice(&self.entity_type_id.to_be_bytes());
        let length =
            u32::try_from(self.key.as_bytes().len()).expect("entity key hard bound fits u32");
        output.extend_from_slice(&length.to_be_bytes());
        output.extend_from_slice(self.key.as_bytes());
        output
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        self.key
            .as_bytes()
            .len()
            .checked_add(4 + 4)
            .ok_or(StorageValueError::SizeOverflow)
    }
}

impl fmt::Debug for EntityTarget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EntityTarget")
            .field("entity_type_id", &self.entity_type_id)
            .field("key", &"[REDACTED]")
            .finish()
    }
}

/// A storage-owned structurally checked index scan prefix.
///
/// Values can be produced only by [`IndexRangePrefixBuilder`], which appends
/// complete versioned key components. Choosing component methods that match the
/// historical plan remains the coordinator's private IR-aware responsibility.
#[derive(Clone)]
pub struct IndexRangePrefix {
    index_id: IndexId,
    bytes: Vec<u8>,
}

impl IndexRangePrefix {
    /// Returns the exact stable index identity.
    #[must_use]
    pub const fn index_id(&self) -> IndexId {
        self.index_id
    }

    /// Borrows the exact canonical prefix bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
}

impl PartialEq for IndexRangePrefix {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes
    }
}

impl Eq for IndexRangePrefix {}

impl PartialOrd for IndexRangePrefix {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for IndexRangePrefix {
    fn cmp(&self, other: &Self) -> Ordering {
        self.bytes.cmp(&other.bytes)
    }
}

impl Hash for IndexRangePrefix {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.bytes.hash(state);
    }
}

/// Component-aware producer for one exact leading-component index prefix.
#[derive(Clone)]
pub struct IndexRangePrefixBuilder {
    index_id: IndexId,
    complete_component_count: u16,
    key: IndexEntryKeyBuilder,
}

macro_rules! range_prefix_component_method {
    ($(#[$meta:meta])* $name:ident($value:ident: $type:ty) => $delegate:ident) => {
        $(#[$meta])*
        pub fn $name(&mut self, $value: $type) -> Result<&mut Self, KeyEncodingError> {
            self.key.$delegate($value)?;
            self.complete_component_count = self
                .complete_component_count
                .checked_add(1)
                .expect("the 4 KiB key bound prevents u16 component-count overflow");
            Ok(self)
        }
    };
}

impl IndexRangePrefixBuilder {
    /// Starts the empty exact-prefix bucket for one index.
    #[must_use]
    pub fn new(index_id: IndexId) -> Self {
        Self {
            index_id,
            complete_component_count: 0,
            key: IndexEntryKeyBuilder::new(index_id),
        }
    }

    range_prefix_component_method!(
        /// Appends one complete canonical Boolean component.
        push_bool(value: bool) => push_bool
    );
    range_prefix_component_method!(
        /// Appends one complete canonical unsigned 64-bit component.
        push_u64(value: u64) => push_u64
    );
    range_prefix_component_method!(
        /// Appends one complete canonical signed 64-bit component.
        push_i64(value: i64) => push_i64
    );
    range_prefix_component_method!(
        /// Appends one complete canonical timestamp component.
        push_timestamp(value: Timestamp) => push_timestamp
    );
    range_prefix_component_method!(
        /// Appends one complete canonical date component.
        push_date(value: Date) => push_date
    );
    range_prefix_component_method!(
        /// Appends one complete canonical enum-variant component.
        push_enum_variant(value: EnumVariantId) => push_enum_variant
    );
    range_prefix_component_method!(
        /// Appends one complete canonical UUID component.
        push_uuid(value: &[u8; 16]) => push_uuid
    );
    range_prefix_component_method!(
        /// Appends one complete length-delimited byte component.
        push_bytes(value: &[u8]) => push_bytes
    );
    range_prefix_component_method!(
        /// Appends one complete zero-escaped ordered-byte component.
        push_ordered_bytes(value: &[u8]) => push_ordered_bytes
    );
    range_prefix_component_method!(
        /// Appends one complete length-delimited UTF-8 component.
        push_str(value: &str) => push_str
    );

    /// Finishes the opaque prefix after only complete components were appended.
    #[must_use]
    pub fn finish(self) -> IndexRangePrefix {
        IndexRangePrefix {
            index_id: self.index_id,
            bytes: self.key.as_bytes().to_vec(),
        }
    }
}

impl fmt::Debug for IndexRangePrefixBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IndexRangePrefixBuilder")
            .field("index_id", &self.index_id)
            .field("complete_component_count", &self.complete_component_count)
            .field("bytes", &"[REDACTED]")
            .field("length", &self.key.as_bytes().len())
            .finish()
    }
}

impl fmt::Debug for IndexRangePrefix {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IndexRangePrefix")
            .field("index_id", &self.index_id)
            .field("bytes", &"[REDACTED]")
            .field("length", &self.bytes.len())
            .finish()
    }
}

/// One exact index-range dependency target in one aggregate partition.
#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct IndexRangeTarget {
    prefix: IndexRangePrefix,
    generation_target: PartitionIndexTarget,
    point_validated: bool,
}

impl IndexRangeTarget {
    /// Binds a structurally checked complete-component prefix to the exact
    /// partition whose conservative generation protects the range.
    #[must_use]
    pub fn new(partition_key: PartitionKey, prefix: IndexRangePrefix) -> Self {
        let generation_target = PartitionIndexTarget::new(partition_key, prefix.index_id());
        Self {
            prefix,
            generation_target,
            point_validated: false,
        }
    }

    /// Marks whether this selector range is point-validated through the
    /// selected entity's version and index membership rather than the coarse
    /// partition/index generation epoch (`ADR-0333` `mutate any`).
    #[must_use]
    pub const fn with_point_validation(mut self, point_validated: bool) -> Self {
        self.point_validated = point_validated;
        self
    }

    /// Returns whether this range uses point validation (`ADR-0333`).
    #[must_use]
    pub const fn is_point_validated(&self) -> bool {
        self.point_validated
    }

    /// Borrows the exact prefix.
    #[must_use]
    pub const fn prefix(&self) -> &IndexRangePrefix {
        &self.prefix
    }

    /// Borrows the exact partition/index generation identity.
    #[must_use]
    pub const fn generation_target(&self) -> &PartitionIndexTarget {
        &self.generation_target
    }

    pub(crate) fn canonical_target_key(&self) -> Vec<u8> {
        let generation_key = self.generation_target.to_key_bytes();
        let mut output =
            Vec::with_capacity(1 + 4 + generation_key.len() + 4 + self.prefix.bytes.len());
        output.push(0x03);
        let generation_length =
            u32::try_from(generation_key.len()).expect("generation target bound fits u32");
        output.extend_from_slice(&generation_length.to_be_bytes());
        output.extend_from_slice(&generation_key);
        let length = u32::try_from(self.prefix.bytes.len()).expect("range prefix bound fits u32");
        output.extend_from_slice(&length.to_be_bytes());
        output.extend_from_slice(&self.prefix.bytes);
        output
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        self.prefix
            .bytes
            .len()
            .checked_add(self.generation_target.semantic_bytes()?)
            .and_then(|bytes| bytes.checked_add(4 + 4))
            .ok_or(StorageValueError::SizeOverflow)
    }
}

/// Canonical conservative generation identity for one partition and index.
#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PartitionIndexTarget {
    partition_key: PartitionKey,
    index_id: IndexId,
}

impl PartitionIndexTarget {
    /// Constructs the one generation bucket shared by every range of this
    /// index in the exact aggregate partition.
    #[must_use]
    pub const fn new(partition_key: PartitionKey, index_id: IndexId) -> Self {
        Self {
            partition_key,
            index_id,
        }
    }

    /// Borrows the exact canonical partition identity.
    #[must_use]
    pub const fn partition_key(&self) -> &PartitionKey {
        &self.partition_key
    }

    /// Returns the stable index identity.
    #[must_use]
    pub const fn index_id(&self) -> IndexId {
        self.index_id
    }

    /// Returns the durable length-framed partition/index key.
    #[must_use]
    pub fn to_key_bytes(&self) -> Vec<u8> {
        let partition = self.partition_key.as_bytes();
        let mut bytes = Vec::with_capacity(4 + partition.len() + 4);
        bytes.extend_from_slice(
            &u32::try_from(partition.len())
                .expect("partition-key bound fits u32")
                .to_be_bytes(),
        );
        bytes.extend_from_slice(partition);
        bytes.extend_from_slice(&self.index_id.to_be_bytes());
        bytes
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        self.partition_key
            .as_bytes()
            .len()
            .checked_add(8)
            .ok_or(StorageValueError::SizeOverflow)
    }
}

impl fmt::Debug for PartitionIndexTarget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PartitionIndexTarget")
            .field("partition_key", &"[REDACTED]")
            .field("index_id", &self.index_id)
            .finish()
    }
}

/// The current state expected for one entity dependency.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ExpectedEntityState {
    /// The entity must remain absent.
    Absent,
    /// The entity must retain this exact nonzero version.
    Present(EntityVersion),
}

/// One complete source-binding or root-validation observation.
#[derive(Clone, Eq, PartialEq)]
pub enum EntityObservation {
    /// The exact target was absent in the owned read view.
    Absent(EntityTarget),
    /// The exact target had this complete canonical record.
    Present(StoredEntityRecordV1),
}

impl EntityObservation {
    /// Borrows the observed target.
    #[must_use]
    pub fn target(&self) -> &EntityTarget {
        match self {
            Self::Absent(target) => target,
            Self::Present(record) => record.target(),
        }
    }

    /// Returns the corresponding canonical dependency expectation.
    #[must_use]
    pub const fn expected_state(&self) -> ExpectedEntityState {
        match self {
            Self::Absent(_) => ExpectedEntityState::Absent,
            Self::Present(record) => ExpectedEntityState::Present(record.entity_version()),
        }
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        match self {
            Self::Absent(target) => target
                .semantic_bytes()?
                .checked_add(1)
                .ok_or(StorageValueError::SizeOverflow),
            Self::Present(record) => {
                let record_bytes = record.semantic_bytes()?;
                record_bytes
                    .checked_add(1)
                    .ok_or(StorageValueError::SizeOverflow)
            }
        }
    }
}

/// One bounded ordered index entry observed in a range.
#[derive(Clone, Eq, PartialEq)]
pub struct IndexRangeEntry {
    key: IndexEntryKey,
    covered_values: CanonicalRecord,
}

impl IndexRangeEntry {
    /// Constructs one entry whose key belongs to the supplied index.
    pub fn new(
        index_id: IndexId,
        key: IndexEntryKey,
        covered_values: CanonicalRecord,
    ) -> Result<Self, StorageValueError> {
        if key.index_id() != index_id {
            return Err(StorageValueError::IdentityMismatch);
        }
        let encoded = encode_canonical_record(&covered_values)
            .map_err(|error| canonical_codec_storage_error(&error))?;
        if encoded.len() > riffdb_types::MAX_CANONICAL_DOCUMENT_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(Self {
            key,
            covered_values,
        })
    }

    /// Borrows the complete canonical index entry key.
    #[must_use]
    pub const fn key(&self) -> &IndexEntryKey {
        &self.key
    }

    /// Borrows the canonical covered-value record.
    #[must_use]
    pub const fn covered_values(&self) -> &CanonicalRecord {
        &self.covered_values
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        let encoded = encode_canonical_record(&self.covered_values)
            .map_err(|error| canonical_codec_storage_error(&error))?;
        self.key
            .as_bytes()
            .len()
            .checked_add(4)
            .and_then(|value| value.checked_add(encoded.len()))
            .and_then(|value| value.checked_add(4))
            .ok_or(StorageValueError::SizeOverflow)
    }
}

/// One range observation from the same consistent view as all snapshot entities.
#[derive(Clone, Eq, PartialEq)]
pub struct IndexRangeObservation {
    target: IndexRangeTarget,
    epoch: IndexEpochPosition,
    entries: Vec<IndexRangeEntry>,
}

impl IndexRangeObservation {
    /// Validates entry identity, canonical order, row count, and page bytes.
    pub fn new(
        target: IndexRangeTarget,
        epoch: IndexEpochPosition,
        entries: Vec<IndexRangeEntry>,
    ) -> Result<Self, StorageValueError> {
        if entries.len() > MAX_SCAN_PAGE_ENTRIES {
            return Err(StorageValueError::LimitExceeded);
        }
        let mut total = 0usize;
        let mut prior: Option<&[u8]> = None;
        for entry in &entries {
            if entry.key.index_id() != target.prefix().index_id() {
                return Err(StorageValueError::IdentityMismatch);
            }
            if !entry.key.as_bytes().starts_with(target.prefix().as_bytes()) {
                return Err(StorageValueError::IdentityMismatch);
            }
            if prior.is_some_and(|prior| prior >= entry.key.as_bytes()) {
                return Err(StorageValueError::NonCanonicalOrder);
            }
            total = total
                .checked_add(entry.semantic_bytes()?)
                .ok_or(StorageValueError::SizeOverflow)?;
            if total > MAX_SCAN_PAGE_BYTES {
                return Err(StorageValueError::LimitExceeded);
            }
            prior = Some(entry.key.as_bytes());
        }
        Ok(Self {
            target,
            epoch,
            entries,
        })
    }

    /// Borrows the exact range target.
    #[must_use]
    pub const fn target(&self) -> &IndexRangeTarget {
        &self.target
    }

    /// Returns the observed exact epoch position.
    #[must_use]
    pub const fn epoch(&self) -> IndexEpochPosition {
        self.epoch
    }

    /// Borrows entries in canonical complete-key order.
    #[must_use]
    pub fn entries(&self) -> &[IndexRangeEntry] {
        &self.entries
    }

    /// The range's target, epoch and entry-count charge, without its
    /// entries: all a cascade discovery range charges (ADR-0424
    /// Amendment 5).
    fn semantic_bytes_without_entries(&self) -> Result<usize, StorageValueError> {
        let epoch_bytes = match self.epoch {
            IndexEpochPosition::BeforeFirst => 1,
            IndexEpochPosition::Value(_) => 1 + 8,
        };
        self.target
            .semantic_bytes()?
            .checked_add(epoch_bytes + 4)
            .ok_or(StorageValueError::SizeOverflow)
    }

    fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        self.entries
            .iter()
            .try_fold(self.semantic_bytes_without_entries()?, |total, entry| {
                total
                    .checked_add(entry.semantic_bytes()?)
                    .ok_or(StorageValueError::SizeOverflow)
            })
    }
}

/// Closed canonical dependency registry.
#[derive(Clone, Eq, PartialEq)]
pub enum ReadDependency {
    /// One exact entity absence or version observation.
    EntityObservation {
        /// Complete entity target.
        target: EntityTarget,
        /// Expected absence or version.
        expected: ExpectedEntityState,
    },
    /// One conservative partition/index generation observation.
    IndexRangeEpoch {
        /// Complete-component prefix target.
        target: IndexRangeTarget,
        /// Expected epoch position.
        expected: IndexEpochPosition,
    },
}

impl ReadDependency {
    /// Builds the dependency implied by one entity observation.
    #[must_use]
    pub fn from_entity(observation: &EntityObservation) -> Self {
        Self::EntityObservation {
            target: observation.target().clone(),
            expected: observation.expected_state(),
        }
    }

    /// Builds the dependency implied by one range observation.
    #[must_use]
    pub fn from_range(observation: &IndexRangeObservation) -> Self {
        Self::IndexRangeEpoch {
            target: observation.target().clone(),
            expected: observation.epoch(),
        }
    }

    fn target_key(&self) -> Vec<u8> {
        match self {
            Self::EntityObservation { target, .. } => target.canonical_target_key(),
            Self::IndexRangeEpoch { target, .. } => target.canonical_target_key(),
        }
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        match self {
            Self::EntityObservation { target, expected } => {
                let expected_bytes = match expected {
                    ExpectedEntityState::Absent => 1,
                    ExpectedEntityState::Present(_) => 1 + 8,
                };
                target
                    .semantic_bytes()?
                    .checked_add(1 + expected_bytes)
                    .ok_or(StorageValueError::SizeOverflow)
            }
            Self::IndexRangeEpoch { target, expected } => {
                let expected_bytes = match expected {
                    IndexEpochPosition::BeforeFirst => 1,
                    IndexEpochPosition::Value(_) => 1 + 8,
                };
                target
                    .semantic_bytes()?
                    .checked_add(1 + expected_bytes)
                    .ok_or(StorageValueError::SizeOverflow)
            }
        }
    }
}

/// Canonically ordered, duplicate-free read dependencies.
#[derive(Clone, Eq, PartialEq)]
pub struct ReadDependencies(Vec<ReadDependency>);

impl ReadDependencies {
    /// Canonicalizes dependencies and collapses only equal duplicate observations.
    pub fn new(
        dependencies: impl IntoIterator<Item = ReadDependency>,
    ) -> Result<Self, StorageValueError> {
        Self::new_bounded(dependencies, MAX_READ_DEPENDENCIES)
    }

    fn new_bounded(
        dependencies: impl IntoIterator<Item = ReadDependency>,
        maximum: usize,
    ) -> Result<Self, StorageValueError> {
        let mut keyed = Vec::new();
        for dependency in dependencies {
            if keyed.len() == maximum {
                return Err(StorageValueError::LimitExceeded);
            }
            keyed.push((dependency.target_key(), dependency));
        }
        keyed.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        let mut canonical: Vec<ReadDependency> = Vec::with_capacity(keyed.len());
        let mut prior_key: Option<Vec<u8>> = None;
        for (key, dependency) in keyed {
            if prior_key.as_ref() == Some(&key) {
                if canonical.last() != Some(&dependency) {
                    return Err(StorageValueError::IdentityMismatch);
                }
                continue;
            }
            prior_key = Some(key);
            canonical.push(dependency);
        }
        Ok(Self(canonical))
    }

    /// Constructs an empty dependency set.
    #[must_use]
    pub const fn empty() -> Self {
        Self(Vec::new())
    }

    /// Borrows dependencies in canonical target-byte order.
    #[must_use]
    pub fn as_slice(&self) -> &[ReadDependency] {
        &self.0
    }

    /// The retained expectation for one entity target, if any.
    #[must_use]
    pub fn entity_expectation(&self, target: &EntityTarget) -> Option<ExpectedEntityState> {
        let probe = target.canonical_target_key();
        let index = self
            .0
            .binary_search_by(|dependency| dependency.target_key().cmp(&probe))
            .ok()?;
        match &self.0[index] {
            ReadDependency::EntityObservation { expected, .. } => Some(*expected),
            ReadDependency::IndexRangeEpoch { .. } => None,
        }
    }

    /// Returns the exact expected state for one entity target when present.
    #[must_use]
    pub fn expected_entity_state(&self, requested: &EntityTarget) -> Option<ExpectedEntityState> {
        self.0.iter().find_map(|dependency| match dependency {
            ReadDependency::EntityObservation { target, expected } if target == requested => {
                Some(*expected)
            }
            ReadDependency::EntityObservation { .. } | ReadDependency::IndexRangeEpoch { .. } => {
                None
            }
        })
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        self.0.iter().try_fold(4usize, |total, dependency| {
            total
                .checked_add(dependency.semantic_bytes()?)
                .ok_or(StorageValueError::SizeOverflow)
        })
    }
}

/// A bounded, envelope-checked persisted index-prefix value.
///
/// This type proves only purpose, format, owner identity, and byte bounds. It
/// does **not** claim that the bytes end at a complete component boundary.
/// Catalog startup validation must check the exact historical `KeySchema`.
#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct StructurallyDecodedIndexRangePrefixV1 {
    index_id: IndexId,
    bytes: Vec<u8>,
}

impl StructurallyDecodedIndexRangePrefixV1 {
    /// Checks only the IR-opaque structural envelope and hard byte bound.
    pub fn new(index_id: IndexId, bytes: Vec<u8>) -> Result<Self, StorageValueError> {
        if bytes.len() < 6 || bytes.len() > MAX_KEY_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        if bytes[..2] != [0x49, 0x01] {
            return Err(StorageValueError::InvalidShape);
        }
        if bytes[2..6] != index_id.to_be_bytes() {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(Self { index_id, bytes })
    }

    /// Copies a live builder-produced prefix into its durable structural form.
    #[must_use]
    pub fn from_live(prefix: &IndexRangePrefix) -> Self {
        Self {
            index_id: prefix.index_id,
            bytes: prefix.bytes.clone(),
        }
    }

    /// Returns the owner identity repeated in the prefix envelope.
    #[must_use]
    pub const fn index_id(&self) -> IndexId {
        self.index_id
    }

    /// Borrows the exact persisted bytes for storage or catalog validation.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        self.bytes
            .len()
            .checked_add(4 + 4)
            .ok_or(StorageValueError::SizeOverflow)
    }
}

impl fmt::Debug for StructurallyDecodedIndexRangePrefixV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StructurallyDecodedIndexRangePrefixV1")
            .field("index_id", &self.index_id)
            .field("bytes", &"[REDACTED]")
            .field("length", &self.bytes.len())
            .finish()
    }
}

/// One IR-opaque dependency retained in a durable commit record.
#[derive(Clone, Eq, PartialEq)]
pub enum StoredReadDependencyV1 {
    /// One structurally decoded entity target and expected state.
    EntityObservation {
        /// Complete opaque entity target.
        target: EntityTarget,
        /// Expected absence or nonzero version.
        expected: ExpectedEntityState,
    },
    /// One structurally decoded prefix and expected epoch.
    IndexRangeEpoch {
        /// Prefix whose component completeness is catalog-validated at startup.
        target: StructurallyDecodedIndexRangePrefixV1,
        /// Expected epoch position.
        expected: IndexEpochPosition,
    },
}

impl StoredReadDependencyV1 {
    fn target_key(&self) -> Vec<u8> {
        match self {
            Self::EntityObservation { target, .. } => target.canonical_target_key(),
            Self::IndexRangeEpoch { target, .. } => {
                let mut output = Vec::with_capacity(1 + 4 + 4 + target.bytes.len());
                output.push(0x02);
                output.extend_from_slice(&target.index_id.to_be_bytes());
                output.extend_from_slice(
                    &u32::try_from(target.bytes.len())
                        .expect("range-prefix hard bound fits u32")
                        .to_be_bytes(),
                );
                output.extend_from_slice(&target.bytes);
                output
            }
        }
    }

    fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        match self {
            Self::EntityObservation { target, expected } => {
                let expected_bytes = match expected {
                    ExpectedEntityState::Absent => 1,
                    ExpectedEntityState::Present(_) => 1 + 8,
                };
                target
                    .semantic_bytes()?
                    .checked_add(1 + expected_bytes)
                    .ok_or(StorageValueError::SizeOverflow)
            }
            Self::IndexRangeEpoch { target, expected } => {
                let expected_bytes = match expected {
                    IndexEpochPosition::BeforeFirst => 1,
                    IndexEpochPosition::Value(_) => 1 + 8,
                };
                target
                    .semantic_bytes()?
                    .checked_add(1 + expected_bytes)
                    .ok_or(StorageValueError::SizeOverflow)
            }
        }
    }
}

/// Canonically ordered IR-opaque dependencies retained in one commit record.
#[derive(Clone, Eq, PartialEq)]
pub struct StoredReadDependenciesV1(Vec<StoredReadDependencyV1>);

impl StoredReadDependenciesV1 {
    /// Validates decoded structural dependencies without claiming IR semantics.
    pub fn new(mut dependencies: Vec<StoredReadDependencyV1>) -> Result<Self, StorageValueError> {
        if dependencies.len() > riffdb_types::MAX_STORED_READ_DEPENDENCIES_V1 {
            return Err(StorageValueError::LimitExceeded);
        }
        dependencies.sort_by_cached_key(StoredReadDependencyV1::target_key);
        for pair in dependencies.windows(2) {
            if pair[0].target_key() == pair[1].target_key() {
                return Err(if pair[0] == pair[1] {
                    StorageValueError::Duplicate
                } else {
                    StorageValueError::IdentityMismatch
                });
            }
        }
        Ok(Self(dependencies))
    }

    /// Performs the one-way live-to-durable structural conversion.
    pub fn from_live(dependencies: &ReadDependencies) -> Result<Self, StorageValueError> {
        Self::new(
            dependencies
                .as_slice()
                .iter()
                .map(|dependency| match dependency {
                    ReadDependency::EntityObservation { target, expected } => {
                        StoredReadDependencyV1::EntityObservation {
                            target: target.clone(),
                            expected: *expected,
                        }
                    }
                    ReadDependency::IndexRangeEpoch { target, expected } => {
                        StoredReadDependencyV1::IndexRangeEpoch {
                            target: StructurallyDecodedIndexRangePrefixV1::from_live(
                                target.prefix(),
                            ),
                            expected: *expected,
                        }
                    }
                })
                .collect(),
        )
    }

    /// Proves this durable dependency set is the exact structural conversion
    /// of one already canonical live dependency set without allocating a
    /// comparison collection.
    #[must_use]
    pub fn matches_live(&self, dependencies: &ReadDependencies) -> bool {
        self.0.len() == dependencies.0.len()
            && self
                .0
                .iter()
                .zip(&dependencies.0)
                .all(|(stored, live)| match (stored, live) {
                    (
                        StoredReadDependencyV1::EntityObservation {
                            target: stored_target,
                            expected: stored_expected,
                        },
                        ReadDependency::EntityObservation {
                            target: live_target,
                            expected: live_expected,
                        },
                    ) => stored_target == live_target && stored_expected == live_expected,
                    (
                        StoredReadDependencyV1::IndexRangeEpoch {
                            target: stored_target,
                            expected: stored_expected,
                        },
                        ReadDependency::IndexRangeEpoch {
                            target: live_target,
                            expected: live_expected,
                        },
                    ) => {
                        stored_target.index_id() == live_target.prefix().index_id()
                            && stored_target.as_bytes() == live_target.prefix().as_bytes()
                            && stored_expected == live_expected
                    }
                    _ => false,
                })
    }

    /// Borrows dependencies in canonical tag/target-byte order.
    #[must_use]
    pub fn as_slice(&self) -> &[StoredReadDependencyV1] {
        &self.0
    }

    /// Returns an entity expectation retained in this durable dependency set.
    #[must_use]
    pub fn expected_entity_state(&self, requested: &EntityTarget) -> Option<ExpectedEntityState> {
        self.0.iter().find_map(|dependency| match dependency {
            StoredReadDependencyV1::EntityObservation { target, expected }
                if target == requested =>
            {
                Some(*expected)
            }
            StoredReadDependencyV1::EntityObservation { .. }
            | StoredReadDependencyV1::IndexRangeEpoch { .. } => None,
        })
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        self.0.iter().try_fold(4usize, |total, dependency| {
            total
                .checked_add(dependency.semantic_bytes()?)
                .ok_or(StorageValueError::SizeOverflow)
        })
    }
}

impl fmt::Debug for StoredReadDependencyV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("StoredReadDependencyV1([REDACTED])")
    }
}

impl fmt::Debug for StoredReadDependenciesV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("StoredReadDependenciesV1([REDACTED])")
    }
}

/// Exact structurally checked targets for one owned command snapshot.
#[derive(Clone, Eq, PartialEq)]
pub struct SnapshotRequest {
    plan: ExecutablePlanRef,
    binding_targets: Vec<EntityTarget>,
    root_validation_targets: Vec<EntityTarget>,
    cascade_targets: Vec<EntityTarget>,
    range_targets: Vec<IndexRangeTarget>,
    range_entry_limits: Vec<usize>,
    /// Canonical range positions whose entries are cascade discovery,
    /// charged outside the read-state bound (ADR-0424 Amendment 5).
    discovery_ranges: Vec<usize>,
    /// The discovery ranges' summed entry limits (`maximum + 1` each): the
    /// cascade children reserved against the read-target and dependency
    /// counts in place of those discovered (ADR-0424 Amendment 6).
    cascade_reserve: usize,
    /// Each discovery range's entry limit times its child's maximum key
    /// bytes, summed: the key bytes the reserve charges in place of the
    /// held hidden children's keys (ADR-0424 Amendment 7).
    cascade_reserve_key_bytes: usize,
    indexed_selection: Option<IndexedSelectionRequest>,
}

impl SnapshotRequest {
    /// Validates total count and canonical range-target order.
    pub fn new(
        plan: ExecutablePlanRef,
        binding_targets: Vec<EntityTarget>,
        root_validation_targets: Vec<EntityTarget>,
        range_targets: Vec<IndexRangeTarget>,
    ) -> Result<Self, StorageValueError> {
        let bounded_ranges = range_targets
            .into_iter()
            .map(|target| (target, MAX_SCAN_PAGE_ENTRIES))
            .collect();
        Self::new_bounded(
            plan,
            binding_targets,
            root_validation_targets,
            Vec::new(),
            bounded_ranges,
        )
    }

    /// Validates one cascade-discovery request with explicit predecessor
    /// targets and compiler-declared per-range `maximum + 1` limits.
    pub fn new_with_cascade(
        plan: ExecutablePlanRef,
        binding_targets: Vec<EntityTarget>,
        root_validation_targets: Vec<EntityTarget>,
        cascade_targets: Vec<EntityTarget>,
        bounded_ranges: Vec<(IndexRangeTarget, u16)>,
    ) -> Result<Self, StorageValueError> {
        Self::new_bounded(
            plan,
            binding_targets,
            root_validation_targets,
            cascade_targets,
            bounded_ranges
                .into_iter()
                .map(|(target, limit)| (target, usize::from(limit)))
                .collect(),
        )
    }

    fn new_bounded(
        plan: ExecutablePlanRef,
        binding_targets: Vec<EntityTarget>,
        root_validation_targets: Vec<EntityTarget>,
        cascade_targets: Vec<EntityTarget>,
        mut bounded_ranges: Vec<(IndexRangeTarget, usize)>,
    ) -> Result<Self, StorageValueError> {
        let total = binding_targets
            .len()
            .checked_add(root_validation_targets.len())
            .and_then(|value| value.checked_add(cascade_targets.len()))
            .and_then(|value| value.checked_add(bounded_ranges.len()))
            .ok_or(StorageValueError::SizeOverflow)?;
        if total > MAX_COMMAND_READ_TARGETS {
            return Err(StorageValueError::LimitExceeded);
        }
        let mut canonical_cascade_targets = cascade_targets.clone();
        canonical_cascade_targets.sort_unstable();
        if canonical_cascade_targets
            .windows(2)
            .any(|pair| pair[0] == pair[1])
        {
            return Err(StorageValueError::Duplicate);
        }
        if bounded_ranges
            .iter()
            .any(|(_, limit)| *limit == 0 || *limit > MAX_SCAN_PAGE_ENTRIES)
        {
            return Err(StorageValueError::LimitExceeded);
        }
        bounded_ranges.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        if bounded_ranges.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(StorageValueError::Duplicate);
        }
        let (range_targets, range_entry_limits) = bounded_ranges.into_iter().unzip();
        Ok(Self {
            plan,
            binding_targets,
            root_validation_targets,
            cascade_targets,
            range_targets,
            range_entry_limits,
            discovery_ranges: Vec::new(),
            cascade_reserve: 0,
            cascade_reserve_key_bytes: 0,
            indexed_selection: None,
        })
    }

    /// Marks the delete bindings' cascade ranges among this request's ranges
    /// as cascade discovery (ADR-0424 Amendment 5): their entries are charged
    /// outside the read-state bound, bounded instead by each range's
    /// compiler-declared `maximum + 1` entry limit.
    ///
    /// Their summed entry limits are reserved against the read-target and
    /// dependency counts in place of the children discovered (ADR-0424
    /// Amendment 6).
    ///
    /// Each target carries its child entity's maximum encoded key bytes; the
    /// reserve charges the evaluated-command bound at those keys in place of
    /// the held hidden children's (ADR-0424 Amendment 7).
    ///
    /// # Errors
    ///
    /// Returns `IdentityMismatch` for a target that is not one of this
    /// request's ranges or a request that already marks its ranges, and
    /// `LimitExceeded` when the request holds more cascade targets than its
    /// reserve.
    pub fn with_cascade_discovery_ranges(
        mut self,
        targets: &[(IndexRangeTarget, usize)],
    ) -> Result<Self, StorageValueError> {
        if !self.discovery_ranges.is_empty() || self.indexed_selection.is_some() {
            return Err(StorageValueError::IdentityMismatch);
        }
        let mut positions = targets
            .iter()
            .map(|(target, key_bytes)| {
                self.range_targets
                    .binary_search(target)
                    .map(|position| (position, *key_bytes))
                    .map_err(|_| StorageValueError::IdentityMismatch)
            })
            .collect::<Result<Vec<_>, _>>()?;
        positions.sort_unstable();
        if positions.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(StorageValueError::Duplicate);
        }
        let (reserve, key_bytes) = positions
            .iter()
            .try_fold(
                (0usize, 0usize),
                |(children, keys), (position, key_bytes)| {
                    let limit = self.range_entry_limits[*position];
                    Some((
                        children.checked_add(limit)?,
                        keys.checked_add(limit.checked_mul(*key_bytes)?)?,
                    ))
                },
            )
            .ok_or(StorageValueError::SizeOverflow)?;
        if self.cascade_targets.len() > reserve {
            return Err(StorageValueError::LimitExceeded);
        }
        self.discovery_ranges = positions
            .into_iter()
            .map(|(position, _)| position)
            .collect();
        self.cascade_reserve = reserve;
        self.cascade_reserve_key_bytes = key_bytes;
        Ok(self)
    }

    /// The cascade children reserved against the read-target and dependency
    /// counts: the discovery ranges' summed `maximum + 1` entry limits
    /// (ADR-0424 Amendment 6), or zero for a request with no discovery.
    #[must_use]
    pub const fn cascade_reserve(&self) -> usize {
        self.cascade_reserve
    }

    /// Checks the visible read targets plus the cascade reserve against the
    /// read-target bound (ADR-0424 Amendment 6). A request with no reserve
    /// was already checked whole at construction.
    fn check_cascade_reserve(&self) -> Result<(), StorageValueError> {
        if self.cascade_reserve == 0 {
            return Ok(());
        }
        let total = self
            .binding_targets
            .len()
            .checked_add(self.root_validation_targets.len())
            .and_then(|value| value.checked_add(self.range_targets.len()))
            .and_then(|value| value.checked_add(self.cascade_reserve))
            .ok_or(StorageValueError::SizeOverflow)?;
        if total > MAX_COMMAND_READ_TARGETS {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(())
    }

    /// Whether the range at canonical `position` is cascade discovery,
    /// charged outside the read-state bound (ADR-0424 Amendment 5).
    #[must_use]
    pub fn is_cascade_discovery_range(&self, position: usize) -> bool {
        self.discovery_ranges.binary_search(&position).is_ok()
    }

    /// Borrows the exact historical plan reference.
    #[must_use]
    pub const fn plan(&self) -> &ExecutablePlanRef {
        &self.plan
    }

    /// Borrows targets in dense plan-local binding position order.
    #[must_use]
    pub fn binding_targets(&self) -> &[EntityTarget] {
        &self.binding_targets
    }

    /// Borrows targets in dense plan-local root-validation position order.
    #[must_use]
    pub fn root_validation_targets(&self) -> &[EntityTarget] {
        &self.root_validation_targets
    }

    /// Borrows discovered cascade predecessors in semantic graph order.
    #[must_use]
    pub fn cascade_targets(&self) -> &[EntityTarget] {
        &self.cascade_targets
    }

    /// Borrows ranges in canonical target-byte order.
    #[must_use]
    pub fn range_targets(&self) -> &[IndexRangeTarget] {
        &self.range_targets
    }

    /// Returns the maximum number of entries retained for one canonical range.
    #[must_use]
    pub fn range_entry_limit(&self, position: usize) -> Option<usize> {
        self.range_entry_limits.get(position).copied()
    }
}

/// Dense entity-observation position visited during a snapshot transformation.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum EntityObservationPosition {
    /// One source binding at its plan-local position.
    Binding(usize),
    /// One internal root validation at its plan-local position.
    RootValidation(usize),
    /// One discovered cascade predecessor in semantic graph order.
    CascadePredecessor(usize),
}

/// A fully owned bounded snapshot with no live engine handle.
#[derive(Clone, Eq, PartialEq)]
pub struct ReadSnapshot {
    plan: ExecutablePlanRef,
    observed_through: Option<CommitSequence>,
    bindings: Vec<EntityObservation>,
    root_validations: Vec<EntityObservation>,
    cascade_predecessors: Vec<EntityObservation>,
    ranges: Vec<IndexRangeObservation>,
    read_dependencies: ReadDependencies,
    semantic_bytes: usize,
    cascade_withholding: CascadeWithholding,
    passed_over_selection_targets: Vec<EntityTarget>,
    selection_dependency_reserve: Option<SelectionDependencyReserve>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SelectionDependencyReserve {
    pub(crate) entity: EntityTypeId,
    pub(crate) maximum_key_bytes: usize,
}

/// The cascade predecessors a snapshot holds outside its read charge, or
/// does not read at all (ADR-0424 Amendment 2).
#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct CascadeWithholding {
    /// Predecessors the caller's policy hides, retained for their delete
    /// records and charged as missing keys, in ascending position order.
    held: Vec<usize>,
    /// Predecessors past a cut-off, answered absent with no dependency, in
    /// ascending position order.
    unread: Vec<usize>,
    /// Binding slots whose cascade holds an undeletable hidden predecessor
    /// (ADR-0424 Amendment 4), ascending.
    cut_off_bindings: Vec<usize>,
    /// Canonical range positions whose entries are cascade discovery,
    /// charged outside the read-state bound (ADR-0424 Amendment 5).
    discovery_ranges: Vec<usize>,
    /// The request's cascade reserve (ADR-0424 Amendment 6).
    reserve: usize,
    /// The reserve's summed maximum child key bytes (ADR-0424 Amendment 7).
    reserve_key_bytes: usize,
}

impl CascadeWithholding {
    fn for_request(request: &SnapshotRequest) -> Self {
        Self {
            discovery_ranges: request.discovery_ranges.clone(),
            reserve: request.cascade_reserve,
            reserve_key_bytes: request.cascade_reserve_key_bytes,
            ..Self::default()
        }
    }

    /// Whether the cascade predecessor at `position` is charged to the read
    /// state: only a visible one is (ADR-0424 Amendment 5). A held hidden
    /// predecessor, one a cut-off released to its version, and one never
    /// read past a cut-off are charged outside the bound.
    fn charges_cascade_predecessor(
        &self,
        position: usize,
        observation: &EntityObservation,
        dependencies: &ReadDependencies,
    ) -> bool {
        self.held.binary_search(&position).is_err()
            && self.unread.binary_search(&position).is_err()
            && !(matches!(observation, EntityObservation::Absent(_))
                && matches!(
                    dependencies.entity_expectation(observation.target()),
                    Some(ExpectedEntityState::Present(_))
                ))
    }
}

/// One cascade binding whose real delete records passed the staged write
/// bound (ADR-0424 Amendment 2 item 4): its predecessors occupy `positions`
/// of the request's cascade targets.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotCascadeCutOff {
    /// The delete binding's snapshot slot.
    pub binding: usize,
    /// The binding's predecessors in cascade target order.
    pub positions: std::ops::Range<usize>,
}

/// How a read view answers one present cascade predecessor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotCascadeDecision {
    /// Whether the predecessor is charged as read or held as hidden.
    pub visibility: SnapshotRowVisibility,
    /// Bindings cut off after this predecessor: each one's hidden
    /// predecessors are released to their versions and its unread ones are
    /// not read.
    pub cut_offs: Vec<SnapshotCascadeCutOff>,
}

impl SnapshotCascadeDecision {
    /// A visible predecessor that cuts off no binding.
    #[must_use]
    pub const fn visible() -> Self {
        Self {
            visibility: SnapshotRowVisibility::Visible,
            cut_offs: Vec::new(),
        }
    }
}

/// Incremental adapter-facing construction of one bounded owned snapshot.
///
/// Concrete storage engines use this builder while copying records out of one
/// consistent read view. Every observation is charged before the builder retains
/// it, so rejecting the 4 MiB per-range or 16 MiB aggregate ceiling never first
/// materializes an over-limit snapshot.
pub struct ReadSnapshotBuilder<'request> {
    request: &'request SnapshotRequest,
    observed_through: Option<CommitSequence>,
    bindings: Vec<EntityObservation>,
    root_validations: Vec<EntityObservation>,
    cascade_predecessors: Vec<EntityObservation>,
    ranges: Vec<IndexRangeObservation>,
    dependencies: Vec<ReadDependency>,
    /// Dependencies first installed by a cascade predecessor, counted against
    /// the request's cascade reserve rather than the dependency bound
    /// (ADR-0424 Amendment 6).
    cascade_dependencies: usize,
    selection_dependencies: usize,
    semantic_bytes: usize,
    cascade_withholding: CascadeWithholding,
    passed_over_selection_targets: Vec<EntityTarget>,
    selection_dependency_reserve: Option<SelectionDependencyReserve>,
}

/// Incremental materialization of one range inside a [`ReadSnapshotBuilder`].
///
/// Dropping this value without calling [`finish`](Self::finish) leaves the parent
/// incomplete, so the parent cannot produce a snapshot.
pub struct ReadSnapshotRangeBuilder<'builder, 'request> {
    snapshot: &'builder mut ReadSnapshotBuilder<'request>,
    target: IndexRangeTarget,
    epoch: IndexEpochPosition,
    entries: Vec<IndexRangeEntry>,
    entry_semantic_bytes: usize,
    observation_semantic_bytes: usize,
    dependency: ReadDependency,
    prepared_dependency: PreparedDependencyInsert,
    entry_limit: usize,
    /// Cascade discovery: entries charged outside the read-state bound
    /// (ADR-0424 Amendment 5).
    discovery: bool,
}

#[derive(Clone, Copy)]
enum PreparedDependencyInsert {
    Existing,
    Insert { index: usize, semantic_bytes: usize },
}

impl<'request> ReadSnapshotBuilder<'request> {
    /// Starts exact bounded materialization for one request and read-view head.
    pub fn new(
        request: &'request SnapshotRequest,
        observed_through: Option<CommitSequence>,
    ) -> Result<Self, StorageValueError> {
        let semantic_bytes = snapshot_fixed_semantic_bytes(request, observed_through)?
            .checked_add(4)
            .ok_or(StorageValueError::SizeOverflow)?;
        if semantic_bytes > MAX_READ_SNAPSHOT_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        request.check_cascade_reserve()?;
        Ok(Self {
            request,
            observed_through,
            bindings: Vec::new(),
            root_validations: Vec::new(),
            cascade_predecessors: Vec::new(),
            ranges: Vec::new(),
            dependencies: Vec::new(),
            cascade_dependencies: 0,
            selection_dependencies: 0,
            semantic_bytes,
            cascade_withholding: CascadeWithholding::for_request(request),
            passed_over_selection_targets: Vec::new(),
            selection_dependency_reserve: None,
        })
    }

    /// Retains the next source-binding observation after charging it.
    pub fn push_binding(
        &mut self,
        observation: EntityObservation,
    ) -> Result<(), StorageValueError> {
        let expected = self
            .request
            .binding_targets()
            .get(self.bindings.len())
            .ok_or(StorageValueError::IdentityMismatch)?;
        if observation.target() != expected {
            return Err(StorageValueError::IdentityMismatch);
        }
        self.retain_entity_observation(observation, true)
    }

    /// Retains the next root-validation observation after charging it.
    pub fn push_root_validation(
        &mut self,
        observation: EntityObservation,
    ) -> Result<(), StorageValueError> {
        if self.bindings.len() != self.request.binding_targets().len() {
            return Err(StorageValueError::IdentityMismatch);
        }
        let expected = self
            .request
            .root_validation_targets()
            .get(self.root_validations.len())
            .ok_or(StorageValueError::IdentityMismatch)?;
        if observation.target() != expected {
            return Err(StorageValueError::IdentityMismatch);
        }
        self.retain_entity_observation(observation, false)
    }

    /// Retains the next source binding as a row its binding policy hides
    /// (ADR-0424 Amendment 1).
    ///
    /// The snapshot answers it absent and charges it exactly as a missing
    /// key, while its real version dependency is retained outside the charge
    /// so a later change to the row still revalidates.
    pub fn push_hidden_binding(
        &mut self,
        observation: EntityObservation,
    ) -> Result<(), StorageValueError> {
        let expected = self
            .request
            .binding_targets()
            .get(self.bindings.len())
            .ok_or(StorageValueError::IdentityMismatch)?;
        if observation.target() != expected {
            return Err(StorageValueError::IdentityMismatch);
        }
        let absent = self.retain_hidden_observation(observation)?;
        self.bindings.push(absent);
        Ok(())
    }

    /// Retains the next root validation as a hidden row; see
    /// [`Self::push_hidden_binding`].
    pub fn push_hidden_root_validation(
        &mut self,
        observation: EntityObservation,
    ) -> Result<(), StorageValueError> {
        if self.bindings.len() != self.request.binding_targets().len() {
            return Err(StorageValueError::IdentityMismatch);
        }
        let expected = self
            .request
            .root_validation_targets()
            .get(self.root_validations.len())
            .ok_or(StorageValueError::IdentityMismatch)?;
        if observation.target() != expected {
            return Err(StorageValueError::IdentityMismatch);
        }
        let absent = self.retain_hidden_observation(observation)?;
        self.root_validations.push(absent);
        Ok(())
    }

    /// Charges one hidden present row as a missing key and installs its real
    /// version dependency.
    fn retain_hidden_observation(
        &mut self,
        observation: EntityObservation,
    ) -> Result<EntityObservation, StorageValueError> {
        let EntityObservation::Present(record) = &observation else {
            return Err(StorageValueError::IdentityMismatch);
        };
        let absent = EntityObservation::Absent(record.target().clone());
        let dependency = ReadDependency::from_entity(&observation);
        let prepared = self.prepare_dependency(&dependency)?;
        let charged = match prepared {
            PreparedDependencyInsert::Existing => PreparedDependencyInsert::Existing,
            PreparedDependencyInsert::Insert { index, .. } => PreparedDependencyInsert::Insert {
                index,
                semantic_bytes: ReadDependency::from_entity(&absent).semantic_bytes()?,
            },
        };
        self.retain_charge(absent.semantic_bytes()?, charged)?;
        self.install_dependency(dependency, prepared);
        Ok(absent)
    }

    /// Installs a hidden passed-over selection candidate's version dependency
    /// without retaining its fields or charging its bytes to the read state
    /// (`ADR-0425` decisions 2, 3 and 4).
    pub fn push_passed_over_selection_candidate(
        &mut self,
        target: EntityTarget,
        version: EntityVersion,
    ) -> Result<(), StorageValueError> {
        if self.passed_over_selection_targets.len() >= MAX_SELECTION_POLICY_INSPECTIONS_V1 {
            return Err(StorageValueError::LimitExceeded);
        }
        if self.passed_over_selection_targets.contains(&target) {
            return Err(StorageValueError::Duplicate);
        }
        if self.selection_dependency_reserve.is_some_and(|reserve| {
            target.entity_type_id() != reserve.entity
                || target.key().as_bytes().len() > reserve.maximum_key_bytes
        }) {
            return Err(StorageValueError::IdentityMismatch);
        }
        let dependency = ReadDependency::EntityObservation {
            target: target.clone(),
            expected: ExpectedEntityState::Present(version),
        };
        let prepared = self.prepare_dependency_with_selection_reserve(&dependency, true)?;
        if let PreparedDependencyInsert::Insert { index, .. } = prepared {
            self.dependencies.insert(index, dependency);
            self.selection_dependencies += 1;
        }
        self.passed_over_selection_targets.push(target);
        Ok(())
    }

    /// Installs a hidden cascade predecessor's real version dependency
    /// without charging it or its observation to the read state (ADR-0424
    /// Amendment 5). The dependency count bound still applies.
    fn retain_uncharged_dependency(
        &mut self,
        observation: &EntityObservation,
    ) -> Result<(), StorageValueError> {
        if !matches!(observation, EntityObservation::Present(_)) {
            return Err(StorageValueError::IdentityMismatch);
        }
        let dependency = ReadDependency::from_entity(observation);
        let prepared = self.prepare_dependency(&dependency)?;
        self.install_dependency(dependency, prepared);
        Ok(())
    }

    /// Retains the next discovered cascade predecessor after charging it.
    pub fn push_cascade_predecessor(
        &mut self,
        observation: EntityObservation,
    ) -> Result<(), StorageValueError> {
        if self.bindings.len() != self.request.binding_targets().len()
            || self.root_validations.len() != self.request.root_validation_targets().len()
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        let expected = self
            .request
            .cascade_targets()
            .get(self.cascade_predecessors.len())
            .ok_or(StorageValueError::IdentityMismatch)?;
        if observation.target() != expected {
            return Err(StorageValueError::IdentityMismatch);
        }
        self.retain_entity_observation(observation, false)
    }

    /// Retains the next cascade predecessor as one the caller's policy hides
    /// (ADR-0424 Amendment 2 item 3): its record is held for its delete
    /// record, but it is charged exactly as a missing key and its version is
    /// retained as a dependency outside the charge.
    pub fn push_hidden_cascade_predecessor(
        &mut self,
        observation: EntityObservation,
    ) -> Result<(), StorageValueError> {
        if self.bindings.len() != self.request.binding_targets().len()
            || self.root_validations.len() != self.request.root_validation_targets().len()
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        let expected = self
            .request
            .cascade_targets()
            .get(self.cascade_predecessors.len())
            .ok_or(StorageValueError::IdentityMismatch)?;
        if observation.target() != expected {
            return Err(StorageValueError::IdentityMismatch);
        }
        self.retain_uncharged_dependency(&observation)?;
        self.cascade_withholding
            .held
            .push(self.cascade_predecessors.len());
        self.cascade_predecessors.push(observation);
        Ok(())
    }

    /// Cuts off one cascade binding that holds a hidden predecessor the
    /// caller may not delete (ADR-0424 Amendment 4). Its hidden
    /// predecessors already retained are released to their versions, and its
    /// predecessors not yet read are answered absent with no dependency and
    /// are never read.
    pub fn cut_off_cascade(
        &mut self,
        cut_off: &SnapshotCascadeCutOff,
    ) -> Result<(), StorageValueError> {
        let positions = cut_off.positions.clone();
        if positions.start > positions.end
            || positions.end > self.request.cascade_targets().len()
            || positions.start > self.cascade_predecessors.len()
            || cut_off.binding >= self.request.binding_targets().len()
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        let read_end = self.cascade_predecessors.len().min(positions.end);
        let withholding = &mut self.cascade_withholding;
        for position in positions.start..read_end {
            if let Ok(index) = withholding.held.binary_search(&position) {
                withholding.held.remove(index);
                let target = self.cascade_predecessors[position].target().clone();
                self.cascade_predecessors[position] = EntityObservation::Absent(target);
            }
        }
        for position in read_end..positions.end {
            // Never read and charged outside the bound (ADR-0424 Amendment 5).
            let absent =
                EntityObservation::Absent(self.request.cascade_targets()[position].clone());
            self.cascade_withholding.unread.push(position);
            self.cascade_predecessors.push(absent);
        }
        if let Err(index) = self
            .cascade_withholding
            .cut_off_bindings
            .binary_search(&cut_off.binding)
        {
            self.cascade_withholding
                .cut_off_bindings
                .insert(index, cut_off.binding);
        }
        Ok(())
    }

    /// The next cascade predecessor target still to read, or `None` once
    /// every one is retained. A cut-off retains the unread rest of its
    /// binding, so those targets are never returned (ADR-0424 Amendment 2).
    #[must_use]
    pub fn next_cascade_target(&self) -> Option<&'request EntityTarget> {
        self.request
            .cascade_targets()
            .get(self.cascade_predecessors.len())
    }

    /// Retains the observation read for [`Self::next_cascade_target`],
    /// deciding a present one through `decider` inside the same read view
    /// (ADR-0424 Amendment 2), and applies any cut-off the decision names.
    ///
    /// # Errors
    ///
    /// Returns the decider's or the mapped bound error.
    pub fn push_decided_cascade_predecessor<'decider>(
        &mut self,
        decider: Option<&mut (dyn SnapshotObservationDecider + 'decider)>,
        evidence: &mut dyn SnapshotPolicyEvidence,
        observation: EntityObservation,
        value: fn(StorageValueError) -> StorageError,
    ) -> Result<(), StorageError> {
        let index = self.cascade_predecessors.len();
        let decision = match (decider, &observation) {
            (Some(decider), EntityObservation::Present(record)) => {
                decider.decide_cascade(index, record, evidence)?
            }
            _ => SnapshotCascadeDecision::visible(),
        };
        match decision.visibility {
            SnapshotRowVisibility::Visible => self.push_cascade_predecessor(observation),
            SnapshotRowVisibility::Hidden => self.push_hidden_cascade_predecessor(observation),
        }
        .map_err(value)?;
        for cut_off in &decision.cut_offs {
            self.cut_off_cascade(cut_off).map_err(value)?;
        }
        Ok(())
    }

    /// Starts the next canonically ordered range observation.
    pub fn begin_range(
        &mut self,
        target: IndexRangeTarget,
        epoch: IndexEpochPosition,
    ) -> Result<ReadSnapshotRangeBuilder<'_, 'request>, StorageValueError> {
        if self.bindings.len() != self.request.binding_targets().len()
            || self.root_validations.len() != self.request.root_validation_targets().len()
            || self.cascade_predecessors.len() != self.request.cascade_targets().len()
            || self.request.range_targets().get(self.ranges.len()) != Some(&target)
        {
            return Err(StorageValueError::IdentityMismatch);
        }

        let dependency = ReadDependency::IndexRangeEpoch {
            target: target.clone(),
            expected: epoch,
        };
        let prepared_dependency = self.prepare_dependency(&dependency)?;
        let epoch_bytes = match epoch {
            IndexEpochPosition::BeforeFirst => 1,
            IndexEpochPosition::Value(_) => 1 + 8,
        };
        let observation_bytes = target
            .semantic_bytes()?
            .checked_add(epoch_bytes + 4)
            .ok_or(StorageValueError::SizeOverflow)?;
        self.preview_charge(observation_bytes, prepared_dependency)?;
        let entry_limit = self
            .request
            .range_entry_limit(self.ranges.len())
            .ok_or(StorageValueError::IdentityMismatch)?;
        let discovery = self.request.is_cascade_discovery_range(self.ranges.len());

        Ok(ReadSnapshotRangeBuilder {
            snapshot: self,
            target,
            epoch,
            entries: Vec::new(),
            entry_semantic_bytes: 0,
            observation_semantic_bytes: observation_bytes,
            dependency,
            prepared_dependency,
            entry_limit,
            discovery,
        })
    }

    /// Finishes only after every requested semantic position was retained.
    pub fn finish(self) -> Result<ReadSnapshot, StorageValueError> {
        if self.bindings.len() != self.request.binding_targets().len()
            || self.root_validations.len() != self.request.root_validation_targets().len()
            || self.cascade_predecessors.len() != self.request.cascade_targets().len()
            || self.ranges.len() != self.request.range_targets().len()
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(ReadSnapshot {
            plan: self.request.plan.clone(),
            observed_through: self.observed_through,
            bindings: self.bindings,
            root_validations: self.root_validations,
            cascade_predecessors: self.cascade_predecessors,
            ranges: self.ranges,
            read_dependencies: ReadDependencies(self.dependencies),
            semantic_bytes: self.semantic_bytes,
            cascade_withholding: self.cascade_withholding,
            passed_over_selection_targets: self.passed_over_selection_targets,
            selection_dependency_reserve: self.selection_dependency_reserve,
        })
    }

    fn retain_entity_observation(
        &mut self,
        observation: EntityObservation,
        binding: bool,
    ) -> Result<(), StorageValueError> {
        let dependency = ReadDependency::from_entity(&observation);
        let prepared_dependency = self.prepare_dependency(&dependency)?;
        // A dependency first installed by a hidden row was charged at
        // absent size; the first visible row of the same target pays the
        // difference, so the total matches `read_snapshot_semantic_bytes`.
        let mut observation_bytes = observation.semantic_bytes()?;
        if let (PreparedDependencyInsert::Existing, EntityObservation::Present(record)) =
            (prepared_dependency, &observation)
            && !self.has_present_observation(record.target())
        {
            observation_bytes = observation_bytes
                .checked_add(hidden_dependency_discount())
                .ok_or(StorageValueError::SizeOverflow)?;
        }
        self.retain_charge(observation_bytes, prepared_dependency)?;
        self.install_dependency(dependency, prepared_dependency);
        if binding {
            self.bindings.push(observation);
        } else if self.root_validations.len() < self.request.root_validation_targets().len() {
            self.root_validations.push(observation);
        } else {
            self.cascade_predecessors.push(observation);
        }
        Ok(())
    }

    fn has_present_observation(&self, target: &EntityTarget) -> bool {
        let held = &self.cascade_withholding.held;
        self.bindings
            .iter()
            .chain(&self.root_validations)
            .chain(
                self.cascade_predecessors
                    .iter()
                    .enumerate()
                    .filter(|(position, _)| held.binary_search(position).is_err())
                    .map(|(_, observation)| observation),
            )
            .any(|observation| {
                matches!(observation, EntityObservation::Present(record) if record.target() == target)
            })
    }

    fn prepare_dependency(
        &self,
        dependency: &ReadDependency,
    ) -> Result<PreparedDependencyInsert, StorageValueError> {
        self.prepare_dependency_with_selection_reserve(dependency, false)
    }

    fn prepare_dependency_with_selection_reserve(
        &self,
        dependency: &ReadDependency,
        hidden_selection: bool,
    ) -> Result<PreparedDependencyInsert, StorageValueError> {
        match self
            .dependencies
            .binary_search_by(|current| compare_dependency_targets(current, dependency))
        {
            Ok(index) if self.dependencies[index] == *dependency => {
                Ok(PreparedDependencyInsert::Existing)
            }
            Ok(_) => Err(StorageValueError::IdentityMismatch),
            Err(index) => {
                // With a cascade reserve, a cascade predecessor's dependency
                // counts against the reserve and every other one against the
                // bound less the reserve (ADR-0424 Amendment 6).
                let reserve = self.request.cascade_reserve();
                let command_dependencies = self.dependencies.len() - self.selection_dependencies;
                let full = if hidden_selection {
                    self.selection_dependencies == MAX_SELECTION_POLICY_INSPECTIONS_V1
                } else if reserve == 0 {
                    command_dependencies == MAX_READ_DEPENDENCIES
                } else if self.in_cascade_phase() {
                    self.cascade_dependencies >= reserve
                } else {
                    command_dependencies - self.cascade_dependencies + reserve
                        >= MAX_READ_DEPENDENCIES
                };
                if full {
                    return Err(StorageValueError::LimitExceeded);
                }
                Ok(PreparedDependencyInsert::Insert {
                    index,
                    semantic_bytes: dependency.semantic_bytes()?,
                })
            }
        }
    }

    fn retain_charge(
        &mut self,
        observation_bytes: usize,
        dependency: PreparedDependencyInsert,
    ) -> Result<(), StorageValueError> {
        self.semantic_bytes = self.preview_charge(observation_bytes, dependency)?;
        Ok(())
    }

    fn preview_charge(
        &self,
        observation_bytes: usize,
        dependency: PreparedDependencyInsert,
    ) -> Result<usize, StorageValueError> {
        let dependency_bytes = match dependency {
            PreparedDependencyInsert::Existing => 0,
            PreparedDependencyInsert::Insert { semantic_bytes, .. } => semantic_bytes,
        };
        let next = self
            .semantic_bytes
            .checked_add(observation_bytes)
            .and_then(|total| total.checked_add(dependency_bytes))
            .ok_or(StorageValueError::SizeOverflow)?;
        if next > MAX_READ_SNAPSHOT_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(next)
    }

    fn install_dependency(
        &mut self,
        dependency: ReadDependency,
        prepared: PreparedDependencyInsert,
    ) {
        if let PreparedDependencyInsert::Insert { index, .. } = prepared {
            if self.in_cascade_phase() {
                self.cascade_dependencies += 1;
            }
            self.dependencies.insert(index, dependency);
        }
    }

    /// Whether the next retained observation is a cascade predecessor.
    fn in_cascade_phase(&self) -> bool {
        self.bindings.len() == self.request.binding_targets().len()
            && self.root_validations.len() == self.request.root_validation_targets().len()
            && self.cascade_predecessors.len() < self.request.cascade_targets().len()
    }
}

impl ReadSnapshotRangeBuilder<'_, '_> {
    /// Retains the next canonical range entry after both byte ceilings pass.
    pub fn push_entry(&mut self, entry: IndexRangeEntry) -> Result<(), StorageValueError> {
        if self.entries.len() == self.entry_limit {
            return Err(StorageValueError::LimitExceeded);
        }
        if entry.key.index_id() != self.target.prefix().index_id()
            || !entry
                .key
                .as_bytes()
                .starts_with(self.target.prefix().as_bytes())
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        if let Some(prior) = self.entries.last()
            && prior.key.as_bytes() >= entry.key.as_bytes()
        {
            return Err(if prior.key.as_bytes() == entry.key.as_bytes() {
                StorageValueError::Duplicate
            } else {
                StorageValueError::NonCanonicalOrder
            });
        }
        let entry_bytes = entry.semantic_bytes()?;
        let range_bytes = self
            .entry_semantic_bytes
            .checked_add(entry_bytes)
            .ok_or(StorageValueError::SizeOverflow)?;
        if range_bytes > MAX_SCAN_PAGE_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        let observation_semantic_bytes = if self.discovery {
            self.observation_semantic_bytes
        } else {
            self.observation_semantic_bytes
                .checked_add(entry_bytes)
                .ok_or(StorageValueError::SizeOverflow)?
        };
        self.snapshot
            .preview_charge(observation_semantic_bytes, self.prepared_dependency)?;
        self.entry_semantic_bytes = range_bytes;
        self.observation_semantic_bytes = observation_semantic_bytes;
        self.entries.push(entry);
        Ok(())
    }

    /// Retains the complete range observation in its parent snapshot.
    pub fn finish(self) -> Result<(), StorageValueError> {
        self.snapshot
            .retain_charge(self.observation_semantic_bytes, self.prepared_dependency)?;
        self.snapshot
            .install_dependency(self.dependency, self.prepared_dependency);
        self.snapshot.ranges.push(IndexRangeObservation {
            target: self.target,
            epoch: self.epoch,
            entries: self.entries,
        });
        Ok(())
    }
}

fn compare_dependency_targets(left: &ReadDependency, right: &ReadDependency) -> Ordering {
    match (left, right) {
        (
            ReadDependency::EntityObservation { target: left, .. },
            ReadDependency::EntityObservation { target: right, .. },
        ) => left
            .entity_type_id()
            .cmp(&right.entity_type_id())
            .then_with(|| {
                left.key()
                    .as_bytes()
                    .len()
                    .cmp(&right.key().as_bytes().len())
            })
            .then_with(|| left.key().as_bytes().cmp(right.key().as_bytes())),
        (ReadDependency::EntityObservation { .. }, ReadDependency::IndexRangeEpoch { .. }) => {
            Ordering::Less
        }
        (ReadDependency::IndexRangeEpoch { .. }, ReadDependency::EntityObservation { .. }) => {
            Ordering::Greater
        }
        (
            ReadDependency::IndexRangeEpoch { target: left, .. },
            ReadDependency::IndexRangeEpoch { target: right, .. },
        ) => left
            .prefix()
            .index_id()
            .cmp(&right.prefix().index_id())
            .then_with(|| {
                left.prefix()
                    .as_bytes()
                    .len()
                    .cmp(&right.prefix().as_bytes().len())
            })
            .then_with(|| left.prefix().as_bytes().cmp(right.prefix().as_bytes())),
    }
}

impl ReadSnapshot {
    /// Validates request/observation positions, bounds, and complete dependencies.
    pub fn new(
        request: &SnapshotRequest,
        observed_through: Option<CommitSequence>,
        bindings: Vec<EntityObservation>,
        root_validations: Vec<EntityObservation>,
        ranges: Vec<IndexRangeObservation>,
    ) -> Result<Self, StorageValueError> {
        Self::new_with_cascade(
            request,
            observed_through,
            bindings,
            root_validations,
            Vec::new(),
            ranges,
        )
    }

    /// Validates a complete cascade snapshot, including every discovered
    /// predecessor and the reverse-index evidence used to discover it.
    pub fn new_with_cascade(
        request: &SnapshotRequest,
        observed_through: Option<CommitSequence>,
        bindings: Vec<EntityObservation>,
        root_validations: Vec<EntityObservation>,
        cascade_predecessors: Vec<EntityObservation>,
        ranges: Vec<IndexRangeObservation>,
    ) -> Result<Self, StorageValueError> {
        validate_entity_positions(request.binding_targets(), &bindings)?;
        validate_entity_positions(request.root_validation_targets(), &root_validations)?;
        validate_entity_positions(request.cascade_targets(), &cascade_predecessors)?;
        request.check_cascade_reserve()?;
        if request.range_targets().len() != ranges.len()
            || request
                .range_targets()
                .iter()
                .zip(&ranges)
                .any(|(target, observation)| target != observation.target())
            || ranges.iter().enumerate().any(|(position, observation)| {
                request
                    .range_entry_limit(position)
                    .is_none_or(|limit| observation.entries().len() > limit)
            })
        {
            return Err(StorageValueError::IdentityMismatch);
        }

        let read_dependencies = ReadDependencies::new(
            bindings
                .iter()
                .chain(&root_validations)
                .chain(&cascade_predecessors)
                .map(ReadDependency::from_entity)
                .chain(ranges.iter().map(ReadDependency::from_range)),
        )?;
        let cascade_withholding = CascadeWithholding::for_request(request);
        let semantic_bytes = read_snapshot_semantic_bytes(
            &request.plan,
            observed_through,
            &bindings,
            &root_validations,
            &cascade_predecessors,
            &ranges,
            &read_dependencies,
            &cascade_withholding,
        )?;
        Ok(Self {
            plan: request.plan.clone(),
            observed_through,
            bindings,
            root_validations,
            cascade_predecessors,
            ranges,
            read_dependencies,
            semantic_bytes,
            cascade_withholding,
            passed_over_selection_targets: Vec::new(),
            selection_dependency_reserve: None,
        })
    }

    /// Borrows the exact historical plan reference.
    #[must_use]
    pub const fn plan(&self) -> &ExecutablePlanRef {
        &self.plan
    }

    /// Returns the authoritative application prefix observed by this read view.
    #[must_use]
    pub const fn observed_through(&self) -> Option<CommitSequence> {
        self.observed_through
    }

    /// Borrows source-binding observations in dense plan-local order.
    #[must_use]
    pub fn bindings(&self) -> &[EntityObservation] {
        &self.bindings
    }

    /// Borrows internal root observations in dense plan-local order.
    #[must_use]
    pub fn root_validations(&self) -> &[EntityObservation] {
        &self.root_validations
    }

    /// Borrows cascade predecessors in semantic graph order.
    #[must_use]
    pub fn cascade_predecessors(&self) -> &[EntityObservation] {
        &self.cascade_predecessors
    }

    /// Borrows canonical range observations.
    #[must_use]
    pub fn ranges(&self) -> &[IndexRangeObservation] {
        &self.ranges
    }

    /// Borrows complete canonical dependency evidence.
    #[must_use]
    pub const fn read_dependencies(&self) -> &ReadDependencies {
        &self.read_dependencies
    }

    /// Returns the exact checked bytes retained by this owned snapshot.
    #[must_use]
    pub const fn semantic_bytes(&self) -> usize {
        self.semantic_bytes
    }

    /// Transforms present entity records without exposing snapshot structure.
    ///
    /// Present bindings are visited in dense binding order, followed by present
    /// root validations in dense root-validation order. Absences and range
    /// observations are retained unchanged. A replacement may change only the
    /// record fields; target, entity version, writer, and schema binding must
    /// remain exact. The original read dependencies are retained verbatim and
    /// the aggregate snapshot byte bound is checked again before returning.
    pub fn try_map_present_records<E, F>(self, mut mapper: F) -> Result<Self, E>
    where
        E: From<StorageValueError>,
        F: FnMut(
            EntityObservationPosition,
            StoredEntityRecordV1,
        ) -> Result<StoredEntityRecordV1, E>,
    {
        let Self {
            plan,
            observed_through,
            bindings,
            root_validations,
            cascade_predecessors,
            ranges,
            read_dependencies,
            semantic_bytes: _,
            cascade_withholding,
            passed_over_selection_targets,
            selection_dependency_reserve,
        } = self;
        let bindings = try_map_present_observations(
            bindings,
            EntityObservationPosition::Binding,
            &mut mapper,
        )?;
        let root_validations = try_map_present_observations(
            root_validations,
            EntityObservationPosition::RootValidation,
            &mut mapper,
        )?;
        let cascade_predecessors = try_map_present_observations(
            cascade_predecessors,
            EntityObservationPosition::CascadePredecessor,
            &mut mapper,
        )?;
        let semantic_bytes = read_snapshot_semantic_bytes(
            &plan,
            observed_through,
            &bindings,
            &root_validations,
            &cascade_predecessors,
            &ranges,
            &read_dependencies,
            &cascade_withholding,
        )
        .map_err(E::from)?;
        Ok(Self {
            plan,
            observed_through,
            bindings,
            root_validations,
            cascade_predecessors,
            ranges,
            read_dependencies,
            semantic_bytes,
            cascade_withholding,
            passed_over_selection_targets,
            selection_dependency_reserve,
        })
    }

    /// Cascade predecessors the caller's policy hides, held for their delete
    /// records outside the read charge (ADR-0424 Amendment 2), ascending.
    #[must_use]
    pub fn held_cascade_positions(&self) -> &[usize] {
        &self.cascade_withholding.held
    }

    /// The held hidden cascade predecessors' targets, whose deletes are
    /// charged in no write bound (ADR-0424 Amendment 7).
    #[must_use]
    pub fn hidden_cascade_targets(&self) -> Vec<&EntityTarget> {
        self.cascade_withholding
            .held
            .iter()
            .filter_map(|position| self.cascade_predecessors.get(*position))
            .map(EntityObservation::target)
            .collect()
    }

    /// The cascade children reserved against the count bounds in place of
    /// those discovered (ADR-0424 Amendment 6), or zero.
    #[must_use]
    pub const fn cascade_reserve(&self) -> usize {
        self.cascade_withholding.reserve
    }

    /// Cascade predecessors past a cut-off, never read, ascending.
    #[must_use]
    pub fn unread_cascade_positions(&self) -> &[usize] {
        &self.cascade_withholding.unread
    }

    /// Delete binding slots whose cascade holds an undeletable hidden
    /// predecessor and answers its declared refusal (ADR-0424 Amendment 4),
    /// ascending.
    #[must_use]
    pub fn cascade_cut_off_bindings(&self) -> &[usize] {
        &self.cascade_withholding.cut_off_bindings
    }

    /// The positions the read view answered as hidden rows: binding and
    /// root-validation rows (ADR-0424 Amendment 1) and cascade predecessors
    /// released by a cut-off (Amendment 2), each an absent observation
    /// whose retained dependency is a present version.
    #[must_use]
    pub fn hidden_positions(&self) -> Vec<EntityObservationPosition> {
        let bindings = self
            .bindings
            .iter()
            .enumerate()
            .map(|(index, observation)| (EntityObservationPosition::Binding(index), observation));
        let roots = self
            .root_validations
            .iter()
            .enumerate()
            .map(|(index, observation)| {
                (
                    EntityObservationPosition::RootValidation(index),
                    observation,
                )
            });
        let cascades = self
            .cascade_predecessors
            .iter()
            .enumerate()
            .map(|(index, observation)| {
                (
                    EntityObservationPosition::CascadePredecessor(index),
                    observation,
                )
            });
        let unread = &self.cascade_withholding.unread;
        bindings
            .chain(roots)
            .chain(cascades)
            .filter(|(position, _)| {
                !matches!(position, EntityObservationPosition::CascadePredecessor(index)
                    if unread.binary_search(index).is_ok())
            })
            .filter(|(_, observation)| {
                matches!(observation, EntityObservation::Absent(_))
                    && self
                        .read_dependencies
                        .entity_expectation(observation.target())
                        .is_some_and(|expected| matches!(expected, ExpectedEntityState::Present(_)))
            })
            .map(|(position, _)| position)
            .collect()
    }

    /// Passed-over hidden selection candidate targets whose versions were
    /// retained as dependencies (`ADR-0425` decision 4).
    #[must_use]
    pub fn passed_over_selection_targets(&self) -> &[EntityTarget] {
        &self.passed_over_selection_targets
    }

    /// Constructs the transaction-current read request for this exact snapshot.
    #[must_use]
    pub fn validation_request(&self) -> ValidationReadRequest {
        ValidationReadRequest {
            plan: self.plan.clone(),
            binding_targets: self
                .bindings
                .iter()
                .map(|item| item.target().clone())
                .collect(),
            root_validation_targets: self
                .root_validations
                .iter()
                .map(|item| item.target().clone())
                .collect(),
            cascade_targets: self
                .cascade_predecessors
                .iter()
                .map(|item| item.target().clone())
                .collect(),
            range_targets: self
                .ranges
                .iter()
                .map(|item| item.target().clone())
                .collect(),
            hidden: self.hidden_positions(),
            held_cascade: self.cascade_withholding.held.clone(),
            unread_cascade: self.cascade_withholding.unread.clone(),
            cascade_reserve: self.cascade_withholding.reserve,
            cascade_reserve_key_bytes: self.cascade_withholding.reserve_key_bytes,
            passed_over_selection_targets: self.passed_over_selection_targets.clone(),
            selection_dependency_reserve: self.selection_dependency_reserve,
        }
    }
}

fn snapshot_fixed_semantic_bytes(
    request: &SnapshotRequest,
    observed_through: Option<CommitSequence>,
) -> Result<usize, StorageValueError> {
    snapshot_fixed_semantic_bytes_for_plan(&request.plan, observed_through)
}

fn snapshot_fixed_semantic_bytes_for_plan(
    plan: &ExecutablePlanRef,
    observed_through: Option<CommitSequence>,
) -> Result<usize, StorageValueError> {
    let observed_bytes = match observed_through {
        None => 1,
        Some(_) => 1 + 8,
    };
    plan.semantic_bytes()
        .and_then(|value| value.checked_add(observed_bytes + 4 + 4 + 4 + 4))
        .ok_or(StorageValueError::SizeOverflow)
}

#[allow(clippy::too_many_arguments)] // One charge over every part of one snapshot.
fn read_snapshot_semantic_bytes(
    plan: &ExecutablePlanRef,
    observed_through: Option<CommitSequence>,
    bindings: &[EntityObservation],
    root_validations: &[EntityObservation],
    cascade_predecessors: &[EntityObservation],
    ranges: &[IndexRangeObservation],
    read_dependencies: &ReadDependencies,
    withholding: &CascadeWithholding,
) -> Result<usize, StorageValueError> {
    // Cascade discovery and every hidden cascade predecessor are charged
    // outside the read-state bound (ADR-0424 Amendment 5): a predecessor held
    // for its delete record, one released by a cut-off to its version, and
    // one never read past a cut-off. Only visible predecessors are charged.
    let charged_cascades = cascade_predecessors
        .iter()
        .enumerate()
        .filter(|(position, observation)| {
            withholding.charges_cascade_predecessor(*position, observation, read_dependencies)
        })
        .map(|(_, observation)| observation);
    let charged = bindings
        .iter()
        .chain(root_validations)
        .chain(charged_cascades)
        .collect::<Vec<_>>();
    let observation_bytes = charged.iter().try_fold(0usize, |sum, observation| {
        sum.checked_add(observation.semantic_bytes()?)
            .ok_or(StorageValueError::SizeOverflow)
    })?;
    let observation_bytes =
        ranges
            .iter()
            .enumerate()
            .try_fold(observation_bytes, |sum, (position, observation)| {
                let bytes = if withholding
                    .discovery_ranges
                    .binary_search(&position)
                    .is_ok()
                {
                    observation.semantic_bytes_without_entries()?
                } else {
                    observation.semantic_bytes()?
                };
                sum.checked_add(bytes)
                    .ok_or(StorageValueError::SizeOverflow)
            })?;
    let fixed_bytes = snapshot_fixed_semantic_bytes_for_plan(plan, observed_through)?;
    let charged_targets = charged
        .iter()
        .map(|observation| observation.target())
        .collect::<std::collections::BTreeSet<_>>();
    // A present version retained only for hidden rows is charged at absent
    // size (ADR-0424 Amendment 1).
    let present_targets = charged
        .iter()
        .filter(|observation| matches!(observation, EntityObservation::Present(_)))
        .map(|observation| observation.target())
        .collect::<std::collections::BTreeSet<_>>();
    let dependency_bytes = read_dependencies
        .0
        .iter()
        .try_fold(4usize, |sum, dependency| {
            let bytes = match dependency {
                ReadDependency::EntityObservation { target, .. }
                    if !charged_targets.contains(target) =>
                {
                    0
                }
                ReadDependency::EntityObservation {
                    target,
                    expected: ExpectedEntityState::Present(_),
                } if !present_targets.contains(target) => dependency
                    .semantic_bytes()?
                    .checked_sub(hidden_dependency_discount())
                    .ok_or(StorageValueError::SizeOverflow)?,
                _ => dependency.semantic_bytes()?,
            };
            sum.checked_add(bytes)
                .ok_or(StorageValueError::SizeOverflow)
        })?;
    let total = observation_bytes
        .checked_add(dependency_bytes)
        .and_then(|value| value.checked_add(fixed_bytes))
        .ok_or(StorageValueError::SizeOverflow)?;
    if total > MAX_READ_SNAPSHOT_BYTES {
        return Err(StorageValueError::LimitExceeded);
    }
    Ok(total)
}

/// The bytes a hidden row's retained present version is not charged: a
/// present expectation carries an 8-byte version an absent one lacks.
const fn hidden_dependency_discount() -> usize {
    8
}

/// Structurally checked transaction-current read targets.
#[derive(Clone, Eq, PartialEq)]
pub struct ValidationReadRequest {
    plan: ExecutablePlanRef,
    binding_targets: Vec<EntityTarget>,
    root_validation_targets: Vec<EntityTarget>,
    cascade_targets: Vec<EntityTarget>,
    range_targets: Vec<IndexRangeTarget>,
    hidden: Vec<EntityObservationPosition>,
    held_cascade: Vec<usize>,
    unread_cascade: Vec<usize>,
    cascade_reserve: usize,
    cascade_reserve_key_bytes: usize,
    passed_over_selection_targets: Vec<EntityTarget>,
    selection_dependency_reserve: Option<SelectionDependencyReserve>,
}

impl ValidationReadRequest {
    pub(crate) const fn selection_dependency_reserve(&self) -> Option<SelectionDependencyReserve> {
        self.selection_dependency_reserve
    }

    pub(crate) fn selection_only_targets(&self) -> Vec<&EntityTarget> {
        if self.passed_over_selection_targets.is_empty() {
            return Vec::new();
        }
        let ordinary = self
            .binding_targets
            .iter()
            .chain(&self.root_validation_targets)
            .chain(&self.cascade_targets)
            .collect::<std::collections::BTreeSet<_>>();
        self.passed_over_selection_targets
            .iter()
            .filter(|target| !ordinary.contains(target))
            .collect()
    }

    /// The cascade children reserved against the count bounds in place of
    /// those discovered (ADR-0424 Amendment 6), or zero.
    #[must_use]
    pub const fn cascade_reserve(&self) -> usize {
        self.cascade_reserve
    }

    /// The held hidden cascade predecessors' targets, whose deletes are
    /// charged in no write bound (ADR-0424 Amendment 7).
    #[must_use]
    pub fn hidden_cascade_targets(&self) -> Vec<&EntityTarget> {
        self.held_cascade
            .iter()
            .filter_map(|position| self.cascade_targets.get(*position))
            .collect()
    }

    /// Whether the cascade predecessor at `index` was never read because its
    /// binding was cut off (ADR-0424 Amendment 4):
    /// the transaction-current read answers it absent without reading it.
    #[must_use]
    pub fn cascade_target_is_unread(&self, index: usize) -> bool {
        self.unread_cascade.binary_search(&index).is_ok()
    }

    /// Whether the cascade predecessor at `index` is charged to the read
    /// state: only a visible one is (ADR-0424 Amendment 5). A held, a
    /// released hidden and an unread predecessor are charged outside the
    /// bound.
    fn charges_cascade_predecessor(&self, index: usize) -> bool {
        self.held_cascade.binary_search(&index).is_err()
            && self.unread_cascade.binary_search(&index).is_err()
            && self
                .hidden
                .binary_search(&EntityObservationPosition::CascadePredecessor(index))
                .is_err()
    }

    /// Borrows the exact historical plan reference.
    #[must_use]
    pub const fn plan(&self) -> &ExecutablePlanRef {
        &self.plan
    }

    /// Borrows source-binding targets in dense plan-local order.
    #[must_use]
    pub fn binding_targets(&self) -> &[EntityTarget] {
        &self.binding_targets
    }

    /// Borrows root-validation targets in dense plan-local order.
    #[must_use]
    pub fn root_validation_targets(&self) -> &[EntityTarget] {
        &self.root_validation_targets
    }

    /// Borrows cascade predecessor targets in canonical target order.
    #[must_use]
    pub fn cascade_targets(&self) -> &[EntityTarget] {
        &self.cascade_targets
    }

    /// Borrows canonical range targets.
    #[must_use]
    pub fn range_targets(&self) -> &[IndexRangeTarget] {
        &self.range_targets
    }

    /// Borrows the binding and root-validation positions the snapshot
    /// answered as hidden rows, in ascending order. The transaction-current
    /// read charges them as absent and keeps only their versions.
    #[must_use]
    pub fn hidden_positions(&self) -> &[EntityObservationPosition] {
        &self.hidden
    }

    /// Borrows passed-over hidden selection candidate targets whose versions
    /// must remain unchanged at commit (`ADR-0425` decision 4).
    #[must_use]
    pub fn passed_over_selection_targets(&self) -> &[EntityTarget] {
        &self.passed_over_selection_targets
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        semantic_request_bytes(
            &self.plan,
            &self.binding_targets,
            &self.root_validation_targets,
            &self.cascade_targets,
            &self.range_targets,
        )
    }

    /// The reserve's summed maximum child key bytes, charged in place of the
    /// held hidden children's keys (ADR-0424 Amendment 7).
    pub(crate) const fn cascade_reserve_key_bytes(&self) -> usize {
        self.cascade_reserve_key_bytes
    }
}

/// One current index-range epoch read inside the short write transaction.
#[derive(Clone, Eq, PartialEq)]
pub struct CurrentRangeObservation {
    target: IndexRangeTarget,
    epoch: IndexEpochPosition,
}

impl CurrentRangeObservation {
    /// Constructs one exact current epoch observation.
    #[must_use]
    pub const fn new(target: IndexRangeTarget, epoch: IndexEpochPosition) -> Self {
        Self { target, epoch }
    }

    /// Borrows its exact target.
    #[must_use]
    pub const fn target(&self) -> &IndexRangeTarget {
        &self.target
    }

    /// Returns the current epoch position.
    #[must_use]
    pub const fn epoch(&self) -> IndexEpochPosition {
        self.epoch
    }

    fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        let epoch_bytes = match self.epoch {
            IndexEpochPosition::BeforeFirst => 1,
            IndexEpochPosition::Value(_) => 1 + 8,
        };
        self.target
            .semantic_bytes()?
            .checked_add(epoch_bytes)
            .ok_or(StorageValueError::SizeOverflow)
    }
}

/// One current conservative partition/index generation read in the writer.
#[derive(Clone, Eq, PartialEq)]
pub struct CurrentIndexGenerationObservation {
    target: PartitionIndexTarget,
    epoch: IndexEpochPosition,
}

impl CurrentIndexGenerationObservation {
    /// Constructs an exact current generation observation.
    #[must_use]
    pub const fn new(target: PartitionIndexTarget, epoch: IndexEpochPosition) -> Self {
        Self { target, epoch }
    }

    /// Borrows the exact partition/index target.
    #[must_use]
    pub const fn target(&self) -> &PartitionIndexTarget {
        &self.target
    }

    /// Returns the current generation position.
    #[must_use]
    pub const fn epoch(&self) -> IndexEpochPosition {
        self.epoch
    }

    fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        let epoch_bytes = match self.epoch {
            IndexEpochPosition::BeforeFirst => 1,
            IndexEpochPosition::Value(_) => 1 + 8,
        };
        self.target
            .semantic_bytes()?
            .checked_add(epoch_bytes)
            .ok_or(StorageValueError::SizeOverflow)
    }
}

/// Exact current positions for mutation-derived epoch buckets read after validation.
#[derive(Clone, Eq, PartialEq)]
pub struct AffectedEpochCurrentState {
    observations: Vec<CurrentIndexGenerationObservation>,
    unique_occupancies: Vec<UniqueIndexOccupancy>,
    semantic_bytes: usize,
}

/// Exact transaction-current occupancy of one declared unique prefix.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum UniqueOccupancyKind {
    /// No entry currently occupies the prefix.
    Vacant,
    /// The sole entry is the same entity that this command will write.
    Owned,
    /// Another entity occupies the prefix.
    Conflict,
}

/// One value-free unique occupancy observation.
#[derive(Clone, Eq, PartialEq)]
pub struct UniqueIndexOccupancy {
    target: UniqueIndexTarget,
    kind: UniqueOccupancyKind,
}

impl UniqueIndexOccupancy {
    /// Constructs an exact occupancy observation.
    #[must_use]
    pub const fn new(target: UniqueIndexTarget, kind: UniqueOccupancyKind) -> Self {
        Self { target, kind }
    }
    /// Checked target.
    #[must_use]
    pub const fn target(&self) -> &UniqueIndexTarget {
        &self.target
    }
    /// Redacted occupancy class.
    #[must_use]
    pub const fn kind(&self) -> UniqueOccupancyKind {
        self.kind
    }
    fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        self.target
            .semantic_bytes()?
            .checked_add(1)
            .ok_or(StorageValueError::SizeOverflow)
    }
}

/// Incremental adapter-facing construction of mutation-affected epoch state.
///
/// Storage engines charge every observation before retaining it so the final
/// affected target cannot transiently push owned current state over the
/// aggregate snapshot byte bound.
pub struct AffectedEpochCurrentStateBuilder<'expected> {
    expected: &'expected AffectedIndexEpochTargets,
    observations: Vec<CurrentIndexGenerationObservation>,
    unique_occupancies: Vec<UniqueIndexOccupancy>,
    semantic_bytes: usize,
}

impl<'expected> AffectedEpochCurrentStateBuilder<'expected> {
    /// Starts exact bounded materialization for one affected target set.
    #[must_use]
    pub fn new(expected: &'expected AffectedIndexEpochTargets) -> Self {
        Self {
            expected,
            observations: Vec::new(),
            unique_occupancies: Vec::new(),
            semantic_bytes: affected_epoch_current_fixed_semantic_bytes(),
        }
    }

    /// Retains the next canonical epoch observation after charging it.
    pub fn push(
        &mut self,
        observation: CurrentIndexGenerationObservation,
    ) -> Result<(), StorageValueError> {
        let expected = self
            .expected
            .as_slice()
            .get(self.observations.len())
            .ok_or(StorageValueError::IdentityMismatch)?;
        if observation.target() != expected {
            return Err(StorageValueError::IdentityMismatch);
        }
        let next = self
            .semantic_bytes
            .checked_add(observation.semantic_bytes()?)
            .ok_or(StorageValueError::SizeOverflow)?;
        if next > MAX_READ_SNAPSHOT_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        self.semantic_bytes = next;
        self.observations.push(observation);
        Ok(())
    }

    /// Finishes only after every affected target position was retained.
    pub fn finish(self) -> Result<AffectedEpochCurrentState, StorageValueError> {
        if self.observations.len() != self.expected.as_slice().len() {
            return Err(StorageValueError::IdentityMismatch);
        }
        if self.unique_occupancies.len() != self.expected.unique_targets().len() {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(AffectedEpochCurrentState {
            observations: self.observations,
            unique_occupancies: self.unique_occupancies,
            semantic_bytes: self.semantic_bytes,
        })
    }

    /// Retains the next canonical unique occupancy after charging it.
    pub fn push_unique(
        &mut self,
        occupancy: UniqueIndexOccupancy,
    ) -> Result<(), StorageValueError> {
        let expected = self
            .expected
            .unique_targets()
            .get(self.unique_occupancies.len())
            .ok_or(StorageValueError::IdentityMismatch)?;
        if occupancy.target() != expected {
            return Err(StorageValueError::IdentityMismatch);
        }
        let next = self
            .semantic_bytes
            .checked_add(occupancy.semantic_bytes()?)
            .ok_or(StorageValueError::SizeOverflow)?;
        if next > MAX_READ_SNAPSHOT_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        self.semantic_bytes = next;
        self.unique_occupancies.push(occupancy);
        Ok(())
    }
}

impl AffectedEpochCurrentState {
    /// Validates one-to-one canonical coverage of the retained affected target set.
    pub fn new(
        expected: &AffectedIndexEpochTargets,
        observations: Vec<CurrentIndexGenerationObservation>,
    ) -> Result<Self, StorageValueError> {
        let mut builder = AffectedEpochCurrentStateBuilder::new(expected);
        for observation in observations {
            builder.push(observation)?;
        }
        builder.finish()
    }

    /// Validates epoch and unique occupancy coverage together.
    pub fn with_unique(
        expected: &AffectedIndexEpochTargets,
        observations: Vec<CurrentIndexGenerationObservation>,
        unique_occupancies: Vec<UniqueIndexOccupancy>,
    ) -> Result<Self, StorageValueError> {
        let mut builder = AffectedEpochCurrentStateBuilder::new(expected);
        for observation in observations {
            builder.push(observation)?;
        }
        for occupancy in unique_occupancies {
            builder.push_unique(occupancy)?;
        }
        builder.finish()
    }

    /// Borrows observations in exact affected-target order.
    #[must_use]
    pub fn observations(&self) -> &[CurrentIndexGenerationObservation] {
        &self.observations
    }
    /// Borrows unique occupancies in exact target order.
    #[must_use]
    pub fn unique_occupancies(&self) -> &[UniqueIndexOccupancy] {
        &self.unique_occupancies
    }

    /// Returns the bounded transient observation charge.
    #[must_use]
    pub const fn semantic_bytes(&self) -> usize {
        self.semantic_bytes
    }
}

const fn affected_epoch_current_fixed_semantic_bytes() -> usize {
    4
}

#[derive(Clone, Eq, PartialEq)]
struct PassedOverSelections(Vec<(EntityTarget, ExpectedEntityState)>);

/// Complete transaction-current values for every requested validation target.
#[derive(Clone, Eq, PartialEq)]
pub struct TransactionCurrentState {
    bindings: Vec<EntityObservation>,
    root_validations: Vec<EntityObservation>,
    cascade_predecessors: Vec<EntityObservation>,
    ranges: Vec<CurrentRangeObservation>,
    hidden: Vec<(EntityObservationPosition, ExpectedEntityState)>,
    held_cascade: Vec<usize>,
    unread_cascade: Vec<usize>,
    passed_over_selection: Option<Box<PassedOverSelections>>,
    semantic_bytes: usize,
}

/// Incremental adapter-facing construction of transaction-current validation data.
///
/// Storage engines charge each complete entity observation before retaining it,
/// preventing a structurally bounded 4,096-target request from first cloning a
/// multi-gigabyte over-limit current-state value.
pub struct TransactionCurrentStateBuilder<'request> {
    request: &'request ValidationReadRequest,
    bindings: Vec<EntityObservation>,
    root_validations: Vec<EntityObservation>,
    cascade_predecessors: Vec<EntityObservation>,
    ranges: Vec<CurrentRangeObservation>,
    hidden: Vec<(EntityObservationPosition, ExpectedEntityState)>,
    passed_over_selection: Vec<(EntityTarget, ExpectedEntityState)>,
    semantic_bytes: usize,
}

impl<'request> TransactionCurrentStateBuilder<'request> {
    /// Starts exact bounded materialization for one validation request.
    #[must_use]
    pub fn new(request: &'request ValidationReadRequest) -> Self {
        Self {
            request,
            bindings: Vec::new(),
            root_validations: Vec::new(),
            cascade_predecessors: Vec::new(),
            ranges: Vec::new(),
            hidden: Vec::new(),
            passed_over_selection: Vec::new(),
            semantic_bytes: transaction_current_fixed_semantic_bytes(),
        }
    }

    /// Retains the next source-binding observation after charging it.
    pub fn push_binding(
        &mut self,
        observation: EntityObservation,
    ) -> Result<(), StorageValueError> {
        let expected = self
            .request
            .binding_targets()
            .get(self.bindings.len())
            .ok_or(StorageValueError::IdentityMismatch)?;
        if observation.target() != expected {
            return Err(StorageValueError::IdentityMismatch);
        }
        let position = EntityObservationPosition::Binding(self.bindings.len());
        let observation = conceal_current(self.request, position, observation, &mut self.hidden);
        self.retain_charge(observation.semantic_bytes()?)?;
        self.bindings.push(observation);
        Ok(())
    }

    /// Retains the next root-validation observation after charging it.
    pub fn push_root_validation(
        &mut self,
        observation: EntityObservation,
    ) -> Result<(), StorageValueError> {
        if self.bindings.len() != self.request.binding_targets().len() {
            return Err(StorageValueError::IdentityMismatch);
        }
        let expected = self
            .request
            .root_validation_targets()
            .get(self.root_validations.len())
            .ok_or(StorageValueError::IdentityMismatch)?;
        if observation.target() != expected {
            return Err(StorageValueError::IdentityMismatch);
        }
        let position = EntityObservationPosition::RootValidation(self.root_validations.len());
        let observation = conceal_current(self.request, position, observation, &mut self.hidden);
        self.retain_charge(observation.semantic_bytes()?)?;
        self.root_validations.push(observation);
        Ok(())
    }

    /// Retains the next transaction-current cascade predecessor.
    pub fn push_cascade_predecessor(
        &mut self,
        observation: EntityObservation,
    ) -> Result<(), StorageValueError> {
        if self.bindings.len() != self.request.binding_targets().len()
            || self.root_validations.len() != self.request.root_validation_targets().len()
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        let expected = self
            .request
            .cascade_targets()
            .get(self.cascade_predecessors.len())
            .ok_or(StorageValueError::IdentityMismatch)?;
        if observation.target() != expected {
            return Err(StorageValueError::IdentityMismatch);
        }
        let index = self.cascade_predecessors.len();
        // An unread predecessor is answered absent without a read; a held
        // one keeps its record for the delete's policy proof but is charged
        // as a missing key (ADR-0424 Amendment 2).
        if self.request.cascade_target_is_unread(index)
            && matches!(observation, EntityObservation::Present(_))
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        let observation = conceal_current(
            self.request,
            EntityObservationPosition::CascadePredecessor(index),
            observation,
            &mut self.hidden,
        );
        if self.request.charges_cascade_predecessor(index) {
            self.retain_charge(observation.semantic_bytes()?)?;
        }
        self.cascade_predecessors.push(observation);
        Ok(())
    }

    /// Retains the next canonical range-epoch observation after charging it.
    pub fn push_range(
        &mut self,
        observation: CurrentRangeObservation,
    ) -> Result<(), StorageValueError> {
        if self.bindings.len() != self.request.binding_targets().len()
            || self.root_validations.len() != self.request.root_validation_targets().len()
            || self.cascade_predecessors.len() != self.request.cascade_targets().len()
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        let expected = self
            .request
            .range_targets()
            .get(self.ranges.len())
            .ok_or(StorageValueError::IdentityMismatch)?;
        if observation.target() != expected {
            return Err(StorageValueError::IdentityMismatch);
        }
        self.retain_charge(observation.semantic_bytes()?)?;
        self.ranges.push(observation);
        Ok(())
    }

    /// Retains the transaction-current presence/version of a passed-over
    /// hidden selection candidate without retaining or charging its fields
    /// (`ADR-0425` decision 4).
    pub fn push_passed_over_selection(
        &mut self,
        target: EntityTarget,
        expected: ExpectedEntityState,
    ) -> Result<(), StorageValueError> {
        let expected_target = self
            .request
            .passed_over_selection_targets()
            .get(self.passed_over_selection.len())
            .ok_or(StorageValueError::IdentityMismatch)?;
        if &target != expected_target {
            return Err(StorageValueError::IdentityMismatch);
        }
        self.passed_over_selection.push((target, expected));
        Ok(())
    }

    /// Finishes only after every validation position was retained.
    pub fn finish(self) -> Result<TransactionCurrentState, StorageValueError> {
        if self.bindings.len() != self.request.binding_targets().len()
            || self.root_validations.len() != self.request.root_validation_targets().len()
            || self.cascade_predecessors.len() != self.request.cascade_targets().len()
            || self.ranges.len() != self.request.range_targets().len()
            || self.passed_over_selection.len()
                != self.request.passed_over_selection_targets().len()
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(TransactionCurrentState {
            bindings: self.bindings,
            root_validations: self.root_validations,
            cascade_predecessors: self.cascade_predecessors,
            ranges: self.ranges,
            hidden: self.hidden,
            held_cascade: self.request.held_cascade.clone(),
            unread_cascade: self.request.unread_cascade.clone(),
            passed_over_selection: (!self.passed_over_selection.is_empty())
                .then(|| Box::new(PassedOverSelections(self.passed_over_selection))),
            semantic_bytes: self.semantic_bytes,
        })
    }

    fn retain_charge(&mut self, observation_bytes: usize) -> Result<(), StorageValueError> {
        let next = self
            .semantic_bytes
            .checked_add(observation_bytes)
            .ok_or(StorageValueError::SizeOverflow)?;
        if next > MAX_READ_SNAPSHOT_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        self.semantic_bytes = next;
        Ok(())
    }
}

impl TransactionCurrentState {
    /// Projects a checked snapshot into its matching transaction-current state
    /// for off-thread index preparation.
    pub fn from_snapshot(snapshot: &ReadSnapshot) -> Result<Self, StorageValueError> {
        let request = snapshot.validation_request();
        let mut builder = TransactionCurrentStateBuilder::new(&request);
        for observation in snapshot.bindings() {
            builder.push_binding(observation.clone())?;
        }
        for observation in snapshot.root_validations() {
            builder.push_root_validation(observation.clone())?;
        }
        for observation in snapshot.cascade_predecessors() {
            builder.push_cascade_predecessor(observation.clone())?;
        }
        for range in snapshot.ranges() {
            builder.push_range(CurrentRangeObservation::new(
                range.target().clone(),
                range.epoch(),
            ))?;
        }
        for target in request.passed_over_selection_targets() {
            let expected = snapshot
                .read_dependencies()
                .entity_expectation(target)
                .ok_or(StorageValueError::IdentityMismatch)?;
            builder.push_passed_over_selection(target.clone(), expected)?;
        }
        let mut state = builder.finish()?;
        for (position, expected) in &mut state.hidden {
            if let Some(target) = match *position {
                EntityObservationPosition::Binding(index) => state.bindings.get(index),
                EntityObservationPosition::RootValidation(index) => {
                    state.root_validations.get(index)
                }
                EntityObservationPosition::CascadePredecessor(index) => {
                    state.cascade_predecessors.get(index)
                }
            }
            .map(EntityObservation::target)
                && let Some(retained) = snapshot.read_dependencies().entity_expectation(target)
            {
                *expected = retained;
            }
        }
        Ok(state)
    }

    /// Validates exact positional coverage of one validation request.
    pub fn new(
        request: &ValidationReadRequest,
        bindings: Vec<EntityObservation>,
        root_validations: Vec<EntityObservation>,
        ranges: Vec<CurrentRangeObservation>,
    ) -> Result<Self, StorageValueError> {
        Self::new_with_cascade(request, bindings, root_validations, Vec::new(), ranges)
    }

    /// Validates exact positional coverage including cascade predecessors.
    pub fn new_with_cascade(
        request: &ValidationReadRequest,
        bindings: Vec<EntityObservation>,
        root_validations: Vec<EntityObservation>,
        cascade_predecessors: Vec<EntityObservation>,
        ranges: Vec<CurrentRangeObservation>,
    ) -> Result<Self, StorageValueError> {
        validate_entity_positions(request.binding_targets(), &bindings)?;
        validate_entity_positions(request.root_validation_targets(), &root_validations)?;
        validate_entity_positions(request.cascade_targets(), &cascade_predecessors)?;
        if request.range_targets().len() != ranges.len()
            || request
                .range_targets()
                .iter()
                .zip(&ranges)
                .any(|(target, observation)| target != observation.target())
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        let mut hidden = Vec::new();
        let bindings = bindings
            .into_iter()
            .enumerate()
            .map(|(index, observation)| {
                conceal_current(
                    request,
                    EntityObservationPosition::Binding(index),
                    observation,
                    &mut hidden,
                )
            })
            .collect::<Vec<_>>();
        let root_validations = root_validations
            .into_iter()
            .enumerate()
            .map(|(index, observation)| {
                conceal_current(
                    request,
                    EntityObservationPosition::RootValidation(index),
                    observation,
                    &mut hidden,
                )
            })
            .collect::<Vec<_>>();
        let cascade_predecessors = cascade_predecessors
            .into_iter()
            .enumerate()
            .map(|(index, observation)| {
                conceal_current(
                    request,
                    EntityObservationPosition::CascadePredecessor(index),
                    observation,
                    &mut hidden,
                )
            })
            .collect::<Vec<_>>();
        if request.unread_cascade.iter().any(|index| {
            cascade_predecessors
                .get(*index)
                .is_none_or(|observation| matches!(observation, EntityObservation::Present(_)))
        }) {
            return Err(StorageValueError::IdentityMismatch);
        }
        let charged_cascade = (0..cascade_predecessors.len())
            .map(|index| request.charges_cascade_predecessor(index))
            .collect::<Vec<_>>();
        let semantic_bytes = transaction_current_semantic_bytes(
            &charged_cascade,
            &bindings,
            &root_validations,
            &cascade_predecessors,
            &ranges,
        )?;
        if !request.passed_over_selection_targets.is_empty() {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(Self {
            bindings,
            root_validations,
            cascade_predecessors,
            ranges,
            hidden,
            held_cascade: request.held_cascade.clone(),
            unread_cascade: request.unread_cascade.clone(),
            passed_over_selection: None,
            semantic_bytes,
        })
    }

    /// Borrows transaction-current binding observations.
    #[must_use]
    pub fn bindings(&self) -> &[EntityObservation] {
        &self.bindings
    }

    /// Borrows transaction-current root observations.
    #[must_use]
    pub fn root_validations(&self) -> &[EntityObservation] {
        &self.root_validations
    }

    /// Borrows transaction-current cascade predecessors.
    #[must_use]
    pub fn cascade_predecessors(&self) -> &[EntityObservation] {
        &self.cascade_predecessors
    }

    /// Whether the cascade predecessor at `index` is withheld from this
    /// state: released to its version by a cut-off, or never read (ADR-0424
    /// Amendment 2). Its binding answers its cascade refusal, so it has no
    /// delete record.
    #[must_use]
    pub fn cascade_predecessor_is_withheld(&self, index: usize) -> bool {
        self.unread_cascade.binary_search(&index).is_ok()
            || self.hidden.iter().any(|(position, _)| {
                *position == EntityObservationPosition::CascadePredecessor(index)
            })
    }

    /// Borrows transaction-current range epochs.
    #[must_use]
    pub fn ranges(&self) -> &[CurrentRangeObservation] {
        &self.ranges
    }

    /// Returns checked bytes owned by this transaction-current materialization.
    #[must_use]
    pub const fn semantic_bytes(&self) -> usize {
        self.semantic_bytes
    }

    /// The dependencies this transaction-current state proves, comparable
    /// with [`ReadSnapshot::read_dependencies`]. A hidden row contributes its
    /// current version although its observation answers absent.
    pub fn read_dependencies(&self) -> Result<ReadDependencies, StorageValueError> {
        let cascades =
            (0..self.cascade_predecessors.len()).map(EntityObservationPosition::CascadePredecessor);
        ReadDependencies::new_bounded(
            self.binding_and_root_positions()
                .chain(cascades)
                .filter_map(|position| self.entity_dependency(position))
                .chain(
                    self.passed_over_selection
                        .iter()
                        .flat_map(|items| items.0.iter())
                        .map(|(target, expected)| ReadDependency::EntityObservation {
                            target: target.clone(),
                            expected: *expected,
                        }),
                )
                .chain(
                    self.ranges
                        .iter()
                        .map(|range| ReadDependency::IndexRangeEpoch {
                            target: range.target().clone(),
                            expected: range.epoch(),
                        }),
                ),
            MAX_READ_DEPENDENCIES
                + self
                    .passed_over_selection
                    .as_ref()
                    .map_or(0, |items| items.0.len()),
        )
    }

    /// Every binding and root-validation position, in dense order.
    pub fn binding_and_root_positions(&self) -> impl Iterator<Item = EntityObservationPosition> {
        (0..self.bindings.len())
            .map(EntityObservationPosition::Binding)
            .chain((0..self.root_validations.len()).map(EntityObservationPosition::RootValidation))
    }

    /// The dependency the observation at `position` proves; a hidden row's is
    /// its current version.
    #[must_use]
    pub fn entity_dependency(&self, position: EntityObservationPosition) -> Option<ReadDependency> {
        if let EntityObservationPosition::CascadePredecessor(index) = position
            && self.unread_cascade.binary_search(&index).is_ok()
        {
            return None;
        }
        let observation = match position {
            EntityObservationPosition::Binding(index) => self.bindings.get(index),
            EntityObservationPosition::RootValidation(index) => self.root_validations.get(index),
            EntityObservationPosition::CascadePredecessor(index) => {
                self.cascade_predecessors.get(index)
            }
        }?;
        Some(
            match self
                .hidden
                .binary_search_by_key(&position, |(hidden, _)| *hidden)
            {
                Ok(index) => ReadDependency::EntityObservation {
                    target: observation.target().clone(),
                    expected: self.hidden[index].1,
                },
                Err(_) => ReadDependency::from_entity(observation),
            },
        )
    }

    /// Transforms present current records while preserving validation structure.
    ///
    /// Present bindings are visited in dense binding order, followed by present
    /// root validations in dense root-validation order. Absences and range
    /// epochs are retained unchanged. A replacement may change only fields;
    /// target, entity version, writer, and schema binding must remain exact.
    /// The aggregate current-state byte bound is checked again before returning.
    pub fn try_map_present_records<E, F>(self, mut mapper: F) -> Result<Self, E>
    where
        E: From<StorageValueError>,
        F: FnMut(
            EntityObservationPosition,
            StoredEntityRecordV1,
        ) -> Result<StoredEntityRecordV1, E>,
    {
        let Self {
            bindings,
            root_validations,
            cascade_predecessors,
            ranges,
            hidden,
            held_cascade,
            unread_cascade,
            passed_over_selection,
            semantic_bytes: _,
        } = self;
        let bindings = try_map_present_observations(
            bindings,
            EntityObservationPosition::Binding,
            &mut mapper,
        )?;
        let root_validations = try_map_present_observations(
            root_validations,
            EntityObservationPosition::RootValidation,
            &mut mapper,
        )?;
        let cascade_predecessors = try_map_present_observations(
            cascade_predecessors,
            EntityObservationPosition::CascadePredecessor,
            &mut mapper,
        )?;
        let charged_cascade = (0..cascade_predecessors.len())
            .map(|index| {
                held_cascade.binary_search(&index).is_err()
                    && unread_cascade.binary_search(&index).is_err()
                    && !hidden.iter().any(|(position, _)| {
                        *position == EntityObservationPosition::CascadePredecessor(index)
                    })
            })
            .collect::<Vec<_>>();
        let semantic_bytes = transaction_current_semantic_bytes(
            &charged_cascade,
            &bindings,
            &root_validations,
            &cascade_predecessors,
            &ranges,
        )
        .map_err(E::from)?;
        Ok(Self {
            bindings,
            root_validations,
            cascade_predecessors,
            ranges,
            hidden,
            held_cascade,
            unread_cascade,
            passed_over_selection,
            semantic_bytes,
        })
    }
}

/// Answers a present row the validation request names as hidden as absent,
/// keeping only its version (ADR-0424 Amendment 1).
fn conceal_current(
    request: &ValidationReadRequest,
    position: EntityObservationPosition,
    observation: EntityObservation,
    hidden: &mut Vec<(EntityObservationPosition, ExpectedEntityState)>,
) -> EntityObservation {
    match observation {
        EntityObservation::Present(record) if request.hidden.binary_search(&position).is_ok() => {
            hidden.push((
                position,
                ExpectedEntityState::Present(record.entity_version()),
            ));
            EntityObservation::Absent(record.target().clone())
        }
        observation => observation,
    }
}

fn try_map_present_observations<E, F>(
    observations: Vec<EntityObservation>,
    position: fn(usize) -> EntityObservationPosition,
    mapper: &mut F,
) -> Result<Vec<EntityObservation>, E>
where
    E: From<StorageValueError>,
    F: FnMut(EntityObservationPosition, StoredEntityRecordV1) -> Result<StoredEntityRecordV1, E>,
{
    observations
        .into_iter()
        .enumerate()
        .map(|(index, observation)| match observation {
            EntityObservation::Absent(target) => Ok(EntityObservation::Absent(target)),
            EntityObservation::Present(record) => {
                let target = record.target().clone();
                let entity_version = record.entity_version();
                let written_by_contract = record.written_by_contract();
                let schema_binding = record.schema_binding().clone();
                let replacement = mapper(position(index), record)?;
                if replacement.target() != &target
                    || replacement.entity_version() != entity_version
                    || replacement.written_by_contract() != written_by_contract
                    || replacement.schema_binding() != &schema_binding
                {
                    return Err(E::from(StorageValueError::IdentityMismatch));
                }
                Ok(EntityObservation::Present(replacement))
            }
        })
        .collect()
}

fn transaction_current_semantic_bytes(
    charged_cascade: &[bool],
    bindings: &[EntityObservation],
    root_validations: &[EntityObservation],
    cascade_predecessors: &[EntityObservation],
    ranges: &[CurrentRangeObservation],
) -> Result<usize, StorageValueError> {
    let entity_bytes = bindings.iter().chain(root_validations).try_fold(
        transaction_current_fixed_semantic_bytes(),
        |total, observation| {
            total
                .checked_add(observation.semantic_bytes()?)
                .ok_or(StorageValueError::SizeOverflow)
        },
    )?;
    let entity_bytes = cascade_predecessors.iter().enumerate().try_fold(
        entity_bytes,
        |total, (index, observation)| {
            let bytes = if charged_cascade.get(index).copied().unwrap_or(true) {
                observation.semantic_bytes()?
            } else {
                0
            };
            total
                .checked_add(bytes)
                .ok_or(StorageValueError::SizeOverflow)
        },
    )?;
    let total = ranges.iter().try_fold(entity_bytes, |total, range| {
        total
            .checked_add(range.semantic_bytes()?)
            .ok_or(StorageValueError::SizeOverflow)
    })?;
    if total > MAX_READ_SNAPSHOT_BYTES {
        return Err(StorageValueError::LimitExceeded);
    }
    Ok(total)
}

const fn transaction_current_fixed_semantic_bytes() -> usize {
    4 + 4 + 4 + 4
}

/// Narrow synchronous command snapshot reader.
pub trait SnapshotReader {
    /// Materializes a complete owned snapshot and closes its engine read view.
    fn read_snapshot(&self, request: SnapshotRequest) -> Result<ReadSnapshot, StorageError>;

    /// Materializes a bounded FIFO group of independent command snapshots.
    ///
    /// Backends may share one immutable engine read view across the group. The
    /// default retains scalar semantics for conformance implementations.
    fn read_snapshot_group(
        &self,
        requests: Vec<SnapshotRequest>,
    ) -> Result<Vec<ReadSnapshot>, StorageError> {
        if requests.is_empty() || requests.len() > crate::MAX_GROUPED_WRITE_TRANSITIONS {
            return Err(StorageError::new(StorageErrorKind::LimitExceeded, None));
        }
        requests
            .into_iter()
            .map(|request| self.read_snapshot(request))
            .collect()
    }

    /// Materializes a bounded FIFO group of command snapshots, deciding each
    /// present binding and root-validation row of a request that carries a
    /// decider inside the engine read view that read it (ADR-0424
    /// Amendment 1).
    ///
    /// A row the decider hides is retained through
    /// [`ReadSnapshotBuilder::push_hidden_binding`] or
    /// [`ReadSnapshotBuilder::push_hidden_root_validation`], and a range the
    /// decider does not read is answered empty with its real epoch. The
    /// evidence the decider asks for is read in the same view. A backend that
    /// cannot decide inside one read view refuses; the default refuses any
    /// request that carries a decider.
    fn read_decided_snapshot_group(
        &self,
        requests: Vec<(SnapshotRequest, Option<&mut dyn SnapshotObservationDecider>)>,
    ) -> Result<Vec<ReadSnapshot>, StorageError> {
        if requests
            .iter()
            .any(|(_, decider)| decider.as_ref().is_some_and(|d| d.enforces_row_policy()))
        {
            return Err(StorageError::new(
                StorageErrorKind::InvariantViolation,
                None,
            ));
        }
        self.read_snapshot_group(requests.into_iter().map(|(request, _)| request).collect())
    }
}

/// Whether the read view answers one present row as itself or as a missing
/// key.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotRowVisibility {
    /// The row is retained and charged as read.
    Visible,
    /// The row is answered and charged as a missing key; its version is
    /// retained as a dependency outside the charge.
    Hidden,
}

/// Reads the stored capability record and exact row-policy relationship
/// evidence for one closed request inside the decider's read view.
pub trait SnapshotPolicyEvidence {
    /// Reads the evidence for `request` in the read view being decided.
    ///
    /// # Errors
    ///
    /// Returns the storage error of the read.
    fn read_policy_evidence(
        &mut self,
        request: &crate::TransactionCurrentPolicyRequestV1,
    ) -> Result<crate::TransactionCurrentPolicyStateV1, StorageError>;
}

/// Decides, inside the read view that reads a command snapshot, which present
/// rows the caller's row policy hides (ADR-0424 Amendment 1).
///
/// It sees only each row and the closed policy evidence it asks for, and
/// returns only a visibility: it can neither write storage nor choose what
/// is read, so it is not a transaction callback.
pub trait SnapshotObservationDecider {
    /// Whether this decider enforces row-policy authority on the read view.
    ///
    /// Defaults to `true` (fail-closed) so a storage reader that cannot
    /// execute a decider refuses protected reads. An unprotected command view
    /// overrides this to `false`.
    fn enforces_row_policy(&self) -> bool {
        true
    }

    /// Starts one read of exactly `request` (after any indexed-selection
    /// resolution), before any row is read or decided. A decider that proves
    /// the stored capability reads it here, in the same view, so no later
    /// read failure answers before that proof.
    ///
    /// # Errors
    ///
    /// Returns an error when the request does not match the caller's plan.
    fn begin(
        &mut self,
        request: &SnapshotRequest,
        evidence: &mut dyn SnapshotPolicyEvidence,
    ) -> Result<(), StorageError>;

    /// Decides one present binding or root-validation row, in request order.
    ///
    /// # Errors
    ///
    /// Returns an error when the row or its evidence cannot be decided; the
    /// read then fails without retaining a snapshot.
    fn decide(
        &mut self,
        position: EntityObservationPosition,
        record: &StoredEntityRecordV1,
        evidence: &mut dyn SnapshotPolicyEvidence,
    ) -> Result<SnapshotRowVisibility, StorageError>;

    /// Decides one present cascade predecessor at `index` of the request's
    /// cascade targets, in target order (ADR-0424 Amendment 2). The default
    /// shows every predecessor and cuts off no binding.
    ///
    /// # Errors
    ///
    /// Returns an error when the row or its evidence cannot be decided; the
    /// read then fails without retaining a snapshot.
    fn decide_cascade(
        &mut self,
        index: usize,
        record: &StoredEntityRecordV1,
        evidence: &mut dyn SnapshotPolicyEvidence,
    ) -> Result<SnapshotCascadeDecision, StorageError> {
        let _ = (index, record, evidence);
        Ok(SnapshotCascadeDecision::visible())
    }

    /// Whether the entries of one range are read; `false` answers the range
    /// empty with its real epoch, as for a missing key's delete check.
    fn reads_range_entries(&self, target: &IndexRangeTarget) -> bool;

    /// Whether this decider filters indexed selection candidates by row policy (`ADR-0425`).
    fn filters_indexed_selection(&self) -> bool {
        false
    }

    /// Decides one candidate encountered during an indexed selection walk (`ADR-0425`).
    ///
    /// # Errors
    ///
    /// Returns an error when the candidate or its policy evidence cannot be decided.
    fn decide_selection_candidate(
        &mut self,
        record: &StoredEntityRecordV1,
        retain_passed_over: bool,
        evidence: &mut dyn SnapshotPolicyEvidence,
    ) -> Result<SnapshotRowVisibility, StorageError> {
        let _ = (record, retain_passed_over, evidence);
        Ok(SnapshotRowVisibility::Visible)
    }

    /// Discards retained passed-over hidden candidate decisions once a
    /// non-empty `mutate any` selects an admitted candidate (`ADR-0425` decision 4).
    fn discard_passed_over_selection_candidates(&mut self) {}

    /// Hidden candidates still available to selection in this request.
    fn remaining_selection_hidden_work(&self) -> usize {
        MAX_SELECTION_POLICY_INSPECTIONS_V1
    }

    /// Charges the hidden candidates evaluated in this scan.
    fn charge_selection_hidden_work(&mut self, _count: usize) {}

    /// Reuses a complete empty selection decision from the same immutable view.
    fn reuse_empty_selection(
        &mut self,
        _target: &IndexRangeTarget,
        _epoch: IndexEpochPosition,
        _observed_through: Option<CommitSequence>,
    ) -> Option<Vec<(EntityTarget, EntityVersion)>> {
        None
    }

    /// Finishes the read inside the same view, after every row was decided.
    ///
    /// # Errors
    ///
    /// Returns an error when the decisions cannot be completed.
    fn finish(&mut self, evidence: &mut dyn SnapshotPolicyEvidence) -> Result<(), StorageError>;
}

fn validate_entity_positions(
    expected: &[EntityTarget],
    observed: &[EntityObservation],
) -> Result<(), StorageValueError> {
    if expected.len() != observed.len()
        || expected
            .iter()
            .zip(observed)
            .any(|(target, observation)| target != observation.target())
    {
        return Err(StorageValueError::IdentityMismatch);
    }
    Ok(())
}

fn semantic_request_bytes(
    plan: &ExecutablePlanRef,
    binding_targets: &[EntityTarget],
    root_validation_targets: &[EntityTarget],
    cascade_targets: &[EntityTarget],
    range_targets: &[IndexRangeTarget],
) -> Result<usize, StorageValueError> {
    let initial = plan
        .semantic_bytes()
        .and_then(|value| value.checked_add(4 + 4 + 4 + 4))
        .ok_or(StorageValueError::SizeOverflow)?;
    let entities = binding_targets
        .iter()
        .chain(root_validation_targets)
        .chain(cascade_targets)
        .try_fold(initial, |total, target| {
            total
                .checked_add(target.semantic_bytes()?)
                .ok_or(StorageValueError::SizeOverflow)
        })?;
    range_targets.iter().try_fold(entities, |total, target| {
        total
            .checked_add(target.semantic_bytes()?)
            .ok_or(StorageValueError::SizeOverflow)
    })
}

macro_rules! redacted_debug {
    ($($type:ty),+ $(,)?) => {
        $(
            impl fmt::Debug for $type {
                fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                    formatter.write_str(concat!(stringify!($type), "([REDACTED])"))
                }
            }
        )+
    };
}

redacted_debug!(
    IndexRangeTarget,
    EntityObservation,
    IndexRangeEntry,
    IndexRangeObservation,
    ReadDependency,
    ReadDependencies,
    SnapshotRequest,
    ReadSnapshot,
    ValidationReadRequest,
    CurrentRangeObservation,
    AffectedEpochCurrentState,
    TransactionCurrentState,
);

#[cfg(test)]
mod builder_tests {
    use riffdb_types::{
        AggregateTypeId, CanonicalRecord, CanonicalValue, CommandId, ContractBundleHash,
        ContractLineage, ContractVersion, EntityKeyBuilder, EntityTypeId, EntityVersion, FieldId,
        IndexEntryKeyBuilder, IndexId, PartitionKeyBuilder, PlanHash,
    };

    use super::*;
    use crate::DurableKeySchemaBindingV1;

    const BULK_BYTES: usize = 900_000;

    fn plan() -> ExecutablePlanRef {
        ExecutablePlanRef::new(
            ContractLineage::new("snapshot-builder").expect("lineage"),
            ContractVersion::new(1).expect("contract version"),
            ContractBundleHash::from_bytes([0x21; 32]),
            CommandId::first(),
            PlanHash::from_bytes([0x22; 32]),
        )
    }

    fn target(value: u64) -> EntityTarget {
        let entity_type = EntityTypeId::first();
        let mut key = EntityKeyBuilder::new(entity_type);
        key.push_u64(value).expect("entity key component");
        EntityTarget::new(entity_type, key.finish().expect("entity key")).expect("entity target")
    }

    fn record(payload_bytes: usize) -> CanonicalRecord {
        CanonicalRecord::new(vec![(
            FieldId::first(),
            CanonicalValue::bytes(vec![0xa5; payload_bytes]).expect("bounded bytes"),
        )])
        .expect("canonical record")
    }

    fn stored(
        plan: &ExecutablePlanRef,
        target: EntityTarget,
        payload: usize,
    ) -> StoredEntityRecordV1 {
        StoredEntityRecordV1::new(
            target,
            EntityVersion::first(),
            plan.contract_version(),
            DurableKeySchemaBindingV1::from_plan(plan),
            record(payload),
        )
        .expect("stored entity")
    }

    fn present(
        plan: &ExecutablePlanRef,
        target: EntityTarget,
        payload: usize,
    ) -> EntityObservation {
        EntityObservation::Present(stored(plan, target, payload))
    }

    fn with_fields(source: StoredEntityRecordV1, fields: CanonicalRecord) -> StoredEntityRecordV1 {
        StoredEntityRecordV1::new(
            source.target().clone(),
            source.entity_version(),
            source.written_by_contract(),
            source.schema_binding().clone(),
            fields,
        )
        .expect("replacement fields")
    }

    fn range_target(index: IndexId) -> IndexRangeTarget {
        IndexRangeTarget::new(
            generation_target(index).partition_key().clone(),
            IndexRangePrefixBuilder::new(index).finish(),
        )
    }

    fn generation_target(index: IndexId) -> PartitionIndexTarget {
        PartitionIndexTarget::new(
            PartitionKeyBuilder::new(AggregateTypeId::first())
                .finish()
                .expect("partition key"),
            index,
        )
    }

    fn affected_targets_for_state_bytes(total: usize) -> AffectedIndexEpochTargets {
        let target_count = crate::MAX_AFFECTED_INDEX_EPOCH_TARGETS;
        let desired_prefix_bytes = total
            .checked_sub(affected_epoch_current_fixed_semantic_bytes() + target_count * 9)
            .expect("requested state total covers fixed observation bytes");
        let mut reduction = target_count * MAX_KEY_BYTES - desired_prefix_bytes;
        let mut targets = Vec::with_capacity(target_count);
        for ordinal in 1..=target_count {
            let reduction_for_target = reduction.min(MAX_KEY_BYTES - 6);
            let prefix_bytes = MAX_KEY_BYTES - reduction_for_target;
            reduction -= reduction_for_target;

            let index = IndexId::new(u32::try_from(ordinal).expect("bounded index ordinal"))
                .expect("nonzero index ID");
            let mut partition = PartitionKeyBuilder::new(AggregateTypeId::first());
            if prefix_bytes > 6 {
                let payload_bytes = prefix_bytes
                    .checked_sub(10)
                    .expect("partial reduction leaves one complete byte component");
                partition
                    .push_bytes(&vec![0xa5; payload_bytes])
                    .expect("bounded partition payload");
            }
            targets.push(PartitionIndexTarget::new(
                partition.finish().expect("partition key"),
                index,
            ));
        }
        assert_eq!(reduction, 0);
        AffectedIndexEpochTargets::new(targets).expect("bounded affected target set")
    }

    #[test]
    fn affected_epoch_semantic_framing_matches_the_checked_plan_estimator() {
        let index = IndexId::first();
        let whole = generation_target(index);
        assert_eq!(whole.semantic_bytes(), Ok(14));

        let expected =
            AffectedIndexEpochTargets::new(vec![whole.clone()]).expect("one whole-index target");
        let current = AffectedEpochCurrentState::new(
            &expected,
            vec![CurrentIndexGenerationObservation::new(
                whole,
                IndexEpochPosition::Value(IndexEpoch::first()),
            )],
        )
        .expect("one current epoch");
        assert_eq!(current.semantic_bytes(), 4 + 14 + 9);

        let mut component_prefix = IndexRangePrefixBuilder::new(index);
        component_prefix
            .push_u64(u64::MAX)
            .expect("fixed-width component");
        assert_eq!(
            IndexRangeTarget::new(
                generation_target(index).partition_key().clone(),
                component_prefix.finish(),
            )
            .semantic_bytes(),
            Ok(14 + 8 + 14)
        );
    }

    #[test]
    fn cascade_request_preserves_graph_order_and_canonicalizes_bounded_ranges() {
        let plan = plan();
        let first_child = target(1);
        let second_child = target(2);
        let first_range = range_target(IndexId::new(1).expect("first index"));
        let second_range = range_target(IndexId::new(2).expect("second index"));

        let request = SnapshotRequest::new_with_cascade(
            plan.clone(),
            Vec::new(),
            Vec::new(),
            vec![second_child.clone(), first_child.clone()],
            vec![(second_range.clone(), 3), (first_range.clone(), 2)],
        )
        .expect("bounded cascade request");

        assert_eq!(
            request.cascade_targets(),
            &[second_child.clone(), first_child.clone()]
        );
        assert_eq!(
            request.range_targets(),
            &[first_range.clone(), second_range.clone()]
        );
        assert_eq!(request.range_entry_limit(0), Some(2));
        assert_eq!(request.range_entry_limit(1), Some(3));

        assert_eq!(
            SnapshotRequest::new_with_cascade(
                plan.clone(),
                Vec::new(),
                Vec::new(),
                vec![first_child.clone(), first_child],
                Vec::new(),
            ),
            Err(StorageValueError::Duplicate)
        );
        assert_eq!(
            SnapshotRequest::new_with_cascade(
                plan.clone(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                vec![(first_range.clone(), 0)],
            ),
            Err(StorageValueError::LimitExceeded)
        );
        assert_eq!(
            SnapshotRequest::new_with_cascade(
                plan.clone(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                vec![(first_range.clone(), 1), (first_range, 2)],
            ),
            Err(StorageValueError::Duplicate)
        );
        assert_eq!(
            SnapshotRequest::new_with_cascade(
                plan,
                Vec::new(),
                Vec::new(),
                Vec::new(),
                vec![(
                    second_range,
                    u16::try_from(MAX_SCAN_PAGE_ENTRIES + 1).expect("limit fits u16"),
                )],
            ),
            Err(StorageValueError::LimitExceeded)
        );
    }

    #[test]
    fn cascade_range_builder_rejects_maximum_plus_two_before_retention() {
        let plan = plan();
        let index = IndexId::first();
        let range = range_target(index);
        let request = SnapshotRequest::new_with_cascade(
            plan,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![(range.clone(), 2)],
        )
        .expect("maximum plus one request");
        let mut snapshot = ReadSnapshotBuilder::new(&request, None).expect("snapshot builder");
        let mut bounded = snapshot
            .begin_range(range, IndexEpochPosition::BeforeFirst)
            .expect("range builder");

        bounded
            .push_entry(range_entry(index, 1, 0))
            .expect("first entry");
        bounded
            .push_entry(range_entry(index, 2, 0))
            .expect("maximum plus one entry");
        assert_eq!(
            bounded.push_entry(range_entry(index, 3, 0)),
            Err(StorageValueError::LimitExceeded)
        );
        assert_eq!(bounded.entries.len(), 2);
    }

    #[test]
    fn cascade_discovery_entries_are_charged_outside_the_read_state() {
        let plan = plan();
        let index = IndexId::first();
        let range = range_target(index);
        let build = |entries: u64, discovery: bool| {
            let mut request = SnapshotRequest::new_with_cascade(
                plan.clone(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                vec![(range.clone(), 17)],
            )
            .expect("cascade discovery request");
            if discovery {
                request = request
                    .with_cascade_discovery_ranges(&[(range.clone(), 16)])
                    .expect("discovery range");
            }
            let mut snapshot = ReadSnapshotBuilder::new(&request, None).expect("builder");
            let mut bounded = snapshot
                .begin_range(range.clone(), IndexEpochPosition::BeforeFirst)
                .expect("range builder");
            let entries = (1..=entries)
                .map(|order| range_entry(index, order, 64))
                .collect::<Vec<_>>();
            for entry in entries.clone() {
                bounded.push_entry(entry).expect("entry");
            }
            bounded.finish().expect("range");
            let built = snapshot.finish().expect("snapshot");
            let validated = ReadSnapshot::new_with_cascade(
                &request,
                None,
                Vec::new(),
                Vec::new(),
                Vec::new(),
                vec![
                    IndexRangeObservation::new(
                        range.clone(),
                        IndexEpochPosition::BeforeFirst,
                        entries,
                    )
                    .expect("range observation"),
                ],
            )
            .expect("validated snapshot");
            assert_eq!(built.semantic_bytes(), validated.semantic_bytes());
            built.semantic_bytes()
        };
        assert_eq!(build(0, true), build(12, true));
        assert_eq!(build(0, true), build(0, false));
        assert!(build(1, false) > build(0, false));
        let request = SnapshotRequest::new_with_cascade(
            plan.clone(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![(range.clone(), 17)],
        )
        .expect("request");
        assert_eq!(
            request
                .clone()
                .with_cascade_discovery_ranges(&[(
                    range_target(IndexId::new(9).expect("index")),
                    16
                )])
                .err(),
            Some(StorageValueError::IdentityMismatch),
            "only the request's own ranges are discovery"
        );
    }

    fn range_entry(index: IndexId, order: u64, payload: usize) -> IndexRangeEntry {
        let mut key = IndexEntryKeyBuilder::new(index);
        key.push_u64(order).expect("index component");
        IndexRangeEntry::new(
            index,
            key.finish(target(order).key().clone())
                .expect("index entry key"),
            record(payload),
        )
        .expect("range entry")
    }

    fn push_snapshot_bulk(
        builder: &mut ReadSnapshotBuilder<'_>,
        plan: &ExecutablePlanRef,
        targets: &[EntityTarget],
    ) {
        for target in &targets[..18] {
            builder
                .push_binding(present(plan, target.clone(), BULK_BYTES))
                .expect("bulk observation fits");
        }
    }

    fn push_current_bulk(
        builder: &mut TransactionCurrentStateBuilder<'_>,
        plan: &ExecutablePlanRef,
        targets: &[EntityTarget],
    ) {
        for target in &targets[..18] {
            builder
                .push_binding(present(plan, target.clone(), BULK_BYTES))
                .expect("bulk current observation fits");
        }
    }

    #[test]
    fn snapshot_builder_accepts_exact_aggregate_bound_and_rejects_one_over_before_retention() {
        let plan = plan();
        let targets = (1..=19).map(target).collect::<Vec<_>>();
        let request = SnapshotRequest::new(plan.clone(), targets.clone(), Vec::new(), Vec::new())
            .expect("snapshot request");

        let mut exact = ReadSnapshotBuilder::new(&request, None).expect("snapshot builder");
        push_snapshot_bulk(&mut exact, &plan, &targets);
        let baseline = present(&plan, targets[18].clone(), 0);
        let dependency = ReadDependency::from_entity(&baseline);
        let baseline_addition = baseline
            .semantic_bytes()
            .expect("baseline observation bytes")
            .checked_add(
                dependency
                    .semantic_bytes()
                    .expect("baseline dependency bytes"),
            )
            .expect("baseline semantic bytes");
        let remaining = MAX_READ_SNAPSHOT_BYTES - exact.semantic_bytes;
        let final_payload = remaining
            .checked_sub(baseline_addition)
            .expect("bulk leaves room for one bounded payload");
        let final_observation = present(&plan, targets[18].clone(), final_payload);
        exact
            .push_binding(final_observation)
            .expect("exact snapshot bound");
        assert_eq!(exact.semantic_bytes, MAX_READ_SNAPSHOT_BYTES);
        let exact = exact.finish().expect("complete exact snapshot");
        assert_eq!(exact.semantic_bytes(), MAX_READ_SNAPSHOT_BYTES);
        assert_eq!(
            exact.try_map_present_records::<StorageValueError, _>(|position, source| {
                Ok(match position {
                    EntityObservationPosition::Binding(18) => {
                        with_fields(source, record(final_payload + 1))
                    }
                    EntityObservationPosition::Binding(_)
                    | EntityObservationPosition::RootValidation(_)
                    | EntityObservationPosition::CascadePredecessor(_) => source,
                })
            }),
            Err(StorageValueError::LimitExceeded)
        );

        let mut over = ReadSnapshotBuilder::new(&request, None).expect("snapshot builder");
        push_snapshot_bulk(&mut over, &plan, &targets);
        let retained = over.bindings.len();
        assert_eq!(
            over.push_binding(present(&plan, targets[18].clone(), final_payload + 1,)),
            Err(StorageValueError::LimitExceeded)
        );
        assert_eq!(over.bindings.len(), retained);
    }

    #[test]
    fn range_builder_accepts_exact_page_bound_rejects_one_over_and_drop_is_retryable() {
        let plan = plan();
        let index = IndexId::first();
        let range = range_target(index);
        let request = SnapshotRequest::new(plan, Vec::new(), Vec::new(), vec![range.clone()])
            .expect("range request");

        let mut exact = ReadSnapshotBuilder::new(&request, None).expect("snapshot builder");
        let mut exact_range = exact
            .begin_range(range.clone(), IndexEpochPosition::BeforeFirst)
            .expect("range builder");
        for order in 1..=4 {
            exact_range
                .push_entry(range_entry(index, order, BULK_BYTES))
                .expect("bulk range entry fits");
        }
        let baseline = range_entry(index, 5, 0);
        let remaining = MAX_SCAN_PAGE_BYTES - exact_range.entry_semantic_bytes;
        let final_payload = remaining
            .checked_sub(baseline.semantic_bytes().expect("baseline bytes"))
            .expect("bulk leaves bounded range space");
        exact_range
            .push_entry(range_entry(index, 5, final_payload))
            .expect("exact range bound");
        assert_eq!(exact_range.entry_semantic_bytes, MAX_SCAN_PAGE_BYTES);
        exact_range.finish().expect("retain exact range");
        assert!(exact.finish().is_ok());

        let mut over = ReadSnapshotBuilder::new(&request, None).expect("snapshot builder");
        let parent_bytes = over.semantic_bytes;
        {
            let mut failed = over
                .begin_range(range.clone(), IndexEpochPosition::BeforeFirst)
                .expect("first range attempt");
            for order in 1..=4 {
                failed
                    .push_entry(range_entry(index, order, BULK_BYTES))
                    .expect("bulk range entry fits");
            }
            let retained = failed.entries.len();
            assert_eq!(
                failed.push_entry(range_entry(index, 5, final_payload + 1)),
                Err(StorageValueError::LimitExceeded)
            );
            assert_eq!(failed.entries.len(), retained);
        }
        assert_eq!(over.semantic_bytes, parent_bytes);
        assert!(over.dependencies.is_empty());
        over.begin_range(range, IndexEpochPosition::BeforeFirst)
            .expect("retry range")
            .finish()
            .expect("retain retry");
        assert!(over.finish().is_ok());
    }

    #[test]
    fn mixed_builder_matches_constructor_and_canonicalizes_equal_dependencies() {
        let plan = plan();
        let entity = target(1);
        let index = IndexId::first();
        let range = range_target(index);
        let request = SnapshotRequest::new(
            plan,
            vec![entity.clone()],
            vec![entity.clone()],
            vec![range.clone()],
        )
        .expect("mixed request");
        let absent = EntityObservation::Absent(entity);
        let entry = range_entry(index, 1, 16);
        let range_observation = IndexRangeObservation::new(
            range.clone(),
            IndexEpochPosition::BeforeFirst,
            vec![entry.clone()],
        )
        .expect("range observation");
        let direct = ReadSnapshot::new(
            &request,
            None,
            vec![absent.clone()],
            vec![absent.clone()],
            vec![range_observation],
        )
        .expect("direct snapshot");

        let mut builder = ReadSnapshotBuilder::new(&request, None).expect("snapshot builder");
        builder
            .push_binding(absent.clone())
            .expect("binding observation");
        builder
            .push_root_validation(absent)
            .expect("equal root observation");
        assert_eq!(builder.dependencies.len(), 1);
        let mut range_builder = builder
            .begin_range(range, IndexEpochPosition::BeforeFirst)
            .expect("range builder");
        range_builder.push_entry(entry).expect("range entry");
        range_builder.finish().expect("retain range");
        assert_eq!(builder.finish().expect("built snapshot"), direct);
    }

    // req: RAP-007
    #[test]
    fn a_hidden_row_is_charged_as_a_missing_key_and_keeps_its_version() {
        let plan = plan();
        let hidden_target = target(1);
        let visible_target = target(2);
        let request = SnapshotRequest::new(
            plan.clone(),
            vec![hidden_target.clone(), visible_target.clone()],
            Vec::new(),
            Vec::new(),
        )
        .expect("request");
        let visible = present(&plan, visible_target, 64);

        let mut missing = ReadSnapshotBuilder::new(&request, None).expect("builder");
        missing
            .push_binding(EntityObservation::Absent(hidden_target.clone()))
            .expect("missing key");
        missing.push_binding(visible.clone()).expect("visible row");
        let missing = missing.finish().expect("missing snapshot");

        let large = present(&plan, hidden_target.clone(), BULK_BYTES);
        let mut hidden = ReadSnapshotBuilder::new(&request, None).expect("builder");
        hidden.push_hidden_binding(large).expect("hidden row");
        hidden.push_binding(visible).expect("visible row");
        let hidden = hidden.finish().expect("hidden snapshot");

        // The runtime sees and is charged exactly what a missing key gives.
        assert_eq!(hidden.bindings(), missing.bindings());
        assert_eq!(hidden.semantic_bytes(), missing.semantic_bytes());
        // The real version stays a dependency for validation.
        assert_eq!(
            hidden
                .read_dependencies()
                .entity_expectation(&hidden_target),
            Some(ExpectedEntityState::Present(EntityVersion::first()))
        );
        assert_eq!(
            hidden.hidden_positions(),
            vec![EntityObservationPosition::Binding(0)]
        );
        // Every recomputation keeps the same charge.
        let remapped = hidden
            .clone()
            .try_map_present_records::<StorageValueError, _>(|_, record| Ok(record))
            .expect("identity map");
        assert_eq!(remapped.semantic_bytes(), missing.semantic_bytes());

        let validation = hidden.validation_request();
        assert_eq!(
            validation.hidden_positions(),
            &[EntityObservationPosition::Binding(0)]
        );
        let current = TransactionCurrentState::new(
            &validation,
            vec![
                present(&plan, hidden_target.clone(), BULK_BYTES),
                present(&plan, target(2), 64),
            ],
            Vec::new(),
            Vec::new(),
        )
        .expect("current state");
        assert_eq!(
            current.bindings()[0],
            EntityObservation::Absent(hidden_target)
        );
        assert_eq!(
            &current.read_dependencies().expect("current dependencies"),
            hidden.read_dependencies()
        );
        let missing_current = TransactionCurrentState::new(
            &missing.validation_request(),
            vec![
                EntityObservation::Absent(target(1)),
                present(&plan, target(2), 64),
            ],
            Vec::new(),
            Vec::new(),
        )
        .expect("missing current state");
        assert_eq!(current.semantic_bytes(), missing_current.semantic_bytes());
    }

    // req: RAP-007
    #[test]
    fn held_cascade_predecessors_are_charged_outside_the_read_state_and_a_cut_off_withholds_its_binding()
     {
        let plan = plan();
        let parent = target(1);
        let children = (2..=4).map(target).collect::<Vec<_>>();
        let request = SnapshotRequest::new_with_cascade(
            plan.clone(),
            vec![parent.clone()],
            Vec::new(),
            children.clone(),
            Vec::new(),
        )
        .expect("cascade request");
        let parent_row = present(&plan, parent.clone(), 64);

        // Held hidden predecessors cost nothing: the snapshot charges what
        // the childless one does (ADR-0424 Amendment 5).
        let childless_request =
            SnapshotRequest::new(plan.clone(), vec![parent], Vec::new(), Vec::new())
                .expect("childless request");
        let mut childless = ReadSnapshotBuilder::new(&childless_request, None).expect("builder");
        childless.push_binding(parent_row.clone()).expect("parent");
        let childless = childless.finish().expect("childless snapshot");
        let mut held = ReadSnapshotBuilder::new(&request, None).expect("builder");
        held.push_binding(parent_row.clone()).expect("parent");
        for child in &children {
            held.push_hidden_cascade_predecessor(present(&plan, child.clone(), BULK_BYTES))
                .expect("held child");
        }
        let held = held.finish().expect("held snapshot");
        assert_eq!(held.semantic_bytes(), childless.semantic_bytes());
        assert_eq!(held.held_cascade_positions(), &[0, 1, 2]);
        assert!(
            held.cascade_predecessors()
                .iter()
                .all(|child| matches!(child, EntityObservation::Present(_))),
            "a held predecessor keeps its prior image for its delete record"
        );
        let remapped = held
            .clone()
            .try_map_present_records::<StorageValueError, _>(|_, record| Ok(record))
            .expect("identity map");
        assert_eq!(remapped.semantic_bytes(), held.semantic_bytes());

        // A cut-off after the first child releases it to its version and
        // never reads the rest.
        let mut cut = ReadSnapshotBuilder::new(&request, None).expect("builder");
        cut.push_binding(parent_row).expect("parent");
        cut.push_hidden_cascade_predecessor(present(&plan, children[0].clone(), BULK_BYTES))
            .expect("held child");
        cut.cut_off_cascade(&SnapshotCascadeCutOff {
            binding: 0,
            positions: 0..3,
        })
        .expect("cut off");
        let cut = cut.finish().expect("cut snapshot");
        assert_eq!(cut.semantic_bytes(), childless.semantic_bytes());
        assert_eq!(cut.cascade_cut_off_bindings(), &[0]);
        assert!(cut.held_cascade_positions().is_empty());
        assert_eq!(cut.unread_cascade_positions(), &[1, 2]);
        assert_eq!(
            cut.cascade_predecessors(),
            children
                .iter()
                .cloned()
                .map(EntityObservation::Absent)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            cut.read_dependencies().entity_expectation(&children[0]),
            Some(ExpectedEntityState::Present(EntityVersion::first()))
        );
        assert_eq!(
            cut.read_dependencies().entity_expectation(&children[1]),
            None
        );
        assert_eq!(
            cut.hidden_positions(),
            vec![EntityObservationPosition::CascadePredecessor(0)]
        );

        // The transaction-current state conceals the released child, answers
        // the unread ones without a dependency, and proves the same set.
        let validation = cut.validation_request();
        assert!(validation.cascade_target_is_unread(1));
        let current = TransactionCurrentState::new_with_cascade(
            &validation,
            vec![present(&plan, target(1), 64)],
            Vec::new(),
            vec![
                present(&plan, children[0].clone(), BULK_BYTES),
                EntityObservation::Absent(children[1].clone()),
                EntityObservation::Absent(children[2].clone()),
            ],
            Vec::new(),
        )
        .expect("current state");
        let parent_only = TransactionCurrentState::new(
            &childless.validation_request(),
            vec![present(&plan, target(1), 64)],
            Vec::new(),
            Vec::new(),
        )
        .expect("parent-only current state");
        assert_eq!(current.semantic_bytes(), parent_only.semantic_bytes());
        assert!(current.cascade_predecessor_is_withheld(0));
        assert!(current.cascade_predecessor_is_withheld(2));
        assert_eq!(
            &current.read_dependencies().expect("current dependencies"),
            cut.read_dependencies()
        );
        assert_eq!(
            TransactionCurrentState::new_with_cascade(
                &validation,
                vec![present(&plan, target(1), 64)],
                Vec::new(),
                vec![
                    EntityObservation::Absent(children[0].clone()),
                    present(&plan, children[1].clone(), 64),
                    EntityObservation::Absent(children[2].clone()),
                ],
                Vec::new(),
            ),
            Err(StorageValueError::IdentityMismatch),
            "an unread predecessor is never answered present"
        );
    }

    #[test]
    fn a_visible_row_after_a_hidden_row_of_the_same_target_pays_the_full_charge() {
        let plan = plan();
        let shared = target(1);
        let request = SnapshotRequest::new(
            plan.clone(),
            vec![shared.clone(), shared.clone()],
            Vec::new(),
            Vec::new(),
        )
        .expect("request");
        let row = present(&plan, shared, 64);
        let mut builder = ReadSnapshotBuilder::new(&request, None).expect("builder");
        builder
            .push_hidden_binding(row.clone())
            .expect("hidden row");
        builder.push_binding(row.clone()).expect("visible row");
        let built = builder.finish().expect("snapshot");
        let recomputed = built
            .clone()
            .try_map_present_records::<StorageValueError, _>(|_, record| Ok(record))
            .expect("identity map");
        assert_eq!(built.semantic_bytes(), recomputed.semantic_bytes());
        assert_eq!(
            built.hidden_positions(),
            vec![EntityObservationPosition::Binding(0)]
        );
    }

    #[test]
    fn snapshot_map_visits_only_present_entities_and_preserves_dependency_evidence() {
        let plan = plan();
        let binding_absent = target(1);
        let binding_present = target(2);
        let root_present = target(3);
        let root_absent = target(4);
        let range = range_target(IndexId::first());
        let request = SnapshotRequest::new(
            plan.clone(),
            vec![binding_absent.clone(), binding_present.clone()],
            vec![root_present.clone(), root_absent.clone()],
            vec![range.clone()],
        )
        .expect("request");
        let ranges = vec![
            IndexRangeObservation::new(
                range,
                IndexEpochPosition::Value(IndexEpoch::first()),
                Vec::new(),
            )
            .expect("range observation"),
        ];
        let snapshot = ReadSnapshot::new(
            &request,
            Some(CommitSequence::first()),
            vec![
                EntityObservation::Absent(binding_absent),
                present(&plan, binding_present, 1),
            ],
            vec![
                present(&plan, root_present, 2),
                EntityObservation::Absent(root_absent),
            ],
            ranges.clone(),
        )
        .expect("snapshot");
        let dependencies = snapshot.read_dependencies().clone();
        let original_bytes = snapshot.semantic_bytes();
        let mut visited = Vec::new();

        let mapped = snapshot
            .try_map_present_records::<StorageValueError, _>(|position, source| {
                visited.push(position);
                let payload = match position {
                    EntityObservationPosition::Binding(1) => 16,
                    EntityObservationPosition::RootValidation(0) => 32,
                    _ => panic!("unexpected present position"),
                };
                Ok(with_fields(source, record(payload)))
            })
            .expect("field-only mapping");

        assert_eq!(
            visited,
            vec![
                EntityObservationPosition::Binding(1),
                EntityObservationPosition::RootValidation(0),
            ]
        );
        assert_eq!(mapped.read_dependencies(), &dependencies);
        assert_eq!(mapped.ranges(), ranges);
        assert!(matches!(mapped.bindings()[0], EntityObservation::Absent(_)));
        assert!(matches!(
            mapped.root_validations()[1],
            EntityObservation::Absent(_)
        ));
        assert!(mapped.semantic_bytes() > original_bytes);
    }

    #[test]
    fn snapshot_map_rejects_every_structural_identity_change() {
        let plan = plan();
        let source_target = target(1);
        let request = SnapshotRequest::new(
            plan.clone(),
            vec![source_target.clone()],
            Vec::new(),
            Vec::new(),
        )
        .expect("request");
        let other_version = ContractVersion::new(2).expect("contract version");
        let replacements = vec![
            StoredEntityRecordV1::new(
                target(2),
                EntityVersion::first(),
                plan.contract_version(),
                DurableKeySchemaBindingV1::from_plan(&plan),
                record(0),
            )
            .expect("changed target"),
            StoredEntityRecordV1::new(
                source_target.clone(),
                EntityVersion::new(2).expect("entity version"),
                plan.contract_version(),
                DurableKeySchemaBindingV1::from_plan(&plan),
                record(0),
            )
            .expect("changed entity version"),
            StoredEntityRecordV1::new(
                source_target.clone(),
                EntityVersion::first(),
                other_version,
                DurableKeySchemaBindingV1::new(
                    plan.contract_lineage().clone(),
                    other_version,
                    ContractBundleHash::from_bytes([0x91; 32]),
                ),
                record(0),
            )
            .expect("changed writer"),
            StoredEntityRecordV1::new(
                source_target.clone(),
                EntityVersion::first(),
                plan.contract_version(),
                DurableKeySchemaBindingV1::new(
                    plan.contract_lineage().clone(),
                    plan.contract_version(),
                    ContractBundleHash::from_bytes([0x92; 32]),
                ),
                record(0),
            )
            .expect("changed schema binding"),
        ];

        for replacement in replacements {
            let snapshot = ReadSnapshot::new(
                &request,
                None,
                vec![present(&plan, source_target.clone(), 0)],
                Vec::new(),
                Vec::new(),
            )
            .expect("snapshot");
            assert_eq!(
                snapshot.try_map_present_records::<StorageValueError, _>(|_, _| {
                    Ok(replacement.clone())
                }),
                Err(StorageValueError::IdentityMismatch)
            );
        }
    }

    #[test]
    fn snapshot_map_short_circuits_callback_errors() {
        let plan = plan();
        let absent = target(1);
        let binding = target(2);
        let root = target(3);
        let range = range_target(IndexId::first());
        let request = SnapshotRequest::new(
            plan.clone(),
            vec![absent.clone(), binding.clone()],
            vec![root.clone()],
            vec![range.clone()],
        )
        .expect("request");
        let snapshot = ReadSnapshot::new(
            &request,
            None,
            vec![
                EntityObservation::Absent(absent),
                present(&plan, binding, 0),
            ],
            vec![present(&plan, root, 0)],
            vec![
                IndexRangeObservation::new(range, IndexEpochPosition::BeforeFirst, Vec::new())
                    .expect("range observation"),
            ],
        )
        .expect("snapshot");
        let mut calls = 0;

        let result = snapshot.try_map_present_records::<StorageValueError, _>(|position, _| {
            calls += 1;
            assert_eq!(position, EntityObservationPosition::Binding(1));
            Err(StorageValueError::InvalidShape)
        });

        assert_eq!(result, Err(StorageValueError::InvalidShape));
        assert_eq!(calls, 1);
    }

    #[test]
    fn transaction_current_map_uses_the_same_sealed_position_order() {
        let plan = plan();
        let binding_absent = target(1);
        let binding_present = target(2);
        let root_present = target(3);
        let range = range_target(IndexId::first());
        let snapshot_request = SnapshotRequest::new(
            plan.clone(),
            vec![binding_absent.clone(), binding_present.clone()],
            vec![root_present.clone()],
            vec![range.clone()],
        )
        .expect("snapshot request");
        let snapshot = ReadSnapshot::new(
            &snapshot_request,
            None,
            vec![
                EntityObservation::Absent(binding_absent.clone()),
                present(&plan, binding_present.clone(), 0),
            ],
            vec![present(&plan, root_present.clone(), 0)],
            vec![
                IndexRangeObservation::new(
                    range.clone(),
                    IndexEpochPosition::BeforeFirst,
                    Vec::new(),
                )
                .expect("range observation"),
            ],
        )
        .expect("snapshot");
        let validation = snapshot.validation_request();
        let current_ranges = vec![CurrentRangeObservation::new(
            range,
            IndexEpochPosition::Value(IndexEpoch::first()),
        )];
        let current = TransactionCurrentState::new(
            &validation,
            vec![
                EntityObservation::Absent(binding_absent),
                present(&plan, binding_present, 1),
            ],
            vec![present(&plan, root_present, 2)],
            current_ranges.clone(),
        )
        .expect("transaction current state");
        let original_bytes = current.semantic_bytes();
        let mut visited = Vec::new();

        let mapped = current
            .try_map_present_records::<StorageValueError, _>(|position, source| {
                visited.push(position);
                Ok(with_fields(source, record(32)))
            })
            .expect("field-only mapping");

        assert_eq!(
            visited,
            vec![
                EntityObservationPosition::Binding(1),
                EntityObservationPosition::RootValidation(0),
            ]
        );
        assert_eq!(mapped.ranges(), current_ranges);
        assert!(matches!(mapped.bindings()[0], EntityObservation::Absent(_)));
        assert!(mapped.semantic_bytes() > original_bytes);
    }

    #[test]
    fn snapshot_builder_rejects_incomplete_order_and_conflicting_duplicate_dependency() {
        let plan = plan();
        let entity = target(1);
        let request = SnapshotRequest::new(
            plan.clone(),
            vec![entity.clone()],
            vec![entity.clone()],
            Vec::new(),
        )
        .expect("request");
        let mut out_of_order = ReadSnapshotBuilder::new(&request, None).expect("builder");
        assert_eq!(
            out_of_order.push_root_validation(EntityObservation::Absent(entity.clone())),
            Err(StorageValueError::IdentityMismatch)
        );
        assert_eq!(
            out_of_order.finish(),
            Err(StorageValueError::IdentityMismatch)
        );

        let mut conflicting = ReadSnapshotBuilder::new(&request, None).expect("builder");
        conflicting
            .push_binding(EntityObservation::Absent(entity.clone()))
            .expect("absent binding");
        let retained_bytes = conflicting.semantic_bytes;
        assert_eq!(
            conflicting.push_root_validation(present(&plan, entity, 0)),
            Err(StorageValueError::IdentityMismatch)
        );
        assert_eq!(conflicting.semantic_bytes, retained_bytes);
        assert!(conflicting.root_validations.is_empty());
    }

    #[test]
    fn transaction_current_builder_accepts_exact_bound_and_rejects_one_over_before_retention() {
        let plan = plan();
        let targets = (1..=19).map(target).collect::<Vec<_>>();
        let snapshot_request =
            SnapshotRequest::new(plan.clone(), targets.clone(), Vec::new(), Vec::new())
                .expect("snapshot request");
        let validation = ReadSnapshot::new(
            &snapshot_request,
            None,
            targets
                .iter()
                .cloned()
                .map(EntityObservation::Absent)
                .collect(),
            Vec::new(),
            Vec::new(),
        )
        .expect("small snapshot")
        .validation_request();

        let mut exact = TransactionCurrentStateBuilder::new(&validation);
        push_current_bulk(&mut exact, &plan, &targets);
        let baseline = present(&plan, targets[18].clone(), 0);
        let remaining = MAX_READ_SNAPSHOT_BYTES - exact.semantic_bytes;
        let final_payload = remaining
            .checked_sub(baseline.semantic_bytes().expect("baseline bytes"))
            .expect("bulk leaves bounded current-state space");
        exact
            .push_binding(present(&plan, targets[18].clone(), final_payload))
            .expect("exact current-state bound");
        assert_eq!(exact.semantic_bytes, MAX_READ_SNAPSHOT_BYTES);
        assert!(exact.finish().is_ok());

        let mut over = TransactionCurrentStateBuilder::new(&validation);
        push_current_bulk(&mut over, &plan, &targets);
        let retained = over.bindings.len();
        assert_eq!(
            over.push_binding(present(&plan, targets[18].clone(), final_payload + 1,)),
            Err(StorageValueError::LimitExceeded)
        );
        assert_eq!(over.bindings.len(), retained);

        let incomplete = TransactionCurrentStateBuilder::new(&validation);
        assert_eq!(
            incomplete.finish(),
            Err(StorageValueError::IdentityMismatch)
        );
    }

    #[test]
    fn affected_epoch_builder_accepts_exact_aggregate_bound() {
        let expected = affected_targets_for_state_bytes(MAX_READ_SNAPSHOT_BYTES);
        let mut builder = AffectedEpochCurrentStateBuilder::new(&expected);
        for target in expected.as_slice() {
            builder
                .push(CurrentIndexGenerationObservation::new(
                    target.clone(),
                    IndexEpochPosition::BeforeFirst,
                ))
                .expect("observation through exact bound");
        }
        assert_eq!(builder.semantic_bytes, MAX_READ_SNAPSHOT_BYTES);
        assert_eq!(
            builder
                .finish()
                .expect("complete exact state")
                .semantic_bytes(),
            MAX_READ_SNAPSHOT_BYTES
        );
    }

    #[test]
    fn affected_epoch_builder_rejects_one_over_before_retention() {
        let expected = affected_targets_for_state_bytes(MAX_READ_SNAPSHOT_BYTES + 1);
        let mut builder = AffectedEpochCurrentStateBuilder::new(&expected);
        let (last, prefix) = expected.as_slice().split_last().expect("nonempty targets");
        for target in prefix {
            builder
                .push(CurrentIndexGenerationObservation::new(
                    target.clone(),
                    IndexEpochPosition::BeforeFirst,
                ))
                .expect("prefix remains below bound");
        }
        let retained = builder.observations.len();
        assert_eq!(
            builder.push(CurrentIndexGenerationObservation::new(
                last.clone(),
                IndexEpochPosition::BeforeFirst,
            )),
            Err(StorageValueError::LimitExceeded)
        );
        assert_eq!(builder.observations.len(), retained);
    }

    #[test]
    fn affected_epoch_builder_rejects_incomplete_state() {
        let expected = AffectedIndexEpochTargets::new(vec![generation_target(IndexId::first())])
            .expect("affected targets");
        assert_eq!(
            AffectedEpochCurrentStateBuilder::new(&expected).finish(),
            Err(StorageValueError::IdentityMismatch)
        );
    }
}
