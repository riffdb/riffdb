//! One-view, engine-neutral handles for bounded application reads.
//!
//! The handle pins one backend read view. Its vocabulary is deliberately
//! limited to storage identities, bounded physical ranges, semantic records,
//! and authoritative fences. Query programs, policy contexts, executor values,
//! and public cursors never cross this boundary.

use riffdb_types::{CommitSequence, EntityKey, IndexEntryKey, MAX_KEY_BYTES, PartitionKey};

use crate::{
    AuthoritativePointReader, AuthoritativeScanReader, EncodedPageItem,
    FilteredAuthoritativeScanReader, MAX_SCAN_PAGE_BYTES, PartitionIndexTarget, SnapshotReader,
    StorageError, StorageErrorKind, StorageScanLimit, StorageValueError, StoredEntityRecordV1,
    StoredIndexEntryV2, VectorEvidenceIndexRepository, VectorObservationRepository,
    checked_encoded_page_content,
};

/// Physical order for one bounded immutable index-range read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotIndexDirectionV1 {
    /// Lowest complete key first.
    Forward,
    /// Highest complete key first.
    Reverse,
}

/// One checked engine-neutral range request against an owned snapshot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotIndexRangeRequestV1 {
    lower: Vec<u8>,
    lower_inclusive: bool,
    upper: Vec<u8>,
    upper_inclusive: bool,
    direction: SnapshotIndexDirectionV1,
    after: Option<Vec<u8>>,
    limit: StorageScanLimit,
}

impl SnapshotIndexRangeRequestV1 {
    /// Checks bounded nonempty ordered endpoints and an in-range continuation.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        lower: Vec<u8>,
        lower_inclusive: bool,
        upper: Vec<u8>,
        upper_inclusive: bool,
        direction: SnapshotIndexDirectionV1,
        after: Option<Vec<u8>>,
        limit: StorageScanLimit,
    ) -> Result<Self, StorageValueError> {
        if lower.is_empty()
            || upper.is_empty()
            || lower.len() > MAX_KEY_BYTES
            || upper.len() > MAX_KEY_BYTES
            || lower >= upper
            || after.as_ref().is_some_and(|bytes| {
                bytes.as_slice() < lower.as_slice() || bytes.as_slice() > upper.as_slice()
            })
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(Self {
            lower,
            lower_inclusive,
            upper,
            upper_inclusive,
            direction,
            after,
            limit,
        })
    }

    /// Lower physical bound.
    #[must_use]
    pub fn lower(&self) -> &[u8] {
        &self.lower
    }
    /// Whether the lower physical bound is included.
    #[must_use]
    pub const fn lower_inclusive(&self) -> bool {
        self.lower_inclusive
    }
    /// Upper physical bound.
    #[must_use]
    pub fn upper(&self) -> &[u8] {
        &self.upper
    }
    /// Whether the upper physical bound is included.
    #[must_use]
    pub const fn upper_inclusive(&self) -> bool {
        self.upper_inclusive
    }
    /// Stable physical direction.
    #[must_use]
    pub const fn direction(&self) -> SnapshotIndexDirectionV1 {
        self.direction
    }
    /// Exclusive prior complete-key position in the selected direction.
    #[must_use]
    pub fn after(&self) -> Option<&[u8]> {
        self.after.as_deref()
    }
    /// Maximum rows returned by this storage page.
    #[must_use]
    pub const fn limit(&self) -> StorageScanLimit {
        self.limit
    }
}

/// Shared canonical field map for one covered projection entry.
pub type CoveredProjectionFieldMapV1 =
    std::sync::Arc<std::collections::BTreeMap<std::sync::Arc<str>, riffdb_types::CanonicalValue>>;

/// Cached covered projection for one entry in a [`SnapshotIndexRangePageV1`].
pub type CachedCoveredProjectionV1 = (
    std::sync::Arc<[riffdb_types::FieldId]>,
    std::sync::Arc<[std::sync::Arc<str>]>,
    std::sync::Arc<[riffdb_types::CanonicalValue]>,
    CoveredProjectionFieldMapV1,
    u64,
    Option<(CoveredProjectionFieldMapV1, u64)>,
);

/// Borrowed view of a cached covered projection on [`SnapshotIndexRangePageV1`].
pub type CoveredProjectionBorrowV1<'a> = (
    &'a std::sync::Arc<[riffdb_types::CanonicalValue]>,
    &'a CoveredProjectionFieldMapV1,
    u64,
    &'a Option<(CoveredProjectionFieldMapV1, u64)>,
);

/// One bounded semantic page from an immutable index range.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotIndexRangePageV1<T = StoredIndexEntryV2> {
    entries: std::sync::Arc<[EncodedPageItem<T>]>,
    next_after: Option<IndexEntryKey>,
}

impl SnapshotIndexRangePageV1 {
    /// Checks bounds, encoded charge, physical range, order, and continuation.
    pub fn new(
        request: &SnapshotIndexRangeRequestV1,
        entries: Vec<EncodedPageItem<StoredIndexEntryV2>>,
        has_more: bool,
    ) -> Result<Self, StorageValueError> {
        Self::with_key(request, entries, has_more, StoredIndexEntryV2::key)
    }
}

/// The verified portion of an index row used by a policy relationship probe.
#[doc(hidden)]
#[derive(Clone, Eq, PartialEq)]
pub struct ProviderPolicyIndexEntryV1 {
    pub(crate) key: IndexEntryKey,
    pub(crate) partition_key: PartitionKey,
}

impl ProviderPolicyIndexEntryV1 {
    /// Complete canonical index key.
    #[must_use]
    pub const fn key(&self) -> &IndexEntryKey {
        &self.key
    }

    /// Exact partition of the verified index entry.
    #[must_use]
    pub const fn partition_key(&self) -> &PartitionKey {
        &self.partition_key
    }
}

/// A range page containing only verified relationship metadata.
#[doc(hidden)]
pub type ProviderPolicyIndexRangePageV1 = SnapshotIndexRangePageV1<ProviderPolicyIndexEntryV1>;

impl ProviderPolicyIndexRangePageV1 {
    /// Checks the same range, order, continuation and bounds as a full page.
    pub fn new_policy(
        request: &SnapshotIndexRangeRequestV1,
        entries: Vec<EncodedPageItem<ProviderPolicyIndexEntryV1>>,
        has_more: bool,
    ) -> Result<Self, StorageValueError> {
        Self::with_key(request, entries, has_more, ProviderPolicyIndexEntryV1::key)
    }
}

impl<T> SnapshotIndexRangePageV1<T> {
    fn with_key(
        request: &SnapshotIndexRangeRequestV1,
        entries: Vec<EncodedPageItem<T>>,
        has_more: bool,
        entry_key: impl Fn(&T) -> &IndexEntryKey,
    ) -> Result<Self, StorageValueError> {
        if entries.len() > usize::from(request.limit().get()) {
            return Err(StorageValueError::LimitExceeded);
        }
        checked_encoded_page_content(&entries, MAX_SCAN_PAGE_BYTES)?;
        let mut prior = request.after();
        for entry in &entries {
            let key = entry_key(entry.value()).as_bytes();
            let lower_ok =
                key > request.lower() || (request.lower_inclusive() && key == request.lower());
            let upper_ok =
                key < request.upper() || (request.upper_inclusive() && key == request.upper());
            let ordered = prior.is_none_or(|prior| match request.direction() {
                SnapshotIndexDirectionV1::Forward => prior < key,
                SnapshotIndexDirectionV1::Reverse => prior > key,
            });
            if !lower_ok || !upper_ok || !ordered {
                return Err(StorageValueError::NonCanonicalOrder);
            }
            prior = Some(key);
        }
        let next_after = if has_more {
            let last = entries.last().ok_or(StorageValueError::InvalidShape)?;
            Some(entry_key(last.value()).clone())
        } else {
            None
        };
        Ok(Self {
            entries: std::sync::Arc::from(entries),
            next_after,
        })
    }

    /// Checked index rows or relationship metadata in selected physical order.
    #[must_use]
    pub fn entries(&self) -> &[EncodedPageItem<T>] {
        &self.entries
    }
    /// Exclusive continuation when more rows remain in this exact range.
    #[must_use]
    pub const fn next_after(&self) -> Option<&IndexEntryKey> {
        self.next_after.as_ref()
    }
}

/// One bounded semantic page from an immutable authoritative entity-key range (`ADR-0452`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotEntityRangePageV1 {
    entries: std::sync::Arc<[EncodedPageItem<StoredEntityRecordV1>]>,
    next_after: Option<EntityKey>,
}

impl SnapshotEntityRangePageV1 {
    /// Checks bounds, encoded charge, physical range, order, and continuation.
    pub fn new(
        request: &SnapshotIndexRangeRequestV1,
        entries: Vec<EncodedPageItem<StoredEntityRecordV1>>,
        has_more: bool,
    ) -> Result<Self, StorageValueError> {
        if entries.len() > usize::from(request.limit().get()) {
            return Err(StorageValueError::LimitExceeded);
        }
        checked_encoded_page_content(&entries, MAX_SCAN_PAGE_BYTES)?;
        let mut prior = request.after();
        for entry in &entries {
            let key = entry.value().target().key().as_bytes();
            let lower_ok =
                key > request.lower() || (request.lower_inclusive() && key == request.lower());
            let upper_ok =
                key < request.upper() || (request.upper_inclusive() && key == request.upper());
            let ordered = prior.is_none_or(|prior| match request.direction() {
                SnapshotIndexDirectionV1::Forward => prior < key,
                SnapshotIndexDirectionV1::Reverse => prior > key,
            });
            if !lower_ok || !upper_ok || !ordered {
                return Err(StorageValueError::NonCanonicalOrder);
            }
            prior = Some(key);
        }
        let next_after = if has_more {
            let last = entries.last().ok_or(StorageValueError::InvalidShape)?;
            Some(last.value().target().key().clone())
        } else {
            None
        };
        Ok(Self {
            entries: std::sync::Arc::from(entries),
            next_after,
        })
    }

    /// Checked entity records in selected physical primary-key order.
    #[must_use]
    pub fn entries(&self) -> &[EncodedPageItem<StoredEntityRecordV1>] {
        &self.entries
    }

    /// Exclusive continuation when more rows remain in this exact range.
    #[must_use]
    pub const fn next_after(&self) -> Option<&EntityKey> {
        self.next_after.as_ref()
    }
}

/// Control flow returned by a borrowed raw index-range visitor.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BorrowedIndexScanControlV1 {
    /// Continue scanning subsequent rows in the range.
    Continue,
    /// Stop scanning immediately.
    Stop,
    /// Abort the borrowed fast path so the caller falls back to full decoding.
    Fallback,
}

/// Visitor callback type for [`SnapshotFenceReader::stream_snapshot_index_range_raw`].
#[doc(hidden)]
pub type BorrowedIndexScanVisitorV1<'a> =
    &'a mut dyn FnMut(&[u8], &[u8]) -> Result<BorrowedIndexScanControlV1, StorageError>;

/// Exact application and index fences captured by one owned snapshot.
pub trait SnapshotFenceReader {
    /// Application head pinned by the snapshot.
    fn application_frontier(&self) -> Result<Option<CommitSequence>, StorageError>;

    /// Exact generation fence for one partitioned index.
    fn index_epoch(&self, target: &PartitionIndexTarget) -> Result<u64, StorageError>;

    /// Reads one bounded physical range without interpreting its query meaning.
    fn scan_snapshot_index_range(
        &self,
        request: SnapshotIndexRangeRequestV1,
    ) -> Result<SnapshotIndexRangePageV1, StorageError>;

    /// Reads one bounded physical primary-key range from `ENTITIES` in forward
    /// or reverse order (`ADR-0452`).
    fn scan_snapshot_entity_range(
        &self,
        _request: SnapshotIndexRangeRequestV1,
    ) -> Result<SnapshotEntityRangePageV1, StorageError> {
        Err(StorageError::new(StorageErrorKind::Unavailable, None))
    }

    /// Streams raw `(physical_key, encoded_envelope)` entries in the requested
    /// range and direction without allocating intermediate `StoredIndexEntryV2`
    /// or `Box<[u8]>` buffers.
    ///
    /// Returns `Ok(Some(has_more))` if the backend completed the streaming scan
    /// (where `has_more` is `true` iff at least one additional in-range entry
    /// existed beyond `request.limit()`), or `Ok(None)` if unsupported or if
    /// the visitor requested `Fallback` (default fail-safe fallback to
    /// [`Self::scan_snapshot_index_range`]).
    #[doc(hidden)]
    fn stream_snapshot_index_range_raw(
        &self,
        _request: &SnapshotIndexRangeRequestV1,
        _visitor: BorrowedIndexScanVisitorV1<'_>,
    ) -> Result<Option<bool>, StorageError> {
        Ok(None)
    }

    /// Returns `true` only when the backend proves with zero gaps that neither
    /// `(entity_id, partition_hash)` nor any `dependency_entities` mutated in
    /// `(prior_head, head]`. Defaults to fail-closed (`false`).
    fn partition_unchanged_in_range(
        &self,
        _prior_head: CommitSequence,
        _head: CommitSequence,
        _entity_id: riffdb_types::EntityTypeId,
        _partition_hash: riffdb_types::PartitionKeyHash,
        _dependency_entities: &[riffdb_types::EntityTypeId],
    ) -> bool {
        false
    }
}

/// The complete API-neutral reader surface of one pinned backend view.
pub trait OwnedSnapshotHandle:
    AuthoritativePointReader
    + AuthoritativeScanReader
    + FilteredAuthoritativeScanReader
    + SnapshotReader
    + SnapshotFenceReader
    + VectorObservationRepository
    + VectorEvidenceIndexRepository
{
}

impl<T> OwnedSnapshotHandle for T where
    T: AuthoritativePointReader
        + AuthoritativeScanReader
        + FilteredAuthoritativeScanReader
        + SnapshotReader
        + SnapshotFenceReader
        + VectorObservationRepository
        + VectorEvidenceIndexRepository
{
}

/// Opens one owned immutable view whose handle cannot outlive its backend.
pub trait OwnedSnapshotReader {
    /// Backend-specific handle with only engine-neutral reader operations.
    type Snapshot<'a>: OwnedSnapshotHandle
    where
        Self: 'a;

    /// Pins one view for one complete executor page or bounded group.
    fn open_owned_snapshot(&self) -> Result<Self::Snapshot<'_>, StorageError>;

    /// Pins an ordinary read view for an ordered batch of event observations.
    /// The backend may reuse decoded command data inside that captured view.
    fn open_event_admission_snapshot(&self) -> Result<Self::Snapshot<'_>, StorageError> {
        self.open_owned_snapshot()
    }

    /// Pins an authoritative-only read view for query execution that never
    /// reads the derived sidecar store. Backends that store derived projections
    /// in a separate engine may skip opening a derived read transaction.
    #[doc(hidden)]
    fn open_authoritative_query_snapshot(&self) -> Result<Self::Snapshot<'_>, StorageError> {
        self.open_owned_snapshot()
    }
}

impl<T> OwnedSnapshotReader for &T
where
    T: OwnedSnapshotReader + ?Sized,
{
    type Snapshot<'a>
        = T::Snapshot<'a>
    where
        Self: 'a;

    fn open_owned_snapshot(&self) -> Result<Self::Snapshot<'_>, StorageError> {
        T::open_owned_snapshot(*self)
    }

    fn open_event_admission_snapshot(&self) -> Result<Self::Snapshot<'_>, StorageError> {
        T::open_event_admission_snapshot(*self)
    }

    fn open_authoritative_query_snapshot(&self) -> Result<Self::Snapshot<'_>, StorageError> {
        T::open_authoritative_query_snapshot(*self)
    }
}

/// First-party admitted reads from one captured provider source. Implementations
/// preserve ordinary point and range validation and never reopen a newer view.
#[doc(hidden)]
pub trait ProviderPolicySourceReaderV1 {
    /// Validate one borrowed entity and own only its requested policy fields.
    fn read_provider_policy_fields_v1(
        &self,
        target: &crate::EntityTarget,
        requested: &[riffdb_types::FieldId],
        budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    ) -> Result<Option<crate::AdmittedProviderPolicyFieldsV1>, StorageError>;

    /// Verify a forward relationship range without materializing covered fields.
    fn read_provider_policy_index_range_v1(
        &self,
        request: &SnapshotIndexRangeRequestV1,
        budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    ) -> Result<
        riffdb_types::exact_provider_budget_v1::ProviderAllocationOwner<
            ProviderPolicyIndexRangePageV1,
        >,
        StorageError,
    >;
}
