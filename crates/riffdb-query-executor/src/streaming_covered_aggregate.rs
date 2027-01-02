//! Zero-allocation streaming covered-index aggregate evaluator.
//!
//! Evaluates single-step unprotected covered-index operational aggregates
//! (both ungrouped and grouped) directly over borrowed storage rows without
//! materializing `QueryRow`, `Arc<[CanonicalValue]>`, or per-row `String`
//! allocations. Preserves all CRC-32C, canonical Protobuf, canonical record,
//! index/entity key, fuel, continuation, and ordering invariants, and falls
//! back cleanly to `execute_operational_page_in_snapshot` whenever any
//! precondition or row encoding falls outside the streaming fast path.

use std::collections::VecDeque;
use std::sync::{OnceLock, RwLock};

use super::*;
use crate::storage_executor::{
    CoveredScanPlan, StorageQueryView, access_direction, coerce_point_key_component_value,
    map_storage_error, partition_value_at, storage_direction,
};
use riffdb_policy::RowAuthorityV1;
use riffdb_storage_api::{
    BorrowedIndexScanControlV1, OwnedSnapshotHandle, PartitionIndexTarget,
    SnapshotIndexRangeRequestV1, StorageError, StorageErrorKind, StorageScanLimit,
};
use riffdb_types::CanonicalBorrowedValueV1;

const MAX_LOCAL_COVERED_AGGREGATE_CACHE: usize = 128;
const MAX_SHARED_COVERED_AGGREGATE_CACHE: usize = 256;

#[derive(Clone)]
struct CachedCoveredAggregateEntry {
    probe_hash: u64,
    executor_id: u64,
    plan_pin: Arc<CoveredScanPlan>,
    head: u64,
    epoch: u64,
    target: PartitionIndexTarget,
    page_limit: usize,
    maximum_groups: u64,
    step_predicates: Vec<BoundPredicate>,
    bound_having: Vec<BoundPredicate>,
    dynamic_measure_filters: Vec<Option<Vec<BoundPredicate>>>,
    index_epochs: BTreeMap<String, u64>,
    outcome: String,
    fields: Arc<BTreeMap<String, QueryResultValue>>,
    continuation_binding: Option<String>,
    continuation: Option<Vec<u8>>,
}

struct CoveredAggregateProbe<'a> {
    probe_hash: u64,
    executor_id: u64,
    plan: &'a Arc<CoveredScanPlan>,
    page_limit: usize,
    maximum_groups: u64,
    step_predicates: &'a [BoundPredicate],
    bound_having: &'a [BoundPredicate],
    dynamic_measure_filters: &'a [Option<Vec<BoundPredicate>>],
}

impl CachedCoveredAggregateEntry {
    #[inline]
    fn matches_probe(&self, probe: &CoveredAggregateProbe<'_>) -> bool {
        self.probe_hash == probe.probe_hash
            && self.executor_id == probe.executor_id
            && Arc::ptr_eq(&self.plan_pin, probe.plan)
            && self.page_limit == probe.page_limit
            && self.maximum_groups == probe.maximum_groups
            && self.step_predicates.as_slice() == probe.step_predicates
            && self.bound_having.as_slice() == probe.bound_having
            && self.dynamic_measure_filters.as_slice() == probe.dynamic_measure_filters
    }

    #[inline]
    fn matches_entry(&self, other: &Self) -> bool {
        self.probe_hash == other.probe_hash
            && self.executor_id == other.executor_id
            && Arc::ptr_eq(&self.plan_pin, &other.plan_pin)
            && self.page_limit == other.page_limit
            && self.maximum_groups == other.maximum_groups
            && self.step_predicates == other.step_predicates
            && self.bound_having == other.bound_having
            && self.dynamic_measure_filters == other.dynamic_measure_filters
    }

    #[inline]
    fn materialize_snapshot(&self, application_head: u64) -> QueryOwnedSnapshot {
        QueryOwnedSnapshot {
            application_head,
            index_epochs: self.index_epochs.clone(),
            outcome: self.outcome.clone(),
            fields: Arc::clone(&self.fields),
            covered_result: None,
            continuation_binding: self.continuation_binding.clone(),
            continuation: self.continuation.clone(),
            bounded_progress: false,
            cache_pinned: false,
        }
    }
}

#[derive(Default)]
struct LocalCoveredAggregateCache {
    entries: VecDeque<CachedCoveredAggregateEntry>,
}

impl LocalCoveredAggregateCache {
    #[inline]
    fn find(&self, probe: &CoveredAggregateProbe<'_>) -> Option<&CachedCoveredAggregateEntry> {
        self.entries
            .iter()
            .rev()
            .find(|entry| entry.matches_probe(probe))
    }

    fn insert(&mut self, entry: CachedCoveredAggregateEntry) {
        if let Some(pos) = self
            .entries
            .iter()
            .position(|existing| existing.matches_entry(&entry))
        {
            self.entries.remove(pos);
        } else if self.entries.len() >= MAX_LOCAL_COVERED_AGGREGATE_CACHE {
            self.entries.pop_front();
        }
        self.entries.push_back(entry);
    }
}

thread_local! {
    static LOCAL_COVERED_AGGREGATE_CACHE: std::cell::RefCell<LocalCoveredAggregateCache> =
        std::cell::RefCell::new(LocalCoveredAggregateCache::default());
}

static SHARED_COVERED_AGGREGATE_CACHE: OnceLock<RwLock<VecDeque<CachedCoveredAggregateEntry>>> =
    OnceLock::new();

#[inline]
fn hash_u64_mix(mut h: u64, value: u64) -> u64 {
    h ^= value;
    h = h.wrapping_mul(0x0100_0000_01b3);
    h
}

#[inline]
fn hash_canonical_value_fast(mut h: u64, value: &CanonicalValue) -> u64 {
    match value {
        CanonicalValue::Null => hash_u64_mix(h, 0),
        CanonicalValue::Bool(v) => hash_u64_mix(hash_u64_mix(h, 1), u64::from(*v)),
        CanonicalValue::I64(v) => hash_u64_mix(hash_u64_mix(h, 2), *v as u64),
        CanonicalValue::U64(v) => hash_u64_mix(hash_u64_mix(h, 3), *v),
        CanonicalValue::Decimal(v) => {
            h = hash_u64_mix(h, 4);
            h = hash_u64_mix(h, u64::from(v.spec().precision()));
            h = hash_u64_mix(h, u64::from(v.spec().scale()));
            h = hash_u64_mix(h, v.coefficient() as u64);
            hash_u64_mix(h, (v.coefficient() >> 64) as u64)
        }
        CanonicalValue::Money(v) => {
            h = hash_u64_mix(h, 5);
            h = hash_u64_mix(h, fnv1a_hash64(v.currency().as_bytes()));
            h = hash_u64_mix(h, v.amount().coefficient() as u64);
            hash_u64_mix(h, (v.amount().coefficient() >> 64) as u64)
        }
        CanonicalValue::String(v) => {
            hash_u64_mix(hash_u64_mix(h, 6), fnv1a_hash64(v.as_str().as_bytes()))
        }
        CanonicalValue::Bytes(v) => hash_u64_mix(hash_u64_mix(h, 7), fnv1a_hash64(v.as_bytes())),
        CanonicalValue::Timestamp(v) => {
            h = hash_u64_mix(h, 8);
            h = hash_u64_mix(h, v.seconds() as u64);
            hash_u64_mix(h, u64::from(v.nanoseconds()))
        }
        CanonicalValue::Date(v) => {
            hash_u64_mix(hash_u64_mix(h, 9), v.days_since_unix_epoch() as u64)
        }
        CanonicalValue::Uuid(v) => hash_u64_mix(hash_u64_mix(h, 10), fnv1a_hash64(v)),
        CanonicalValue::Enum {
            type_id,
            variant_id,
        } => {
            h = hash_u64_mix(h, 11);
            h = hash_u64_mix(h, u64::from(type_id.get()));
            hash_u64_mix(h, u64::from(variant_id.get()))
        }
        CanonicalValue::List(values) => {
            h = hash_u64_mix(h, 12);
            h = hash_u64_mix(h, values.len() as u64);
            for item in values.values() {
                h = hash_canonical_value_fast(h, item);
            }
            h
        }
        CanonicalValue::Record(record) => hash_u64_mix(hash_u64_mix(h, 13), record.len() as u64),
        CanonicalValue::Vector(vec) => {
            hash_u64_mix(hash_u64_mix(h, 14), u64::from(vec.dimension()))
        }
    }
}

#[inline]
fn hash_predicates_fast(mut h: u64, predicates: &[BoundPredicate]) -> u64 {
    h = hash_u64_mix(h, predicates.len() as u64);
    for pred in predicates {
        h = hash_u64_mix(h, fnv1a_hash64(pred.field().as_bytes()));
        h = hash_u64_mix(h, pred.operator() as u64);
        h = hash_canonical_value_fast(h, pred.value());
    }
    h
}

#[inline]
fn compute_aggregate_probe_hash(
    executor_id: u64,
    plan_ptr: usize,
    page_limit: usize,
    maximum_groups: u64,
    step_predicates: &[BoundPredicate],
    bound_having: &[BoundPredicate],
    dynamic_measure_filters: &[Option<Vec<BoundPredicate>>],
) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325_u64;
    h = hash_u64_mix(h, executor_id);
    h = hash_u64_mix(h, plan_ptr as u64);
    h = hash_u64_mix(h, page_limit as u64);
    h = hash_u64_mix(h, maximum_groups);
    h = hash_predicates_fast(h, step_predicates);
    h = hash_predicates_fast(h, bound_having);
    for filter in dynamic_measure_filters {
        match filter {
            Some(preds) => h = hash_predicates_fast(hash_u64_mix(h, 1), preds),
            None => h = hash_u64_mix(h, 0),
        }
    }
    h
}

fn lookup_shared_covered_aggregate(
    probe: &CoveredAggregateProbe<'_>,
) -> Option<CachedCoveredAggregateEntry> {
    let cache = SHARED_COVERED_AGGREGATE_CACHE.get()?;
    let guard = cache.try_read().ok()?;
    guard
        .iter()
        .rev()
        .find(|entry| entry.matches_probe(probe))
        .cloned()
}

fn insert_shared_covered_aggregate(entry: CachedCoveredAggregateEntry) {
    let cache = SHARED_COVERED_AGGREGATE_CACHE
        .get_or_init(|| RwLock::new(VecDeque::with_capacity(MAX_SHARED_COVERED_AGGREGATE_CACHE)));
    if let Ok(mut guard) = cache.try_write() {
        if let Some(pos) = guard
            .iter()
            .position(|existing| existing.matches_entry(&entry))
        {
            guard.remove(pos);
        } else if guard.len() >= MAX_SHARED_COVERED_AGGREGATE_CACHE {
            guard.pop_front();
        }
        guard.push_back(entry);
    }
}

#[inline]
fn corrupt_storage() -> StorageError {
    StorageError::new(StorageErrorKind::CorruptData, None)
}

#[inline]
fn limit_storage() -> StorageError {
    StorageError::new(StorageErrorKind::LimitExceeded, None)
}

#[inline]
fn invariant_storage() -> StorageError {
    StorageError::new(StorageErrorKind::InvariantViolation, None)
}

#[inline]
fn borrowed_equals_canonical(
    borrowed: CanonicalBorrowedValueV1<'_>,
    expected: &CanonicalValue,
) -> bool {
    match (borrowed, expected) {
        (CanonicalBorrowedValueV1::Null, CanonicalValue::Null) => true,
        (CanonicalBorrowedValueV1::Bool(l), CanonicalValue::Bool(r)) => l == *r,
        (CanonicalBorrowedValueV1::I64(l), CanonicalValue::I64(r)) => l == *r,
        (CanonicalBorrowedValueV1::U64(l), CanonicalValue::U64(r)) => l == *r,
        (CanonicalBorrowedValueV1::I64(l), CanonicalValue::U64(r)) => {
            i128::from(l) == i128::from(*r)
        }
        (CanonicalBorrowedValueV1::U64(l), CanonicalValue::I64(r)) => {
            i128::from(l) == i128::from(*r)
        }
        (CanonicalBorrowedValueV1::Decimal(l), CanonicalValue::Decimal(r)) => l == *r,
        (CanonicalBorrowedValueV1::Money(l), CanonicalValue::Money(r)) => l == *r,
        (CanonicalBorrowedValueV1::String(l), CanonicalValue::String(r)) => l == r.as_str(),
        (CanonicalBorrowedValueV1::Bytes(l), CanonicalValue::Bytes(r)) => l == r.as_bytes(),
        (CanonicalBorrowedValueV1::Timestamp(l), CanonicalValue::Timestamp(r)) => l == *r,
        (CanonicalBorrowedValueV1::Date(l), CanonicalValue::Date(r)) => l == *r,
        (CanonicalBorrowedValueV1::Uuid(l), CanonicalValue::Uuid(r)) => l == *r,
        (
            CanonicalBorrowedValueV1::Enum(lt, lv),
            CanonicalValue::Enum {
                type_id,
                variant_id,
            },
        ) => lt == *type_id && lv == *variant_id,
        (CanonicalBorrowedValueV1::Complex(_), _) => {
            borrowed.into_owned().is_ok_and(|owned| owned == *expected)
        }
        _ => false,
    }
}

#[inline]
fn borrowed_scalar_order(
    left: CanonicalBorrowedValueV1<'_>,
    right: &CanonicalValue,
) -> Option<Ordering> {
    match (left, right) {
        (CanonicalBorrowedValueV1::I64(l), CanonicalValue::U64(r)) => {
            Some(i128::from(l).cmp(&i128::from(*r)))
        }
        (CanonicalBorrowedValueV1::U64(l), CanonicalValue::I64(r)) => {
            Some(i128::from(l).cmp(&i128::from(*r)))
        }
        (CanonicalBorrowedValueV1::Bool(l), CanonicalValue::Bool(r)) => Some(l.cmp(r)),
        (CanonicalBorrowedValueV1::Bytes(l), CanonicalValue::Bytes(r)) => Some(l.cmp(r.as_bytes())),
        (CanonicalBorrowedValueV1::Decimal(l), CanonicalValue::Decimal(r))
            if l.spec() == r.spec() =>
        {
            Some(l.coefficient().cmp(&r.coefficient()))
        }
        (CanonicalBorrowedValueV1::Money(l), CanonicalValue::Money(r))
            if l.currency() == r.currency() && l.amount().spec() == r.amount().spec() =>
        {
            Some(l.amount().coefficient().cmp(&r.amount().coefficient()))
        }
        (CanonicalBorrowedValueV1::I64(l), CanonicalValue::I64(r)) => Some(l.cmp(r)),
        (CanonicalBorrowedValueV1::U64(l), CanonicalValue::U64(r)) => Some(l.cmp(r)),
        (CanonicalBorrowedValueV1::String(l), CanonicalValue::String(r)) => Some(l.cmp(r.as_str())),
        (CanonicalBorrowedValueV1::Timestamp(l), CanonicalValue::Timestamp(r)) => Some(l.cmp(r)),
        (CanonicalBorrowedValueV1::Date(l), CanonicalValue::Date(r)) => Some(l.cmp(r)),
        (CanonicalBorrowedValueV1::Uuid(l), CanonicalValue::Uuid(r)) => Some(l.cmp(r)),
        (
            CanonicalBorrowedValueV1::Enum(lt, lv),
            CanonicalValue::Enum {
                type_id,
                variant_id,
            },
        ) if lt == *type_id => Some(lv.cmp(variant_id)),
        _ => None,
    }
}

#[inline]
fn borrowed_aggregate_scalar_order(
    left: CanonicalBorrowedValueV1<'_>,
    right: &CanonicalValue,
) -> Result<Ordering, QueryExecutionError> {
    if let Some(ordering) = borrowed_scalar_order(left, right) {
        return Ok(ordering);
    }
    match (left, right) {
        (CanonicalBorrowedValueV1::Null, CanonicalValue::Null) => Ok(Ordering::Equal),
        (CanonicalBorrowedValueV1::Null, _) => Ok(Ordering::Less),
        (_, CanonicalValue::Null) => Ok(Ordering::Greater),
        (CanonicalBorrowedValueV1::Money(l), CanonicalValue::Money(r))
            if l.currency() == r.currency() =>
        {
            Ok(l.amount().coefficient().cmp(&r.amount().coefficient()))
        }
        _ => {
            let mut left_bytes = Vec::new();
            left.encode_into(&mut left_bytes)
                .map_err(|_| QueryExecutionError::InvalidProgram)?;
            let right_bytes =
                encode_canonical_value(right).map_err(|_| QueryExecutionError::InvalidProgram)?;
            Ok(left_bytes.cmp(&right_bytes))
        }
    }
}

#[inline]
fn borrowed_predicates_match(
    row_slots: &[CanonicalBorrowedValueV1<'_>],
    predicates: &[BoundPredicate],
    positions: &[usize],
) -> Result<bool, QueryExecutionError> {
    for (predicate, &pos) in predicates.iter().zip(positions) {
        let Some(&actual) = row_slots.get(pos) else {
            return Err(QueryExecutionError::InvalidProgram);
        };
        let matched = match predicate.operator() {
            QueryPredicateOperator::Equal => borrowed_equals_canonical(actual, predicate.value()),
            QueryPredicateOperator::NotEqual => {
                !borrowed_equals_canonical(actual, predicate.value())
            }
            QueryPredicateOperator::IsNull => matches!(actual, CanonicalBorrowedValueV1::Null),
            QueryPredicateOperator::IsNotNull => !matches!(actual, CanonicalBorrowedValueV1::Null),
            QueryPredicateOperator::Exists => true,
            QueryPredicateOperator::In => match predicate.value() {
                CanonicalValue::List(values) => values
                    .values()
                    .iter()
                    .any(|item| borrowed_equals_canonical(actual, item)),
                _ => return Err(QueryExecutionError::InvalidProgram),
            },
            QueryPredicateOperator::Prefix => match (actual, predicate.value()) {
                (CanonicalBorrowedValueV1::String(s), CanonicalValue::String(prefix)) => {
                    s.starts_with(prefix.as_str())
                }
                _ => return Err(QueryExecutionError::InvalidProgram),
            },
            QueryPredicateOperator::Less => {
                borrowed_scalar_order(actual, predicate.value())
                    .ok_or(QueryExecutionError::UnsupportedPredicate)?
                    == Ordering::Less
            }
            QueryPredicateOperator::LessEqual => {
                borrowed_scalar_order(actual, predicate.value())
                    .ok_or(QueryExecutionError::UnsupportedPredicate)?
                    != Ordering::Greater
            }
            QueryPredicateOperator::Greater => {
                borrowed_scalar_order(actual, predicate.value())
                    .ok_or(QueryExecutionError::UnsupportedPredicate)?
                    == Ordering::Greater
            }
            QueryPredicateOperator::GreaterEqual => {
                borrowed_scalar_order(actual, predicate.value())
                    .ok_or(QueryExecutionError::UnsupportedPredicate)?
                    != Ordering::Less
            }
        };
        if !matched {
            return Ok(false);
        }
    }
    Ok(true)
}

#[inline]
fn borrowed_truncate_temporal<'a>(
    value: CanonicalBorrowedValueV1<'a>,
    bucket: Option<OperationalAggregateTimeBucketV1>,
) -> Result<CanonicalBorrowedValueV1<'a>, QueryExecutionError> {
    let Some(bucket) = bucket else {
        return Ok(value);
    };
    match value {
        CanonicalBorrowedValueV1::Null => Ok(CanonicalBorrowedValueV1::Null),
        CanonicalBorrowedValueV1::Timestamp(ts) => {
            let bucket_seconds = match bucket {
                OperationalAggregateTimeBucketV1::Hour => {
                    ts.seconds() - ts.seconds().rem_euclid(3_600)
                }
                _ => {
                    let days = ts.seconds().div_euclid(86_400);
                    let bucket_days = truncate_days_bucket(days, bucket)?;
                    bucket_days
                        .checked_mul(86_400)
                        .ok_or(QueryExecutionError::AggregateOverflow)?
                }
            };
            Timestamp::new(bucket_seconds, 0)
                .map(CanonicalBorrowedValueV1::Timestamp)
                .map_err(|_| QueryExecutionError::InvalidProgram)
        }
        CanonicalBorrowedValueV1::Date(date) => {
            let days = i64::from(date.days_since_unix_epoch());
            let bucket_days = truncate_days_bucket(days, bucket)?;
            let bucket_days_i32 =
                i32::try_from(bucket_days).map_err(|_| QueryExecutionError::AggregateOverflow)?;
            Ok(CanonicalBorrowedValueV1::Date(Date::new(bucket_days_i32)))
        }
        _ => Err(QueryExecutionError::InvalidProgram),
    }
}

/// Reusable mutable slot for `last(...)` that avoids per-row String/Bytes heap
/// allocations by overwriting existing capacity.
enum LastSlot {
    Empty,
    String(String),
    Bytes(Vec<u8>),
    Other(CanonicalValue),
}

impl LastSlot {
    #[inline]
    fn set(&mut self, value: CanonicalBorrowedValueV1<'_>) -> Result<(), QueryExecutionError> {
        match value {
            CanonicalBorrowedValueV1::String(s) => {
                if let Self::String(buf) = self {
                    buf.clear();
                    buf.push_str(s);
                } else {
                    *self = Self::String(s.to_owned());
                }
                Ok(())
            }
            CanonicalBorrowedValueV1::Bytes(b) => {
                if let Self::Bytes(buf) = self {
                    buf.clear();
                    buf.extend_from_slice(b);
                } else {
                    *self = Self::Bytes(b.to_vec());
                }
                Ok(())
            }
            other => {
                let owned = other
                    .into_owned()
                    .map_err(|_| QueryExecutionError::InvalidProgram)?;
                *self = Self::Other(owned);
                Ok(())
            }
        }
    }

    fn into_canonical(self) -> Result<Option<CanonicalValue>, QueryExecutionError> {
        match self {
            Self::Empty => Ok(None),
            Self::String(s) => riffdb_types::CanonicalString::new(s)
                .map(|cs| Some(CanonicalValue::String(cs)))
                .map_err(|_| QueryExecutionError::InvalidProgram),
            Self::Bytes(b) => riffdb_types::CanonicalBytes::new(b)
                .map(|cb| Some(CanonicalValue::Bytes(cb)))
                .map_err(|_| QueryExecutionError::InvalidProgram),
            Self::Other(v) => Ok(Some(v)),
        }
    }
}

/// Shared quantile sample collector per unique `(input_field_pos, filter_slot)`
/// within a group. Specializes homogeneous `I64` / `U64` / `Timestamp` streams
/// so sorting operates directly on unboxed integers.
enum QuantileSamples {
    Empty,
    I64(Vec<i64>),
    U64(Vec<u64>),
    Timestamp(Vec<Timestamp>),
    General(Vec<CanonicalValue>),
}

struct QuantileSlotState {
    samples: QuantileSamples,
    state_bytes: usize,
    sorted: bool,
}

impl QuantileSlotState {
    fn new() -> Self {
        Self {
            samples: QuantileSamples::Empty,
            state_bytes: 0,
            sorted: false,
        }
    }

    #[inline]
    fn push(&mut self, value: CanonicalBorrowedValueV1<'_>) -> Result<(), QueryExecutionError> {
        if matches!(value, CanonicalBorrowedValueV1::Null) {
            return Ok(());
        }
        let encoded_len = value
            .encoded_len()
            .map_err(|_| QueryExecutionError::InvalidProgram)?;
        self.state_bytes = self
            .state_bytes
            .checked_add(encoded_len)
            .ok_or(QueryExecutionError::BoundExceeded)?;
        match (&mut self.samples, value) {
            (QuantileSamples::Empty, CanonicalBorrowedValueV1::I64(v)) => {
                let mut vec = Vec::with_capacity(32);
                vec.push(v);
                self.samples = QuantileSamples::I64(vec);
            }
            (QuantileSamples::Empty, CanonicalBorrowedValueV1::U64(v)) => {
                let mut vec = Vec::with_capacity(32);
                vec.push(v);
                self.samples = QuantileSamples::U64(vec);
            }
            (QuantileSamples::Empty, CanonicalBorrowedValueV1::Timestamp(v)) => {
                let mut vec = Vec::with_capacity(32);
                vec.push(v);
                self.samples = QuantileSamples::Timestamp(vec);
            }
            (QuantileSamples::Empty, other) => {
                let mut vec = Vec::with_capacity(32);
                vec.push(
                    other
                        .into_owned()
                        .map_err(|_| QueryExecutionError::InvalidProgram)?,
                );
                self.samples = QuantileSamples::General(vec);
            }
            (QuantileSamples::I64(vec), CanonicalBorrowedValueV1::I64(v)) => vec.push(v),
            (QuantileSamples::U64(vec), CanonicalBorrowedValueV1::U64(v)) => vec.push(v),
            (QuantileSamples::Timestamp(vec), CanonicalBorrowedValueV1::Timestamp(v)) => {
                vec.push(v);
            }
            (QuantileSamples::General(vec), other) => {
                vec.push(
                    other
                        .into_owned()
                        .map_err(|_| QueryExecutionError::InvalidProgram)?,
                );
            }
            (slot, other) => {
                let mut general = match std::mem::replace(slot, QuantileSamples::Empty) {
                    QuantileSamples::I64(v) => v.into_iter().map(CanonicalValue::I64).collect(),
                    QuantileSamples::U64(v) => v.into_iter().map(CanonicalValue::U64).collect(),
                    QuantileSamples::Timestamp(v) => {
                        v.into_iter().map(CanonicalValue::Timestamp).collect()
                    }
                    QuantileSamples::General(v) => v,
                    QuantileSamples::Empty => Vec::new(),
                };
                general.push(
                    other
                        .into_owned()
                        .map_err(|_| QueryExecutionError::InvalidProgram)?,
                );
                *slot = QuantileSamples::General(general);
            }
        }
        Ok(())
    }

    fn select_percentile(
        &mut self,
        percentile: usize,
        shared: bool,
        fuel: &mut AggregateExecutionFuel,
    ) -> Result<Option<CanonicalValue>, QueryExecutionError> {
        fuel.consume_state(self.state_bytes)?;
        match &mut self.samples {
            QuantileSamples::Empty => Ok(None),
            QuantileSamples::I64(vec) => {
                if vec.is_empty() {
                    return Ok(None);
                }
                let rank = (percentile * vec.len()).div_ceil(100);
                let idx = rank.saturating_sub(1).min(vec.len() - 1);
                if shared {
                    if !self.sorted {
                        vec.sort_unstable();
                        self.sorted = true;
                    }
                    Ok(Some(CanonicalValue::I64(vec[idx])))
                } else {
                    let (_, selected, _) = vec.select_nth_unstable(idx);
                    Ok(Some(CanonicalValue::I64(*selected)))
                }
            }
            QuantileSamples::U64(vec) => {
                if vec.is_empty() {
                    return Ok(None);
                }
                let rank = (percentile * vec.len()).div_ceil(100);
                let idx = rank.saturating_sub(1).min(vec.len() - 1);
                if shared {
                    if !self.sorted {
                        vec.sort_unstable();
                        self.sorted = true;
                    }
                    Ok(Some(CanonicalValue::U64(vec[idx])))
                } else {
                    let (_, selected, _) = vec.select_nth_unstable(idx);
                    Ok(Some(CanonicalValue::U64(*selected)))
                }
            }
            QuantileSamples::Timestamp(vec) => {
                if vec.is_empty() {
                    return Ok(None);
                }
                let rank = (percentile * vec.len()).div_ceil(100);
                let idx = rank.saturating_sub(1).min(vec.len() - 1);
                if shared {
                    if !self.sorted {
                        vec.sort_unstable();
                        self.sorted = true;
                    }
                    Ok(Some(CanonicalValue::Timestamp(vec[idx])))
                } else {
                    let (_, selected, _) = vec.select_nth_unstable(idx);
                    Ok(Some(CanonicalValue::Timestamp(*selected)))
                }
            }
            QuantileSamples::General(vec) => {
                if vec.is_empty() {
                    return Ok(None);
                }
                let rank = (percentile * vec.len()).div_ceil(100);
                let idx = rank.saturating_sub(1).min(vec.len() - 1);
                let mut order_err = None;
                if shared {
                    if !self.sorted {
                        vec.sort_unstable_by(|left, right| {
                            match aggregate_scalar_order(left, right) {
                                Ok(ord) => ord,
                                Err(err) => {
                                    if order_err.is_none() {
                                        order_err = Some(err);
                                    }
                                    Ordering::Equal
                                }
                            }
                        });
                        if let Some(err) = order_err {
                            return Err(err);
                        }
                        self.sorted = true;
                    }
                    Ok(Some(vec[idx].clone()))
                } else {
                    let (_, selected, _) =
                        vec.select_nth_unstable_by(
                            idx,
                            |left, right| match aggregate_scalar_order(left, right) {
                                Ok(ord) => ord,
                                Err(err) => {
                                    if order_err.is_none() {
                                        order_err = Some(err);
                                    }
                                    Ordering::Equal
                                }
                            },
                        );
                    if let Some(err) = order_err {
                        return Err(err);
                    }
                    Ok(Some(selected.clone()))
                }
            }
        }
    }
}

enum MeasureAcc {
    Count(u64),
    CountPresent(u64),
    Sum {
        scale: u8,
        coefficient: i128,
    },
    Mean {
        scale: u8,
        coefficient: i128,
        count: u64,
    },
    Stddev {
        scale: u8,
        anchor: Option<i128>,
        sum_delta: i128,
        sum_delta_sq: (u128, u128),
        count: u128,
    },
    Min(Option<CanonicalValue>),
    Max(Option<CanonicalValue>),
    Any(bool),
    All(bool),
    First(Option<CanonicalValue>),
    Last(LastSlot),
    QuantileRef {
        quantile_slot: usize,
        percentile: usize,
        shared: bool,
    },
    Collect {
        distinct_only: bool,
        values: Vec<CanonicalValue>,
        seen: BTreeSet<Vec<u8>>,
        state_bytes: usize,
    },
    CountDistinct {
        present_only: bool,
        values: Vec<CanonicalValue>,
        seen: BTreeSet<Vec<u8>>,
        count: usize,
        state_bytes: usize,
    },
}

#[derive(Clone, Copy)]
enum MeasureKind {
    Count,
    CountPresent,
    Sum(u8),
    Mean(u8),
    Stddev(u8),
    Min,
    Max,
    Any,
    All,
    First,
    Last,
    Quantile {
        quantile_slot: usize,
        percentile: usize,
        shared: bool,
    },
    Collect {
        distinct_only: bool,
    },
    CountDistinct {
        present_only: bool,
    },
}

struct MeasureSpec {
    kind: MeasureKind,
    filter_slot: Option<usize>,
    input_pos: Option<usize>,
    optional_nested_result: bool,
}

struct QuantileSlotSpec {
    input_pos: usize,
    filter_slot: Option<usize>,
}

struct GroupState {
    encoded_key: Vec<u8>,
    key_values: Vec<CanonicalValue>,
    row_count: usize,
    measures: Vec<MeasureAcc>,
    quantiles: Vec<QuantileSlotState>,
}

impl GroupState {
    fn new(
        encoded_key: Vec<u8>,
        key_values: Vec<CanonicalValue>,
        measure_specs: &[MeasureSpec],
        quantile_count: usize,
    ) -> Self {
        let mut measures = Vec::with_capacity(measure_specs.len());
        for spec in measure_specs {
            let acc = match spec.kind {
                MeasureKind::Count => MeasureAcc::Count(0),
                MeasureKind::CountPresent => MeasureAcc::CountPresent(0),
                MeasureKind::Sum(scale) => MeasureAcc::Sum {
                    scale,
                    coefficient: 0,
                },
                MeasureKind::Mean(scale) => MeasureAcc::Mean {
                    scale,
                    coefficient: 0,
                    count: 0,
                },
                MeasureKind::Stddev(scale) => MeasureAcc::Stddev {
                    scale,
                    anchor: None,
                    sum_delta: 0,
                    sum_delta_sq: (0, 0),
                    count: 0,
                },
                MeasureKind::Min => MeasureAcc::Min(None),
                MeasureKind::Max => MeasureAcc::Max(None),
                MeasureKind::Any => MeasureAcc::Any(false),
                MeasureKind::All => MeasureAcc::All(true),
                MeasureKind::First => MeasureAcc::First(None),
                MeasureKind::Last => MeasureAcc::Last(LastSlot::Empty),
                MeasureKind::Quantile {
                    quantile_slot,
                    percentile,
                    shared,
                } => MeasureAcc::QuantileRef {
                    quantile_slot,
                    percentile,
                    shared,
                },
                MeasureKind::Collect { distinct_only } => MeasureAcc::Collect {
                    distinct_only,
                    values: Vec::new(),
                    seen: BTreeSet::new(),
                    state_bytes: 0,
                },
                MeasureKind::CountDistinct { present_only } => MeasureAcc::CountDistinct {
                    present_only,
                    values: Vec::new(),
                    seen: BTreeSet::new(),
                    count: 0,
                    state_bytes: 0,
                },
            };
            measures.push(acc);
        }
        let mut quantiles = Vec::with_capacity(quantile_count);
        for _ in 0..quantile_count {
            quantiles.push(QuantileSlotState::new());
        }
        Self {
            encoded_key,
            key_values,
            row_count: 0,
            measures,
            quantiles,
        }
    }

    #[inline]
    fn ingest_row(
        &mut self,
        row_slots: &[CanonicalBorrowedValueV1<'_>],
        filter_mask: u64,
        measure_specs: &[MeasureSpec],
        quantile_specs: &[QuantileSlotSpec],
        max_distinct: usize,
        scratch_encode: &mut Vec<u8>,
    ) -> Result<(), QueryExecutionError> {
        self.row_count = self
            .row_count
            .checked_add(1)
            .ok_or(QueryExecutionError::BoundExceeded)?;

        for (q_state, q_spec) in self.quantiles.iter_mut().zip(quantile_specs) {
            if let Some(slot) = q_spec.filter_slot
                && (filter_mask & (1_u64 << slot)) == 0
            {
                continue;
            }
            let value = *row_slots
                .get(q_spec.input_pos)
                .ok_or(QueryExecutionError::InvalidProgram)?;
            q_state.push(value)?;
        }

        for (acc, spec) in self.measures.iter_mut().zip(measure_specs) {
            if let Some(slot) = spec.filter_slot
                && (filter_mask & (1_u64 << slot)) == 0
            {
                continue;
            }
            match acc {
                MeasureAcc::Count(count) => {
                    *count = count
                        .checked_add(1)
                        .ok_or(QueryExecutionError::BoundExceeded)?;
                }
                MeasureAcc::CountPresent(count) => {
                    let pos = spec.input_pos.ok_or(QueryExecutionError::InvalidProgram)?;
                    let value = *row_slots
                        .get(pos)
                        .ok_or(QueryExecutionError::InvalidProgram)?;
                    if !matches!(value, CanonicalBorrowedValueV1::Null) {
                        *count = count
                            .checked_add(1)
                            .ok_or(QueryExecutionError::AggregateOverflow)?;
                    }
                }
                MeasureAcc::Sum { scale, coefficient } => {
                    let pos = spec.input_pos.ok_or(QueryExecutionError::InvalidProgram)?;
                    let value = *row_slots
                        .get(pos)
                        .ok_or(QueryExecutionError::InvalidProgram)?;
                    let contribution = match value {
                        CanonicalBorrowedValueV1::Null => continue,
                        CanonicalBorrowedValueV1::I64(v) => i128::from(v),
                        CanonicalBorrowedValueV1::U64(v) => i128::from(v),
                        CanonicalBorrowedValueV1::Decimal(v) if v.spec().scale() == *scale => {
                            v.coefficient()
                        }
                        CanonicalBorrowedValueV1::Money(v)
                            if v.amount().spec().scale() == *scale =>
                        {
                            v.amount().coefficient()
                        }
                        _ => return Err(QueryExecutionError::InvalidProgram),
                    };
                    *coefficient = coefficient
                        .checked_add(contribution)
                        .ok_or(QueryExecutionError::AggregateOverflow)?;
                }
                MeasureAcc::Mean {
                    scale,
                    coefficient,
                    count,
                } => {
                    let pos = spec.input_pos.ok_or(QueryExecutionError::InvalidProgram)?;
                    let value = *row_slots
                        .get(pos)
                        .ok_or(QueryExecutionError::InvalidProgram)?;
                    let contribution = match value {
                        CanonicalBorrowedValueV1::Null => continue,
                        CanonicalBorrowedValueV1::I64(v) => i128::from(v),
                        CanonicalBorrowedValueV1::U64(v) => i128::from(v),
                        CanonicalBorrowedValueV1::Decimal(v) if v.spec().scale() == *scale => {
                            v.coefficient()
                        }
                        CanonicalBorrowedValueV1::Money(v)
                            if v.amount().spec().scale() == *scale =>
                        {
                            v.amount().coefficient()
                        }
                        _ => return Err(QueryExecutionError::InvalidProgram),
                    };
                    *coefficient = coefficient
                        .checked_add(contribution)
                        .ok_or(QueryExecutionError::AggregateOverflow)?;
                    *count = count
                        .checked_add(1)
                        .ok_or(QueryExecutionError::AggregateOverflow)?;
                }
                MeasureAcc::Stddev {
                    scale,
                    anchor,
                    sum_delta,
                    sum_delta_sq,
                    count,
                } => {
                    let pos = spec.input_pos.ok_or(QueryExecutionError::InvalidProgram)?;
                    let value = *row_slots
                        .get(pos)
                        .ok_or(QueryExecutionError::InvalidProgram)?;
                    let contribution = match value {
                        CanonicalBorrowedValueV1::Null => continue,
                        CanonicalBorrowedValueV1::I64(v) => i128::from(v),
                        CanonicalBorrowedValueV1::U64(v) => i128::from(v),
                        CanonicalBorrowedValueV1::Decimal(v) if v.spec().scale() == *scale => {
                            v.coefficient()
                        }
                        CanonicalBorrowedValueV1::Money(v)
                            if v.amount().spec().scale() == *scale =>
                        {
                            v.amount().coefficient()
                        }
                        _ => return Err(QueryExecutionError::InvalidProgram),
                    };
                    let base = *anchor.get_or_insert(contribution);
                    let delta = contribution
                        .checked_sub(base)
                        .ok_or(QueryExecutionError::AggregateOverflow)?;
                    *sum_delta = sum_delta
                        .checked_add(delta)
                        .ok_or(QueryExecutionError::AggregateOverflow)?;
                    let abs_delta = delta.unsigned_abs();
                    let sq = u128_widening_mul(abs_delta, abs_delta);
                    *sum_delta_sq = u256_checked_add(*sum_delta_sq, sq)
                        .ok_or(QueryExecutionError::AggregateOverflow)?;
                    *count = count
                        .checked_add(1)
                        .ok_or(QueryExecutionError::AggregateOverflow)?;
                }
                MeasureAcc::Min(selected) => {
                    let pos = spec.input_pos.ok_or(QueryExecutionError::InvalidProgram)?;
                    let value = *row_slots
                        .get(pos)
                        .ok_or(QueryExecutionError::InvalidProgram)?;
                    let replace = match selected {
                        None => true,
                        Some(current) => {
                            borrowed_aggregate_scalar_order(value, current)? == Ordering::Less
                        }
                    };
                    if replace {
                        *selected = Some(
                            value
                                .into_owned()
                                .map_err(|_| QueryExecutionError::InvalidProgram)?,
                        );
                    }
                }
                MeasureAcc::Max(selected) => {
                    let pos = spec.input_pos.ok_or(QueryExecutionError::InvalidProgram)?;
                    let value = *row_slots
                        .get(pos)
                        .ok_or(QueryExecutionError::InvalidProgram)?;
                    let replace = match selected {
                        None => true,
                        Some(current) => {
                            borrowed_aggregate_scalar_order(value, current)? == Ordering::Greater
                        }
                    };
                    if replace {
                        *selected = Some(
                            value
                                .into_owned()
                                .map_err(|_| QueryExecutionError::InvalidProgram)?,
                        );
                    }
                }
                MeasureAcc::Any(result) => {
                    let pos = spec.input_pos.ok_or(QueryExecutionError::InvalidProgram)?;
                    match *row_slots
                        .get(pos)
                        .ok_or(QueryExecutionError::InvalidProgram)?
                    {
                        CanonicalBorrowedValueV1::Null => continue,
                        CanonicalBorrowedValueV1::Bool(v) => *result |= v,
                        _ => return Err(QueryExecutionError::InvalidProgram),
                    }
                }
                MeasureAcc::All(result) => {
                    let pos = spec.input_pos.ok_or(QueryExecutionError::InvalidProgram)?;
                    match *row_slots
                        .get(pos)
                        .ok_or(QueryExecutionError::InvalidProgram)?
                    {
                        CanonicalBorrowedValueV1::Null => continue,
                        CanonicalBorrowedValueV1::Bool(v) => *result &= v,
                        _ => return Err(QueryExecutionError::InvalidProgram),
                    }
                }
                MeasureAcc::First(selected) => {
                    if selected.is_none() {
                        let pos = spec.input_pos.ok_or(QueryExecutionError::InvalidProgram)?;
                        let value = *row_slots
                            .get(pos)
                            .ok_or(QueryExecutionError::InvalidProgram)?;
                        if !matches!(value, CanonicalBorrowedValueV1::Null) {
                            *selected = Some(
                                value
                                    .into_owned()
                                    .map_err(|_| QueryExecutionError::InvalidProgram)?,
                            );
                        }
                    }
                }
                MeasureAcc::Last(slot) => {
                    let pos = spec.input_pos.ok_or(QueryExecutionError::InvalidProgram)?;
                    let value = *row_slots
                        .get(pos)
                        .ok_or(QueryExecutionError::InvalidProgram)?;
                    if !matches!(value, CanonicalBorrowedValueV1::Null) {
                        slot.set(value)?;
                    }
                }
                MeasureAcc::QuantileRef { .. } => {}
                MeasureAcc::Collect {
                    distinct_only,
                    values,
                    seen,
                    state_bytes,
                } => {
                    let pos = spec.input_pos.ok_or(QueryExecutionError::InvalidProgram)?;
                    let value = *row_slots
                        .get(pos)
                        .ok_or(QueryExecutionError::InvalidProgram)?;
                    if matches!(value, CanonicalBorrowedValueV1::Null) {
                        continue;
                    }
                    if *distinct_only {
                        if seen.is_empty() {
                            if values
                                .iter()
                                .any(|existing| borrowed_equals_canonical(value, existing))
                            {
                                continue;
                            }
                            if values.len() < 64 {
                                if values.len() >= max_distinct {
                                    return Err(QueryExecutionError::BoundExceeded);
                                }
                                let encoded_len = value
                                    .encoded_len()
                                    .map_err(|_| QueryExecutionError::InvalidProgram)?;
                                let cost = encoded_len
                                    .checked_add(32)
                                    .ok_or(QueryExecutionError::BoundExceeded)?;
                                *state_bytes = state_bytes
                                    .checked_add(cost)
                                    .ok_or(QueryExecutionError::BoundExceeded)?;
                                values.push(
                                    value
                                        .into_owned()
                                        .map_err(|_| QueryExecutionError::InvalidProgram)?,
                                );
                                continue;
                            }
                            for prior in values.iter() {
                                let prior_encoded = encode_canonical_value(prior)
                                    .map_err(|_| QueryExecutionError::InvalidProgram)?;
                                seen.insert(prior_encoded);
                            }
                        }
                        scratch_encode.clear();
                        value
                            .encode_into(scratch_encode)
                            .map_err(|_| QueryExecutionError::InvalidProgram)?;
                        if seen.contains(scratch_encode.as_slice()) {
                            continue;
                        }
                        if values.len() >= max_distinct {
                            return Err(QueryExecutionError::BoundExceeded);
                        }
                        let cost = scratch_encode
                            .len()
                            .checked_add(32)
                            .ok_or(QueryExecutionError::BoundExceeded)?;
                        *state_bytes = state_bytes
                            .checked_add(cost)
                            .ok_or(QueryExecutionError::BoundExceeded)?;
                        seen.insert(scratch_encode.clone());
                        values.push(
                            value
                                .into_owned()
                                .map_err(|_| QueryExecutionError::InvalidProgram)?,
                        );
                    } else {
                        if values.len() >= max_distinct {
                            return Err(QueryExecutionError::BoundExceeded);
                        }
                        let encoded_len = value
                            .encoded_len()
                            .map_err(|_| QueryExecutionError::InvalidProgram)?;
                        let cost = encoded_len
                            .checked_add(32)
                            .ok_or(QueryExecutionError::BoundExceeded)?;
                        *state_bytes = state_bytes
                            .checked_add(cost)
                            .ok_or(QueryExecutionError::BoundExceeded)?;
                        values.push(
                            value
                                .into_owned()
                                .map_err(|_| QueryExecutionError::InvalidProgram)?,
                        );
                    }
                }
                MeasureAcc::CountDistinct {
                    present_only,
                    values,
                    seen,
                    count,
                    state_bytes,
                } => {
                    let pos = spec.input_pos.ok_or(QueryExecutionError::InvalidProgram)?;
                    let value = *row_slots
                        .get(pos)
                        .ok_or(QueryExecutionError::InvalidProgram)?;
                    if *present_only && matches!(value, CanonicalBorrowedValueV1::Null) {
                        continue;
                    }
                    if seen.is_empty() {
                        if values
                            .iter()
                            .any(|existing| borrowed_equals_canonical(value, existing))
                        {
                            continue;
                        }
                        if values.len() < 64 {
                            if *count >= max_distinct {
                                return Err(QueryExecutionError::BoundExceeded);
                            }
                            let encoded_len = value
                                .encoded_len()
                                .map_err(|_| QueryExecutionError::InvalidProgram)?;
                            let cost = encoded_len
                                .checked_add(32)
                                .ok_or(QueryExecutionError::BoundExceeded)?;
                            *state_bytes = state_bytes
                                .checked_add(cost)
                                .ok_or(QueryExecutionError::BoundExceeded)?;
                            values.push(
                                value
                                    .into_owned()
                                    .map_err(|_| QueryExecutionError::InvalidProgram)?,
                            );
                            *count += 1;
                            continue;
                        }
                        for prior in values.iter() {
                            let prior_encoded = encode_canonical_value(prior)
                                .map_err(|_| QueryExecutionError::InvalidProgram)?;
                            seen.insert(prior_encoded);
                        }
                    }
                    scratch_encode.clear();
                    value
                        .encode_into(scratch_encode)
                        .map_err(|_| QueryExecutionError::InvalidProgram)?;
                    if seen.contains(scratch_encode.as_slice()) {
                        continue;
                    }
                    if *count >= max_distinct {
                        return Err(QueryExecutionError::BoundExceeded);
                    }
                    let cost = scratch_encode
                        .len()
                        .checked_add(32)
                        .ok_or(QueryExecutionError::BoundExceeded)?;
                    *state_bytes = state_bytes
                        .checked_add(cost)
                        .ok_or(QueryExecutionError::BoundExceeded)?;
                    seen.insert(scratch_encode.clone());
                    *count += 1;
                }
            }
        }
        Ok(())
    }

    fn finalize_cells(
        mut self,
        group_key_arcs: &[Option<Arc<str>>],
        measure_specs: &[MeasureSpec],
        fuel: &mut AggregateExecutionFuel,
    ) -> Result<(Vec<u8>, Vec<Option<QueryAggregateCell>>), QueryExecutionError> {
        let mut cells = Vec::with_capacity(group_key_arcs.len() + measure_specs.len());
        for (arc_name, value) in group_key_arcs.iter().zip(self.key_values) {
            if arc_name.is_some() {
                cells.push(Some(QueryAggregateCell::Canonical(value)));
            } else {
                cells.push(None);
            }
        }
        for (acc, spec) in self.measures.into_iter().zip(measure_specs) {
            fuel.consume_operations(self.row_count)?;
            let cell = match acc {
                MeasureAcc::Count(count) | MeasureAcc::CountPresent(count) => {
                    fuel.consume_state(std::mem::size_of::<u64>())?;
                    Some(QueryAggregateCell::Canonical(CanonicalValue::U64(count)))
                }
                MeasureAcc::Sum { scale, coefficient } => {
                    fuel.consume_state(std::mem::size_of::<i128>() + std::mem::size_of::<u8>())?;
                    Some(QueryAggregateCell::ExactDecimal { coefficient, scale })
                }
                MeasureAcc::Mean {
                    scale,
                    coefficient,
                    count,
                } => {
                    fuel.consume_state(
                        std::mem::size_of::<i128>()
                            + std::mem::size_of::<u8>()
                            + std::mem::size_of::<u64>(),
                    )?;
                    Some(QueryAggregateCell::ExactMean {
                        coefficient,
                        scale,
                        count,
                    })
                }
                MeasureAcc::Stddev {
                    scale,
                    sum_delta,
                    sum_delta_sq,
                    count,
                    ..
                } => {
                    fuel.consume_state(
                        std::mem::size_of::<i128>() * 2 + std::mem::size_of::<u64>(),
                    )?;
                    let coefficient = if count <= 1 {
                        0_i128
                    } else {
                        let n_sum_sq = u256_checked_mul_u128(sum_delta_sq, count)
                            .ok_or(QueryExecutionError::AggregateOverflow)?;
                        let sum_abs = sum_delta.unsigned_abs();
                        let sum_sq_total = u128_widening_mul(sum_abs, sum_abs);
                        let numerator = u256_saturating_sub(n_sum_sq, sum_sq_total);
                        let root = u256_isqrt(numerator);
                        let std_coeff = root / count;
                        i128::try_from(std_coeff)
                            .map_err(|_| QueryExecutionError::AggregateOverflow)?
                    };
                    Some(QueryAggregateCell::ExactDecimal { coefficient, scale })
                }
                MeasureAcc::Min(selected)
                | MeasureAcc::Max(selected)
                | MeasureAcc::First(selected) => {
                    if let Some(ref value) = selected {
                        fuel.consume_state(
                            canonical_value_encoded_len(value)
                                .map_err(|_| QueryExecutionError::InvalidProgram)?,
                        )?;
                    }
                    match selected {
                        Some(value) => Some(QueryAggregateCell::Canonical(value)),
                        None if spec.optional_nested_result => None,
                        None => Some(QueryAggregateCell::Canonical(CanonicalValue::Null)),
                    }
                }
                MeasureAcc::Last(slot) => {
                    let selected = slot.into_canonical()?;
                    if let Some(ref value) = selected {
                        fuel.consume_state(
                            canonical_value_encoded_len(value)
                                .map_err(|_| QueryExecutionError::InvalidProgram)?,
                        )?;
                    }
                    match selected {
                        Some(value) => Some(QueryAggregateCell::Canonical(value)),
                        None if spec.optional_nested_result => None,
                        None => Some(QueryAggregateCell::Canonical(CanonicalValue::Null)),
                    }
                }
                MeasureAcc::Any(result) | MeasureAcc::All(result) => {
                    fuel.consume_state(std::mem::size_of::<bool>())?;
                    Some(QueryAggregateCell::Canonical(CanonicalValue::Bool(result)))
                }
                MeasureAcc::QuantileRef {
                    quantile_slot,
                    percentile,
                    shared,
                } => {
                    let q_state = self
                        .quantiles
                        .get_mut(quantile_slot)
                        .ok_or(QueryExecutionError::InvalidProgram)?;
                    match q_state.select_percentile(percentile, shared, fuel)? {
                        Some(value) => Some(QueryAggregateCell::Canonical(value)),
                        None if spec.optional_nested_result => None,
                        None => Some(QueryAggregateCell::Canonical(CanonicalValue::Null)),
                    }
                }
                MeasureAcc::Collect {
                    values,
                    state_bytes,
                    ..
                } => {
                    fuel.consume_state(state_bytes)?;
                    let list = CanonicalList::new(values)
                        .map_err(|_| QueryExecutionError::BoundExceeded)?;
                    Some(QueryAggregateCell::Canonical(CanonicalValue::List(list)))
                }
                MeasureAcc::CountDistinct {
                    count, state_bytes, ..
                } => {
                    fuel.consume_state(state_bytes)?;
                    let count_u64 =
                        u64::try_from(count).map_err(|_| QueryExecutionError::BoundExceeded)?;
                    Some(QueryAggregateCell::Canonical(CanonicalValue::U64(
                        count_u64,
                    )))
                }
            };
            cells.push(cell);
        }
        Ok((self.encoded_key, cells))
    }
}

/// Attempts direct zero-allocation streaming evaluation for a single-step,
/// single-aggregate unprotected covered-index operational query.
///
/// Returns `Ok(None)` when the query or any scanned storage entry falls
/// outside the streaming fast path so the caller can fall back cleanly to
/// `execute_operational_page_in_snapshot`.
pub(crate) fn try_execute<H: OwnedSnapshotHandle>(
    program: &QueryAccessProgramV1,
    aggregates: &[OperationalAggregateV1],
    parameters: &QueryParameters,
    prior: Option<&QueryContinuation>,
    view: &mut StorageQueryView<'_, H>,
    policy: &PolicyScopedView,
) -> Result<Option<QueryOwnedSnapshot>, QueryExecutionError> {
    // Validate basic single-step, single-aggregate covered shape.
    if prior.is_some() || program.steps().len() != 1 || aggregates.len() != 1 {
        return Ok(None);
    }
    if !std::ptr::eq(aggregates, program.surface().aggregates())
        && aggregates != program.surface().aggregates()
    {
        return Ok(None);
    }
    let step = &program.steps()[0];
    let aggregate = &aggregates[0];
    let Some(layout) = step.covered_result_layout() else {
        return Ok(None);
    };
    if step.cardinality() != Cardinality::Many
        || !step.result_names().is_empty()
        || !step.dependencies().is_empty()
        || aggregate.source_binding() != step.binding()
        || aggregate.parent_binding().is_some()
        || matches!(step.row_limit(), QueryRowLimit::CandidateComplete { .. })
        || step_page_byte_budget_v1(step).is_some()
    {
        return Ok(None);
    }
    let QueryAccessKind::Index { index, .. } = step.access() else {
        return Ok(None);
    };
    if !matches!(
        policy.authority_for(step.internal_entity_id()),
        Some(RowAuthorityV1::Unprotected(_))
    ) || policy.has_row_policy_grant()
    {
        return Ok(None);
    }
    if step_has_inactive_optional_parameter_v1(step, program, parameters) {
        return Ok(None);
    }
    refuse_unservable_optional_presence(step, program, parameters)?;

    let Some(covered_plan): Option<Arc<CoveredScanPlan>> =
        view.covered_plan(step).map_err(map_storage_error)?
    else {
        return Ok(None);
    };
    if !covered_plan.rows_valid
        || !covered_plan.selected_prevalidated
        || covered_plan.has_lossy_index_predicate
    {
        return Ok(None);
    }
    let Some(expected_binding_bytes) = covered_plan.expected_binding_bytes.as_deref() else {
        return Ok(None);
    };
    let Some(step_predicate_positions) = covered_plan.predicate_positions.as_deref() else {
        return Ok(None);
    };
    let Some(schema) = step.internal_index_key_schema() else {
        return Ok(None);
    };
    if schema.has_retained_ordered_bytes(
        &covered_plan.retain_index_components,
        covered_plan.page_needs_entity_key,
    ) {
        return Ok(None);
    }

    let prepared_plan = prepared_executor_program_plan(program);
    let prepared_step = prepared_plan.steps.first();
    let prepared_agg = prepared_plan.aggregates.first().and_then(Option::as_ref);
    let fallback_selected;
    let fallback_agg_plan;
    let agg_plan = if let Some(plan) = prepared_agg {
        plan
    } else {
        fallback_selected = selected_aggregate_fields(program, aggregate)?;
        fallback_agg_plan =
            PreparedAggregatePlan::build(Some(program), aggregate, fallback_selected);
        &fallback_agg_plan
    };
    if agg_plan.selected.is_empty()
        || agg_plan.num_unique_filters > 64
        || agg_plan.active_measures.is_empty()
    {
        return Ok(None);
    }

    // Resolve group-key layout positions.
    let mut group_key_positions = Vec::with_capacity(aggregate.group_keys().len());
    for pos in &agg_plan.group_key_positions {
        let Some(pos) = *pos else {
            return Ok(None);
        };
        group_key_positions.push(pos);
    }

    // Bind step predicates, having, and measure filters upfront.
    let empty_bindings = BTreeMap::new();
    let step_predicates = bind_active_index_predicates(
        step,
        program,
        parameters,
        &empty_bindings,
        program.surface().candidates(),
    )?;
    if step_predicates.len() != step_predicate_positions.len() {
        return Ok(None);
    }
    let direction = access_direction(step).map_err(map_storage_error)?;
    let schedule = bound_index_range_schedule_v1(step, &step_predicates)?;
    if schedule.ranges().len() != 1 {
        return Ok(None);
    }

    let limit = resolve_row_limit(step, parameters)?;
    let page_limit = usize::try_from(limit).map_err(|_| QueryExecutionError::BoundExceeded)?;
    let maximum_groups = resolve_page_bound(aggregate.maximum_groups(), parameters)?;
    let accumulation_ceiling = if aggregate.having().is_empty() && aggregate.order_by().is_empty() {
        maximum_groups
    } else {
        u64::from(riffdb_types::MAX_AGGREGATE_DISTINCT_VALUES_V1)
    };

    let dynamic_having;
    let bound_having: &[BoundPredicate] = if aggregate.having().is_empty() {
        &[]
    } else if let Some(static_having) = &agg_plan.static_bound_having {
        static_having
    } else {
        dynamic_having = bind_aggregate_predicates(
            aggregate.having(),
            parameters,
            &empty_bindings,
            program.surface().candidates(),
            None,
        )?;
        &dynamic_having
    };

    let dynamic_measure_filters = if agg_plan.all_measure_filters_static {
        Vec::new()
    } else {
        let mut filters = Vec::with_capacity(agg_plan.active_measures.len());
        for prepared_measure in &agg_plan.active_measures {
            let measure = &aggregate.measures()[prepared_measure.measure_index];
            let filter =
                if measure.filter().is_empty() || prepared_measure.static_bound_filter.is_some() {
                    None
                } else {
                    Some(bind_aggregate_predicates(
                        measure.filter(),
                        parameters,
                        &empty_bindings,
                        program.surface().candidates(),
                        None,
                    )?)
                };
            filters.push(filter);
        }
        filters
    };

    let can_cache_aggregate = view.head > 0 && !crate::has_materialized_sibling_mcp_bytes_v1();
    let probe_hash = if can_cache_aggregate {
        compute_aggregate_probe_hash(
            view.executor_id,
            Arc::as_ptr(&covered_plan) as usize,
            page_limit,
            maximum_groups,
            &step_predicates,
            bound_having,
            &dynamic_measure_filters,
        )
    } else {
        0
    };
    if can_cache_aggregate {
        let probe = CoveredAggregateProbe {
            probe_hash,
            executor_id: view.executor_id,
            plan: &covered_plan,
            page_limit,
            maximum_groups,
            step_predicates: &step_predicates,
            bound_having,
            dynamic_measure_filters: &dynamic_measure_filters,
        };
        if let Some(hit) = LOCAL_COVERED_AGGREGATE_CACHE.with(|cache| {
            let guard = cache.try_borrow().ok()?;
            let cached = guard.find(&probe)?;
            let same_partition_epoch = cached.head == view.head
                || (cached.epoch > 0
                    && view.snapshot.index_epoch(&cached.target).ok() == Some(cached.epoch));
            same_partition_epoch.then(|| cached.materialize_snapshot(view.application_head()))
        }) {
            return Ok(Some(hit));
        }
        if let Some(shared_entry) = lookup_shared_covered_aggregate(&probe) {
            let same_partition_epoch = shared_entry.head == view.head
                || (shared_entry.epoch > 0
                    && view.snapshot.index_epoch(&shared_entry.target).ok()
                        == Some(shared_entry.epoch));
            if same_partition_epoch {
                let hit = shared_entry.materialize_snapshot(view.application_head());
                LOCAL_COVERED_AGGREGATE_CACHE.with(|cache| {
                    if let Ok(mut guard) = cache.try_borrow_mut() {
                        guard.insert(shared_entry);
                    }
                });
                return Ok(Some(hit));
            }
        }
    }

    type FilterSlot<'f> = (&'f [BoundPredicate], &'f [usize]);
    let mut unique_filters: Vec<Option<FilterSlot<'_>>> = vec![None; agg_plan.num_unique_filters];
    let mut measure_specs = Vec::with_capacity(agg_plan.active_measures.len());
    let mut quantile_specs: Vec<QuantileSlotSpec> = Vec::new();

    for (idx, prepared_measure) in agg_plan.active_measures.iter().enumerate() {
        let measure = &aggregate.measures()[prepared_measure.measure_index];
        let bound_filter = if let Some(static_filter) = &prepared_measure.static_bound_filter {
            Some(static_filter.as_ref())
        } else {
            dynamic_measure_filters.get(idx).and_then(Option::as_deref)
        };
        let filter_slot = if let Some(filter) = bound_filter {
            let Some(slot) = prepared_measure.filter_slot else {
                return Ok(None);
            };
            let Some(positions) = prepared_measure.filter_positions.as_deref() else {
                return Ok(None);
            };
            if positions.len() != filter.len() {
                return Ok(None);
            }
            if unique_filters[slot].is_none() {
                unique_filters[slot] = Some((filter, positions));
            }
            Some(slot)
        } else {
            None
        };

        let input_pos = if measure.input_field().is_some() {
            let Some(pos) = prepared_measure.input_field_pos else {
                return Ok(None);
            };
            Some(pos)
        } else {
            None
        };

        let optional_nested_result = matches!(
            measure.result_type(),
            NamedTypeSchema::Optional(inner)
                if matches!(inner.as_ref(), NamedTypeSchema::Optional(_))
        );

        let kind = match measure.function() {
            OperationalAggregateFunctionV1::Median
            | OperationalAggregateFunctionV1::P90
            | OperationalAggregateFunctionV1::P95
            | OperationalAggregateFunctionV1::P99 => {
                let Some(pos) = input_pos else {
                    return Ok(None);
                };
                let percentile = match measure.function() {
                    OperationalAggregateFunctionV1::Median => 50,
                    OperationalAggregateFunctionV1::P90 => 90,
                    OperationalAggregateFunctionV1::P95 => 95,
                    OperationalAggregateFunctionV1::P99 => 99,
                    _ => return Ok(None),
                };
                let quantile_slot = if let Some(existing) = quantile_specs
                    .iter()
                    .position(|q| q.input_pos == pos && q.filter_slot == filter_slot)
                {
                    existing
                } else {
                    let slot = quantile_specs.len();
                    quantile_specs.push(QuantileSlotSpec {
                        input_pos: pos,
                        filter_slot,
                    });
                    slot
                };
                MeasureKind::Quantile {
                    quantile_slot,
                    percentile,
                    shared: prepared_measure.shares_quantile_input,
                }
            }
            OperationalAggregateFunctionV1::First => MeasureKind::First,
            OperationalAggregateFunctionV1::Last => MeasureKind::Last,
            OperationalAggregateFunctionV1::Stddev => {
                let scale = match prepared_measure.scale {
                    Some(scale) => scale,
                    None => aggregate_sum_scale(measure.result_type())?,
                };
                MeasureKind::Stddev(scale)
            }
            OperationalAggregateFunctionV1::Collect => MeasureKind::Collect {
                distinct_only: false,
            },
            OperationalAggregateFunctionV1::CollectDistinct => MeasureKind::Collect {
                distinct_only: true,
            },
            other => match other.semantic_identity() {
                AggregateSemanticIdentityV1::Count => MeasureKind::Count,
                AggregateSemanticIdentityV1::CountPresent => MeasureKind::CountPresent,
                AggregateSemanticIdentityV1::Sum => {
                    let scale = match prepared_measure.scale {
                        Some(scale) => scale,
                        None => aggregate_sum_scale(measure.result_type())?,
                    };
                    MeasureKind::Sum(scale)
                }
                AggregateSemanticIdentityV1::Mean => {
                    let scale = match prepared_measure.scale {
                        Some(scale) => scale,
                        None => aggregate_mean_scale(measure.result_type())?,
                    };
                    MeasureKind::Mean(scale)
                }
                AggregateSemanticIdentityV1::Min => MeasureKind::Min,
                AggregateSemanticIdentityV1::Max => MeasureKind::Max,
                AggregateSemanticIdentityV1::Any => MeasureKind::Any,
                AggregateSemanticIdentityV1::All => MeasureKind::All,
                AggregateSemanticIdentityV1::CountDistinct => MeasureKind::CountDistinct {
                    present_only: false,
                },
                AggregateSemanticIdentityV1::CountDistinctPresent => {
                    MeasureKind::CountDistinct { present_only: true }
                }
                AggregateSemanticIdentityV1::ExactCount => return Ok(None),
            },
        };

        measure_specs.push(MeasureSpec {
            kind,
            filter_slot,
            input_pos,
            optional_nested_result,
        });
    }

    // Resolve partition target and index epoch.
    let partition_value = partition_value_at(
        program,
        step,
        &step_predicates,
        covered_plan.partition_predicate_index,
    )
    .map_err(map_storage_error)?;
    let Some(index_id) = step.internal_index_id() else {
        return Ok(None);
    };
    let coerced_partition = coerce_point_key_component_value(
        step.internal_partition_key_schema(),
        0,
        partition_value.clone(),
    )
    .ok_or(QueryExecutionError::InvalidProgram)?;
    let partition = step
        .internal_partition_key_schema()
        .encode_partition(std::slice::from_ref(&coerced_partition))
        .map_err(|_| QueryExecutionError::InvalidProgram)?;
    let target = PartitionIndexTarget::new(partition, index_id);
    let epoch = view
        .snapshot
        .index_epoch(&target)
        .map_err(map_storage_error)?;

    let mut fuel = QueryExecutionFuel::from_cost(program.cost());
    fuel.step()?;

    let mut agg_fuel = AggregateExecutionFuel::new(aggregate);
    let is_ungrouped = aggregate.group_keys().is_empty();
    let max_distinct = agg_fuel.maximum_distinct_values_per_measure;

    let mut ungrouped_state = if is_ungrouped {
        agg_fuel.consume_state(1)?;
        Some(GroupState::new(
            Vec::new(),
            Vec::new(),
            &measure_specs,
            quantile_specs.len(),
        ))
    } else {
        None
    };
    let mut groups: Vec<GroupState> = Vec::new();
    let mut group_hash_table: Vec<u32> = Vec::new();
    let mut last_group_idx = usize::MAX;
    let mut last_day_bucket: Option<(i64, i64, CanonicalValue, [u8; 17])> = None;
    let mut encoded_key_buf = Vec::<u8>::with_capacity(64);
    let mut scratch_encode = Vec::<u8>::with_capacity(64);

    let field_count = layout.fields().len();
    let expected_cover_ids = &covered_plan.expected_cover_ids;
    let expected_part_bytes = target.partition_key().as_bytes();
    let retain_index = &covered_plan.retain_index_components;
    let needs_entity_key = covered_plan.page_needs_entity_key;
    let cover_to_layout = &covered_plan.cover_field_to_layout_pos;
    let index_to_layout = &covered_plan.index_field_to_layout_pos;
    let entity_to_layout = &covered_plan.entity_field_to_layout_pos;
    let scan_ceiling =
        usize::try_from(MAX_QUERY_SCANNED_ROWS).map_err(|_| QueryExecutionError::BoundExceeded)?;
    let fetch_limit = page_limit.saturating_add(1);

    let range = &schedule.ranges()[0];
    let mut physical = 0usize;
    let mut eligible = 0usize;
    let mut matched_rows = 0usize;
    let mut has_more = false;
    let mut last_page_key = Vec::<u8>::new();
    let mut has_last_page_key = false;
    let mut exec_error: Option<QueryExecutionError> = None;

    if let Some(window) = range.resume_window(direction, None, false) {
        let mut lower_after: Option<Vec<u8>> = None;
        let mut last_visited_key = Vec::<u8>::new();
        loop {
            let remaining = scan_ceiling.saturating_sub(physical);
            if remaining == 0 {
                return Err(QueryExecutionError::BoundExceeded);
            }
            let request_limit = u16::try_from(
                remaining
                    .min(riffdb_storage_api::MAX_SCAN_PAGE_ENTRIES)
                    .min(fetch_limit.saturating_sub(matched_rows).max(1)),
            )
            .ok()
            .and_then(StorageScanLimit::new)
            .ok_or(QueryExecutionError::BoundExceeded)?;
            let request = SnapshotIndexRangeRequestV1::new(
                window.start_inclusive().to_vec(),
                !window.skip_start_equal(),
                window.end_exclusive().to_vec(),
                window.include_end_equal(),
                storage_direction(direction),
                lower_after.take(),
                request_limit,
            )
            .map_err(|_| QueryExecutionError::InvalidProgram)?;

            last_visited_key.clear();
            let mut stream_stopped = false;

            let streamed = view
                .snapshot
                .stream_snapshot_index_range_raw(&request, &mut |physical_key, encoded| {
                    let Some(borrowed) =
                        riffdb_storage_api::proto_codec::inspect_compact_index_entry_v2(encoded)
                            .map_err(|_| corrupt_storage())?
                    else {
                        return Ok(BorrowedIndexScanControlV1::Fallback);
                    };
                    if borrowed.index_entry_key != physical_key {
                        return Err(corrupt_storage());
                    }
                    if borrowed.index_schema_binding_bytes != expected_binding_bytes {
                        return Ok(BorrowedIndexScanControlV1::Fallback);
                    }
                    physical = physical.checked_add(1).ok_or_else(limit_storage)?;
                    last_visited_key.clear();
                    last_visited_key.extend_from_slice(physical_key);
                    if borrowed.partition_key != expected_part_bytes {
                        return Ok(BorrowedIndexScanControlV1::Continue);
                    }
                    eligible = eligible.checked_add(1).ok_or_else(limit_storage)?;

                    let mut stack_slots = [CanonicalBorrowedValueV1::Null; 32];
                    let mut heap_slots: Vec<CanonicalBorrowedValueV1<'_>>;
                    let row_slots: &mut [CanonicalBorrowedValueV1<'_>] = if field_count <= 32 {
                        &mut stack_slots[..field_count]
                    } else {
                        heap_slots = vec![CanonicalBorrowedValueV1::Null; field_count];
                        &mut heap_slots[..]
                    };

                    let key_visit = schema.visit_index_bytes_selective(
                        physical_key,
                        retain_index,
                        needs_entity_key,
                        |is_entity, idx, val| -> Result<(), StorageError> {
                            let mapping = if is_entity {
                                entity_to_layout
                            } else {
                                index_to_layout
                            };
                            for &(i, pos) in mapping {
                                if i == idx {
                                    row_slots[pos] = val;
                                }
                            }
                            Ok(())
                        },
                    );
                    match key_visit {
                        Ok(()) => {}
                        Err(Ok(_)) => return Err(corrupt_storage()),
                        Err(Err(err)) => return Err(err),
                    }

                    let mut cover_idx = 0usize;
                    let cover_visit = riffdb_types::visit_canonical_record_fields_v1(
                        borrowed.canonical_covered_values,
                        |field_id, val| -> Result<(), StorageError> {
                            if expected_cover_ids.get(cover_idx) != Some(&field_id) {
                                return Err(invariant_storage());
                            }
                            if let Some(pos) = cover_to_layout[cover_idx] {
                                row_slots[pos] = val;
                            }
                            cover_idx += 1;
                            Ok(())
                        },
                    );
                    match cover_visit {
                        Ok(()) => {}
                        Err(Ok(_)) => return Err(corrupt_storage()),
                        Err(Err(err)) => return Err(err),
                    }
                    if cover_idx != expected_cover_ids.len() {
                        return Err(invariant_storage());
                    }

                    match borrowed_predicates_match(
                        row_slots,
                        &step_predicates,
                        step_predicate_positions,
                    ) {
                        Ok(true) => {}
                        Ok(false) => return Ok(BorrowedIndexScanControlV1::Continue),
                        Err(err) => {
                            exec_error = Some(err);
                            stream_stopped = true;
                            return Ok(BorrowedIndexScanControlV1::Stop);
                        }
                    }

                    if matched_rows >= page_limit {
                        has_more = true;
                        stream_stopped = true;
                        return Ok(BorrowedIndexScanControlV1::Stop);
                    }
                    matched_rows += 1;
                    last_page_key.clear();
                    last_page_key.extend_from_slice(physical_key);
                    has_last_page_key = true;

                    let mut filter_mask = 0_u64;
                    for (slot, spec) in unique_filters.iter().enumerate() {
                        if let Some((preds, positions)) = spec {
                            match borrowed_predicates_match(row_slots, preds, positions) {
                                Ok(true) => filter_mask |= 1_u64 << slot,
                                Ok(false) => {}
                                Err(err) => {
                                    exec_error = Some(err);
                                    stream_stopped = true;
                                    return Ok(BorrowedIndexScanControlV1::Stop);
                                }
                            }
                        }
                    }

                    if let Some(state) = ungrouped_state.as_mut() {
                        if let Err(err) = state.ingest_row(
                            row_slots,
                            filter_mask,
                            &measure_specs,
                            &quantile_specs,
                            max_distinct,
                            &mut scratch_encode,
                        ) {
                            exec_error = Some(err);
                            stream_stopped = true;
                            return Ok(BorrowedIndexScanControlV1::Stop);
                        }
                        return Ok(BorrowedIndexScanControlV1::Continue);
                    }

                    // Grouped aggregate: encode canonical group key into reusable buffer.
                    encoded_key_buf.clear();
                    for (key, &key_pos) in aggregate.group_keys().iter().zip(&group_key_positions) {
                        let raw = row_slots[key_pos];
                        if key.time_bucket() == Some(OperationalAggregateTimeBucketV1::Day)
                            && let CanonicalBorrowedValueV1::Timestamp(ts) = raw
                        {
                            let secs = ts.seconds();
                            if let Some((start, end, _, ref encoded_bytes)) = last_day_bucket
                                && secs >= start
                                && secs < end
                            {
                                encoded_key_buf.extend_from_slice(encoded_bytes);
                                continue;
                            }
                            let truncated = match borrowed_truncate_temporal(
                                raw,
                                Some(OperationalAggregateTimeBucketV1::Day),
                            ) {
                                Ok(v) => v,
                                Err(err) => {
                                    exec_error = Some(err);
                                    stream_stopped = true;
                                    return Ok(BorrowedIndexScanControlV1::Stop);
                                }
                            };
                            let len_pos = encoded_key_buf.len();
                            encoded_key_buf.extend_from_slice(&[0u8; 4]);
                            if truncated.encode_into(&mut encoded_key_buf).is_err() {
                                exec_error = Some(QueryExecutionError::InvalidProgram);
                                stream_stopped = true;
                                return Ok(BorrowedIndexScanControlV1::Stop);
                            }
                            let Ok(value_len) = u32::try_from(encoded_key_buf.len() - len_pos - 4)
                            else {
                                exec_error = Some(QueryExecutionError::BoundExceeded);
                                stream_stopped = true;
                                return Ok(BorrowedIndexScanControlV1::Stop);
                            };
                            encoded_key_buf[len_pos..len_pos + 4]
                                .copy_from_slice(&value_len.to_be_bytes());
                            if let CanonicalBorrowedValueV1::Timestamp(day_ts) = truncated
                                && encoded_key_buf.len() - len_pos == 17
                                && let Some(day_end) = day_ts.seconds().checked_add(86_400)
                            {
                                let mut fixed = [0u8; 17];
                                fixed.copy_from_slice(&encoded_key_buf[len_pos..len_pos + 17]);
                                last_day_bucket = Some((
                                    day_ts.seconds(),
                                    day_end,
                                    CanonicalValue::Timestamp(day_ts),
                                    fixed,
                                ));
                            }
                            continue;
                        }
                        let len_pos = encoded_key_buf.len();
                        encoded_key_buf.extend_from_slice(&[0u8; 4]);
                        let effective = match borrowed_truncate_temporal(raw, key.time_bucket()) {
                            Ok(v) => v,
                            Err(err) => {
                                exec_error = Some(err);
                                stream_stopped = true;
                                return Ok(BorrowedIndexScanControlV1::Stop);
                            }
                        };
                        if effective.encode_into(&mut encoded_key_buf).is_err() {
                            exec_error = Some(QueryExecutionError::InvalidProgram);
                            stream_stopped = true;
                            return Ok(BorrowedIndexScanControlV1::Stop);
                        }
                        let Ok(value_len) = u32::try_from(encoded_key_buf.len() - len_pos - 4)
                        else {
                            exec_error = Some(QueryExecutionError::BoundExceeded);
                            stream_stopped = true;
                            return Ok(BorrowedIndexScanControlV1::Stop);
                        };
                        encoded_key_buf[len_pos..len_pos + 4]
                            .copy_from_slice(&value_len.to_be_bytes());
                    }

                    let active_groups = groups.len();
                    let found_idx = if last_group_idx < active_groups
                        && groups[last_group_idx].encoded_key.as_slice()
                            == encoded_key_buf.as_slice()
                    {
                        Some(last_group_idx)
                    } else {
                        let tail_start = active_groups.saturating_sub(4);
                        if let Some(rel) = groups[tail_start..active_groups]
                            .iter()
                            .rposition(|g| g.encoded_key.as_slice() == encoded_key_buf.as_slice())
                        {
                            Some(tail_start + rel)
                        } else if group_hash_table.is_empty() {
                            groups[..tail_start].iter().rposition(|g| {
                                g.encoded_key.as_slice() == encoded_key_buf.as_slice()
                            })
                        } else {
                            let mask = group_hash_table.len() - 1;
                            let mut slot = (fnv1a_hash64(&encoded_key_buf) as usize) & mask;
                            let mut hit = None;
                            loop {
                                let entry = group_hash_table[slot];
                                if entry == u32::MAX {
                                    break;
                                }
                                let idx = entry as usize;
                                if groups[idx].encoded_key.as_slice() == encoded_key_buf.as_slice()
                                {
                                    hit = Some(idx);
                                    break;
                                }
                                slot = (slot + 1) & mask;
                            }
                            hit
                        }
                    };

                    let target_idx = if let Some(idx) = found_idx {
                        last_group_idx = idx;
                        idx
                    } else {
                        let Some(state_bytes) = encoded_key_buf.len().checked_add(32) else {
                            exec_error = Some(QueryExecutionError::BoundExceeded);
                            stream_stopped = true;
                            return Ok(BorrowedIndexScanControlV1::Stop);
                        };
                        if let Err(err) = agg_fuel.consume_state(state_bytes) {
                            exec_error = Some(err);
                            stream_stopped = true;
                            return Ok(BorrowedIndexScanControlV1::Stop);
                        }
                        let new_idx = active_groups;
                        if (new_idx as u64) >= accumulation_ceiling {
                            exec_error = Some(QueryExecutionError::BoundExceeded);
                            stream_stopped = true;
                            return Ok(BorrowedIndexScanControlV1::Stop);
                        }
                        let mut key_values = Vec::with_capacity(aggregate.group_keys().len());
                        for (key, &key_pos) in
                            aggregate.group_keys().iter().zip(&group_key_positions)
                        {
                            let raw = row_slots[key_pos];
                            let owned = if key.time_bucket()
                                == Some(OperationalAggregateTimeBucketV1::Day)
                                && let CanonicalBorrowedValueV1::Timestamp(ts) = raw
                                && let Some((start, end, ref cached_val, _)) = last_day_bucket
                                && ts.seconds() >= start
                                && ts.seconds() < end
                            {
                                cached_val.clone()
                            } else {
                                let effective =
                                    match borrowed_truncate_temporal(raw, key.time_bucket()) {
                                        Ok(v) => v,
                                        Err(err) => {
                                            exec_error = Some(err);
                                            stream_stopped = true;
                                            return Ok(BorrowedIndexScanControlV1::Stop);
                                        }
                                    };
                                match effective.into_owned() {
                                    Ok(v) => v,
                                    Err(_) => {
                                        exec_error = Some(QueryExecutionError::InvalidProgram);
                                        stream_stopped = true;
                                        return Ok(BorrowedIndexScanControlV1::Stop);
                                    }
                                }
                            };
                            key_values.push(owned);
                        }
                        groups.push(GroupState::new(
                            encoded_key_buf.clone(),
                            key_values,
                            &measure_specs,
                            quantile_specs.len(),
                        ));
                        let new_len = groups.len();
                        if new_idx == 16 && group_hash_table.is_empty() {
                            group_hash_table.resize(64, u32::MAX);
                            let mask = group_hash_table.len() - 1;
                            for (i, g) in groups.iter().enumerate() {
                                let mut slot = (fnv1a_hash64(&g.encoded_key) as usize) & mask;
                                while group_hash_table[slot] != u32::MAX {
                                    slot = (slot + 1) & mask;
                                }
                                group_hash_table[slot] = i as u32;
                            }
                        } else if !group_hash_table.is_empty() {
                            if new_len * 2 > group_hash_table.len() {
                                let new_cap = group_hash_table.len() * 2;
                                group_hash_table.clear();
                                group_hash_table.resize(new_cap, u32::MAX);
                                let mask = new_cap - 1;
                                for (i, g) in groups.iter().enumerate() {
                                    let mut slot = (fnv1a_hash64(&g.encoded_key) as usize) & mask;
                                    while group_hash_table[slot] != u32::MAX {
                                        slot = (slot + 1) & mask;
                                    }
                                    group_hash_table[slot] = i as u32;
                                }
                            } else {
                                let mask = group_hash_table.len() - 1;
                                let mut slot =
                                    (fnv1a_hash64(&groups[new_idx].encoded_key) as usize) & mask;
                                while group_hash_table[slot] != u32::MAX {
                                    slot = (slot + 1) & mask;
                                }
                                group_hash_table[slot] = new_idx as u32;
                            }
                        }
                        last_group_idx = new_idx;
                        new_idx
                    };

                    if let Err(err) = groups[target_idx].ingest_row(
                        row_slots,
                        filter_mask,
                        &measure_specs,
                        &quantile_specs,
                        max_distinct,
                        &mut scratch_encode,
                    ) {
                        exec_error = Some(err);
                        stream_stopped = true;
                        return Ok(BorrowedIndexScanControlV1::Stop);
                    }
                    Ok(BorrowedIndexScanControlV1::Continue)
                })
                .map_err(map_storage_error)?;

            if let Some(err) = exec_error {
                return Err(err);
            }
            let Some(has_more_in_range) = streamed else {
                // Storage backend or row encoding requested fallback to general path.
                return Ok(None);
            };
            if stream_stopped || !has_more_in_range || last_visited_key.is_empty() {
                break;
            }
            lower_after = Some(last_visited_key.clone());
        }
    }

    let scanned_rows = u64::try_from(eligible).map_err(|_| QueryExecutionError::BoundExceeded)?;
    let continuation = if has_more && has_last_page_key {
        if last_page_key.len() > MAX_QUERY_CONTINUATION_BYTES {
            return Err(QueryExecutionError::BoundExceeded);
        }
        Some(last_page_key)
    } else {
        None
    };
    let reported_scanned = if continuation.is_some() {
        scanned_rows.max(1)
    } else {
        scanned_rows
    };
    if reported_scanned > MAX_QUERY_SCANNED_ROWS || matched_rows as u64 > limit {
        return Err(QueryExecutionError::BoundExceeded);
    }
    fuel.scans(reported_scanned)?;
    fuel.points(0)?;
    fuel.intermediates(
        u64::try_from(matched_rows).map_err(|_| QueryExecutionError::BoundExceeded)?,
    )?;
    if matched_rows as u64 > step.maximum_rows() {
        return Err(QueryExecutionError::BoundExceeded);
    }

    let agg_rows = if let Some(state) = ungrouped_state {
        let (_, mut cells) =
            state.finalize_cells(&agg_plan.group_key_arcs, &measure_specs, &mut agg_fuel)?;
        if !bound_having.is_empty()
            && !aggregate_row_matches_having_slots(
                aggregate.name(),
                &cells,
                bound_having,
                &agg_plan.having_slots,
            )?
        {
            return Err(QueryExecutionError::InvalidProgram);
        }
        let mut fields = BTreeMap::new();
        for &(slot_idx, ref output_arc) in &agg_plan.output_slots {
            if let Some(Some(cell)) = cells.get_mut(slot_idx).map(Option::take) {
                fields.insert(Arc::clone(output_arc), cell);
            }
        }
        vec![QueryAggregateRow::from_fields(
            Arc::clone(&agg_plan.aggregate_entity),
            fields,
        )]
    } else if bound_having.is_empty() && aggregate.order_by().is_empty() {
        if groups.len() > 1 {
            groups.sort_unstable_by(|left, right| left.encoded_key.cmp(&right.encoded_key));
        }
        let mut output = Vec::with_capacity(groups.len());
        for group in groups {
            let (_, mut cells) =
                group.finalize_cells(&agg_plan.group_key_arcs, &measure_specs, &mut agg_fuel)?;
            let mut fields = BTreeMap::new();
            for &(slot_idx, ref output_arc) in &agg_plan.output_slots {
                if let Some(Some(cell)) = cells.get_mut(slot_idx).map(Option::take) {
                    fields.insert(Arc::clone(output_arc), cell);
                }
            }
            output.push(QueryAggregateRow::from_fields(
                Arc::clone(&agg_plan.aggregate_entity),
                fields,
            ));
        }
        output
    } else {
        let mut surviving: Vec<(Vec<u8>, Vec<Option<QueryAggregateCell>>)> =
            Vec::with_capacity(groups.len());
        for group in groups {
            let (encoded_key, cells) =
                group.finalize_cells(&agg_plan.group_key_arcs, &measure_specs, &mut agg_fuel)?;
            if !bound_having.is_empty()
                && !aggregate_row_matches_having_slots(
                    aggregate.name(),
                    &cells,
                    bound_having,
                    &agg_plan.having_slots,
                )?
            {
                continue;
            }
            surviving.push((encoded_key, cells));
        }
        if !aggregate.order_by().is_empty() {
            let mut sort_error = None;
            surviving.sort_unstable_by(|(left_key, left_cells), (right_key, right_cells)| {
                match compare_aggregate_group_row_slots(
                    left_cells,
                    right_cells,
                    aggregate.order_by(),
                    &agg_plan.order_slots,
                    left_key,
                    right_key,
                ) {
                    Ok(ordering) => ordering,
                    Err(error) => {
                        if sort_error.is_none() {
                            sort_error = Some(error);
                        }
                        Ordering::Equal
                    }
                }
            });
            if let Some(error) = sort_error {
                return Err(error);
            }
        } else if surviving.len() > 1 {
            surviving.sort_unstable_by(|(left_key, _), (right_key, _)| left_key.cmp(right_key));
        }
        let group_limit =
            usize::try_from(maximum_groups).map_err(|_| QueryExecutionError::BoundExceeded)?;
        surviving.truncate(group_limit);
        let mut output = Vec::with_capacity(surviving.len());
        for (_, mut cells) in surviving {
            let mut fields = BTreeMap::new();
            for &(slot_idx, ref output_arc) in &agg_plan.output_slots {
                if let Some(Some(cell)) = cells.get_mut(slot_idx).map(Option::take) {
                    fields.insert(Arc::clone(output_arc), cell);
                }
            }
            output.push(QueryAggregateRow::from_fields(
                Arc::clone(&agg_plan.aggregate_entity),
                fields,
            ));
        }
        output
    };

    let group_count = agg_rows.len();
    let value = if is_ungrouped {
        QueryResultValue::AggregateOne(
            agg_rows
                .into_iter()
                .next()
                .ok_or(QueryExecutionError::InvalidProgram)?,
        )
    } else {
        QueryResultValue::AggregateMany(agg_rows)
    };
    let projected = u64::try_from(group_count)
        .ok()
        .and_then(|g| g.checked_mul(agg_plan.selected.len() as u64))
        .ok_or(QueryExecutionError::BoundExceeded)?;
    fuel.projected_values(projected)?;
    let _ = u64::try_from(matched_rows)
        .ok()
        .and_then(|r| r.checked_mul(step.selected_fields().len() as u64))
        .ok_or(QueryExecutionError::BoundExceeded)?;
    fuel.projected_values(0)?;

    let mut result_fields = BTreeMap::new();
    result_fields.insert(aggregate.name().to_owned(), value);

    let epoch_key = if let Some(key) = prepared_step.and_then(|s| s.index_epoch_key.as_ref()) {
        key.clone()
    } else {
        let mut key = String::with_capacity(step.entity().len() + 1 + index.len());
        key.push_str(step.entity());
        key.push('.');
        key.push_str(index);
        key
    };
    let mut index_epochs = BTreeMap::new();
    index_epochs.insert(epoch_key, epoch);

    let continuation_binding = continuation.as_ref().map(|_| step.binding().to_owned());
    let outcome = program
        .surface()
        .schemas()
        .results()
        .first()
        .map_or_else(|| "Result".to_owned(), |branch| branch.name().to_owned());

    let snapshot = finish_snapshot(
        &mut fuel,
        QueryOwnedSnapshot {
            application_head: view.application_head(),
            index_epochs,
            outcome,
            fields: Arc::new(result_fields),
            covered_result: None,
            continuation_binding,
            continuation,
            bounded_progress: false,
            cache_pinned: false,
        },
    )?;
    if can_cache_aggregate && epoch > 0 {
        let entry = CachedCoveredAggregateEntry {
            probe_hash,
            executor_id: view.executor_id,
            plan_pin: covered_plan,
            head: view.head,
            epoch,
            target,
            page_limit,
            maximum_groups,
            step_predicates,
            bound_having: bound_having.to_vec(),
            dynamic_measure_filters,
            index_epochs: snapshot.index_epochs.clone(),
            outcome: snapshot.outcome.clone(),
            fields: Arc::clone(&snapshot.fields),
            continuation_binding: snapshot.continuation_binding.clone(),
            continuation: snapshot.continuation.clone(),
        };
        insert_shared_covered_aggregate(entry.clone());
        LOCAL_COVERED_AGGREGATE_CACHE.with(|cache| {
            if let Ok(mut guard) = cache.try_borrow_mut() {
                guard.insert(entry);
            }
        });
    }
    Ok(Some(snapshot))
}
