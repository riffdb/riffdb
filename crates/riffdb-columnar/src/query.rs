//! Org-scoped query executor over a published snapshot (D6).

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use riffdb_contract_ir::{ValueType, ValueTypeTag};
use riffdb_policy::{AuthorizedProjectedRowAdmissionV1, MAX_PROJECTED_POLICY_OBSERVATIONS_V1};
use riffdb_types::{
    AggregateInputClassV1, AggregateSemanticIdentityV1, CanonicalValue, EntityKey, EntityTypeId,
    EntityVersion, FieldId, MAX_AGGREGATE_ARITHMETIC_OPERATIONS_V1, MAX_AGGREGATE_STATE_BYTES_V1,
    encode_canonical_value,
};

#[path = "query_aggregate.rs"]
mod row_aggregate;

#[path = "query_order.rs"]
mod row_order;

use crate::definition::RegisteredDefinition;
use crate::segment_v2::SegmentV2Predicate;
use crate::store::{ColumnarSnapshot, MergedRowRef, OrgKey, PrimaryKeyBytes, Segment};

/// Hard budgets for scan-based prototype execution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct QueryBudget {
    /// Maximum rows examined while scanning an org partition.
    pub max_scanned_rows: usize,
    /// Maximum group cardinality for group-by queries.
    pub max_group_cardinality: usize,
}

impl Default for QueryBudget {
    fn default() -> Self {
        Self {
            max_scanned_rows: 100_000,
            max_group_cardinality: 10_000,
        }
    }
}

/// Equality or range predicate on a projected column.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ColumnPredicate {
    /// Column equals value.
    Eq {
        /// Projected field id.
        field: FieldId,
        /// Comparison value.
        value: CanonicalValue,
    },
    /// Inclusive lower / exclusive upper range (either bound optional).
    Range {
        /// Projected field id.
        field: FieldId,
        /// Inclusive lower bound.
        low: Option<CanonicalValue>,
        /// Exclusive upper bound.
        high: Option<CanonicalValue>,
    },
}

/// Sort direction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SortDirection {
    /// Ascending.
    Asc,
    /// Descending.
    Desc,
}

/// Maximum distinct values or quantile/stddev samples retained per group in columnar queries (ADR-0315).
pub const MAX_COLUMNAR_DISTINCT_VALUES_V1: u16 = 4_096;

const TIME_BUCKET_MASK: u32 = 0xF000_0000;
const TIME_BUCKET_HOUR_TAG: u32 = 0x8000_0000;
const TIME_BUCKET_DAY_TAG: u32 = 0x9000_0000;
const TIME_BUCKET_WEEK_TAG: u32 = 0xA000_0000;
const TIME_BUCKET_MONTH_TAG: u32 = 0xB000_0000;
const TIME_BUCKET_YEAR_TAG: u32 = 0xC000_0000;
const MEASURE_ORDER_TAG: u32 = 0xD000_0000;
const RAW_FIELD_MASK: u32 = 0x0FFF_FFFF;

/// Deterministic UTC temporal bucket over a timestamp or date column (ADR-0315).
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ColumnarTimeBucket {
    /// Truncate to UTC hour (`timestamp` -> `timestamp` at `:00:00.000000000`).
    Hour,
    /// Truncate to UTC calendar day (`timestamp` or `date` -> `date`).
    Day,
    /// Truncate to ISO-8601 Monday UTC week (`timestamp` or `date` -> `date`).
    Week,
    /// Truncate to first day of UTC month (`timestamp` or `date` -> `date`).
    Month,
    /// Truncate to January 1 of UTC year (`timestamp` or `date` -> `date`).
    Year,
}

impl ColumnarTimeBucket {
    /// Returns the canonical function name (`hour`, `day`, `week`, `month`, `year`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hour => "hour",
            Self::Day => "day",
            Self::Week => "week",
            Self::Month => "month",
            Self::Year => "year",
        }
    }

    /// Encodes a `(FieldId, ColumnarTimeBucket)` pair into a synthetic group-key `FieldId`.
    #[must_use]
    pub fn bucketed_key(field: FieldId, bucket: Self) -> FieldId {
        let tag = match bucket {
            Self::Hour => TIME_BUCKET_HOUR_TAG,
            Self::Day => TIME_BUCKET_DAY_TAG,
            Self::Week => TIME_BUCKET_WEEK_TAG,
            Self::Month => TIME_BUCKET_MONTH_TAG,
            Self::Year => TIME_BUCKET_YEAR_TAG,
        };
        FieldId::new((field.get() & RAW_FIELD_MASK) | tag).expect("tag bits are nonzero")
    }

    /// Decodes a potentially bucketed `FieldId` into its underlying column `FieldId` and optional bucket.
    #[must_use]
    pub fn decode_key(key: FieldId) -> (FieldId, Option<Self>) {
        let raw = key.get();
        let bucket = match raw & TIME_BUCKET_MASK {
            TIME_BUCKET_HOUR_TAG => Some(Self::Hour),
            TIME_BUCKET_DAY_TAG => Some(Self::Day),
            TIME_BUCKET_WEEK_TAG => Some(Self::Week),
            TIME_BUCKET_MONTH_TAG => Some(Self::Month),
            TIME_BUCKET_YEAR_TAG => Some(Self::Year),
            _ => None,
        };
        if bucket.is_some()
            && let Some(base) = FieldId::new(raw & RAW_FIELD_MASK)
        {
            (base, bucket)
        } else {
            (key, None)
        }
    }

    /// Parses `"hour(field)"` / `"day(field)"` / `"week(field)"` / `"month(field)"` / `"year(field)"`.
    #[must_use]
    pub fn parse_key_expr(expr: &str) -> Option<(Self, &str)> {
        let trimmed = expr.trim();
        let inner = trimmed.strip_suffix(')')?;
        let (fn_name, field) = inner.split_once('(')?;
        let bucket = match fn_name.trim() {
            "hour" => Self::Hour,
            "day" => Self::Day,
            "week" => Self::Week,
            "month" => Self::Month,
            "year" => Self::Year,
            _ => return None,
        };
        let field = field.trim();
        if field.is_empty() {
            return None;
        }
        Some((bucket, field))
    }

    /// Evaluates this UTC temporal bucket against a cell value.
    pub fn evaluate(self, value: &CanonicalValue) -> Result<CanonicalValue, QueryError> {
        match (self, value) {
            (_, CanonicalValue::Null) => Ok(CanonicalValue::Null),
            (Self::Hour, CanonicalValue::Timestamp(ts)) => {
                let hour_seconds = ts.seconds().div_euclid(3_600) * 3_600;
                let truncated = riffdb_types::Timestamp::new(hour_seconds, 0)
                    .map_err(|_| QueryError::InvalidAggregate("timestamp hour bucket"))?;
                Ok(CanonicalValue::Timestamp(truncated))
            }
            (Self::Day | Self::Week | Self::Month | Self::Year, CanonicalValue::Timestamp(ts)) => {
                let days = i32::try_from(ts.seconds().div_euclid(86_400))
                    .map_err(|_| QueryError::InvalidAggregate("timestamp day bucket overflow"))?;
                self.evaluate_days(days)
            }
            (Self::Day | Self::Week | Self::Month | Self::Year, CanonicalValue::Date(date)) => {
                self.evaluate_days(date.days_since_unix_epoch())
            }
            _ => Err(QueryError::InvalidAggregate(
                "temporal bucket requires timestamp or date column",
            )),
        }
    }

    fn evaluate_days(self, days: i32) -> Result<CanonicalValue, QueryError> {
        let bucket_days = match self {
            Self::Hour => {
                return Err(QueryError::InvalidAggregate(
                    "hour bucket requires timestamp column",
                ));
            }
            Self::Day => days,
            Self::Week => {
                let delta = (i64::from(days) + 3).rem_euclid(7);
                i32::try_from(i64::from(days) - delta)
                    .map_err(|_| QueryError::InvalidAggregate("week bucket overflow"))?
            }
            Self::Month => {
                let (year, month, _) = civil_from_days(days);
                days_from_civil(year, month, 1)
                    .ok_or(QueryError::InvalidAggregate("month bucket overflow"))?
            }
            Self::Year => {
                let (year, _, _) = civil_from_days(days);
                days_from_civil(year, 1, 1)
                    .ok_or(QueryError::InvalidAggregate("year bucket overflow"))?
            }
        };
        Ok(CanonicalValue::Date(
            riffdb_types::Date::from_days_since_unix_epoch(bucket_days),
        ))
    }
}

fn civil_from_days(days_since_epoch: i32) -> (i64, u32, u32) {
    let z = i64::from(days_since_epoch) + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = if m <= 2 { y + 1 } else { y };
    (year, m, d)
}

fn days_from_civil(year: i64, month: u32, day: u32) -> Option<i32> {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = u64::from(month);
    let d = u64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + (doe as i64) - 719_468;
    i32::try_from(days).ok()
}

/// One sort key; primary key is always the final tie-break.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrderSpec {
    /// Projected field or primary-key component to sort by.
    pub field: FieldId,
    /// Direction.
    pub direction: SortDirection,
}

impl OrderSpec {
    /// Constructs a group-by order specification referencing an aggregate measure by 0-based index.
    #[must_use]
    pub fn measure(measure_index: usize, direction: SortDirection) -> Self {
        let index = u32::try_from(measure_index).unwrap_or(RAW_FIELD_MASK) & RAW_FIELD_MASK;
        Self {
            field: FieldId::new(MEASURE_ORDER_TAG | (index.saturating_add(1)))
                .expect("measure order tag is nonzero"),
            direction,
        }
    }

    /// Decodes a 0-based measure index if this order spec targets an aggregate measure.
    #[must_use]
    pub fn decode_measure_index(field: FieldId) -> Option<usize> {
        let raw = field.get();
        if (raw & TIME_BUCKET_MASK) == MEASURE_ORDER_TAG {
            let idx = (raw & RAW_FIELD_MASK).checked_sub(1)?;
            usize::try_from(idx).ok()
        } else {
            None
        }
    }
}

/// Aggregate function over a projected column (or count-star).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AggregateOp {
    /// Count of matching rows.
    Count,
    /// Sum of a numeric column.
    Sum {
        /// Field to sum.
        field: FieldId,
    },
    /// Minimum of a column.
    Min {
        /// Field to minimize.
        field: FieldId,
    },
    /// Maximum of a column.
    Max {
        /// Field to maximize.
        field: FieldId,
    },
    /// Count non-null values of a projected scalar column.
    CountPresent {
        /// Field whose present values contribute.
        field: FieldId,
    },
    /// Count exact canonical distinct values, including null.
    CountDistinct {
        /// Field whose values contribute.
        field: FieldId,
    },
    /// Count exact canonical distinct non-null values.
    CountDistinctPresent {
        /// Field whose present values contribute.
        field: FieldId,
    },
    /// Return an exact numeric total and contributing count.
    Mean {
        /// Required numeric field whose values contribute.
        field: FieldId,
    },
    /// Boolean disjunction over a required field.
    Any {
        /// Required Boolean field whose values contribute.
        field: FieldId,
    },
    /// Boolean conjunction over a required field.
    All {
        /// Required Boolean field whose values contribute.
        field: FieldId,
    },
    /// Exact nearest-rank 50th quantile (median) over a numeric column.
    Median {
        /// Numeric field to rank.
        field: FieldId,
    },
    /// Exact nearest-rank 90th quantile over a numeric column.
    P90 {
        /// Numeric field to rank.
        field: FieldId,
    },
    /// Exact nearest-rank 95th quantile over a numeric column.
    P95 {
        /// Numeric field to rank.
        field: FieldId,
    },
    /// Exact nearest-rank 99th quantile over a numeric column.
    P99 {
        /// Numeric field to rank.
        field: FieldId,
    },
    /// Exact population standard deviation over an integer/decimal/money column.
    Stddev {
        /// Numeric field to fold.
        field: FieldId,
    },
    /// Per-measure equality filter (`where field == value`) wrapping an aggregate op.
    Filtered {
        /// Inner aggregate operation.
        op: Box<AggregateOp>,
        /// Projected field tested for equality.
        filter_field: FieldId,
        /// Required value for a row to contribute to `op`.
        filter_value: CanonicalValue,
    },
}

impl AggregateOp {
    /// Returns the shared semantic identity implemented by this provider arm.
    #[must_use]
    pub const fn semantic_identity(&self) -> AggregateSemanticIdentityV1 {
        match self {
            Self::Count => AggregateSemanticIdentityV1::Count,
            Self::Sum { .. } => AggregateSemanticIdentityV1::Sum,
            Self::Min { .. } => AggregateSemanticIdentityV1::Min,
            Self::Max { .. } => AggregateSemanticIdentityV1::Max,
            Self::CountPresent { .. } => AggregateSemanticIdentityV1::CountPresent,
            Self::CountDistinct { .. } => AggregateSemanticIdentityV1::CountDistinct,
            Self::CountDistinctPresent { .. } => AggregateSemanticIdentityV1::CountDistinctPresent,
            Self::Mean { .. }
            | Self::Median { .. }
            | Self::P90 { .. }
            | Self::P95 { .. }
            | Self::P99 { .. }
            | Self::Stddev { .. } => AggregateSemanticIdentityV1::Mean,
            Self::Any { .. } => AggregateSemanticIdentityV1::Any,
            Self::All { .. } => AggregateSemanticIdentityV1::All,
            Self::Filtered { op, .. } => op.semantic_identity(),
        }
    }
}

/// Optional group-by specification.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GroupBySpec {
    /// Grouping columns (projected fields or temporal bucketed fields).
    pub keys: Vec<FieldId>,
    /// Aggregates computed per group.
    pub aggregates: Vec<AggregateOp>,
}

/// Typed query request. Org scope is a required field — omitting it is unrepresentable.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ColumnarQueryRequest {
    /// Exactly one organization scope value (ADR-0086 §9 / ADR-0087).
    pub org_scope: CanonicalValue,
    /// Selected projected fields. Empty means all projected fields (CP1 compat).
    ///
    /// Select narrowing applies to [`QueryResult::Rows`] only. For requests
    /// with `aggregate` or `group_by` set, the select list is still validated
    /// (duplicates and unprojected fields are rejected typed) but otherwise
    /// ignored by design: aggregate and group results carry no row cells, so
    /// there is nothing for the select list to narrow.
    pub select: Vec<FieldId>,
    /// Conjunctive predicates over projected columns.
    pub predicates: Vec<ColumnPredicate>,
    /// Optional sort keys (primary key tie-break always applied).
    pub order: Vec<OrderSpec>,
    /// Optional limit after sort.
    pub limit: Option<usize>,
    /// When set, returns aggregates (optionally grouped) instead of rows.
    pub group_by: Option<GroupBySpec>,
    /// When set without group_by, compute a single aggregate over matching rows.
    pub aggregate: Option<AggregateOp>,
    /// Scan and group budgets.
    pub budget: QueryBudget,
}

/// The position of one result row in its query's order: the row's ordering
/// values and its primary key, which breaks every tie.
///
/// A page query resumes strictly after a position taken from the same query
/// over the same snapshot, so pages never repeat or skip a row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryRowPosition {
    /// The order the position was taken under; a page resumes only under it.
    terms: Vec<OrderSpec>,
    order: Vec<CanonicalValue>,
    key: PrimaryKeyBytes,
}

impl QueryRowPosition {
    /// Conservative heap byte estimate of the retained position.
    #[must_use]
    pub fn estimated_bytes(&self) -> usize {
        self.order.iter().fold(
            self.key
                .as_bytes()
                .len()
                .saturating_add(64)
                .saturating_add(self.terms.len().saturating_mul(16)),
            |total, value| {
                total
                    .saturating_add(riffdb_types::canonical_value_encoded_len(value).unwrap_or(64))
                    .saturating_add(32)
            },
        )
    }
}

/// One page of rows from [`query_snapshot_page`], each row with its position.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryRowsPage {
    /// The rows, in query order.
    pub rows: QueryRows,
    /// The position of each row, aligned with `rows.rows`.
    pub positions: Vec<QueryRowPosition>,
}

/// One result row: selected cells plus field-id-addressable primary-key values.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryRow {
    /// Selected projected cells aligned with [`QueryRows::fields`].
    pub cells: Vec<CanonicalValue>,
    /// Primary-key component values aligned with [`QueryRows::primary_key_fields`].
    pub primary_key: Vec<CanonicalValue>,
}

impl QueryRow {
    /// Returns the primary-key component for `field`, when it is part of the entity key.
    #[must_use]
    pub fn primary_key_value<'a>(
        &'a self,
        fields: &[FieldId],
        field: FieldId,
    ) -> Option<&'a CanonicalValue> {
        fields
            .iter()
            .position(|id| *id == field)
            .map(|idx| &self.primary_key[idx])
    }

    /// Returns the selected cell for `field`, when it is part of the select list.
    #[must_use]
    pub fn cell_value<'a>(
        &'a self,
        fields: &[FieldId],
        field: FieldId,
    ) -> Option<&'a CanonicalValue> {
        fields
            .iter()
            .position(|id| *id == field)
            .map(|idx| &self.cells[idx])
    }
}

/// Row-shaped query result.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryRows {
    /// Selected projected field order for each row's cells.
    pub fields: Vec<FieldId>,
    /// Entity primary-key field order for each row's primary_key vector.
    pub primary_key_fields: Vec<FieldId>,
    /// Matching rows.
    pub rows: Vec<QueryRow>,
}

/// Aggregate or group result cell.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AggregateValue {
    /// Count result.
    Count(u64),
    /// Sum result (i64/u64 promoted to i128 for safety in prototype).
    Sum(i128),
    /// Min/max or missing.
    Scalar(Option<CanonicalValue>),
    /// Exact total and contributing count, without division or rounding.
    ExactMean {
        /// Checked exact numeric total coefficient.
        total: i128,
        /// Exact number of contributions.
        count: u64,
    },
    /// Boolean any/all result.
    Bool(bool),
}

/// Full query result variants.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryResult {
    /// Row projection.
    Rows(QueryRows),
    /// Single aggregate over the matching set.
    Aggregate(AggregateValue),
    /// Grouped aggregates: each entry is (group key cells, aggregate values).
    Groups {
        /// Group key field order.
        key_fields: Vec<FieldId>,
        /// Groups in group-key order.
        groups: Vec<(Vec<CanonicalValue>, Vec<AggregateValue>)>,
    },
}

/// Query execution failures.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryError {
    /// Predicate, order, select, or group references a field not addressable.
    UnknownField {
        /// Field id.
        field_id: FieldId,
    },
    /// Select list contains a duplicate field.
    DuplicateSelectField {
        /// Field id.
        field_id: FieldId,
    },
    /// Select references a field that is not in the projection definition.
    UnprojectedSelectField {
        /// Field id.
        field_id: FieldId,
    },
    /// OrderSpec field is a primary-key component whose encoding does not
    /// preserve CanonicalValue order (length-prefixed string/bytes).
    OrderNotValueOrderPreserving {
        /// Field id.
        field_id: FieldId,
        /// Rejected value type tag.
        tag: ValueTypeTag,
    },
    /// Primary-key bytes could not be decoded with the registered key schema.
    PrimaryKeyDecode,
    /// The authoritative admission proof did not cover this exact entity and
    /// complete projection candidate set.
    PolicyAdmissionMismatch,
    /// Scan budget exceeded.
    ScanBudgetExceeded {
        /// Configured max.
        max: usize,
    },
    /// Group cardinality budget exceeded.
    GroupCardinalityExceeded {
        /// Configured max.
        max: usize,
    },
    /// An independent exact-aggregate resource bound was exhausted.
    AggregateBudgetExceeded {
        /// Stable resource dimension.
        resource: &'static str,
        /// Compiler/runtime maximum.
        max: usize,
    },
    /// Aggregate not defined for the column type.
    InvalidAggregate(&'static str),
    /// Org scope encoding failed.
    InvalidOrgScope,
    /// Org scope value does not match the registered org field's type.
    OrgScopeTypeMismatch {
        /// Type tag the registered org scope field requires.
        expected: ValueTypeTag,
    },
    /// A vector's dimension does not match the declared field dimension.
    ///
    /// Raised for a query vector that does not match the contract-declared
    /// dimension, and for a stored cell whose dimension has skewed from the
    /// declaration (typed error, never a panic).
    VectorDimensionMismatch {
        /// The contract-declared dimension of the vector field.
        expected: u32,
        /// The observed dimension.
        actual: u32,
    },
    /// A nearest query names a projected field that exists but is not
    /// vector-typed (previously mislabeled as `UnknownField`).
    NotAVectorField {
        /// Field id.
        field_id: FieldId,
    },
    /// A page resume position was not produced by this request's row order,
    /// or the request has no row order to resume.
    PagePositionMismatch,
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownField { field_id } => {
                write!(f, "unknown field {}", field_id.get())
            }
            Self::DuplicateSelectField { field_id } => {
                write!(f, "duplicate select field {}", field_id.get())
            }
            Self::UnprojectedSelectField { field_id } => {
                write!(f, "select field {} is not projected", field_id.get())
            }
            Self::OrderNotValueOrderPreserving { field_id, tag } => {
                write!(
                    f,
                    "order field {} type {tag:?} is not value-order-preserving in the entity key",
                    field_id.get()
                )
            }
            Self::PrimaryKeyDecode => f.write_str("primary key decode failed"),
            Self::PolicyAdmissionMismatch => {
                f.write_str("projected row-policy admission did not cover the candidate set")
            }
            Self::ScanBudgetExceeded { max } => write!(f, "scan budget exceeded (max {max})"),
            Self::GroupCardinalityExceeded { max } => {
                write!(f, "group cardinality exceeded (max {max})")
            }
            Self::AggregateBudgetExceeded { resource, max } => {
                write!(f, "aggregate {resource} budget exceeded (max {max})")
            }
            Self::InvalidAggregate(message) => write!(f, "invalid aggregate: {message}"),
            Self::InvalidOrgScope => f.write_str("invalid org scope value"),
            Self::OrgScopeTypeMismatch { expected } => {
                write!(f, "org scope value type mismatch (expected {expected:?})")
            }
            Self::VectorDimensionMismatch { expected, actual } => {
                write!(
                    f,
                    "vector dimension {actual} does not match the declared dimension {expected}"
                )
            }
            Self::NotAVectorField { field_id } => {
                write!(f, "field {} is not vector-typed", field_id.get())
            }
            Self::PagePositionMismatch => {
                f.write_str("page position does not belong to this query order")
            }
        }
    }
}

impl std::error::Error for QueryError {}

/// Fixture-only unfiltered snapshot query for unit tests (`ADR-0428` decision 2).
///
/// Compiled out of shipped builds; production code must pass an
/// [`AuthorizedProjectedRowAdmissionV1`] derived from a `PolicyScopedView`.
#[cfg(any(test, feature = "test-fixtures"))]
#[doc(hidden)]
pub fn query_snapshot(
    definition: &RegisteredDefinition,
    snapshot: &ColumnarSnapshot,
    request: &ColumnarQueryRequest,
) -> Result<QueryResult, QueryError> {
    let admission =
        AuthorizedProjectedRowAdmissionV1::test_unprotected_fixture(definition.entity_type_id());
    execute_query(definition, snapshot, request, &admission)
}

/// Executes a projected query using one opaque authoritative admission proof
/// (`ADR-0428` decision 2).
///
/// Admission is checked against the complete org-partition candidate set (or
/// its unprotected proof) and applied before caller predicates, scan charging,
/// limits, grouping, or aggregation.
#[doc(hidden)]
pub fn query_snapshot_with_policy_admission(
    definition: &RegisteredDefinition,
    snapshot: &ColumnarSnapshot,
    request: &ColumnarQueryRequest,
    admission: &AuthorizedProjectedRowAdmissionV1,
) -> Result<QueryResult, QueryError> {
    execute_query(definition, snapshot, request, admission)
}

/// Executes one page of a row query: the rows strictly after `after` in the
/// request's order (primary key breaking ties), at most `request.limit` of
/// them, each with its position.
///
/// Only the page is retained while the snapshot is scanned, so a page costs
/// memory in its own size whatever its depth. `after` must be a position this
/// request's order produced; a position with a different number of ordering
/// values is refused. Row-policy admission is mandatory and applies exactly as
/// in [`query_snapshot_with_policy_admission`]. Grouped and aggregate requests
/// are refused: they have no row order to resume.
#[doc(hidden)]
pub fn query_snapshot_page(
    definition: &RegisteredDefinition,
    snapshot: &ColumnarSnapshot,
    request: &ColumnarQueryRequest,
    admission: &AuthorizedProjectedRowAdmissionV1,
    after: Option<&QueryRowPosition>,
) -> Result<QueryRowsPage, QueryError> {
    if request.group_by.is_some() || request.aggregate.is_some() {
        return Err(QueryError::PagePositionMismatch);
    }
    let mut positions = Vec::new();
    match execute_query_page(
        definition,
        snapshot,
        request,
        admission,
        after,
        Some(&mut positions),
    )? {
        QueryResult::Rows(rows) => Ok(QueryRowsPage { rows, positions }),
        _ => Err(QueryError::PagePositionMismatch),
    }
}

/// Nearest-neighbor query request for the columnar vector projection.
#[derive(Clone, Debug)]
pub struct NearestQueryRequest {
    /// Exactly one organization scope value (ADR-0086 §9 / ADR-0087).
    pub org_scope: CanonicalValue,
    /// The projected vector field to search.
    pub vector_field: FieldId,
    /// The query vector.
    pub query_vector: riffdb_types::CanonicalVector,
    /// Maximum results (K). Mandatory and positive.
    pub k: u32,
    /// Distance metric for scoring.
    pub metric: riffdb_types::DistanceMetric,
    /// Row filters applied BEFORE distance ranking (VEC-006/VEC-007).
    ///
    /// A row failing any predicate never enters the candidate set: it is
    /// not scored, not ranked, and cannot influence distances, ordering, or
    /// the result count.
    ///
    /// The guarantee is conditional on the caller: an EMPTY vector is valid
    /// and means "no filtering". The engine enforces that supplied
    /// predicates filter before ranking; it cannot know whether the RIGHT
    /// predicates were supplied. Binding compiled row policies into this set
    /// is the caller's obligation (WP-572 runtime evaluator; recorded in
    /// WP-593's deferred entry).
    pub predicates: Vec<ColumnPredicate>,
    /// Scan budget.
    pub budget: QueryBudget,
}

/// One exact nearest candidate presented to principal-policy admission before
/// vector validation, distance computation, or ranking.
///
/// Fields borrow one captured columnar snapshot. The admission implementation
/// may inspect values but cannot mutate the candidate or projection state.
#[derive(Clone, Copy, Debug)]
pub struct NearestCandidate<'a> {
    entity_type_id: EntityTypeId,
    entity_version: EntityVersion,
    primary_key_fields: &'a [FieldId],
    primary_key: &'a [CanonicalValue],
    projected_fields: &'a [FieldId],
    cells: &'a [CanonicalValue],
}

impl<'a> NearestCandidate<'a> {
    /// Projected entity type.
    #[must_use]
    pub const fn entity_type_id(&self) -> EntityTypeId {
        self.entity_type_id
    }

    /// Entity version captured in the projection row.
    #[must_use]
    pub const fn entity_version(&self) -> EntityVersion {
        self.entity_version
    }

    /// Primary-key field order.
    #[must_use]
    pub const fn primary_key_fields(&self) -> &'a [FieldId] {
        self.primary_key_fields
    }

    /// Primary-key values aligned with [`Self::primary_key_fields`].
    #[must_use]
    pub const fn primary_key(&self) -> &'a [CanonicalValue] {
        self.primary_key
    }

    /// Projected field order.
    #[must_use]
    pub const fn projected_fields(&self) -> &'a [FieldId] {
        self.projected_fields
    }

    /// Projected values aligned with [`Self::projected_fields`].
    #[must_use]
    pub const fn cells(&self) -> &'a [CanonicalValue] {
        self.cells
    }

    /// Resolves one field from the entity key or projected cells.
    ///
    /// Malformed row shapes fail closed as `None`; they never panic through
    /// unchecked indexing while policy admission is in progress.
    #[must_use]
    pub fn field_value(&self, field: FieldId) -> Option<&'a CanonicalValue> {
        self.primary_key_fields
            .iter()
            .position(|candidate| *candidate == field)
            .and_then(|position| self.primary_key.get(position))
            .or_else(|| {
                self.projected_fields
                    .iter()
                    .position(|candidate| *candidate == field)
                    .and_then(|position| self.cells.get(position))
            })
    }
}

/// Narrow infrastructure admission port for exact nearest candidates.
///
/// This is not an application policy language, request predicate, or bypass.
/// Production composition must adapt the compiler-owned closed row-policy
/// evaluator and current principal facts to this port; application callbacks
/// and request-supplied authorization predicates remain prohibited by
/// ADR-0111. The columnar engine invokes the port after ordinary predicates
/// but before reading or validating the vector cell and before scoring.
/// `Ok(false)` excludes the row completely; an error aborts the complete query
/// without partial output.
pub trait NearestCandidateAdmission {
    /// Caller-owned policy/backend failure retained for internal handling.
    type Error;

    /// Decides whether one candidate may enter distance scoring.
    fn admit(&mut self, candidate: NearestCandidate<'_>) -> Result<bool, Self::Error>;

    /// Optional fast path when admission depends only on entity type and raw
    /// canonical entity-key bytes, avoiding per-row primary-key decoding and
    /// re-encoding. Returns `None` by default to fall back to [`Self::admit`].
    fn admit_raw_key(
        &mut self,
        _entity_type_id: EntityTypeId,
        _raw_entity_key: &[u8],
    ) -> Option<Result<bool, Self::Error>> {
        None
    }

    /// Optional immutable identity token for a pre-validated, unprotected
    /// admission set. When present alongside a pinned immutable snapshot and
    /// empty scalar predicates, a ready ANN graph built for the exact same
    /// `(snapshot, admission_pin)` pair can be searched directly without
    /// re-scanning the org partition. Row-policy admissions MUST return `None`.
    fn stable_admission_pin(&self) -> Option<std::sync::Arc<dyn std::any::Any + Send + Sync>> {
        None
    }
}

/// Borrowed reference to an immutable [`ColumnarSnapshot`], optionally carrying
/// its owning [`std::sync::Arc`] so disposable graph reuse can prove snapshot
/// identity in constant time without re-scanning every vector component.
pub trait ColumnarSnapshotRef {
    /// Borrows the underlying snapshot.
    fn as_snapshot(&self) -> &ColumnarSnapshot;

    /// Returns the owning `Arc` when the caller already holds one.
    fn as_pinned_arc(&self) -> Option<&std::sync::Arc<ColumnarSnapshot>> {
        None
    }
}

impl ColumnarSnapshotRef for &ColumnarSnapshot {
    fn as_snapshot(&self) -> &ColumnarSnapshot {
        self
    }
}

impl ColumnarSnapshotRef for &std::sync::Arc<ColumnarSnapshot> {
    fn as_snapshot(&self) -> &ColumnarSnapshot {
        self
    }

    fn as_pinned_arc(&self) -> Option<&std::sync::Arc<ColumnarSnapshot>> {
        Some(self)
    }
}

/// Exact-nearest failure preserving columnar validation and caller-owned
/// admission failures as distinct closed branches.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NearestQueryAdmissionError<E> {
    /// Columnar request, bound, or snapshot-integrity failure.
    Query(QueryError),
    /// Principal-policy admission failed.
    Admission(E),
}

impl<E> From<QueryError> for NearestQueryAdmissionError<E> {
    fn from(error: QueryError) -> Self {
        Self::Query(error)
    }
}

impl<E> fmt::Display for NearestQueryAdmissionError<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Query(error) => error.fmt(formatter),
            Self::Admission(_) => formatter.write_str("nearest candidate admission failed"),
        }
    }
}

impl<E: fmt::Debug + 'static> std::error::Error for NearestQueryAdmissionError<E> {}

/// One nearest-neighbor result row: primary key values and distance score.
#[derive(Clone, Debug, PartialEq)]
pub struct NearestResultRow {
    /// Primary-key component values aligned with
    /// [`RegisteredDefinition::primary_key_fields`].
    pub primary_key: Vec<CanonicalValue>,
    /// All projected cell values for this entity row.
    pub cells: Vec<CanonicalValue>,
    /// Distance from the query vector (lower is closer for all metrics).
    pub distance: f32,
}

/// Nearest-neighbor query result.
#[derive(Clone, Debug)]
pub struct NearestQueryResult {
    /// Primary-key field order.
    pub primary_key_fields: Vec<FieldId>,
    /// Projected field order.
    pub projected_fields: Vec<FieldId>,
    /// Matching rows ordered by distance ascending (closest first).
    pub rows: Vec<NearestResultRow>,
    /// Rows examined while scanning the org partition — every merged row
    /// visited, including rows the predicates excluded, and never rows from
    /// other organizations. This is the honest scan-work count an executor
    /// adapter must report as `QueryNearestPage::scanned_rows` for fuel
    /// accounting (ADR-0087); without it the adapter would have to fabricate
    /// the number the executor demands.
    pub scanned_rows: u64,
    /// Compiler-owned exact/ANN routing decision for this organization.
    pub search_kind: NearestSearchKind,
    /// Bounded graph statistics when ANN engaged. These describe only the
    /// already-authorized candidate set for this request.
    pub ann_stats: Option<AnnExecutionStats>,
}

/// Search tier selected from the declared per-organization threshold.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NearestSearchKind {
    /// Exact reference evaluator and small-partition default.
    Exact,
    /// First-party HNSW under the declared recall target.
    Approximate,
}

/// Safe bounded observability for one ephemeral per-organization graph.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AnnExecutionStats {
    /// Admitted vectors represented in the graph.
    pub node_count: usize,
    /// Directed neighbor links across all levels.
    pub edge_count: usize,
    /// Highest graph level.
    pub maximum_level: usize,
}

/// Fixture-only unfiltered nearest-neighbor query for unit tests (`ADR-0428`
/// decision 2).
///
/// Compiled out of shipped builds; production code must use
/// [`nearest_query_snapshot_with_admission`] or
/// [`nearest_query_snapshot_with_cache`].
#[cfg(any(test, feature = "test-fixtures"))]
#[doc(hidden)]
pub fn nearest_query_snapshot(
    definition: &RegisteredDefinition,
    snapshot: &ColumnarSnapshot,
    request: &NearestQueryRequest,
) -> Result<NearestQueryResult, QueryError> {
    struct AdmitAll;

    impl NearestCandidateAdmission for AdmitAll {
        type Error = std::convert::Infallible;

        fn admit(&mut self, _candidate: NearestCandidate<'_>) -> Result<bool, Self::Error> {
            Ok(true)
        }
    }

    match nearest_query_snapshot_with_admission(definition, snapshot, request, &mut AdmitAll) {
        Ok(result) => Ok(result),
        Err(NearestQueryAdmissionError::Query(error)) => Err(error),
        Err(NearestQueryAdmissionError::Admission(never)) => match never {},
    }
}

/// Executes exact or declared-threshold ANN search with mandatory
/// principal-policy admission.
///
/// Ordinary predicates and `admission` both run before vector validation,
/// distance computation, and ranking. A denied row therefore influences no
/// score, ordering, or result count. Every merged row still consumes scan
/// budget whether predicates or policy exclude it.
pub fn nearest_query_snapshot_with_admission<A: NearestCandidateAdmission>(
    definition: &RegisteredDefinition,
    snapshot: &ColumnarSnapshot,
    request: &NearestQueryRequest,
    admission: &mut A,
) -> Result<NearestQueryResult, NearestQueryAdmissionError<A::Error>> {
    nearest_query_snapshot_with_cache(definition, snapshot, request, admission, None)
}

/// Executes current admission before consulting a disposable graph cache.
///
/// The optional context is first-party provider evidence binding source,
/// generation, history, frontier, model and current policy/capability revision.
/// It is compared byte-for-byte, together with every admitted key, version and
/// canonical vector. Continuation executors must pass `None` (ADR-0229).
pub fn nearest_query_snapshot_with_cache<S: ColumnarSnapshotRef, A: NearestCandidateAdmission>(
    definition: &RegisteredDefinition,
    snapshot: S,
    request: &NearestQueryRequest,
    admission: &mut A,
    cache: Option<(&crate::NearestGraphCache, &[u8])>,
) -> Result<NearestQueryResult, NearestQueryAdmissionError<A::Error>> {
    let snapshot_arc = snapshot.as_pinned_arc();
    let snapshot = snapshot.as_snapshot();
    // Validate org scope type.
    if !org_value_matches_type(&request.org_scope, definition.org_scope_type()) {
        return Err(QueryError::OrgScopeTypeMismatch {
            expected: definition.org_scope_type().tag(),
        }
        .into());
    }
    let org = OrgKey::from_value(&request.org_scope).map_err(|_| QueryError::InvalidOrgScope)?;

    // Find the vector field index in the projected fields, and validate the
    // query vector against the declared dimension before any scan work.
    let vector_field_index = projected_field_index(definition, request.vector_field)?;
    let declared_dimension = definition.projected_types()[vector_field_index]
        .vector_dimension()
        .map(riffdb_types::VectorDimension::get)
        .ok_or(QueryError::NotAVectorField {
            field_id: request.vector_field,
        })?;
    if request.query_vector.dimension() != declared_dimension {
        return Err(QueryError::VectorDimensionMismatch {
            expected: declared_dimension,
            actual: request.query_vector.dimension(),
        }
        .into());
    }

    let ann_config = definition.vector_ann_config(request.vector_field);
    let admission_pin = if request.predicates.is_empty() {
        admission.stable_admission_pin()
    } else {
        None
    };

    // Fast path: when there are no scalar predicates and both the immutable
    // snapshot and pre-validated unprotected admission set are pointer-identical
    // to a ready cached graph, search the graph's owned vector buffer directly
    // and look up only the top-k winning rows in the snapshot.
    if request.predicates.is_empty()
        && let (Some(config), Some((graph_cache, context)), Some(snap_arc), Some(adm_pin)) =
            (ann_config, cache, snapshot_arc, admission_pin.as_ref())
        && let Some(graph) = graph_cache.lookup_ready_pinned(
            context,
            org.as_bytes(),
            request.vector_field,
            request.metric,
            snap_arc,
            adm_pin,
        )
        && graph.vectors().len() > config.row_threshold() as usize
        && graph.scanned_rows() <= request.budget.max_scanned_rows as u64
    {
        let scored = graph
            .index
            .search(
                &request.query_vector,
                graph.vectors(),
                request.k,
                config.recall_target_bps(),
            )
            .map_err(map_nearest_error)?;
        let stats = graph.index.stats();
        let primary_key_fields = definition.primary_key_fields().to_vec();
        let projected_fields = definition.projected_fields().to_vec();
        let mut rows = Vec::with_capacity(scored.len());
        let mut hydrated_all = true;
        for scored_candidate in scored {
            let Some((key, _)) = graph.rows().get(scored_candidate.index) else {
                hydrated_all = false;
                break;
            };
            let Some(merged_row) = snapshot.lookup_org_row(&org, key) else {
                hydrated_all = false;
                break;
            };
            let primary_key = decode_primary_key(definition, key)?;
            rows.push(NearestResultRow {
                primary_key,
                cells: merged_row.cells.to_vec(),
                distance: scored_candidate.distance,
            });
        }
        if hydrated_all {
            return Ok(NearestQueryResult {
                primary_key_fields,
                projected_fields,
                rows,
                scanned_rows: graph.scanned_rows(),
                search_kind: NearestSearchKind::Approximate,
                ann_stats: Some(AnnExecutionStats {
                    node_count: stats.node_count,
                    edge_count: stats.edge_count,
                    maximum_level: stats.maximum_level,
                }),
            });
        }
    }

    // Predicate column indices are resolved lazily on first use and cached, so
    // an unknown predicate field surfaces only when a row actually reaches it —
    // preserving the pre-optimization behavior where an empty or fully-filtered
    // scan returns no rows rather than a typed `UnknownField` error.
    let mut resolved_predicates = resolved_predicates(&request.predicates);
    let mut scanned = 0usize;

    // Collect only candidates admitted by both scalar predicates and the
    // domain-specific principal-policy gate. Admission happens before the
    // vector cell is read or validated, so a denied row cannot affect exact
    // scoring even when its stored vector is malformed. Candidate rows borrow
    // their cells from the snapshot; only the returned rows clone.
    let mut candidate_rows: Vec<(
        &PrimaryKeyBytes,
        Option<Vec<CanonicalValue>>,
        MergedRowRef<'_>,
    )> = Vec::new();

    let within_budget = snapshot.visit_merged_org_ref_bounded(
        &org,
        request.budget.max_scanned_rows,
        |key, row| -> Result<(), NearestQueryAdmissionError<A::Error>> {
            scanned = scanned.saturating_add(1);
            if scanned > request.budget.max_scanned_rows {
                return Err(QueryError::ScanBudgetExceeded {
                    max: request.budget.max_scanned_rows,
                }
                .into());
            }
            if !predicates_match(definition, &row, &mut resolved_predicates)? {
                return Ok(());
            }

            let pk_values =
                match admission.admit_raw_key(definition.entity_type_id(), key.as_bytes()) {
                    Some(Ok(true)) => None,
                    Some(Ok(false)) => return Ok(()),
                    Some(Err(err)) => return Err(NearestQueryAdmissionError::Admission(err)),
                    None => {
                        let pk_values = decode_primary_key(definition, key)?;
                        let candidate = NearestCandidate {
                            entity_type_id: definition.entity_type_id(),
                            entity_version: row.entity_version,
                            primary_key_fields: definition.primary_key_fields(),
                            primary_key: &pk_values,
                            projected_fields: definition.projected_fields(),
                            cells: row.cells,
                        };
                        if !admission
                            .admit(candidate)
                            .map_err(NearestQueryAdmissionError::Admission)?
                        {
                            return Ok(());
                        }
                        Some(pk_values)
                    }
                };

            // Only admitted candidates reach vector extraction and integrity
            // validation. Null and non-vector values retain compatibility by not
            // entering the exact candidate set.
            let cell = &row.cells[vector_field_index];
            if let CanonicalValue::Vector(vec_val) = cell {
                if vec_val.dimension() != declared_dimension {
                    return Err(QueryError::VectorDimensionMismatch {
                        expected: declared_dimension,
                        actual: vec_val.dimension(),
                    }
                    .into());
                }
                candidate_rows.push((key, pk_values, row));
            }
            Ok(())
        },
    )?;
    if !within_budget {
        return Err(QueryError::ScanBudgetExceeded {
            max: request.budget.max_scanned_rows,
        }
        .into());
    }

    // Route only from compiler-owned metadata and the admitted vector count
    // for this one organization. ANN graph topology is constructed after all
    // predicates and policy admission, so denied rows and other organizations
    // cannot shape its statistics or traversal. The candidate vectors are
    // borrowed from the (snapshot-backed) candidate rows rather than cloned;
    // the vector cell for each admitted row was already validated above.
    let candidate_refs: Vec<&riffdb_types::CanonicalVector> = candidate_rows
        .iter()
        .map(|(_, _, row)| match &row.cells[vector_field_index] {
            CanonicalValue::Vector(vec_val) => vec_val,
            _ => unreachable!("only vector-typed admitted rows enter candidate_rows"),
        })
        .collect();
    let config = ann_config.filter(|config| candidate_refs.len() > config.row_threshold() as usize);
    let graph = if config.is_some() {
        cache.and_then(|(cache, context)| {
            let rows = candidate_rows
                .iter()
                .map(|(key, _, row)| (*key, row.entity_version))
                .collect::<Vec<_>>();
            cache.lookup_or_offer(crate::ann_cache::PopulationView {
                context,
                org: org.as_bytes(),
                field: request.vector_field,
                metric: request.metric,
                rows: &rows,
                vectors: &candidate_refs,
                snapshot_arc,
                admission_pin: admission_pin.as_ref(),
                scanned_rows: scanned as u64,
                predicates_empty: request.predicates.is_empty(),
            })
        })
    } else {
        None
    };
    let (scored, search_kind, ann_stats) = if let Some((graph, config)) = graph.zip(config) {
        let index = &graph.index;
        let scored = index
            .search(
                &request.query_vector,
                &candidate_refs,
                request.k,
                config.recall_target_bps(),
            )
            .map_err(map_nearest_error)?;
        let stats = index.stats();
        (
            scored,
            NearestSearchKind::Approximate,
            Some(AnnExecutionStats {
                node_count: stats.node_count,
                edge_count: stats.edge_count,
                maximum_level: stats.maximum_level,
            }),
        )
    } else {
        let scored = crate::nearest::exact_knn(
            &request.query_vector,
            &candidate_refs,
            request.metric,
            request.k,
        )
        .map_err(map_nearest_error)?;
        (scored, NearestSearchKind::Exact, None)
    };

    let primary_key_fields = definition.primary_key_fields().to_vec();
    let projected_fields = definition.projected_fields().to_vec();

    let mut rows = Vec::with_capacity(scored.len());
    for scored_candidate in scored {
        let (key, pk_values, merged_row) = &candidate_rows[scored_candidate.index];
        let primary_key = match pk_values {
            Some(decoded) => decoded.clone(),
            None => decode_primary_key(definition, key)?,
        };
        rows.push(NearestResultRow {
            primary_key,
            cells: merged_row.cells.to_vec(),
            distance: scored_candidate.distance,
        });
    }

    Ok(NearestQueryResult {
        primary_key_fields,
        projected_fields,
        rows,
        scanned_rows: scanned as u64,
        search_kind,
        ann_stats,
    })
}

fn map_nearest_error(error: crate::nearest::NearestError) -> QueryError {
    match error {
        crate::nearest::NearestError::DimensionMismatch {
            query, candidate, ..
        } => QueryError::VectorDimensionMismatch {
            expected: query,
            actual: candidate,
        },
    }
}

/// Executes `request` against `snapshot` under `definition`.
pub(crate) fn execute_query(
    definition: &RegisteredDefinition,
    snapshot: &ColumnarSnapshot,
    request: &ColumnarQueryRequest,
    admission: &AuthorizedProjectedRowAdmissionV1,
) -> Result<QueryResult, QueryError> {
    execute_query_page(definition, snapshot, request, admission, None, None)
}

fn execute_query_page(
    definition: &RegisteredDefinition,
    snapshot: &ColumnarSnapshot,
    request: &ColumnarQueryRequest,
    admission: &AuthorizedProjectedRowAdmissionV1,
    after: Option<&QueryRowPosition>,
    positions: Option<&mut Vec<QueryRowPosition>>,
) -> Result<QueryResult, QueryError> {
    // A wrong-typed org value can never name a real partition; fail typed
    // instead of silently returning an empty result.
    if !org_value_matches_type(&request.org_scope, definition.org_scope_type()) {
        return Err(QueryError::OrgScopeTypeMismatch {
            expected: definition.org_scope_type().tag(),
        });
    }
    let org = OrgKey::from_value(&request.org_scope).map_err(|_| QueryError::InvalidOrgScope)?;

    let select_fields = resolve_select(definition, &request.select)?;

    // Validate field references. The scalar/aggregate path has always rejected
    // an unknown predicate field up front (before any scan), so this eager
    // check is part of its contract and is preserved exactly.
    for predicate in &request.predicates {
        let field = predicate_field(predicate);
        projected_field_index(definition, field)?;
    }
    // Lazily-cached predicate resolution removes the per-row linear field
    // lookup. The up-front validation above already proved every field
    // resolvable, so the cached resolution below never errors here.
    let mut resolved_predicates = resolved_predicates(&request.predicates);
    let resolved_order = if let Some(group) = &request.group_by {
        for key in &group.keys {
            let (base_field, bucket) = ColumnarTimeBucket::decode_key(*key);
            let idx = projected_field_index(definition, base_field)?;
            if let Some(bucket) = bucket {
                let col_type = &definition.projected_types()[idx];
                let inner_tag = col_type.optional_inner().unwrap_or(col_type).tag();
                let valid = match bucket {
                    ColumnarTimeBucket::Hour => inner_tag == ValueTypeTag::Timestamp,
                    ColumnarTimeBucket::Day
                    | ColumnarTimeBucket::Week
                    | ColumnarTimeBucket::Month
                    | ColumnarTimeBucket::Year => {
                        inner_tag == ValueTypeTag::Timestamp || inner_tag == ValueTypeTag::Date
                    }
                };
                if !valid {
                    return Err(QueryError::InvalidAggregate(
                        "temporal bucket requires timestamp or date column",
                    ));
                }
            }
        }
        for spec in &request.order {
            if let Some(measure_idx) = OrderSpec::decode_measure_index(spec.field) {
                if measure_idx >= group.aggregates.len() {
                    return Err(QueryError::InvalidAggregate(
                        "group order measure index out of bounds",
                    ));
                }
            } else if !group.keys.contains(&spec.field) {
                return Err(QueryError::InvalidAggregate(
                    "group order field must be a group-by key",
                ));
            }
        }
        for agg in &group.aggregates {
            validate_aggregate_field(definition, agg)?;
        }
        Vec::new()
    } else {
        row_order::resolve(definition, &request.order)?
    };
    if let Some(agg) = &request.aggregate {
        validate_aggregate_field(definition, agg)?;
    }
    if after.is_some_and(|after| {
        after.terms != request.order || after.order.len() != resolved_order.len()
    }) {
        return Err(QueryError::PagePositionMismatch);
    }

    let (merged, enforce_candidates) = if admission.is_unprotected() {
        if !admission.covers(definition.entity_type_id(), &BTreeSet::new()) {
            return Err(QueryError::PolicyAdmissionMismatch);
        }
        (
            snapshot
                .merged_org_ref_bounded_with_segment_filter(
                    &org,
                    request.budget.max_scanned_rows,
                    |segment| segment_may_match(definition, segment, &request.predicates),
                )
                .ok_or(QueryError::ScanBudgetExceeded {
                    max: request.budget.max_scanned_rows,
                })?,
            false,
        )
    } else {
        let merged = snapshot
            .merged_org_ref_bounded(&org, MAX_PROJECTED_POLICY_OBSERVATIONS_V1)
            .ok_or(QueryError::ScanBudgetExceeded {
                max: MAX_PROJECTED_POLICY_OBSERVATIONS_V1,
            })?;
        let candidate_keys = merged
            .keys()
            .map(|key| {
                EntityKey::from_bytes(key.as_bytes().to_vec())
                    .map_err(|_| QueryError::PolicyAdmissionMismatch)
            })
            .collect::<Result<BTreeSet<_>, _>>()?;
        if !admission.covers(definition.entity_type_id(), &candidate_keys) {
            return Err(QueryError::PolicyAdmissionMismatch);
        }
        (merged, true)
    };
    let mut scanned = 0usize;
    let mut matched: Vec<row_order::MatchedRow> = Vec::new();
    let mut top = request
        .limit
        .filter(|_| request.group_by.is_none() && request.aggregate.is_none())
        .map(|limit| row_order::TopRows::new(&resolved_order, limit));
    for (key, row) in merged {
        if enforce_candidates {
            let candidate = EntityKey::from_bytes(key.as_bytes().to_vec())
                .map_err(|_| QueryError::PolicyAdmissionMismatch)?;
            if !admission.admits(&candidate) {
                continue;
            }
        }
        scanned = scanned.saturating_add(1);
        if scanned > request.budget.max_scanned_rows {
            return Err(QueryError::ScanBudgetExceeded {
                max: request.budget.max_scanned_rows,
            });
        }
        if predicates_match(definition, &row, &mut resolved_predicates)? {
            let pk_values = decode_primary_key(definition, key)?;
            let row = (key, pk_values, row);
            if after.is_some_and(|after| {
                row_order::compare_to_position(&resolved_order, &row, after) != Ordering::Greater
            }) {
                continue;
            }
            if let Some(top) = &mut top {
                top.push(row);
            } else {
                matched.push(row);
            }
        }
    }

    if let Some(group) = &request.group_by {
        return execute_group_by(
            definition,
            &matched,
            group,
            &request.order,
            request.limit,
            &request.budget,
        );
    }
    if let Some(agg) = &request.aggregate {
        let mut fuel = ColumnarAggregateFuel::new();
        let value = compute_aggregate(
            definition,
            matched.iter().map(|(_, _, row)| row),
            agg,
            &mut fuel,
        )?;
        return Ok(QueryResult::Aggregate(value));
    }

    if let Some(top) = top {
        matched = top.into_rows();
    } else {
        matched.sort_by(|left, right| row_order::compare(&resolved_order, left, right));
    }

    if let Some(positions) = positions {
        positions.extend(
            matched
                .iter()
                .map(|row| row_order::position(&request.order, &resolved_order, row)),
        );
    }

    let primary_key_fields = definition.primary_key_fields().to_vec();
    let select_indexes: Vec<usize> = select_fields
        .iter()
        .map(|field| projected_field_index(definition, *field).expect("validated"))
        .collect();

    Ok(QueryResult::Rows(QueryRows {
        fields: select_fields,
        primary_key_fields,
        rows: matched
            .into_iter()
            .map(|(_, pk_values, row)| QueryRow {
                cells: project_selected_cells(row.cells, &select_indexes),
                primary_key: pk_values,
            })
            .collect(),
    }))
}

fn segment_may_match(
    definition: &RegisteredDefinition,
    segment: &Segment,
    predicates: &[ColumnPredicate],
) -> bool {
    let Some(pruning) = &segment.pruning else {
        return true;
    };
    for predicate in predicates {
        let field = predicate_field(predicate);
        if field == definition.org_scope_field() {
            continue;
        }
        let proves_no_match = match predicate {
            ColumnPredicate::Eq { value, .. } if *value == CanonicalValue::Null => {
                pruning.proves_no_match(field, &SegmentV2Predicate::IsNull)
            }
            ColumnPredicate::Eq { value, .. } => {
                pruning.proves_no_match(field, &SegmentV2Predicate::Equal(value.clone()))
            }
            ColumnPredicate::Range { low, high, .. } => {
                low.as_ref().is_some_and(|value| {
                    value != &CanonicalValue::Null
                        && pruning.proves_no_match(
                            field,
                            &SegmentV2Predicate::GreaterThanOrEqual(value.clone()),
                        )
                }) || high.as_ref().is_some_and(|value| {
                    value != &CanonicalValue::Null
                        && pruning
                            .proves_no_match(field, &SegmentV2Predicate::LessThan(value.clone()))
                })
            }
        };
        if proves_no_match {
            return false;
        }
    }
    true
}

/// Resolves the select list: empty means all projected fields (CP1 compat).
fn resolve_select(
    definition: &RegisteredDefinition,
    select: &[FieldId],
) -> Result<Vec<FieldId>, QueryError> {
    if select.is_empty() {
        return Ok(definition.projected_fields().to_vec());
    }
    let mut seen = std::collections::BTreeSet::new();
    for field in select {
        if !seen.insert(*field) {
            return Err(QueryError::DuplicateSelectField { field_id: *field });
        }
        if projected_field_index(definition, *field).is_err() {
            return Err(QueryError::UnprojectedSelectField { field_id: *field });
        }
    }
    Ok(select.to_vec())
}

/// Narrows full projected cells to the select indexes.
///
/// Extracted so falsifiability can neuter select-narrowing in one place.
#[inline]
pub(crate) fn project_selected_cells(
    full_cells: &[CanonicalValue],
    select_indexes: &[usize],
) -> Vec<CanonicalValue> {
    select_indexes
        .iter()
        .map(|idx| full_cells[*idx].clone())
        .collect()
}

enum GroupOrderTerm {
    Key(usize, SortDirection),
    Measure(usize, SortDirection),
}

fn compare_aggregate_values(left: &AggregateValue, right: &AggregateValue) -> Ordering {
    match (left, right) {
        (AggregateValue::Count(a), AggregateValue::Count(b)) => a.cmp(b),
        (AggregateValue::Sum(a), AggregateValue::Sum(b)) => a.cmp(b),
        (AggregateValue::Bool(a), AggregateValue::Bool(b)) => a.cmp(b),
        (AggregateValue::Scalar(None), AggregateValue::Scalar(None)) => Ordering::Equal,
        (AggregateValue::Scalar(None), AggregateValue::Scalar(Some(_))) => Ordering::Less,
        (AggregateValue::Scalar(Some(_)), AggregateValue::Scalar(None)) => Ordering::Greater,
        (AggregateValue::Scalar(Some(a)), AggregateValue::Scalar(Some(b))) => compare_values(a, b),
        (
            AggregateValue::ExactMean {
                total: lt,
                count: lc,
            },
            AggregateValue::ExactMean {
                total: rt,
                count: rc,
            },
        ) => match (*lc == 0, *rc == 0) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (false, false) => {
                let lhs = lt.saturating_mul(i128::from(*rc));
                let rhs = rt.saturating_mul(i128::from(*lc));
                lhs.cmp(&rhs).then_with(|| lc.cmp(rc))
            }
        },
        _ => Ordering::Equal,
    }
}

fn execute_group_by(
    definition: &RegisteredDefinition,
    matched: &[row_order::MatchedRow<'_>],
    group: &GroupBySpec,
    order: &[OrderSpec],
    limit: Option<usize>,
    budget: &QueryBudget,
) -> Result<QueryResult, QueryError> {
    let key_specs: Vec<(usize, Option<ColumnarTimeBucket>)> = group
        .keys
        .iter()
        .map(|field| {
            let (base_field, bucket) = ColumnarTimeBucket::decode_key(*field);
            Ok((projected_field_index(definition, base_field)?, bucket))
        })
        .collect::<Result<_, _>>()?;
    let order_terms: Vec<GroupOrderTerm> = order
        .iter()
        .map(|spec| {
            if let Some(measure_idx) = OrderSpec::decode_measure_index(spec.field) {
                if measure_idx >= group.aggregates.len() {
                    return Err(QueryError::InvalidAggregate(
                        "group order measure index out of bounds",
                    ));
                }
                Ok(GroupOrderTerm::Measure(measure_idx, spec.direction))
            } else {
                group
                    .keys
                    .iter()
                    .position(|key| *key == spec.field)
                    .map(|pos| GroupOrderTerm::Key(pos, spec.direction))
                    .ok_or(QueryError::InvalidAggregate(
                        "group order field must be a group-by key",
                    ))
            }
        })
        .collect::<Result<_, _>>()?;

    let mut groups =
        BTreeMap::<Vec<u8>, (Vec<CanonicalValue>, Vec<row_aggregate::Accumulator>)>::new();
    let mut fuel = ColumnarAggregateFuel::new();
    let mut scratch = Vec::new();
    let mut key_buf = Vec::with_capacity(key_specs.len());
    for (_, _, row) in matched {
        key_buf.clear();
        for &(idx, bucket) in &key_specs {
            let cell = &row.cells[idx];
            let key_val = match bucket {
                Some(b) => b.evaluate(cell)?,
                None => cell.clone(),
            };
            key_buf.push(key_val);
        }
        encode_group_key_into(&mut scratch, key_buf.iter())?;
        if !groups.contains_key(scratch.as_slice()) {
            let group_count = groups.len();
            let key_cells = key_buf.clone();
            if group_count >= budget.max_group_cardinality {
                return Err(QueryError::GroupCardinalityExceeded {
                    max: budget.max_group_cardinality,
                });
            }
            let group_state = key_cells.iter().try_fold(32_usize, |bytes, value| {
                riffdb_types::canonical_value_encoded_len(value)
                    .map_err(|_| QueryError::InvalidAggregate("group key encoding"))
                    .and_then(|encoded_len| {
                        bytes
                            .checked_add(encoded_len)
                            .ok_or(QueryError::AggregateBudgetExceeded {
                                resource: "state bytes",
                                max: MAX_AGGREGATE_STATE_BYTES_V1 as usize,
                            })
                    })
            })?;
            fuel.consume_state(group_state)?;
            let states = group
                .aggregates
                .iter()
                .map(|op| row_aggregate::Accumulator::new(definition, op))
                .collect::<Result<Vec<_>, _>>()?;
            groups.insert(scratch.clone(), (key_cells, states));
        }
        let (_, states) = groups
            .get_mut(scratch.as_slice())
            .ok_or(QueryError::InvalidAggregate("group key"))?;
        for state in states {
            state.push(row, &mut fuel)?;
        }
    }
    let mut out = Vec::with_capacity(groups.len());
    for (_, (key_cells, states)) in groups {
        let aggregates = states
            .into_iter()
            .map(|state| state.finish(&mut fuel))
            .collect::<Result<Vec<_>, _>>()?;
        out.push((key_cells, aggregates));
    }
    out.sort_by(|(left_keys, left_aggs), (right_keys, right_aggs)| {
        for term in &order_terms {
            let (cmp, direction) = match term {
                GroupOrderTerm::Key(pos, direction) => (
                    compare_values(&left_keys[*pos], &right_keys[*pos]),
                    direction,
                ),
                GroupOrderTerm::Measure(idx, direction) => (
                    compare_aggregate_values(&left_aggs[*idx], &right_aggs[*idx]),
                    direction,
                ),
            };
            let cmp = match direction {
                SortDirection::Asc => cmp,
                SortDirection::Desc => cmp.reverse(),
            };
            if cmp != Ordering::Equal {
                return cmp;
            }
        }
        for (left, right) in left_keys.iter().zip(right_keys.iter()) {
            let cmp = compare_values(left, right);
            if cmp != Ordering::Equal {
                return cmp;
            }
        }
        left_keys.len().cmp(&right_keys.len())
    });
    if let Some(limit) = limit {
        out.truncate(limit);
    }
    Ok(QueryResult::Groups {
        key_fields: group.keys.clone(),
        groups: out,
    })
}

fn compute_aggregate<'a, 's, I>(
    definition: &RegisteredDefinition,
    rows: I,
    agg: &AggregateOp,
    fuel: &mut ColumnarAggregateFuel,
) -> Result<AggregateValue, QueryError>
where
    I: Iterator<Item = &'a MergedRowRef<'s>>,
    's: 'a,
{
    let mut state = row_aggregate::Accumulator::new(definition, agg)?;
    for row in rows {
        state.push(row, fuel)?;
    }
    state.finish(fuel)
}

fn aggregate_input_field(aggregate: &AggregateOp) -> Result<FieldId, QueryError> {
    match aggregate {
        AggregateOp::Sum { field }
        | AggregateOp::Min { field }
        | AggregateOp::Max { field }
        | AggregateOp::CountPresent { field }
        | AggregateOp::CountDistinct { field }
        | AggregateOp::CountDistinctPresent { field }
        | AggregateOp::Mean { field }
        | AggregateOp::Median { field }
        | AggregateOp::P90 { field }
        | AggregateOp::P95 { field }
        | AggregateOp::P99 { field }
        | AggregateOp::Stddev { field }
        | AggregateOp::Any { field }
        | AggregateOp::All { field } => Ok(*field),
        AggregateOp::Filtered { op, .. } => aggregate_input_field(op),
        AggregateOp::Count => Err(QueryError::InvalidAggregate("missing field")),
    }
}

struct ColumnarAggregateFuel {
    remaining_state_bytes: usize,
    remaining_arithmetic_operations: usize,
}

impl ColumnarAggregateFuel {
    const fn new() -> Self {
        Self {
            remaining_state_bytes: MAX_AGGREGATE_STATE_BYTES_V1 as usize,
            remaining_arithmetic_operations: MAX_AGGREGATE_ARITHMETIC_OPERATIONS_V1 as usize,
        }
    }

    fn consume_state(&mut self, bytes: usize) -> Result<(), QueryError> {
        self.remaining_state_bytes = self.remaining_state_bytes.checked_sub(bytes).ok_or(
            QueryError::AggregateBudgetExceeded {
                resource: "state bytes",
                max: MAX_AGGREGATE_STATE_BYTES_V1 as usize,
            },
        )?;
        Ok(())
    }

    fn consume_canonical_state(&mut self, value: &CanonicalValue) -> Result<(), QueryError> {
        let encoded = encode_canonical_value(value)
            .map_err(|_| QueryError::InvalidAggregate("state encoding"))?;
        self.consume_state(encoded.len())
    }

    fn consume_operations(&mut self, operations: usize) -> Result<(), QueryError> {
        self.remaining_arithmetic_operations = self
            .remaining_arithmetic_operations
            .checked_sub(operations)
            .ok_or(QueryError::AggregateBudgetExceeded {
                resource: "arithmetic operations",
                max: MAX_AGGREGATE_ARITHMETIC_OPERATIONS_V1 as usize,
            })?;
        Ok(())
    }
}

/// A predicate paired with its projected-column resolution, computed at most
/// once and then reused for every subsequent row in the scan.
///
/// Resolving a predicate's `FieldId` to a projected-column position is
/// row-independent, but the original scan resolved it inside the per-row loop
/// via `projected_field_index`'s linear `position` scan — repeating the lookup
/// for every predicate on every candidate row. Caching the resolution removes
/// that per-row cost while preserving the original error timing: resolution
/// (and therefore any `UnknownField` error) happens only when a row actually
/// reaches the predicate in conjunction order, exactly as the per-row
/// `projected_field_index(...)?` call did. A scan that examines no row — an
/// empty partition, or one whose rows are all rejected by an earlier
/// predicate — never resolves a later predicate and so never surfaces its
/// error, matching the pre-optimization behavior.
struct ResolvedPredicate<'a> {
    predicate: &'a ColumnPredicate,
    resolution: PredicateColumn,
}

/// The cached outcome of resolving a predicate's projected column.
#[derive(Clone, Copy)]
enum PredicateColumn {
    /// Not yet resolved; resolve on first evaluation.
    Unresolved,
    /// The predicate names the organization scope field — already selected by
    /// the canonical partition scan and intentionally not re-evaluated as a
    /// projected column.
    OrgScope,
    /// The resolved projected-column index.
    Column(usize),
}

impl<'a> ResolvedPredicate<'a> {
    fn new(predicate: &'a ColumnPredicate) -> Self {
        Self {
            predicate,
            resolution: PredicateColumn::Unresolved,
        }
    }
}

fn resolved_predicates(predicates: &[ColumnPredicate]) -> Vec<ResolvedPredicate<'_>> {
    predicates.iter().map(ResolvedPredicate::new).collect()
}

fn predicates_match(
    definition: &RegisteredDefinition,
    row: &MergedRowRef<'_>,
    predicates: &mut [ResolvedPredicate<'_>],
) -> Result<bool, QueryError> {
    for resolved in predicates.iter_mut() {
        // Resolve the projected column lazily and cache it. The first row to
        // reach this predicate pays the lookup (and surfaces any `UnknownField`
        // error); every later row reuses the cached result.
        let column = match resolved.resolution {
            PredicateColumn::Unresolved => {
                let field = predicate_field(resolved.predicate);
                // `snapshot.merged_org` already selected this exact canonical
                // scope. The compiler retains the symbolic partition predicate
                // for policy and explainability, but evaluating it again as a
                // projected column would reject key-only organization fields as
                // unknown.
                let column = if field == definition.org_scope_field() {
                    PredicateColumn::OrgScope
                } else {
                    PredicateColumn::Column(projected_field_index(definition, field)?)
                };
                resolved.resolution = column;
                column
            }
            cached => cached,
        };
        let idx = match column {
            PredicateColumn::OrgScope => continue,
            PredicateColumn::Column(idx) => idx,
            PredicateColumn::Unresolved => unreachable!("resolved above"),
        };
        let cell = &row.cells[idx];
        let ok = match resolved.predicate {
            ColumnPredicate::Eq { value, .. } => cell == value,
            ColumnPredicate::Range { low, high, .. } => {
                if matches!(cell, CanonicalValue::Null) {
                    return Ok(false);
                }
                let ge_low = low
                    .as_ref()
                    .is_none_or(|bound| compare_values(cell, bound) != Ordering::Less);
                let lt_high = high
                    .as_ref()
                    .is_none_or(|bound| compare_values(cell, bound) == Ordering::Less);
                ge_low && lt_high
            }
        };
        if !ok {
            return Ok(false);
        }
    }
    Ok(true)
}

fn predicate_field(predicate: &ColumnPredicate) -> FieldId {
    match predicate {
        ColumnPredicate::Eq { field, .. } | ColumnPredicate::Range { field, .. } => *field,
    }
}

fn projected_field_index(
    definition: &RegisteredDefinition,
    field: FieldId,
) -> Result<usize, QueryError> {
    definition
        .projected_fields()
        .iter()
        .position(|id| *id == field)
        .ok_or(QueryError::UnknownField { field_id: field })
}

fn primary_key_field_index(
    definition: &RegisteredDefinition,
    field: FieldId,
) -> Result<usize, QueryError> {
    definition
        .primary_key_fields()
        .iter()
        .position(|id| *id == field)
        .ok_or(QueryError::UnknownField { field_id: field })
}

/// Whether a key-component type preserves CanonicalValue order in entity-key bytes.
///
/// Fixed-width ordered components (ADR-0011) do: bool, u64, i64 (sign-bit flip),
/// timestamp, date, enum (variant id BE), uuid (network-order 16 bytes).
/// Length-prefixed string/bytes do **not**: `u32_be length || payload` sorts by
/// length first, which disagrees with lexicographic CanonicalValue order.
///
/// Enum ordering sense: a key component encodes **only** the variant id
/// (u32 BE), while [`CanonicalValue`] comparison falls back to canonical
/// bytes `(tag, type_id BE, variant_id BE)`. The two agree exactly because a
/// key column's enum type is constant across every row of the entity, so
/// both reduce to variant-id order — the sense an OrderSpec needs. This is
/// proven against the real encoder in
/// `order_proof_tests::enum_key_encoding_preserves_variant_order_at_constant_type`.
///
/// Extracted so falsifiability can neuter the order-proof validation.
#[inline]
pub(crate) fn key_type_preserves_value_order(value_type: &ValueType) -> bool {
    match value_type.tag() {
        ValueTypeTag::Bool
        | ValueTypeTag::U64
        | ValueTypeTag::I64
        | ValueTypeTag::Timestamp
        | ValueTypeTag::Date
        | ValueTypeTag::Enum
        | ValueTypeTag::Uuid => true,
        ValueTypeTag::String
        | ValueTypeTag::Bytes
        | ValueTypeTag::Decimal
        | ValueTypeTag::Money
        | ValueTypeTag::Optional
        | ValueTypeTag::List
        | ValueTypeTag::Record
        | ValueTypeTag::Vector
        | ValueTypeTag::Patch => false,
    }
}

fn validate_order_field(
    definition: &RegisteredDefinition,
    field: FieldId,
) -> Result<(), QueryError> {
    if projected_field_index(definition, field).is_ok() {
        return Ok(());
    }
    let pk_idx = primary_key_field_index(definition, field)?;
    let value_type = &definition.primary_key_types()[pk_idx];
    if !key_type_preserves_value_order(value_type) {
        return Err(QueryError::OrderNotValueOrderPreserving {
            field_id: field,
            tag: value_type.tag(),
        });
    }
    Ok(())
}

/// Decodes entity-key envelope bytes into primary-key field values.
///
/// Extracted so falsifiability can corrupt field order in one place.
pub(crate) fn decode_primary_key(
    definition: &RegisteredDefinition,
    key: &PrimaryKeyBytes,
) -> Result<Vec<CanonicalValue>, QueryError> {
    let entity_key =
        EntityKey::from_bytes(key.as_bytes().to_vec()).map_err(|_| QueryError::PrimaryKeyDecode)?;
    let values = definition
        .primary_key_schema()
        .decode_entity(&entity_key)
        .map_err(|_| QueryError::PrimaryKeyDecode)?;
    if values.len() != definition.primary_key_fields().len() {
        return Err(QueryError::PrimaryKeyDecode);
    }
    Ok(values)
}

fn validate_aggregate_field(
    definition: &RegisteredDefinition,
    agg: &AggregateOp,
) -> Result<(), QueryError> {
    if let AggregateOp::Filtered {
        op, filter_field, ..
    } = agg
    {
        projected_field_index(definition, *filter_field)?;
        return validate_aggregate_field(definition, op);
    }
    match agg.semantic_identity().descriptor().input_class() {
        AggregateInputClassV1::NoField => Ok(()),
        AggregateInputClassV1::ExactNumericField
        | AggregateInputClassV1::OrderedScalarField
        | AggregateInputClassV1::CanonicalScalarField
        | AggregateInputClassV1::RequiredBooleanField => {
            let field = aggregate_input_field(agg)?;
            projected_field_index(definition, field).map(|_| ())
        }
    }
}

/// Whether a query-supplied org value conforms to the registered org type.
fn org_value_matches_type(value: &CanonicalValue, expected: &ValueType) -> bool {
    match expected.tag() {
        ValueTypeTag::Bool => matches!(value, CanonicalValue::Bool(_)),
        ValueTypeTag::I64 => matches!(value, CanonicalValue::I64(_)),
        ValueTypeTag::U64 => matches!(value, CanonicalValue::U64(_)),
        ValueTypeTag::Decimal => matches!(value, CanonicalValue::Decimal(_)),
        ValueTypeTag::Money => matches!(value, CanonicalValue::Money(_)),
        ValueTypeTag::String => matches!(value, CanonicalValue::String(_)),
        ValueTypeTag::Bytes => matches!(value, CanonicalValue::Bytes(_)),
        ValueTypeTag::Timestamp => matches!(value, CanonicalValue::Timestamp(_)),
        ValueTypeTag::Date => matches!(value, CanonicalValue::Date(_)),
        ValueTypeTag::Uuid => matches!(value, CanonicalValue::Uuid(_)),
        ValueTypeTag::Enum => match value {
            CanonicalValue::Enum { type_id, .. } => expected.enum_type_id() == Some(*type_id),
            _ => false,
        },
        // Optional org scopes are rejected at registration; List/Record are
        // never supported column types. Nothing conforms to them here.
        ValueTypeTag::Optional
        | ValueTypeTag::List
        | ValueTypeTag::Record
        | ValueTypeTag::Patch => false,
        // Vectors are stored as entity field values, not as org-scope keys;
        // registration rejects a vector org scope, so nothing conforms here.
        ValueTypeTag::Vector => false,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NumericFoldDomain {
    Integer,
    Decimal {
        scale: u8,
    },
    Money {
        currency: riffdb_types::CurrencyCode,
        scale: u8,
    },
}

fn numeric_as_i128(value: &CanonicalValue) -> Result<(NumericFoldDomain, i128), QueryError> {
    match value {
        CanonicalValue::I64(v) => Ok((NumericFoldDomain::Integer, i128::from(*v))),
        CanonicalValue::U64(v) => Ok((NumericFoldDomain::Integer, i128::from(*v))),
        CanonicalValue::Decimal(d) => Ok((
            NumericFoldDomain::Decimal {
                scale: d.spec().scale(),
            },
            d.coefficient(),
        )),
        CanonicalValue::Money(m) => Ok((
            NumericFoldDomain::Money {
                currency: m.currency(),
                scale: m.amount().spec().scale(),
            },
            m.amount().coefficient(),
        )),
        _ => Err(QueryError::InvalidAggregate(
            "sum/mean requires i64/u64/decimal/money column",
        )),
    }
}

fn compare_values(left: &CanonicalValue, right: &CanonicalValue) -> Ordering {
    // Prefer typed comparison for common scalars; fall back to canonical bytes.
    match (left, right) {
        (CanonicalValue::Bool(a), CanonicalValue::Bool(b)) => a.cmp(b),
        (CanonicalValue::I64(a), CanonicalValue::I64(b)) => a.cmp(b),
        (CanonicalValue::U64(a), CanonicalValue::U64(b)) => a.cmp(b),
        (CanonicalValue::Uuid(a), CanonicalValue::Uuid(b)) => a.cmp(b),
        (CanonicalValue::String(a), CanonicalValue::String(b)) => a.as_str().cmp(b.as_str()),
        (CanonicalValue::Bytes(a), CanonicalValue::Bytes(b)) => a.as_bytes().cmp(b.as_bytes()),
        (CanonicalValue::Timestamp(a), CanonicalValue::Timestamp(b)) => a.cmp(b),
        (CanonicalValue::Date(a), CanonicalValue::Date(b)) => a.cmp(b),
        (CanonicalValue::Decimal(a), CanonicalValue::Decimal(b)) if a.spec() == b.spec() => {
            a.coefficient().cmp(&b.coefficient())
        }
        (CanonicalValue::Money(a), CanonicalValue::Money(b))
            if a.currency() == b.currency() && a.amount().spec() == b.amount().spec() =>
        {
            a.amount().coefficient().cmp(&b.amount().coefficient())
        }
        (CanonicalValue::Null, CanonicalValue::Null) => Ordering::Equal,
        (CanonicalValue::Null, _) => Ordering::Less,
        (_, CanonicalValue::Null) => Ordering::Greater,
        _ => {
            let left_bytes = encode_canonical_value(left).unwrap_or_default();
            let right_bytes = encode_canonical_value(right).unwrap_or_default();
            left_bytes.cmp(&right_bytes)
        }
    }
}

#[cfg(test)]
fn encode_group_key(cells: &[CanonicalValue]) -> Result<Vec<u8>, QueryError> {
    let mut out = Vec::new();
    encode_group_key_into(&mut out, cells.iter())?;
    Ok(out)
}

fn encode_group_key_into<'a>(
    out: &mut Vec<u8>,
    cells: impl Iterator<Item = &'a CanonicalValue>,
) -> Result<(), QueryError> {
    let invalid = || QueryError::InvalidAggregate("group key");
    out.clear();
    for cell in cells {
        let prefix = out.len();
        out.extend_from_slice(&[0; 4]);
        riffdb_types::encode_canonical_value_into(out, cell).map_err(|_| invalid())?;
        let len = u32::try_from(out.len() - prefix - 4).map_err(|_| invalid())?;
        out[prefix..prefix + 4].copy_from_slice(&len.to_be_bytes());
    }
    Ok(())
}

#[cfg(test)]
mod order_proof_tests {
    use super::{compare_values, key_type_preserves_value_order};
    use riffdb_contract_ir::ValueType;
    use riffdb_types::{
        CanonicalValue, CurrencyCode, Date, Decimal, DecimalSpec, EntityKeyBuilder, EntityTypeId,
        EnumTypeId, EnumVariantId, Money, Timestamp,
    };
    use std::cmp::Ordering;

    // req: OQ-045, OQ-050
    #[test]
    fn in_place_group_keys_preserve_length_framing_and_canonical_bytes() {
        let cells = [
            CanonicalValue::Null,
            CanonicalValue::U64(42),
            CanonicalValue::string("a\0b").unwrap(),
            CanonicalValue::I64(-1),
        ];
        let mut expected = Vec::new();
        for cell in &cells {
            let encoded = riffdb_types::encode_canonical_value(cell).unwrap();
            expected.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
            expected.extend_from_slice(&encoded);
        }
        assert_eq!(super::encode_group_key(&cells).unwrap(), expected);
        let mut scratch = Vec::new();
        super::encode_group_key_into(&mut scratch, cells.iter()).unwrap();
        let pointer = scratch.as_ptr();
        let capacity = scratch.capacity();
        for _ in 0..100 {
            super::encode_group_key_into(&mut scratch, cells.iter()).unwrap();
            assert_eq!(scratch, expected);
            assert_eq!(scratch.as_ptr(), pointer);
            assert_eq!(scratch.capacity(), capacity);
        }

        assert!(super::encode_group_key(&[]).unwrap().is_empty());
    }

    /// Encodes one component into an entity key and returns the key bytes.
    ///
    /// The envelope prefix is constant across calls, so lexicographic
    /// comparison of the returned bytes is comparison of the component
    /// encoding alone.
    fn encoded_component(push: impl FnOnce(&mut EntityKeyBuilder)) -> Vec<u8> {
        let mut builder = EntityKeyBuilder::new(EntityTypeId::first());
        push(&mut builder);
        builder.as_bytes().to_vec()
    }

    /// Core A3 proof obligation: for every ordered pair of values, the
    /// lexicographic order of the REAL `EntityKeyBuilder` encoding equals the
    /// [`CanonicalValue`] order used by `compare_order_field`.
    fn assert_key_bytes_track_value_order(encoded: &[(Vec<u8>, CanonicalValue)], context: &str) {
        for (i, (left_bytes, left_value)) in encoded.iter().enumerate() {
            for (j, (right_bytes, right_value)) in encoded.iter().enumerate() {
                assert_eq!(
                    left_bytes.cmp(right_bytes),
                    compare_values(left_value, right_value),
                    "{context}: key byte order diverges from value order at pair ({i}, {j})"
                );
                // The list is given in ascending value order; pin that too so
                // a broken compare_values cannot vacuously agree with broken
                // byte order.
                assert_eq!(
                    compare_values(left_value, right_value),
                    i.cmp(&j),
                    "{context}: value order diverges from the declared ascending order at ({i}, {j})"
                );
            }
        }
    }

    #[test]
    fn bool_key_encoding_preserves_value_order() {
        assert!(
            key_type_preserves_value_order(&ValueType::bool()),
            "classifier must admit bool so the encoder proof below is the load-bearing check"
        );
        let encoded: Vec<(Vec<u8>, CanonicalValue)> = [false, true]
            .into_iter()
            .map(|value| {
                (
                    encoded_component(|builder| {
                        builder.push_bool(value).expect("push");
                    }),
                    CanonicalValue::Bool(value),
                )
            })
            .collect();
        assert_key_bytes_track_value_order(&encoded, "bool");
    }

    #[test]
    fn u64_key_encoding_preserves_value_order() {
        assert!(key_type_preserves_value_order(&ValueType::u64()));
        let encoded: Vec<(Vec<u8>, CanonicalValue)> = [0u64, 1, 7, 9, 256, u64::MAX]
            .into_iter()
            .map(|value| {
                (
                    encoded_component(|builder| {
                        builder.push_u64(value).expect("push");
                    }),
                    CanonicalValue::U64(value),
                )
            })
            .collect();
        assert_key_bytes_track_value_order(&encoded, "u64");
    }

    #[test]
    fn i64_key_encoding_preserves_value_order_across_sign() {
        assert!(key_type_preserves_value_order(&ValueType::i64()));
        let encoded: Vec<(Vec<u8>, CanonicalValue)> = [i64::MIN, -3, -1, 0, 1, i64::MAX]
            .into_iter()
            .map(|value| {
                (
                    encoded_component(|builder| {
                        builder.push_i64(value).expect("push");
                    }),
                    CanonicalValue::I64(value),
                )
            })
            .collect();
        assert_key_bytes_track_value_order(&encoded, "i64");
    }

    /// Timestamp keys sign-flip the seconds and append nanos BE; the proof
    /// includes negative seconds and nano tie-breaks around the epoch, where
    /// a naive two's-complement encoding would invert the order.
    #[test]
    fn timestamp_key_encoding_preserves_value_order_including_negative_seconds() {
        assert!(key_type_preserves_value_order(&ValueType::timestamp()));
        let ascending = [
            (-5i64, 0u32),
            (-5, 999_999_999),
            (-4, 0),
            (-1, 999_999_999),
            (0, 0),
            (0, 1),
            (3, 500),
            (i64::MAX, 999_999_999),
        ];
        let encoded: Vec<(Vec<u8>, CanonicalValue)> = ascending
            .into_iter()
            .map(|(seconds, nanoseconds)| {
                let timestamp = Timestamp::new(seconds, nanoseconds).expect("canonical nanos");
                (
                    encoded_component(|builder| {
                        builder.push_timestamp(timestamp).expect("push");
                    }),
                    CanonicalValue::Timestamp(timestamp),
                )
            })
            .collect();
        assert_key_bytes_track_value_order(&encoded, "timestamp");
    }

    #[test]
    fn date_key_encoding_preserves_value_order_including_pre_epoch() {
        assert!(key_type_preserves_value_order(&ValueType::date()));
        let encoded: Vec<(Vec<u8>, CanonicalValue)> = [i32::MIN, -400, -1, 0, 1, 400, i32::MAX]
            .into_iter()
            .map(|days| {
                let date = Date::from_days_since_unix_epoch(days);
                (
                    encoded_component(|builder| {
                        builder.push_date(date).expect("push");
                    }),
                    CanonicalValue::Date(date),
                )
            })
            .collect();
        assert_key_bytes_track_value_order(&encoded, "date");
    }

    /// Enum keys encode only the variant id (u32 BE); CanonicalValue
    /// comparison falls back to canonical bytes `(tag, type_id, variant_id)`.
    /// With the type id held constant — always true for a key column — both
    /// reduce to variant-id order, which is the sense OrderSpec relies on.
    #[test]
    fn enum_key_encoding_preserves_variant_order_at_constant_type() {
        let type_id = EnumTypeId::new(7).expect("nonzero");
        assert!(key_type_preserves_value_order(&ValueType::enumeration(
            type_id
        )));
        let encoded: Vec<(Vec<u8>, CanonicalValue)> = [1u32, 2, 300, 70_000]
            .into_iter()
            .map(|raw| {
                let variant_id = EnumVariantId::new(raw).expect("nonzero");
                (
                    encoded_component(|builder| {
                        builder.push_enum_variant(variant_id).expect("push");
                    }),
                    CanonicalValue::Enum {
                        type_id,
                        variant_id,
                    },
                )
            })
            .collect();
        assert_key_bytes_track_value_order(&encoded, "enum");
    }

    #[test]
    fn uuid_key_encoding_preserves_value_order() {
        fn uuid_with(first: u8, last: u8) -> [u8; 16] {
            let mut bytes = [0u8; 16];
            bytes[0] = first;
            bytes[15] = last;
            bytes
        }
        assert!(key_type_preserves_value_order(&ValueType::uuid()));
        // Ascending network-order byte patterns exercising both ends of the
        // 16-byte width (first byte dominates; last byte tie-breaks).
        let ascending = [
            uuid_with(0x00, 0x00),
            uuid_with(0x00, 0x01),
            uuid_with(0x01, 0x00),
            uuid_with(0x01, 0x02),
            [0xff; 16],
        ];
        let encoded: Vec<(Vec<u8>, CanonicalValue)> = ascending
            .into_iter()
            .map(|value| {
                (
                    encoded_component(|builder| {
                        builder.push_uuid(&value).expect("push");
                    }),
                    CanonicalValue::Uuid(value),
                )
            })
            .collect();
        assert_key_bytes_track_value_order(&encoded, "uuid");
    }

    /// Length-prefixed string counterexample: "b" < "aa" in key bytes (length
    /// first) but "aa" < "b" lexicographically — the divergence class that
    /// forces the OrderSpec rejection. Bytes share the same encoding shape.
    #[test]
    fn string_key_encoding_is_not_value_order_preserving() {
        assert!(!key_type_preserves_value_order(
            &ValueType::string(32).expect("bound")
        ));
        assert!(!key_type_preserves_value_order(
            &ValueType::bytes(32).expect("bound")
        ));
        let short = encoded_component(|builder| {
            builder.push_str("b").expect("push");
        });
        let long = encoded_component(|builder| {
            builder.push_str("aa").expect("push");
        });
        assert_eq!(
            short.cmp(&long),
            Ordering::Less,
            "length prefix sorts first"
        );
        assert_eq!(
            compare_values(
                &CanonicalValue::string("b").expect("value"),
                &CanonicalValue::string("aa").expect("value"),
            ),
            Ordering::Greater,
            "lexicographic value order disagrees with the key byte order above"
        );
    }

    // req: OQ-019, OQ-021
    #[test]
    fn decimal_and_money_range_order_matches_typed_numeric_order() {
        let spec = DecimalSpec::new(12, 2).expect("decimal spec");
        let negative = Decimal::new(spec, -1).expect("negative");
        let zero = Decimal::new(spec, 0).expect("zero");
        assert_eq!(
            compare_values(
                &CanonicalValue::Decimal(zero),
                &CanonicalValue::Decimal(negative),
            ),
            Ordering::Greater,
        );
        assert_eq!(
            zero.checked_cmp(negative).expect("same decimal type"),
            Ordering::Greater,
        );

        let currency = CurrencyCode::new("USD").expect("currency");
        let negative = Money::new(currency, negative);
        let zero = Money::new(currency, zero);
        assert_eq!(
            compare_values(
                &CanonicalValue::Money(zero),
                &CanonicalValue::Money(negative),
            ),
            Ordering::Greater,
        );
        assert_eq!(
            zero.checked_cmp(negative).expect("same money type"),
            Ordering::Greater
        );
    }
}
