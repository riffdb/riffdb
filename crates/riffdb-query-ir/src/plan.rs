use std::num::NonZeroU64;

use riffdb_contract_ir::{KeyPurpose, KeySchema};
use riffdb_riffql_syntax::Cardinality;
use riffdb_types::{
    CanonicalRecord, CanonicalValue, EntityTypeId, EnumTypeId, EnumVariantId, FieldId, IndexId,
    QueryCostVectorV1, QueryPlanHash, hash_query_plan,
};

use crate::{
    ExactContractIdentity, MAX_QUERY_ARTIFACT_BYTES, MAX_QUERY_SCANNED_ROWS,
    OperationalIndexDescriptorV1, ResolvedQueryV1, max_query_page_take,
};

const PROGRAM_MAGIC: &[u8] = b"RIFFDB-QUERY-ACCESS-PROGRAM\0";
const INDEX_GENERATION_MODEL_V2: &[u8] = b"PARTITION-INDEX-GENERATION-V2\0";

/// Closed compiler-owned freshness policy for one projected vector query.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProjectedVectorFreshnessV1 {
    /// Serve the current published generation.
    Available,
    /// Inherit the submitted read-after-commit fence when requested.
    Causal {
        /// Whether an available session fence is required.
        inherit_session_commit: bool,
        /// Maximum wait in milliseconds.
        max_wait_ms: u32,
    },
    /// Require a trusted elapsed-time lag observation.
    Bounded {
        /// Maximum elapsed lag in milliseconds.
        max_lag_ms: u64,
    },
}

/// Exact compiler-selected vector projection source.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProjectedVectorSourceV1 {
    entity: String,
    field: String,
    entity_id: EntityTypeId,
    field_id: FieldId,
    freshness: ProjectedVectorFreshnessV1,
}

impl ProjectedVectorSourceV1 {
    /// Constructs one checked symbolic/stable source identity.
    #[doc(hidden)]
    #[must_use]
    pub fn checked(
        entity: String,
        field: String,
        entity_id: EntityTypeId,
        field_id: FieldId,
        freshness: ProjectedVectorFreshnessV1,
    ) -> Option<Self> {
        if entity.is_empty() || field.is_empty() {
            return None;
        }
        Some(Self {
            entity,
            field,
            entity_id,
            field_id,
            freshness,
        })
    }

    /// Exact symbolic `Entity.field` source name.
    #[must_use]
    pub fn name(&self) -> String {
        format!("{}.{}", self.entity, self.field)
    }

    /// Entity source name.
    #[must_use]
    pub fn entity(&self) -> &str {
        &self.entity
    }

    /// Vector-field source name.
    #[must_use]
    pub fn field(&self) -> &str {
        &self.field
    }

    /// Stable entity identity.
    #[doc(hidden)]
    #[must_use]
    pub const fn internal_entity_id(&self) -> EntityTypeId {
        self.entity_id
    }

    /// Stable vector-field identity.
    #[doc(hidden)]
    #[must_use]
    pub const fn internal_field_id(&self) -> FieldId {
        self.field_id
    }

    /// Compiler-owned freshness policy.
    #[must_use]
    pub const fn freshness(&self) -> ProjectedVectorFreshnessV1 {
        self.freshness
    }
}

/// Compiler-owned projected table source (`source projected <ProjectionName>`) under ADR-0315.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProjectedTableSourceV1 {
    /// Event-driven projection (`projection <Name> from <Event>`).
    Event {
        /// Exact projection name.
        projection_name: String,
        /// Stable projection identifier.
        projection_id: riffdb_types::ProjectionId,
        /// Compiler-owned freshness policy.
        freshness: ProjectedVectorFreshnessV1,
    },
    /// Entity-backed scalar columnar projection (`columnar_projection <Name> from <Entity>`).
    Columnar {
        /// Exact columnar projection name.
        projection_name: String,
        /// Backing entity name.
        entity: String,
        /// Stable backing entity identifier.
        entity_id: EntityTypeId,
        /// Compiler-owned freshness policy.
        freshness: ProjectedVectorFreshnessV1,
    },
}

impl ProjectedTableSourceV1 {
    /// Exact declared projection name.
    #[must_use]
    pub fn projection_name(&self) -> &str {
        match self {
            Self::Event {
                projection_name, ..
            }
            | Self::Columnar {
                projection_name, ..
            } => projection_name,
        }
    }

    /// Compiler-owned freshness policy.
    #[must_use]
    pub const fn freshness(&self) -> ProjectedVectorFreshnessV1 {
        match self {
            Self::Event { freshness, .. } | Self::Columnar { freshness, .. } => *freshness,
        }
    }
}

/// One compiler-owned positional field in a sealed covered-result layout.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CoveredResultSourceV1 {
    /// Value decoded from one declared index-key component position.
    IndexKey(u16),
    /// Value decoded from one owning entity primary-key component position.
    EntityKey(u16),
    /// Value decoded from the canonical covered record under this field ID.
    Cover,
}

/// One compiler-owned positional field in a sealed covered-result layout.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoveredResultFieldV1 {
    name: String,
    field_id: FieldId,
    source: CoveredResultSourceV1,
}

impl CoveredResultFieldV1 {
    /// Exact contract field name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Stable compiler-internal field identity.
    #[doc(hidden)]
    #[must_use]
    pub const fn internal_field_id(&self) -> FieldId {
        self.field_id
    }

    /// Compiler-proven physical source for this value.
    #[doc(hidden)]
    #[must_use]
    pub const fn internal_source(&self) -> CoveredResultSourceV1 {
        self.source
    }

    /// Constructs one checked compiler-owned position.
    #[doc(hidden)]
    pub fn checked(name: String, field_id: FieldId, source: CoveredResultSourceV1) -> Option<Self> {
        (!name.is_empty()).then_some(Self {
            name,
            field_id,
            source,
        })
    }
}

/// Exact compiler witness permitting covered positional execution for one step.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoveredResultLayoutV1 {
    entity: String,
    index: String,
    fields: Vec<CoveredResultFieldV1>,
    cover_field_ids: Vec<FieldId>,
}

impl CoveredResultLayoutV1 {
    /// Exact entity symbol.
    #[must_use]
    pub fn entity(&self) -> &str {
        &self.entity
    }

    /// Exact covering-index symbol.
    #[must_use]
    pub fn index(&self) -> &str {
        &self.index
    }

    /// Canonical positional fields in compiler-owned name order.
    #[must_use]
    pub fn fields(&self) -> &[CoveredResultFieldV1] {
        &self.fields
    }

    /// Complete declared cover identities in declaration order.
    #[doc(hidden)]
    #[must_use]
    pub fn internal_cover_field_ids(&self) -> &[FieldId] {
        &self.cover_field_ids
    }

    /// Constructs one exact bounded layout witness.
    #[doc(hidden)]
    pub fn checked(
        entity: String,
        index: String,
        fields: Vec<CoveredResultFieldV1>,
        cover_field_ids: Vec<FieldId>,
    ) -> Option<Self> {
        (!entity.is_empty()
            && !index.is_empty()
            && !fields.is_empty()
            && !cover_field_ids.is_empty()
            && fields.windows(2).all(|pair| pair[0].name < pair[1].name)
            && {
                let mut ids = cover_field_ids.clone();
                ids.sort_unstable();
                ids.windows(2).all(|pair| pair[0] < pair[1])
            })
        .then_some(Self {
            entity,
            index,
            fields,
            cover_field_ids,
        })
    }
}

/// Direction of one complete ordered index walk.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AccessDirection {
    /// Declared index order.
    Forward,
    /// Complete reverse of declared index order.
    Reverse,
}

/// Runtime row-limit source for one access step.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryRowLimit {
    /// Fixed positive source literal.
    Literal(u64),
    /// Typed `Limit` parameter with an optional source default.
    Parameter {
        /// Parameter name without `$`.
        name: String,
        /// Positive default, when declared.
        default: Option<u64>,
    },
    /// Typed `Limit<MAX>` parameter with its immutable maximum and optional default.
    BoundedParameter {
        /// Parameter name without `$`.
        name: String,
        /// Inclusive compiler-declared maximum.
        maximum: u64,
        /// Positive default, when declared.
        default: Option<u64>,
    },
    /// Compiler-owned complete candidate-source scan with no page semantics.
    CandidateComplete {
        /// Whole-source distinct-row refusal ceiling.
        maximum: u16,
    },
}

/// Closed normalized predicate operator.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueryPredicateOperator {
    /// Equality.
    Equal,
    /// Inequality.
    NotEqual,
    /// Less than.
    Less,
    /// Less than or equal.
    LessEqual,
    /// Greater than.
    Greater,
    /// Greater than or equal.
    GreaterEqual,
    /// Membership in one canonical submitted set.
    In,
    /// Logical field is explicitly null.
    IsNull,
    /// Logical field is present and non-null.
    IsNotNull,
    /// Logical field is present, including explicit null.
    Exists,
    /// Leading-byte match through a declared text-key profile.
    Prefix,
}

/// Literal retained in a compiled predicate.
#[derive(Clone, Eq, PartialEq)]
pub enum QueryLiteral {
    /// Unsigned integer source spelling.
    Unsigned(String),
    /// UTF-8 string.
    String(String),
    /// Boolean.
    Boolean(bool),
    /// Null.
    Null,
}

impl std::fmt::Debug for QueryLiteral {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("[REDACTED LITERAL]")
    }
}

/// Closed right-hand input for one normalized predicate.
#[derive(Clone, Eq, PartialEq)]
pub enum QueryPredicateValue {
    /// Typed submitted parameter.
    Parameter(String),
    /// Field from one earlier binding.
    BindingField {
        /// Query-local binding.
        binding: String,
        /// Contract field.
        field: String,
    },
    /// Ordered field collection from one earlier bounded `many` binding.
    BindingFieldSet {
        /// Query-local bounded source binding.
        binding: String,
        /// Contract field supplying one target-key component.
        field: String,
    },
    /// One compiler-owned completed candidate binding.
    CandidateBinding {
        /// Query-local non-output candidate name.
        name: String,
    },
    /// Exact contract enum variant.
    EnumVariant {
        /// Enum declaration name.
        enumeration: String,
        /// Variant name.
        variant: String,
        /// Compiler-internal enum identity.
        #[doc(hidden)]
        type_id: EnumTypeId,
        /// Compiler-internal variant identity.
        #[doc(hidden)]
        variant_id: EnumVariantId,
    },
    /// Plan literal; debug and explain representations redact its value.
    Literal(QueryLiteral),
}

impl std::fmt::Debug for QueryPredicateValue {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Parameter(name) => formatter.debug_tuple("Parameter").field(name).finish(),
            Self::BindingField { binding, field } => formatter
                .debug_struct("BindingField")
                .field("binding", binding)
                .field("field", field)
                .finish(),
            Self::BindingFieldSet { binding, field } => formatter
                .debug_struct("BindingFieldSet")
                .field("binding", binding)
                .field("field", field)
                .finish(),
            Self::CandidateBinding { name } => formatter
                .debug_struct("CandidateBinding")
                .field("name", name)
                .finish(),
            Self::EnumVariant {
                enumeration,
                variant,
                ..
            } => formatter
                .debug_struct("EnumVariant")
                .field("enumeration", enumeration)
                .field("variant", variant)
                .finish(),
            Self::Literal(_) => formatter.write_str("Literal([REDACTED])"),
        }
    }
}

/// One normalized conjunctive predicate term.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryPredicate {
    field: String,
    operator: QueryPredicateOperator,
    value: QueryPredicateValue,
}

impl QueryPredicate {
    /// Target field on the accessed entity.
    #[must_use]
    pub fn field(&self) -> &str {
        &self.field
    }

    /// Typed comparison operator.
    #[must_use]
    pub const fn operator(&self) -> QueryPredicateOperator {
        self.operator
    }

    /// Typed parameter, dependency, enum, or literal input.
    #[must_use]
    pub const fn value(&self) -> &QueryPredicateValue {
        &self.value
    }

    #[doc(hidden)]
    pub fn checked(
        field: String,
        operator: QueryPredicateOperator,
        value: QueryPredicateValue,
    ) -> Option<Self> {
        (!field.is_empty()).then_some(Self {
            field,
            operator,
            value,
        })
    }
}

/// Closed physical access selected for one binding.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryAccessKind {
    /// Exact primary-key lookup.
    Point {
        /// Primary-key fields in contract order.
        key_fields: Vec<String>,
    },
    /// Bounded primary-key-prefix ordered range scan over `ENTITIES` (ADR-0452).
    PrimaryKeyRange {
        /// Primary-key fields in contract order.
        key_fields: Vec<String>,
        /// Whole-key-range traversal direction.
        direction: AccessDirection,
    },
    /// Ordered bounded primary-key lookups derived from one earlier `many`.
    DependentPointBatch {
        /// Complete primary-key fields in contract order.
        key_fields: Vec<String>,
        /// Earlier bounded collection binding.
        source_binding: String,
        /// Source field supplying the collection key component.
        source_field: String,
    },
    /// Bounded secondary-index range.
    Index {
        /// Exact contract index name.
        index: String,
        /// Index fields in contract order.
        fields: Vec<String>,
        /// Whole-index traversal direction.
        direction: AccessDirection,
    },
    /// One declared same-partition index repeated for every row of an earlier bounded binding.
    ExpansionIndex {
        /// Exact contract index name.
        index: String,
        /// Index fields in contract order.
        fields: Vec<String>,
        /// Whole-index traversal direction for each driver row.
        direction: AccessDirection,
        /// Earlier bounded collection supplying driver rows.
        driver_binding: String,
        /// Singular source name used in the compiled predicate and result nesting.
        driver_item: String,
        /// Maximum target rows admitted for each driver row.
        per_driver_maximum: u32,
        /// Maximum target rows across the complete driver binding.
        product_maximum: u64,
    },
    /// One declared partition-prefixed index replicated over a bounded route set.
    PartitionSetIndex {
        /// Exact contract index name.
        index: String,
        /// Index fields in contract order; the partition field is first.
        fields: Vec<String>,
        /// Whole-index traversal direction within every partition.
        direction: AccessDirection,
        /// Complete caller-visible order, including per-term direction/null placement.
        order: Vec<QueryRootOrderTermV1>,
        /// Maximum physical rows inspected in any one selected partition.
        scan_ceiling: u32,
        /// Complete owning entity key used for global tie-breaking and cursors.
        key_fields: Vec<String>,
    },
    /// Complete bounded key production from one exact long-pattern provider.
    LongPatternCandidate {
        /// Exact contract provider name.
        provider: String,
        /// Compiler-sealed operator, parameter, descriptor, and bounds.
        pattern: crate::LongPatternCandidateV1,
    },
    /// Nearest-neighbor search on a declared vector field (ADR-0091).
    ///
    /// Returns the top-K entities closest to a query vector by the field's
    /// declared distance metric. The exact KNN scan is the reference path;
    /// approximate structures engage only at WP-594.
    Nearest {
        /// The declared vector field name on the entity.
        vector_field: String,
        /// The query vector parameter name.
        vector_parameter: String,
        /// Compiler-proven maximum K. For a literal this is exact; for a
        /// `Limit` parameter this is the shared page-take ceiling.
        k: u32,
    },
    /// Complete candidate-key hydration followed by compiler-owned in-memory total ordering.
    CandidateRootHydration {
        /// Checked non-output candidate binding.
        candidate: String,
        /// Maximum complete candidate keys hydrated before sorting.
        maximum_candidates: u16,
        /// Complete primary-key fields in contract order.
        key_fields: Vec<String>,
        /// Finite compiler-declared root total order.
        order: Vec<QueryRootOrderTermV1>,
    },
}

/// One closed root-order term used only after complete candidate hydration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryRootOrderTermV1 {
    field: String,
    direction: AccessDirection,
    nulls_first: bool,
}

impl QueryRootOrderTermV1 {
    /// Constructs one compiler-checked order term.
    #[must_use]
    pub fn checked(field: String, direction: AccessDirection, nulls_first: bool) -> Option<Self> {
        (!field.is_empty()).then_some(Self {
            field,
            direction,
            nulls_first,
        })
    }
    /// Ordered root field.
    #[must_use]
    pub fn field(&self) -> &str {
        &self.field
    }
    /// Per-term direction.
    #[must_use]
    pub const fn direction(&self) -> AccessDirection {
        self.direction
    }
    /// Whether the no-value class precedes present values.
    #[must_use]
    pub const fn nulls_first(&self) -> bool {
        self.nulls_first
    }
}

/// One ordered, bounded access in a closed program.
#[derive(Clone, Eq, PartialEq)]
pub struct QueryAccessStep {
    binding: String,
    entity: String,
    cardinality: Cardinality,
    maximum_rows: u64,
    row_limit: QueryRowLimit,
    access: QueryAccessKind,
    predicates: Vec<QueryPredicate>,
    predicate_fields: Vec<String>,
    selected_fields: Vec<String>,
    result_names: Vec<String>,
    absence_outcome: Option<String>,
    cursor_parameter: Option<String>,
    dependencies: Vec<String>,
    entity_id: EntityTypeId,
    index_id: Option<IndexId>,
    partition_key_schema: KeySchema,
    entity_key_schema: KeySchema,
    index_key_schema: Option<KeySchema>,
    operational_index_descriptor: Option<OperationalIndexDescriptorV1>,
    covered_result_layout: Option<CoveredResultLayoutV1>,
    distinct_dependent_keys: bool,
    page_byte_budget: Option<u32>,
}

impl std::fmt::Debug for QueryAccessStep {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("QueryAccessStep")
            .field("binding", &self.binding)
            .field("entity", &self.entity)
            .field("cardinality", &self.cardinality)
            .field("maximum_rows", &self.maximum_rows)
            .field("row_limit", &self.row_limit)
            .field("access", &self.access)
            .field("predicates", &self.predicates)
            .field("predicate_fields", &self.predicate_fields)
            .field("selected_fields", &self.selected_fields)
            .field("result_names", &self.result_names)
            .field("dependencies", &self.dependencies)
            .field("absence_outcome", &self.absence_outcome)
            .field("cursor_parameter", &self.cursor_parameter)
            .field(
                "has_operational_index_descriptor",
                &self.operational_index_descriptor.is_some(),
            )
            .field("covered_result_layout", &self.covered_result_layout)
            .finish()
    }
}

impl QueryAccessStep {
    /// Query-local binding name.
    #[must_use]
    pub fn binding(&self) -> &str {
        &self.binding
    }

    /// Contract entity name.
    #[must_use]
    pub fn entity(&self) -> &str {
        &self.entity
    }

    /// Expected result cardinality.
    #[must_use]
    pub const fn cardinality(&self) -> Cardinality {
        self.cardinality
    }

    /// Compiler-proven maximum rows.
    #[must_use]
    pub const fn maximum_rows(&self) -> u64 {
        self.maximum_rows
    }

    /// Source of the request-specific row limit.
    #[must_use]
    pub const fn row_limit(&self) -> &QueryRowLimit {
        &self.row_limit
    }

    /// Selected physical access.
    #[must_use]
    pub const fn access(&self) -> &QueryAccessKind {
        &self.access
    }

    /// Normalized conjunctive predicates in source evaluation order.
    #[must_use]
    pub fn predicates(&self) -> &[QueryPredicate] {
        &self.predicates
    }

    /// Whether the checked access binds a field with an equality predicate.
    #[doc(hidden)]
    #[must_use]
    pub fn has_equality_predicate(&self, field: &str) -> bool {
        self.predicates.iter().any(|predicate| {
            predicate.field() == field && predicate.operator() == QueryPredicateOperator::Equal
        })
    }

    /// Fields read while evaluating predicates.
    #[must_use]
    pub fn predicate_fields(&self) -> &[String] {
        &self.predicate_fields
    }

    /// Fields returned from this binding.
    #[must_use]
    pub fn selected_fields(&self) -> &[String] {
        &self.selected_fields
    }

    /// Top-level result field names populated from this binding.
    #[must_use]
    pub fn result_names(&self) -> &[String] {
        &self.result_names
    }

    /// Declared result selected when an exact-one binding is absent.
    #[must_use]
    pub fn absence_outcome(&self) -> Option<&str> {
        self.absence_outcome.as_deref()
    }

    /// Optional cursor parameter associated with this access.
    #[must_use]
    pub fn cursor_parameter(&self) -> Option<&str> {
        self.cursor_parameter.as_deref()
    }

    /// Compiler-internal stable entity identity.
    #[doc(hidden)]
    #[must_use]
    pub const fn internal_entity_id(&self) -> EntityTypeId {
        self.entity_id
    }

    /// Compiler-internal selected index identity.
    #[doc(hidden)]
    #[must_use]
    pub const fn internal_index_id(&self) -> Option<IndexId> {
        self.index_id
    }

    /// Compiler-internal complete entity-key schema.
    #[doc(hidden)]
    #[must_use]
    pub const fn internal_entity_key_schema(&self) -> &KeySchema {
        &self.entity_key_schema
    }

    /// Compiler-proven aggregate partition-key schema for this access.
    #[doc(hidden)]
    #[must_use]
    pub const fn internal_partition_key_schema(&self) -> &KeySchema {
        &self.partition_key_schema
    }

    /// Compiler-internal complete selected-index key schema.
    #[doc(hidden)]
    #[must_use]
    pub const fn internal_index_key_schema(&self) -> Option<&KeySchema> {
        self.index_key_schema.as_ref()
    }

    /// Compiler-sealed operational physical profile reconstructed from the
    /// exact validated bundle.
    #[doc(hidden)]
    #[must_use]
    pub const fn internal_operational_index_descriptor(
        &self,
    ) -> Option<&OperationalIndexDescriptorV1> {
        self.operational_index_descriptor.as_ref()
    }

    /// Compiler-sealed positional cover proof, when this step is eligible.
    #[must_use]
    pub const fn covered_result_layout(&self) -> Option<&CoveredResultLayoutV1> {
        self.covered_result_layout.as_ref()
    }

    /// Earlier bindings supplying key values.
    #[must_use]
    pub fn dependencies(&self) -> &[String] {
        &self.dependencies
    }

    /// Whether dependent point-batch keys are deduplicated and canonically sorted
    /// (`in distinct(binding.field)`), skipping `null` values.
    #[must_use]
    pub const fn distinct_dependent_keys(&self) -> bool {
        self.distinct_dependent_keys
    }

    #[doc(hidden)]
    #[must_use]
    pub const fn internal_page_byte_budget(&self) -> Option<u32> {
        self.page_byte_budget
    }

    #[doc(hidden)]
    pub fn set_internal_page_byte_budget(&mut self, page_byte_budget: Option<u32>) {
        self.page_byte_budget = page_byte_budget;
    }

    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn checked(
        binding: String,
        entity: String,
        cardinality: Cardinality,
        maximum_rows: u64,
        row_limit: QueryRowLimit,
        access: QueryAccessKind,
        predicates: Vec<QueryPredicate>,
        predicate_fields: Vec<String>,
        selected_fields: Vec<String>,
        result_names: Vec<String>,
        absence_outcome: Option<String>,
        cursor_parameter: Option<String>,
        dependencies: Vec<String>,
        entity_id: EntityTypeId,
        index_id: Option<IndexId>,
        partition_key_schema: KeySchema,
        entity_key_schema: KeySchema,
        index_key_schema: Option<KeySchema>,
        operational_index_descriptor: Option<OperationalIndexDescriptorV1>,
        covered_result_layout: Option<CoveredResultLayoutV1>,
    ) -> Option<Self> {
        Self::checked_with_distinct(
            binding,
            entity,
            cardinality,
            maximum_rows,
            row_limit,
            access,
            predicates,
            predicate_fields,
            selected_fields,
            result_names,
            absence_outcome,
            cursor_parameter,
            dependencies,
            entity_id,
            index_id,
            partition_key_schema,
            entity_key_schema,
            index_key_schema,
            operational_index_descriptor,
            covered_result_layout,
            false,
        )
    }

    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn checked_with_distinct(
        binding: String,
        entity: String,
        cardinality: Cardinality,
        maximum_rows: u64,
        row_limit: QueryRowLimit,
        access: QueryAccessKind,
        predicates: Vec<QueryPredicate>,
        predicate_fields: Vec<String>,
        selected_fields: Vec<String>,
        result_names: Vec<String>,
        absence_outcome: Option<String>,
        cursor_parameter: Option<String>,
        dependencies: Vec<String>,
        entity_id: EntityTypeId,
        index_id: Option<IndexId>,
        partition_key_schema: KeySchema,
        entity_key_schema: KeySchema,
        index_key_schema: Option<KeySchema>,
        operational_index_descriptor: Option<OperationalIndexDescriptorV1>,
        covered_result_layout: Option<CoveredResultLayoutV1>,
        distinct_dependent_keys: bool,
    ) -> Option<Self> {
        let row_limit_is_valid = match &row_limit {
            QueryRowLimit::Literal(value) => {
                *value > 0 && *value <= maximum_rows && *value <= max_query_page_take()
            }
            QueryRowLimit::Parameter { name, default } => {
                !name.is_empty()
                    && default.as_ref().is_none_or(|value| {
                        *value > 0 && *value <= maximum_rows && *value <= max_query_page_take()
                    })
            }
            QueryRowLimit::BoundedParameter {
                name,
                maximum,
                default,
            } => {
                !name.is_empty()
                    && *maximum > 0
                    && *maximum <= maximum_rows
                    && *maximum <= max_query_page_take()
                    && default
                        .as_ref()
                        .is_none_or(|value| *value > 0 && *value <= *maximum)
            }
            QueryRowLimit::CandidateComplete { maximum } => {
                *maximum > 0 && u64::from(*maximum) == maximum_rows
            }
        };
        let access_is_valid = match &access {
            QueryAccessKind::Point { key_fields } => {
                let in_predicates = predicates
                    .iter()
                    .filter(|predicate| predicate.operator == QueryPredicateOperator::In)
                    .count();
                !key_fields.is_empty()
                    && (key_fields.iter().all(|field| {
                        predicates.iter().any(|predicate| {
                            predicate.field == *field
                                && predicate.operator == QueryPredicateOperator::Equal
                        })
                    }) || (cardinality == Cardinality::Many
                        && cursor_parameter.is_none()
                        && key_fields.len() >= 2
                        && in_predicates == 1
                        && key_fields.iter().all(|field| {
                            predicates.iter().any(|predicate| {
                                predicate.field == *field
                                    && (predicate.operator == QueryPredicateOperator::Equal
                                        || (predicate.operator == QueryPredicateOperator::In
                                            && matches!(
                                                predicate.value,
                                                QueryPredicateValue::Parameter(_)
                                            )))
                            })
                        })))
                    && !predicates.iter().any(|predicate| {
                        matches!(predicate.value, QueryPredicateValue::BindingFieldSet { .. })
                    })
            }
            QueryAccessKind::PrimaryKeyRange { key_fields, .. } => {
                !key_fields.is_empty()
                    && cardinality == Cardinality::Many
                    && index_id.is_none()
                    && index_key_schema.is_none()
                    && operational_index_descriptor.is_none()
                    && covered_result_layout.is_none()
                    && !predicates.iter().any(|predicate| {
                        matches!(predicate.value, QueryPredicateValue::BindingFieldSet { .. })
                    })
                    && predicates.iter().all(|predicate| {
                        matches!(
                            predicate.operator,
                            QueryPredicateOperator::Equal
                                | QueryPredicateOperator::NotEqual
                                | QueryPredicateOperator::Less
                                | QueryPredicateOperator::LessEqual
                                | QueryPredicateOperator::Greater
                                | QueryPredicateOperator::GreaterEqual
                                | QueryPredicateOperator::In
                                | QueryPredicateOperator::IsNull
                                | QueryPredicateOperator::IsNotNull
                                | QueryPredicateOperator::Exists
                                | QueryPredicateOperator::Prefix
                        )
                    })
            }
            QueryAccessKind::Index { fields, .. } => {
                !fields.is_empty()
                    && !predicates.iter().any(|predicate| {
                        matches!(predicate.value, QueryPredicateValue::BindingFieldSet { .. })
                    })
                    && predicates.iter().all(|predicate| {
                        matches!(
                            predicate.operator,
                            QueryPredicateOperator::Equal
                                | QueryPredicateOperator::NotEqual
                                | QueryPredicateOperator::Less
                                | QueryPredicateOperator::LessEqual
                                | QueryPredicateOperator::Greater
                                | QueryPredicateOperator::GreaterEqual
                                | QueryPredicateOperator::In
                                | QueryPredicateOperator::IsNull
                                | QueryPredicateOperator::IsNotNull
                                | QueryPredicateOperator::Exists
                                | QueryPredicateOperator::Prefix
                        )
                    })
            }
            QueryAccessKind::ExpansionIndex {
                index,
                fields,
                driver_binding,
                driver_item,
                per_driver_maximum,
                product_maximum,
                ..
            } => {
                !index.is_empty()
                    && !fields.is_empty()
                    && !driver_binding.is_empty()
                    && !driver_item.is_empty()
                    && *per_driver_maximum > 0
                    && *product_maximum == maximum_rows
                    && *product_maximum >= u64::from(*per_driver_maximum)
                    && cardinality == Cardinality::Many
                    && cursor_parameter.is_none()
                    && dependencies.binary_search(driver_binding).is_ok()
                    && predicates.iter().any(|predicate| {
                        fields.contains(&predicate.field)
                            && predicate.operator == QueryPredicateOperator::Equal
                            && matches!(
                                &predicate.value,
                                QueryPredicateValue::BindingField { binding, .. }
                                    if binding == driver_binding
                            )
                    })
            }
            QueryAccessKind::LongPatternCandidate { provider, pattern } => {
                !provider.is_empty()
                    && matches!(row_limit, QueryRowLimit::CandidateComplete { .. })
                    && cardinality == Cardinality::Many
                    && maximum_rows <= u64::from(pattern.bounds().candidates())
                    && cursor_parameter.is_none()
                    && absence_outcome.is_some()
                    && predicates.iter().all(|predicate| {
                        (predicate.operator == QueryPredicateOperator::Equal
                            || (predicate.operator == QueryPredicateOperator::In
                                && matches!(predicate.value, QueryPredicateValue::Parameter(_))))
                            && predicate.field != pattern.field()
                    })
                    && predicates
                        .iter()
                        .filter(|predicate| predicate.operator == QueryPredicateOperator::In)
                        .count()
                        <= 1
            }
            QueryAccessKind::DependentPointBatch {
                key_fields,
                source_binding,
                source_field,
            } => {
                let matching_sets = predicates
                    .iter()
                    .filter(|predicate| {
                        predicate.operator == QueryPredicateOperator::In
                            && matches!(
                                &predicate.value,
                                QueryPredicateValue::BindingFieldSet { binding, field }
                                    if binding == source_binding && field == source_field
                            )
                    })
                    .count();
                !key_fields.is_empty()
                    && !source_binding.is_empty()
                    && !source_field.is_empty()
                    && cardinality == Cardinality::Many
                    && (absence_outcome.is_some() || distinct_dependent_keys)
                    && cursor_parameter.is_none()
                    && dependencies.binary_search(source_binding).is_ok()
                    && matching_sets == 1
                    && predicates
                        .iter()
                        .filter(|predicate| {
                            matches!(predicate.value, QueryPredicateValue::BindingFieldSet { .. })
                        })
                        .count()
                        == 1
                    && predicates
                        .iter()
                        .all(|predicate| key_fields.contains(&predicate.field))
                    && key_fields.iter().all(|field| {
                        predicates.iter().any(|predicate| {
                            predicate.field == *field
                                && (predicate.operator == QueryPredicateOperator::Equal
                                    || (predicate.operator == QueryPredicateOperator::In
                                        && matches!(
                                            &predicate.value,
                                            QueryPredicateValue::BindingFieldSet {
                                                binding,
                                                field
                                            } if binding == source_binding && field == source_field
                                        )))
                        })
                    })
            }
            QueryAccessKind::Nearest {
                vector_field,
                vector_parameter,
                k,
            } => {
                !vector_field.is_empty()
                    && !vector_parameter.is_empty()
                    && *k > 0
                    && u64::from(*k) <= max_query_page_take()
                    && maximum_rows == u64::from(*k)
                    && match &row_limit {
                        QueryRowLimit::Literal(value) => *value == u64::from(*k),
                        QueryRowLimit::Parameter { .. }
                        | QueryRowLimit::BoundedParameter { .. } => true,
                        QueryRowLimit::CandidateComplete { .. } => false,
                    }
                    && cardinality == Cardinality::Many
            }
            QueryAccessKind::CandidateRootHydration {
                candidate,
                maximum_candidates,
                key_fields,
                order,
            } => {
                !candidate.is_empty()
                    && !key_fields.is_empty()
                    && !order.is_empty()
                    && *maximum_candidates > 0
                    && u64::from(*maximum_candidates) >= maximum_rows
                    && cardinality == Cardinality::Many
                    && !matches!(row_limit, QueryRowLimit::CandidateComplete { .. })
                    && predicates
                        .iter()
                        .filter(|predicate| {
                            predicate.operator == QueryPredicateOperator::In
                                && matches!(
                                    &predicate.value,
                                    QueryPredicateValue::CandidateBinding { name }
                                        if name == candidate
                                )
                        })
                        .count()
                        == 1
                    && order
                        .last()
                        .is_some_and(|term| key_fields.last().is_some_and(|key| term.field == *key))
            }
            QueryAccessKind::PartitionSetIndex {
                index,
                fields,
                key_fields,
                order,
                scan_ceiling,
                ..
            } => {
                let in_predicates = predicates
                    .iter()
                    .filter(|predicate| {
                        predicate.operator == QueryPredicateOperator::In
                            && matches!(predicate.value, QueryPredicateValue::Parameter(_))
                    })
                    .collect::<Vec<_>>();
                !index.is_empty()
                    && !fields.is_empty()
                    && !key_fields.is_empty()
                    && !order.is_empty()
                    && in_predicates.len() <= 1
                    && partition_set_order_start(fields, order).is_some_and(|order_start| {
                        fields[..order_start].iter().all(|field| {
                            predicates.iter().any(|predicate| {
                                predicate.field == *field
                                    && matches!(
                                        predicate.operator,
                                        QueryPredicateOperator::Equal | QueryPredicateOperator::In
                                    )
                            })
                        }) && in_predicates.iter().all(|predicate| {
                            fields[..order_start]
                                .iter()
                                .any(|field| field == &predicate.field)
                        })
                    })
                    && u64::from(*scan_ceiling) > maximum_rows
                    && u64::from(*scan_ceiling) <= MAX_QUERY_SCANNED_ROWS
                    && cardinality == Cardinality::Many
                    && covered_result_layout.is_none()
            }
        };
        let covered_layout_is_valid = covered_result_layout.as_ref().is_none_or(|layout| {
            let QueryAccessKind::Index { index, .. } = &access else {
                return false;
            };
            layout.entity == entity
                && layout.index == *index
                && layout
                    .fields
                    .iter()
                    .map(|field| field.name.as_str())
                    .eq(predicate_fields
                        .iter()
                        .chain(selected_fields.iter())
                        .collect::<std::collections::BTreeSet<_>>()
                        .into_iter()
                        .map(String::as_str))
        });
        let descriptor_is_valid = match (&access, index_id, index_key_schema.as_ref()) {
            (
                QueryAccessKind::Index { index, fields, .. }
                | QueryAccessKind::ExpansionIndex { index, fields, .. }
                | QueryAccessKind::PartitionSetIndex { index, fields, .. },
                Some(index_id),
                Some(index_key_schema),
            ) if matches!(index_key_schema.purpose(), KeyPurpose::Index { .. }) => {
                operational_index_descriptor
                    .as_ref()
                    .is_some_and(|descriptor| {
                        descriptor.matches(
                            // Exact contract agreement is checked when the complete
                            // program receives its contract identity below.
                            descriptor.contract(),
                            entity_id,
                            &entity,
                            index_id,
                            index,
                            fields,
                            &partition_key_schema,
                            &entity_key_schema,
                            index_key_schema,
                        )
                    })
            }
            (
                QueryAccessKind::Index { .. }
                | QueryAccessKind::ExpansionIndex { .. }
                | QueryAccessKind::PartitionSetIndex { .. },
                Some(_),
                Some(_),
            ) => operational_index_descriptor.is_none(),
            _ => operational_index_descriptor.is_none(),
        };
        if binding.is_empty()
            || entity.is_empty()
            || maximum_rows == 0
            || !row_limit_is_valid
            || !access_is_valid
            || !covered_layout_is_valid
            || !descriptor_is_valid
            || (distinct_dependent_keys
                && !matches!(access, QueryAccessKind::DependentPointBatch { .. }))
            || predicate_fields.windows(2).any(|pair| pair[0] >= pair[1])
            || selected_fields.windows(2).any(|pair| pair[0] >= pair[1])
            || result_names.windows(2).any(|pair| pair[0] >= pair[1])
            || dependencies.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return None;
        }
        Some(Self {
            binding,
            entity,
            cardinality,
            maximum_rows,
            row_limit,
            access,
            predicates,
            predicate_fields,
            selected_fields,
            result_names,
            absence_outcome,
            cursor_parameter,
            dependencies,
            entity_id,
            index_id,
            partition_key_schema,
            entity_key_schema,
            index_key_schema,
            operational_index_descriptor,
            covered_result_layout,
            distinct_dependent_keys,
            page_byte_budget: None,
        })
    }
}

/// Complete compiler-derived read authority for one entity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuthorizationEntityAccess {
    entity: String,
    fields: Vec<String>,
    indexes: Vec<String>,
    maximum_rows: u64,
    entity_id: EntityTypeId,
    field_ids: Vec<FieldId>,
    index_ids: Vec<IndexId>,
}

impl AuthorizationEntityAccess {
    /// Contract entity name.
    #[must_use]
    pub fn entity(&self) -> &str {
        &self.entity
    }

    /// Complete visible/read field set in exact name order.
    #[must_use]
    pub fn fields(&self) -> &[String] {
        &self.fields
    }

    /// Required index names in exact order.
    #[must_use]
    pub fn indexes(&self) -> &[String] {
        &self.indexes
    }

    /// Aggregate maximum rows for the request.
    #[must_use]
    pub const fn maximum_rows(&self) -> u64 {
        self.maximum_rows
    }

    /// Resolves one compiler-internal field identity by its exact public name.
    #[doc(hidden)]
    #[must_use]
    pub fn internal_field_id(&self, name: &str) -> Option<FieldId> {
        self.fields
            .binary_search_by(|candidate| candidate.as_str().cmp(name))
            .ok()
            .map(|index| self.field_ids[index])
    }

    /// Compiler-internal name/field-ID pairs in canonical name order.
    #[doc(hidden)]
    pub fn internal_fields(&self) -> impl ExactSizeIterator<Item = (&str, FieldId)> {
        self.fields
            .iter()
            .map(String::as_str)
            .zip(self.field_ids.iter().copied())
    }

    /// Forms the least authority covering every supplied access for one exact entity.
    #[doc(hidden)]
    #[must_use]
    pub fn internal_union(accesses: &[Self]) -> Option<Self> {
        let first = accesses.first()?;
        let mut fields = std::collections::BTreeMap::new();
        let mut indexes = std::collections::BTreeMap::new();
        let mut maximum_rows = 0_u64;
        for access in accesses {
            if access.entity != first.entity || access.entity_id != first.entity_id {
                return None;
            }
            maximum_rows = maximum_rows.max(access.maximum_rows);
            for (name, id) in access.fields.iter().zip(access.field_ids.iter().copied()) {
                if fields
                    .insert(name.clone(), id)
                    .is_some_and(|prior| prior != id)
                {
                    return None;
                }
            }
            for (name, id) in access.indexes.iter().zip(access.index_ids.iter().copied()) {
                if indexes
                    .insert(name.clone(), id)
                    .is_some_and(|prior| prior != id)
                {
                    return None;
                }
            }
        }
        Self::checked(
            first.entity.clone(),
            fields.keys().cloned().collect(),
            indexes.keys().cloned().collect(),
            maximum_rows,
            first.entity_id,
            fields.into_values().collect(),
            indexes.into_values().collect(),
        )
    }

    #[doc(hidden)]
    pub fn checked(
        entity: String,
        fields: Vec<String>,
        indexes: Vec<String>,
        maximum_rows: u64,
        entity_id: EntityTypeId,
        field_ids: Vec<FieldId>,
        index_ids: Vec<IndexId>,
    ) -> Option<Self> {
        if entity.is_empty()
            || maximum_rows == 0
            || fields.len() != field_ids.len()
            || indexes.len() != index_ids.len()
            || fields.windows(2).any(|pair| pair[0] >= pair[1])
            || indexes.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return None;
        }
        Some(Self {
            entity,
            fields,
            indexes,
            maximum_rows,
            entity_id,
            field_ids,
            index_ids,
        })
    }
}

/// Stable identity of one canonical query access program.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct QueryPlanIdentity(QueryPlanHash);

impl QueryPlanIdentity {
    /// Typed domain-separated digest.
    #[must_use]
    pub const fn hash(self) -> QueryPlanHash {
        self.0
    }
}

/// Bounded name-only explain representation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryPlanExplain {
    lines: Vec<String>,
}

/// Compiler-sealed route supplying every partition-local access in one query.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryPartitionRouteV1 {
    /// Existing one-scalar exact route.
    Exact {
        /// Parameter name without `$`.
        parameter: String,
    },
    /// ADR-0175 finite explicitly bounded route set.
    FiniteSet {
        /// Parameter name without `$`.
        parameter: String,
        /// Inclusive maximum distinct canonical partition values.
        maximum: u16,
    },
}

impl QueryPartitionRouteV1 {
    /// Constructs the predecessor exact route.
    #[must_use]
    pub fn exact(parameter: String) -> Option<Self> {
        (!parameter.is_empty()).then_some(Self::Exact { parameter })
    }

    /// Constructs one finite explicitly bounded partition route.
    #[must_use]
    pub fn finite_set(parameter: String, maximum: u16) -> Option<Self> {
        (!parameter.is_empty() && maximum > 0).then_some(Self::FiniteSet { parameter, maximum })
    }

    /// Submitted parameter supplying the route.
    #[must_use]
    pub fn parameter(&self) -> &str {
        match self {
            Self::Exact { parameter } | Self::FiniteSet { parameter, .. } => parameter,
        }
    }

    /// Inclusive maximum selected partitions.
    #[must_use]
    pub const fn maximum_partitions(&self) -> u32 {
        match self {
            Self::Exact { .. } => 1,
            Self::FiniteSet { maximum, .. } => *maximum as u32,
        }
    }

    /// Whether this is ADR-0175's finite-set route.
    #[must_use]
    pub const fn is_finite_set(&self) -> bool {
        matches!(self, Self::FiniteSet { .. })
    }
}

impl QueryPlanExplain {
    /// Stable explain lines.
    #[must_use]
    pub fn lines(&self) -> &[String] {
        &self.lines
    }
}

/// Catalog-proved writer materialization rule for one `(version, bundle_hash)` writer.
#[doc(hidden)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryWriterMaterializationV1 {
    writer_version: riffdb_types::ContractVersion,
    writer_bundle_hash: riffdb_types::ContractBundleHash,
    null_fill_fields: Vec<FieldId>,
}

impl QueryWriterMaterializationV1 {
    /// Constructs one checked writer materialization entry with canonical sorted `null_fill_fields`.
    #[doc(hidden)]
    #[must_use]
    pub fn new(
        writer_version: riffdb_types::ContractVersion,
        writer_bundle_hash: riffdb_types::ContractBundleHash,
        mut null_fill_fields: Vec<FieldId>,
    ) -> Self {
        null_fill_fields.sort_unstable();
        null_fill_fields.dedup();
        Self {
            writer_version,
            writer_bundle_hash,
            null_fill_fields,
        }
    }

    /// Writer contract version.
    #[doc(hidden)]
    #[must_use]
    pub const fn writer_version(&self) -> riffdb_types::ContractVersion {
        self.writer_version
    }

    /// Writer immutable bundle hash.
    #[doc(hidden)]
    #[must_use]
    pub const fn writer_bundle_hash(&self) -> riffdb_types::ContractBundleHash {
        self.writer_bundle_hash
    }

    /// Canonical sorted optional fields absent in `writer_version` that materialize as `null`.
    #[doc(hidden)]
    #[must_use]
    pub fn null_fill_fields(&self) -> &[FieldId] {
        &self.null_fill_fields
    }
}

/// Catalog-proved lineage materialization rules for one entity in a bound query program.
#[doc(hidden)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryIndexLineageRuleV1 {
    index_id: riffdb_types::IndexId,
    key_compatible_epochs: Vec<NonZeroU64>,
    cover_compatible_epochs: Vec<NonZeroU64>,
}

impl QueryIndexLineageRuleV1 {
    /// Constructs one checked per-index physical layout compatibility rule.
    #[doc(hidden)]
    #[must_use]
    pub fn new(
        index_id: riffdb_types::IndexId,
        mut key_compatible_epochs: Vec<NonZeroU64>,
        mut cover_compatible_epochs: Vec<NonZeroU64>,
    ) -> Self {
        key_compatible_epochs.sort_unstable();
        key_compatible_epochs.dedup();
        cover_compatible_epochs.sort_unstable();
        cover_compatible_epochs.dedup();
        Self {
            index_id,
            key_compatible_epochs,
            cover_compatible_epochs,
        }
    }

    /// Stable index ID.
    #[doc(hidden)]
    #[must_use]
    pub const fn index_id(&self) -> riffdb_types::IndexId {
        self.index_id
    }

    /// Returns whether `epoch` has a catalog-proved compatible index key layout.
    #[doc(hidden)]
    #[must_use]
    pub fn allows_key_epoch(&self, epoch: NonZeroU64) -> bool {
        self.key_compatible_epochs.binary_search(&epoch).is_ok()
    }

    /// Returns whether `epoch` has both a compatible index key layout and a
    /// type-compatible superset of the executing query's covered fields.
    #[doc(hidden)]
    #[must_use]
    pub fn allows_cover_epoch(&self, epoch: NonZeroU64) -> bool {
        self.cover_compatible_epochs.binary_search(&epoch).is_ok()
    }
}

#[doc(hidden)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryEntityLineageRuleV1 {
    entity_id: EntityTypeId,
    admitted_writers: Vec<QueryWriterMaterializationV1>,
    index_rules: Vec<QueryIndexLineageRuleV1>,
}

impl QueryEntityLineageRuleV1 {
    /// Constructs one checked per-entity rule with canonical sorted writer entries.
    #[doc(hidden)]
    #[must_use]
    pub fn new(
        entity_id: EntityTypeId,
        mut admitted_writers: Vec<QueryWriterMaterializationV1>,
    ) -> Self {
        admitted_writers.sort_by_key(|entry| (entry.writer_version, entry.writer_bundle_hash));
        admitted_writers.dedup_by_key(|entry| (entry.writer_version, entry.writer_bundle_hash));
        Self {
            entity_id,
            admitted_writers,
            index_rules: Vec::new(),
        }
    }

    /// Attaches catalog-proved physical index layout compatibility rules.
    #[doc(hidden)]
    #[must_use]
    pub fn with_index_rules(mut self, mut index_rules: Vec<QueryIndexLineageRuleV1>) -> Self {
        index_rules.sort_by_key(QueryIndexLineageRuleV1::index_id);
        index_rules.dedup_by_key(|rule| rule.index_id);
        self.index_rules = index_rules;
        self
    }

    /// Stable entity type ID.
    #[doc(hidden)]
    #[must_use]
    pub const fn entity_id(&self) -> EntityTypeId {
        self.entity_id
    }

    /// Looks up the physical index compatibility rule for `index_id`.
    #[doc(hidden)]
    #[must_use]
    pub fn index_rule(&self, index_id: riffdb_types::IndexId) -> Option<&QueryIndexLineageRuleV1> {
        self.index_rules
            .binary_search_by_key(&index_id, QueryIndexLineageRuleV1::index_id)
            .ok()
            .map(|pos| &self.index_rules[pos])
    }

    /// Resolves the admitted null-fill field slice for `(writer_version, writer_bundle_hash)`.
    #[doc(hidden)]
    #[must_use]
    pub fn null_fill_for_writer(
        &self,
        writer_version: riffdb_types::ContractVersion,
        writer_bundle_hash: riffdb_types::ContractBundleHash,
    ) -> Option<&[FieldId]> {
        self.admitted_writers
            .binary_search_by_key(&(writer_version, writer_bundle_hash), |entry| {
                (entry.writer_version, entry.writer_bundle_hash)
            })
            .ok()
            .map(|index| self.admitted_writers[index].null_fill_fields())
    }
}

/// Error returned by [`normalize_absent_fields_v1`] when a requested field is
/// absent after lineage-proven null-fill normalisation (`ADR-0428` decision 6).
///
/// A field absent after normalisation is a request-scoped plan defect
/// (`ADR-0428` decision 5), never a policy denial and never authoritative
/// storage corruption.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AbsentFieldNormalizationErrorV1 {
    /// A requested field is neither present in the stored record nor proven
    /// added as optional after the row's writer schema in `null_fill`.
    MissingField(FieldId),
    /// The resolved fields could not construct a canonical record.
    InvalidRecord,
}

/// The single shared absent-field normaliser (`ADR-0428` decision 6).
///
/// Resolves each `FieldId` in `requested` against `stored_fields` (sorted
/// ascending by `FieldId`, as returned by `CanonicalRecord::fields()`) and
/// `null_fill` (sorted ascending by `FieldId`, as returned by
/// [`QueryEntityLineageRuleV1::null_fill_for_writer`]).
///
/// - A field present in `stored_fields` keeps its stored value.
/// - A field absent from `stored_fields` and present in `null_fill` reads as
///   [`CanonicalValue::Null`].
/// - A field absent after normalisation returns
///   [`AbsentFieldNormalizationErrorV1::MissingField`].
#[doc(hidden)]
pub fn normalize_absent_fields_v1(
    stored_fields: &[(FieldId, CanonicalValue)],
    requested: &[FieldId],
    null_fill: &[FieldId],
) -> Result<Vec<(FieldId, CanonicalValue)>, AbsentFieldNormalizationErrorV1> {
    let mut resolved = Vec::with_capacity(requested.len());
    for &field_id in requested {
        if let Ok(index) = stored_fields.binary_search_by_key(&field_id, |(id, _)| *id) {
            resolved.push((field_id, stored_fields[index].1.clone()));
        } else if null_fill.binary_search(&field_id).is_ok() {
            resolved.push((field_id, CanonicalValue::Null));
        } else {
            return Err(AbsentFieldNormalizationErrorV1::MissingField(field_id));
        }
    }
    Ok(resolved)
}

/// Normalises `requested` fields through [`normalize_absent_fields_v1`] and
/// seals the result into a [`CanonicalRecord`].
#[doc(hidden)]
pub fn normalize_absent_fields_record_v1(
    stored_fields: &[(FieldId, CanonicalValue)],
    requested: &[FieldId],
    null_fill: &[FieldId],
) -> Result<CanonicalRecord, AbsentFieldNormalizationErrorV1> {
    let resolved = normalize_absent_fields_v1(stored_fields, requested, null_fill)?;
    CanonicalRecord::new(resolved).map_err(|_| AbsentFieldNormalizationErrorV1::InvalidRecord)
}

/// Runtime catalog-proved lineage materialization envelope attached to an executing query program.
#[doc(hidden)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryLineageMaterializationV1 {
    terminal_bundle_hash: riffdb_types::ContractBundleHash,
    entities: Vec<QueryEntityLineageRuleV1>,
}

impl QueryLineageMaterializationV1 {
    /// Constructs one checked lineage materialization proof envelope.
    #[doc(hidden)]
    #[must_use]
    pub fn new(
        terminal_bundle_hash: riffdb_types::ContractBundleHash,
        mut entities: Vec<QueryEntityLineageRuleV1>,
    ) -> Self {
        entities.sort_by_key(QueryEntityLineageRuleV1::entity_id);
        entities.dedup_by_key(|rule| rule.entity_id);
        Self {
            terminal_bundle_hash,
            entities,
        }
    }

    /// Terminal active bundle hash under which this proof was derived.
    #[doc(hidden)]
    #[must_use]
    pub const fn terminal_bundle_hash(&self) -> riffdb_types::ContractBundleHash {
        self.terminal_bundle_hash
    }

    /// Looks up the entity rule by stable `entity_id`.
    #[doc(hidden)]
    #[must_use]
    pub fn entity_rule(&self, entity_id: EntityTypeId) -> Option<&QueryEntityLineageRuleV1> {
        self.entities
            .binary_search_by_key(&entity_id, QueryEntityLineageRuleV1::entity_id)
            .ok()
            .map(|index| &self.entities[index])
    }
}

/// Closed, ordered, same-partition RiffQL v1 access program.
#[derive(Clone, Eq, PartialEq)]
pub struct QueryAccessProgramV1 {
    contract: ExactContractIdentity,
    surface: ResolvedQueryV1,
    name: Option<String>,
    projected_source: Option<ProjectedVectorSourceV1>,
    projected_table_source: Option<ProjectedTableSourceV1>,
    partition_route: QueryPartitionRouteV1,
    steps: Vec<QueryAccessStep>,
    authorization: Vec<AuthorizationEntityAccess>,
    cost: QueryCostVectorV1,
    canonical_bytes: Vec<u8>,
    identity: QueryPlanIdentity,
    explain: QueryPlanExplain,
    lineage_materialization: Option<QueryLineageMaterializationV1>,
    // Last: attached allocation charges outlive all semantic data fields.
    ownership_lifecycle: riffdb_types::OwnedCapacityLifecycleV1,
}

impl std::fmt::Debug for QueryAccessProgramV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("QueryAccessProgramV1")
            .field("contract_lineage", &self.contract.lineage().as_str())
            .field("contract_version", &self.contract.version())
            .field("name", &self.name)
            .field("partition_route", &self.partition_route)
            .field("steps", &self.steps)
            .field("authorization", &self.authorization)
            .field("cost", &self.cost)
            .field("identity", &self.identity)
            .finish()
    }
}

impl QueryAccessProgramV1 {
    #[doc(hidden)]
    pub fn checked(
        contract: ExactContractIdentity,
        surface: ResolvedQueryV1,
        name: Option<String>,
        partition_parameter: String,
        steps: Vec<QueryAccessStep>,
        authorization: Vec<AuthorizationEntityAccess>,
        cost: QueryCostVectorV1,
    ) -> Option<Self> {
        Self::checked_with_projected_source(
            contract,
            surface,
            name,
            QueryPartitionRouteV1::exact(partition_parameter)?,
            steps,
            authorization,
            cost,
            None,
            None,
        )
    }

    /// Constructs a program routed by one explicitly bounded finite partition set.
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn checked_partition_set(
        contract: ExactContractIdentity,
        surface: ResolvedQueryV1,
        name: Option<String>,
        partition_parameter: String,
        maximum_partitions: u16,
        steps: Vec<QueryAccessStep>,
        authorization: Vec<AuthorizationEntityAccess>,
        cost: QueryCostVectorV1,
    ) -> Option<Self> {
        Self::checked_with_projected_source(
            contract,
            surface,
            name,
            QueryPartitionRouteV1::finite_set(partition_parameter, maximum_partitions)?,
            steps,
            authorization,
            cost,
            None,
            None,
        )
    }

    /// Constructs a program bound to one explicit projected vector source.
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn checked_projected(
        contract: ExactContractIdentity,
        surface: ResolvedQueryV1,
        name: Option<String>,
        partition_parameter: String,
        steps: Vec<QueryAccessStep>,
        authorization: Vec<AuthorizationEntityAccess>,
        cost: QueryCostVectorV1,
        projected_source: ProjectedVectorSourceV1,
    ) -> Option<Self> {
        Self::checked_with_projected_source(
            contract,
            surface,
            name,
            QueryPartitionRouteV1::exact(partition_parameter)?,
            steps,
            authorization,
            cost,
            Some(projected_source),
            None,
        )
    }

    /// Constructs a program bound to one explicit projected event or columnar table source.
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn checked_projected_table(
        contract: ExactContractIdentity,
        surface: ResolvedQueryV1,
        name: Option<String>,
        partition_parameter: String,
        steps: Vec<QueryAccessStep>,
        authorization: Vec<AuthorizationEntityAccess>,
        cost: QueryCostVectorV1,
        projected_table_source: ProjectedTableSourceV1,
    ) -> Option<Self> {
        Self::checked_with_projected_source(
            contract,
            surface,
            name,
            QueryPartitionRouteV1::exact(partition_parameter)?,
            steps,
            authorization,
            cost,
            None,
            Some(projected_table_source),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn checked_with_projected_source(
        contract: ExactContractIdentity,
        surface: ResolvedQueryV1,
        name: Option<String>,
        partition_route: QueryPartitionRouteV1,
        steps: Vec<QueryAccessStep>,
        authorization: Vec<AuthorizationEntityAccess>,
        cost: QueryCostVectorV1,
        projected_source: Option<ProjectedVectorSourceV1>,
        projected_table_source: Option<ProjectedTableSourceV1>,
    ) -> Option<Self> {
        if surface.contract() != &contract
            || partition_route.parameter().is_empty()
            || (partition_route.is_finite_set() && !surface.has_bounded_set())
            || (projected_source.is_some() && projected_table_source.is_some())
            || steps.is_empty()
            || authorization.is_empty()
            || authorization
                .windows(2)
                .any(|pair| pair[0].entity >= pair[1].entity)
            || cost.access_steps() != steps.len() as u64
            || steps.iter().any(|step| {
                step.operational_index_descriptor
                    .as_ref()
                    .is_some_and(|descriptor| descriptor.contract() != &contract)
            })
            || !relationship_composition_is_valid(&steps)
            || !candidate_composition_is_valid(&surface, &steps)
            || !partition_route_composition_is_valid(&partition_route, &steps)
        {
            return None;
        }
        let ir_version = if steps
            .iter()
            .any(|step| matches!(step.access(), QueryAccessKind::PrimaryKeyRange { .. }))
        {
            crate::QUERY_IR_VERSION_PRIMARY_KEY_RANGE_V1
        } else if surface.ir_version() == crate::QUERY_IR_VERSION_RELATIONAL_OPERATORS_V1 {
            crate::QUERY_IR_VERSION_RELATIONAL_OPERATORS_V1
        } else if surface.ir_version() == crate::QUERY_IR_VERSION_PARTITION_SET_V1
            || steps
                .iter()
                .any(|step| matches!(step.access(), QueryAccessKind::PartitionSetIndex { .. }))
        {
            partition_set_ir_version(&steps)
        } else if surface.ir_version() == crate::QUERY_IR_VERSION_BOUNDED_RESULT_PIPELINE_V1 {
            crate::QUERY_IR_VERSION_BOUNDED_RESULT_PIPELINE_V1
        } else if surface.has_bounded_limit() {
            crate::QUERY_IR_VERSION_BOUNDED_LIMIT_V1
        } else if projected_source.is_some() {
            crate::QUERY_IR_VERSION_PROJECTED_VECTOR_V1
        } else if steps
            .iter()
            .any(|step| step.covered_result_layout.is_some())
        {
            crate::QUERY_IR_VERSION_COVERED_RESULT_V1
        } else {
            surface.ir_version()
        };
        let canonical_bytes = encode_program(
            ProgramSurface {
                contract: &contract,
                ir_version,
                canonical_bytes: surface.canonical_bytes(),
                name: name.as_deref(),
            },
            &partition_route,
            &steps,
            &authorization,
            cost,
            projected_source.as_ref(),
            projected_table_source.as_ref(),
        )?;
        let identity = QueryPlanIdentity(hash_query_plan(&canonical_bytes));
        let explain = build_explain(&partition_route, &steps, &authorization, cost);
        Some(Self {
            ownership_lifecycle: Default::default(),
            contract,
            surface,
            name,
            projected_source,
            projected_table_source,
            partition_route,
            steps,
            authorization,
            cost,
            canonical_bytes,
            identity,
            explain,
            lineage_materialization: None,
        })
    }

    /// Attaches catalog-proved lineage materialization rules for query execution.
    #[doc(hidden)]
    #[must_use]
    pub fn with_lineage_materialization(
        mut self,
        lineage_materialization: QueryLineageMaterializationV1,
    ) -> Self {
        self.lineage_materialization = Some(lineage_materialization);
        self
    }

    /// Borrows the catalog-proved lineage materialization rules, if bound.
    #[doc(hidden)]
    #[must_use]
    pub const fn internal_lineage_materialization(&self) -> Option<&QueryLineageMaterializationV1> {
        self.lineage_materialization.as_ref()
    }

    /// Exact contract identity.
    #[must_use]
    pub const fn contract(&self) -> &ExactContractIdentity {
        &self.contract
    }

    /// Complete resolved parameter/result schema and canonical symbolic surface.
    #[must_use]
    pub const fn surface(&self) -> &ResolvedQueryV1 {
        &self.surface
    }

    /// Optional declared query name.
    #[must_use]
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// Exact projected source, when this program uses derived vector state.
    #[must_use]
    pub const fn projected_source(&self) -> Option<&ProjectedVectorSourceV1> {
        self.projected_source.as_ref()
    }

    /// Exact projected table source, when this program targets an event or columnar projection.
    #[must_use]
    pub const fn projected_table_source(&self) -> Option<&ProjectedTableSourceV1> {
        self.projected_table_source.as_ref()
    }

    /// One parameter routing every access to the same partition.
    #[must_use]
    pub fn partition_parameter(&self) -> &str {
        self.partition_route.parameter()
    }

    /// Complete compiler-sealed exact or finite-set partition route.
    #[must_use]
    pub const fn partition_route(&self) -> &QueryPartitionRouteV1 {
        &self.partition_route
    }

    /// Ordered access steps.
    #[must_use]
    pub fn steps(&self) -> &[QueryAccessStep] {
        &self.steps
    }

    /// Whether this program uses finite partition-set routing or a `PartitionSetIndex` step.
    #[must_use]
    pub fn has_partition_set_access(&self) -> bool {
        self.partition_route.is_finite_set()
            || self
                .steps
                .iter()
                .any(|step| matches!(step.access(), QueryAccessKind::PartitionSetIndex { .. }))
    }

    /// Maximum stream multiplicity for one step under this program's resolved surface.
    #[must_use]
    pub fn step_maximum_partitions(&self, step: &QueryAccessStep) -> u16 {
        if let QueryPartitionRouteV1::FiniteSet { maximum, .. } = &self.partition_route {
            return *maximum;
        }
        if matches!(step.access(), QueryAccessKind::PartitionSetIndex { .. })
            && let Some(param_name) = step.predicates().iter().find_map(|predicate| {
                if predicate.operator() == QueryPredicateOperator::In
                    && let QueryPredicateValue::Parameter(name) = predicate.value()
                {
                    Some(name.as_str())
                } else {
                    None
                }
            })
            && let Some(param) = self
                .surface
                .schemas()
                .parameters()
                .iter()
                .find(|candidate| candidate.name() == param_name)
        {
            return match param.value_type() {
                crate::NamedTypeSchema::BoundedSet { maximum, .. } => *maximum,
                crate::NamedTypeSchema::Set(_) => 200,
                crate::NamedTypeSchema::Optional(inner) => match inner.as_ref() {
                    crate::NamedTypeSchema::BoundedSet { maximum, .. } => *maximum,
                    crate::NamedTypeSchema::Set(_) => 200,
                    _ => 1,
                },
                _ => 1,
            };
        }
        1
    }

    /// Compiler-derived runtime page-cardinality parameters that do not identify a cursor position.
    ///
    /// A parameter is eligible only when every access-step use is the result limit of an ordinary
    /// cursor-paged index traversal or a completed candidate-root pipeline. Mixed use, unpaged
    /// limits, candidate-source limits, dependent access, and nearest K remain identity-bearing.
    /// The returned names are canonical and bounded by the step count.
    #[must_use]
    pub fn cursor_page_cardinality_parameters(&self) -> Vec<&str> {
        let mut eligibility = std::collections::BTreeMap::<&str, bool>::new();
        for step in &self.steps {
            let name = match &step.row_limit {
                QueryRowLimit::Parameter { name, .. }
                | QueryRowLimit::BoundedParameter { name, .. } => name.as_str(),
                QueryRowLimit::Literal(_) | QueryRowLimit::CandidateComplete { .. } => continue,
            };
            let is_cursor_page_cardinality = step.cardinality == Cardinality::Many
                && step.cursor_parameter.is_some()
                && matches!(
                    step.access,
                    QueryAccessKind::Index { .. }
                        | QueryAccessKind::PrimaryKeyRange { .. }
                        | QueryAccessKind::PartitionSetIndex { .. }
                        | QueryAccessKind::CandidateRootHydration { .. }
                );
            eligibility
                .entry(name)
                .and_modify(|eligible| *eligible &= is_cursor_page_cardinality)
                .or_insert(is_cursor_page_cardinality);
        }
        eligibility
            .into_iter()
            .filter_map(|(name, eligible)| eligible.then_some(name))
            .collect()
    }

    /// Least-sufficient executable IR identity for this exact program.
    #[must_use]
    pub fn ir_version(&self) -> u32 {
        if self
            .steps
            .iter()
            .any(|step| matches!(step.access(), QueryAccessKind::PrimaryKeyRange { .. }))
        {
            crate::QUERY_IR_VERSION_PRIMARY_KEY_RANGE_V1
        } else if self.surface.ir_version() == crate::QUERY_IR_VERSION_RELATIONAL_OPERATORS_V1 {
            crate::QUERY_IR_VERSION_RELATIONAL_OPERATORS_V1
        } else if self.surface.ir_version() == crate::QUERY_IR_VERSION_PARTITION_SET_V1
            || self
                .steps
                .iter()
                .any(|step| matches!(step.access(), QueryAccessKind::PartitionSetIndex { .. }))
        {
            partition_set_ir_version(&self.steps)
        } else if self.surface.ir_version() == crate::QUERY_IR_VERSION_BOUNDED_RESULT_PIPELINE_V1 {
            crate::QUERY_IR_VERSION_BOUNDED_RESULT_PIPELINE_V1
        } else if self
            .steps
            .iter()
            .any(|step| matches!(step.access, QueryAccessKind::ExpansionIndex { .. }))
        {
            crate::QUERY_IR_VERSION_RELATIONAL_OPERATORS_V1
        } else if self.surface.has_bounded_limit() {
            crate::QUERY_IR_VERSION_BOUNDED_LIMIT_V1
        } else if self.projected_source.is_some() {
            crate::QUERY_IR_VERSION_PROJECTED_VECTOR_V1
        } else if self
            .steps
            .iter()
            .any(|step| step.covered_result_layout.is_some())
        {
            crate::QUERY_IR_VERSION_COVERED_RESULT_V1
        } else {
            self.surface.ir_version()
        }
    }

    /// Complete authorization requirement set.
    #[must_use]
    pub fn authorization(&self) -> &[AuthorizationEntityAccess] {
        &self.authorization
    }

    /// Canonical whole-request maximum work covered by the plan identity.
    #[must_use]
    pub const fn cost(&self) -> QueryCostVectorV1 {
        self.cost
    }

    /// Resolves the compiler-derived access record for one exact entity name.
    #[doc(hidden)]
    #[must_use]
    pub fn internal_entity_access(&self, name: &str) -> Option<&AuthorizationEntityAccess> {
        self.authorization
            .binary_search_by(|candidate| candidate.entity.as_str().cmp(name))
            .ok()
            .map(|index| &self.authorization[index])
    }

    /// Canonical bytes covered by the plan identity.
    #[must_use]
    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical_bytes
    }

    /// Stable domain-separated plan identity.
    #[must_use]
    pub const fn identity(&self) -> QueryPlanIdentity {
        self.identity
    }

    /// Bounded name-only explain form.
    #[must_use]
    pub const fn explain(&self) -> &QueryPlanExplain {
        &self.explain
    }
}

fn partition_route_composition_is_valid(
    route: &QueryPartitionRouteV1,
    steps: &[QueryAccessStep],
) -> bool {
    if !route.is_finite_set() {
        return true;
    }
    steps.iter().all(|step| {
        let route_predicates = step
            .predicates()
            .iter()
            .filter(|predicate| {
                predicate.operator() == QueryPredicateOperator::In
                    && matches!(
                        predicate.value(),
                        QueryPredicateValue::Parameter(parameter)
                            if parameter == route.parameter()
                    )
            })
            .count();
        route_predicates == 1
            && match step.access() {
                QueryAccessKind::PartitionSetIndex { .. }
                | QueryAccessKind::CandidateRootHydration { .. }
                | QueryAccessKind::LongPatternCandidate { .. } => true,
                QueryAccessKind::Index { .. } => {
                    matches!(step.row_limit(), QueryRowLimit::CandidateComplete { .. })
                }
                QueryAccessKind::Point { .. }
                | QueryAccessKind::PrimaryKeyRange { .. }
                | QueryAccessKind::DependentPointBatch { .. }
                | QueryAccessKind::ExpansionIndex { .. }
                | QueryAccessKind::Nearest { .. } => false,
            }
    })
}

fn relationship_composition_is_valid(steps: &[QueryAccessStep]) -> bool {
    let mut prior = std::collections::BTreeMap::<&str, &QueryAccessStep>::new();
    for step in steps {
        if prior.contains_key(step.binding.as_str())
            || step
                .dependencies
                .iter()
                .any(|dependency| !prior.contains_key(dependency.as_str()))
        {
            return false;
        }
        for predicate in &step.predicates {
            match &predicate.value {
                QueryPredicateValue::BindingField { binding, .. } => {
                    let expansion_driver = matches!(
                        &step.access,
                        QueryAccessKind::ExpansionIndex { driver_binding, .. }
                            if driver_binding == binding
                    );
                    if prior.get(binding.as_str()).is_none_or(|source| {
                        (source.cardinality == Cardinality::Many && !expansion_driver)
                            || !step.dependencies.contains(binding)
                    }) {
                        return false;
                    }
                }
                QueryPredicateValue::BindingFieldSet { binding, .. } => {
                    if prior.get(binding.as_str()).is_none_or(|source| {
                        source.cardinality != Cardinality::Many
                            || !step.dependencies.contains(binding)
                    }) {
                        return false;
                    }
                }
                QueryPredicateValue::Parameter(_)
                | QueryPredicateValue::Literal(_)
                | QueryPredicateValue::EnumVariant { .. }
                | QueryPredicateValue::CandidateBinding { .. } => {}
            }
        }
        if let QueryAccessKind::DependentPointBatch { source_binding, .. } = &step.access
            && prior.get(source_binding.as_str()).is_none_or(|source| {
                source.cardinality != Cardinality::Many
                    || source.maximum_rows < step.maximum_rows
                    || !step.dependencies.contains(source_binding)
            })
        {
            return false;
        }
        if let QueryAccessKind::ExpansionIndex {
            driver_binding,
            per_driver_maximum,
            product_maximum,
            ..
        } = &step.access
            && prior.get(driver_binding.as_str()).is_none_or(|source| {
                source.cardinality != Cardinality::Many
                    || source
                        .maximum_rows
                        .checked_mul(u64::from(*per_driver_maximum))
                        != Some(*product_maximum)
                    || !step.dependencies.contains(driver_binding)
            })
        {
            return false;
        }
        prior.insert(step.binding.as_str(), step);
    }
    true
}

fn candidate_composition_is_valid(surface: &ResolvedQueryV1, steps: &[QueryAccessStep]) -> bool {
    let mut source_offset = 0usize;
    for candidate in surface.candidates() {
        for (source_index, source) in candidate.sources().iter().enumerate() {
            let Some(step) = steps.get(source_offset) else {
                return false;
            };
            let expected = candidate_source_binding_name(candidate.name(), source_index);
            let access_matches = match step.access() {
                QueryAccessKind::Index { index, .. } => {
                    source.long_pattern().is_none() && index == source.access()
                }
                QueryAccessKind::LongPatternCandidate { provider, pattern } => {
                    source.long_pattern().is_some_and(|source_pattern| {
                        provider == source.access() && pattern == source_pattern
                    })
                }
                _ => false,
            };
            if expected.as_deref() != Some(step.binding())
                || step.entity() != source.entity()
                || step.maximum_rows() != u64::from(candidate.maximum_distinct_keys())
                || step.row_limit()
                    != &(QueryRowLimit::CandidateComplete {
                        maximum: candidate.maximum_distinct_keys(),
                    })
                || step.cardinality() != Cardinality::Many
                || step.selected_fields() != [source.projected_key()]
                || !step.result_names().is_empty()
                || step.cursor_parameter().is_some()
                || !access_matches
            {
                return false;
            }
            source_offset += 1;
        }
        let consumers = steps[source_offset..]
            .iter()
            .filter(|step| {
                matches!(
                    step.access(),
                    QueryAccessKind::CandidateRootHydration {
                        candidate: name,
                        maximum_candidates,
                        ..
                    } if name == candidate.name()
                        && *maximum_candidates == candidate.maximum_distinct_keys()
                ) && step.entity() == candidate.root_entity()
                    && step.predicates().iter().any(|predicate| {
                        predicate.field() == candidate.root_key()
                            && predicate.operator() == QueryPredicateOperator::In
                            && matches!(
                                predicate.value(),
                                QueryPredicateValue::CandidateBinding { name }
                                    if name == candidate.name()
                            )
                    })
            })
            .count();
        if consumers != 1 {
            return false;
        }
    }
    steps[source_offset..].iter().all(|step| {
        !matches!(step.row_limit(), QueryRowLimit::CandidateComplete { .. })
            && !step.binding().starts_with("@candidate:")
    })
}

struct ProgramSurface<'a> {
    contract: &'a ExactContractIdentity,
    ir_version: u32,
    canonical_bytes: &'a [u8],
    name: Option<&'a str>,
}

fn encode_program(
    surface: ProgramSurface<'_>,
    partition_route: &QueryPartitionRouteV1,
    steps: &[QueryAccessStep],
    authorization: &[AuthorizationEntityAccess],
    cost: QueryCostVectorV1,
    projected_source: Option<&ProjectedVectorSourceV1>,
    projected_table_source: Option<&ProjectedTableSourceV1>,
) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    out.extend_from_slice(PROGRAM_MAGIC);
    out.extend_from_slice(&surface.ir_version.to_be_bytes());
    // Public cursor envelopes bind the plan hash. This reviewed marker makes
    // pre-WP-375 prefix-epoch cursors fail closed across the format cut.
    out.extend_from_slice(INDEX_GENERATION_MODEL_V2);
    write_text(&mut out, surface.contract.lineage().as_str())?;
    out.extend_from_slice(&surface.contract.version().get().to_be_bytes());
    out.extend_from_slice(surface.contract.bundle_hash().as_bytes());
    write_count(&mut out, surface.canonical_bytes.len())?;
    out.extend_from_slice(surface.canonical_bytes);
    write_text(&mut out, surface.name.unwrap_or(""))?;
    if projected_source.is_some()
        && matches!(
            surface.ir_version,
            crate::QUERY_IR_VERSION_PROJECTED_VECTOR_V1
                | crate::QUERY_IR_VERSION_BOUNDED_LIMIT_V1
                | crate::QUERY_IR_VERSION_BOUNDED_RESULT_PIPELINE_V1
                | crate::QUERY_IR_VERSION_RELATIONAL_OPERATORS_V1
                | crate::QUERY_IR_VERSION_PRIMARY_KEY_RANGE_V1
        )
    {
        let source = projected_source?;
        write_text(&mut out, source.entity())?;
        write_text(&mut out, source.field())?;
        out.extend_from_slice(&source.internal_entity_id().get().to_be_bytes());
        out.extend_from_slice(&source.internal_field_id().get().to_be_bytes());
        match source.freshness() {
            ProjectedVectorFreshnessV1::Available => out.push(1),
            ProjectedVectorFreshnessV1::Causal {
                inherit_session_commit,
                max_wait_ms,
            } => {
                out.push(2);
                out.push(u8::from(inherit_session_commit));
                out.extend_from_slice(&max_wait_ms.to_be_bytes());
            }
            ProjectedVectorFreshnessV1::Bounded { max_lag_ms } => {
                out.push(3);
                out.extend_from_slice(&max_lag_ms.to_be_bytes());
            }
        }
    } else if projected_source.is_some() {
        return None;
    }
    if let Some(table_source) = projected_table_source {
        match table_source {
            ProjectedTableSourceV1::Event {
                projection_name,
                projection_id,
                freshness,
            } => {
                out.push(1);
                write_text(&mut out, projection_name)?;
                out.extend_from_slice(&projection_id.get().to_be_bytes());
                match freshness {
                    ProjectedVectorFreshnessV1::Available => out.push(1),
                    ProjectedVectorFreshnessV1::Causal {
                        inherit_session_commit,
                        max_wait_ms,
                    } => {
                        out.push(2);
                        out.push(u8::from(*inherit_session_commit));
                        out.extend_from_slice(&max_wait_ms.to_be_bytes());
                    }
                    ProjectedVectorFreshnessV1::Bounded { max_lag_ms } => {
                        out.push(3);
                        out.extend_from_slice(&max_lag_ms.to_be_bytes());
                    }
                }
            }
            ProjectedTableSourceV1::Columnar {
                projection_name,
                entity,
                entity_id,
                freshness,
            } => {
                out.push(2);
                write_text(&mut out, projection_name)?;
                write_text(&mut out, entity)?;
                out.extend_from_slice(&entity_id.get().to_be_bytes());
                match freshness {
                    ProjectedVectorFreshnessV1::Available => out.push(1),
                    ProjectedVectorFreshnessV1::Causal {
                        inherit_session_commit,
                        max_wait_ms,
                    } => {
                        out.push(2);
                        out.push(u8::from(*inherit_session_commit));
                        out.extend_from_slice(&max_wait_ms.to_be_bytes());
                    }
                    ProjectedVectorFreshnessV1::Bounded { max_lag_ms } => {
                        out.push(3);
                        out.extend_from_slice(&max_lag_ms.to_be_bytes());
                    }
                }
            }
        }
    }
    if matches!(
        surface.ir_version,
        crate::QUERY_IR_VERSION_PARTITION_SET_V1
            | crate::QUERY_IR_VERSION_PARTITION_SET_EXACT_PREFIX_V1
    ) {
        match partition_route {
            QueryPartitionRouteV1::Exact { parameter } => {
                out.push(1);
                write_text(&mut out, parameter)?;
            }
            QueryPartitionRouteV1::FiniteSet { parameter, maximum } => {
                out.push(2);
                write_text(&mut out, parameter)?;
                out.extend_from_slice(&maximum.to_be_bytes());
            }
        }
    } else {
        let QueryPartitionRouteV1::Exact { parameter } = partition_route else {
            return None;
        };
        write_text(&mut out, parameter)?;
    }
    write_count(&mut out, steps.len())?;
    for step in steps {
        write_text(&mut out, &step.binding)?;
        write_text(&mut out, &step.entity)?;
        out.push(match step.cardinality {
            Cardinality::One => 1,
            Cardinality::Maybe => 2,
            Cardinality::Many => 3,
        });
        out.extend_from_slice(&step.maximum_rows.to_be_bytes());
        match &step.row_limit {
            QueryRowLimit::Literal(value) => {
                out.push(1);
                out.extend_from_slice(&value.to_be_bytes());
            }
            QueryRowLimit::Parameter { name, default } => {
                out.push(2);
                write_text(&mut out, name)?;
                out.extend_from_slice(&default.unwrap_or(0).to_be_bytes());
            }
            QueryRowLimit::BoundedParameter {
                name,
                maximum,
                default,
            } => {
                out.push(3);
                write_text(&mut out, name)?;
                out.extend_from_slice(&maximum.to_be_bytes());
                out.extend_from_slice(&default.unwrap_or(0).to_be_bytes());
            }
            QueryRowLimit::CandidateComplete { maximum } => {
                out.push(4);
                out.extend_from_slice(&maximum.to_be_bytes());
            }
        }
        match &step.access {
            QueryAccessKind::Point { key_fields } => {
                out.push(1);
                write_strings(&mut out, key_fields)?;
            }
            QueryAccessKind::PrimaryKeyRange {
                key_fields,
                direction,
            } => {
                out.push(10);
                write_strings(&mut out, key_fields)?;
                out.push(match direction {
                    AccessDirection::Forward => 1,
                    AccessDirection::Reverse => 2,
                });
            }
            QueryAccessKind::Index {
                index,
                fields,
                direction,
            } => {
                out.push(2);
                write_text(&mut out, index)?;
                write_strings(&mut out, fields)?;
                out.push(match direction {
                    AccessDirection::Forward => 1,
                    AccessDirection::Reverse => 2,
                });
            }
            QueryAccessKind::ExpansionIndex {
                index,
                fields,
                direction,
                driver_binding,
                driver_item,
                per_driver_maximum,
                product_maximum,
            } => {
                out.push(8);
                write_text(&mut out, index)?;
                write_strings(&mut out, fields)?;
                out.push(match direction {
                    AccessDirection::Forward => 1,
                    AccessDirection::Reverse => 2,
                });
                write_text(&mut out, driver_binding)?;
                write_text(&mut out, driver_item)?;
                out.extend_from_slice(&per_driver_maximum.to_be_bytes());
                out.extend_from_slice(&product_maximum.to_be_bytes());
            }
            QueryAccessKind::PartitionSetIndex {
                index,
                fields,
                direction,
                order,
                scan_ceiling,
                key_fields,
            } => {
                out.push(7);
                write_text(&mut out, index)?;
                write_strings(&mut out, fields)?;
                if surface.ir_version == crate::QUERY_IR_VERSION_PARTITION_SET_EXACT_PREFIX_V1 {
                    let order_start = partition_set_order_start(fields, order)?;
                    out.extend_from_slice(&u16::try_from(order_start).ok()?.to_be_bytes());
                }
                out.push(match direction {
                    AccessDirection::Forward => 1,
                    AccessDirection::Reverse => 2,
                });
                write_count(&mut out, order.len())?;
                for term in order {
                    write_text(&mut out, term.field())?;
                    out.push(match term.direction() {
                        AccessDirection::Forward => 1,
                        AccessDirection::Reverse => 2,
                    });
                    out.push(u8::from(term.nulls_first()));
                }
                out.extend_from_slice(&scan_ceiling.to_be_bytes());
                write_strings(&mut out, key_fields)?;
            }
            QueryAccessKind::LongPatternCandidate { provider, pattern } => {
                out.push(6);
                write_text(&mut out, provider)?;
                write_text(&mut out, pattern.field())?;
                out.push(pattern.operator() as u8);
                out.push(pattern.profile() as u8);
                write_text(&mut out, pattern.pattern_parameter())?;
                out.extend_from_slice(&pattern.descriptor().to_canonical_bytes());
            }
            QueryAccessKind::DependentPointBatch {
                key_fields,
                source_binding,
                source_field,
            } => {
                out.push(if step.distinct_dependent_keys { 9 } else { 3 });
                write_strings(&mut out, key_fields)?;
                write_text(&mut out, source_binding)?;
                write_text(&mut out, source_field)?;
            }
            QueryAccessKind::Nearest {
                vector_field,
                vector_parameter,
                k,
            } => {
                out.push(4);
                write_text(&mut out, vector_field)?;
                write_text(&mut out, vector_parameter)?;
                out.extend_from_slice(&k.to_be_bytes());
            }
            QueryAccessKind::CandidateRootHydration {
                candidate,
                maximum_candidates,
                key_fields,
                order,
            } => {
                out.push(5);
                write_text(&mut out, candidate)?;
                out.extend_from_slice(&maximum_candidates.to_be_bytes());
                write_strings(&mut out, key_fields)?;
                write_count(&mut out, order.len())?;
                for term in order {
                    write_text(&mut out, term.field())?;
                    out.push(match term.direction() {
                        AccessDirection::Forward => 1,
                        AccessDirection::Reverse => 2,
                    });
                    out.push(u8::from(term.nulls_first()));
                }
            }
        }
        write_count(&mut out, step.predicates.len())?;
        for predicate in &step.predicates {
            write_text(&mut out, &predicate.field)?;
            out.push(predicate_operator_tag(predicate.operator));
            encode_predicate_value(&mut out, &predicate.value)?;
        }
        write_strings(&mut out, &step.predicate_fields)?;
        write_strings(&mut out, &step.selected_fields)?;
        write_strings(&mut out, &step.result_names)?;
        write_text(&mut out, step.absence_outcome.as_deref().unwrap_or(""))?;
        write_text(&mut out, step.cursor_parameter.as_deref().unwrap_or(""))?;
        write_strings(&mut out, &step.dependencies)?;
        if matches!(
            surface.ir_version,
            crate::QUERY_IR_VERSION_COVERED_RESULT_V1
                | crate::QUERY_IR_VERSION_BOUNDED_LIMIT_V1
                | crate::QUERY_IR_VERSION_BOUNDED_RESULT_PIPELINE_V1
        ) || steps.iter().any(|s| s.covered_result_layout.is_some())
        {
            match &step.covered_result_layout {
                None => out.push(0),
                Some(layout) => {
                    out.push(1);
                    write_text(&mut out, &layout.entity)?;
                    write_text(&mut out, &layout.index)?;
                    write_count(&mut out, layout.fields.len())?;
                    for field in &layout.fields {
                        write_text(&mut out, &field.name)?;
                        out.extend_from_slice(&field.field_id.get().to_be_bytes());
                        match field.source {
                            CoveredResultSourceV1::IndexKey(position) => {
                                out.push(1);
                                out.extend_from_slice(&position.to_be_bytes());
                            }
                            CoveredResultSourceV1::EntityKey(position) => {
                                out.push(2);
                                out.extend_from_slice(&position.to_be_bytes());
                            }
                            CoveredResultSourceV1::Cover => {
                                out.push(3);
                                out.extend_from_slice(&0_u16.to_be_bytes());
                            }
                        }
                    }
                    write_count(&mut out, layout.cover_field_ids.len())?;
                    for field_id in &layout.cover_field_ids {
                        out.extend_from_slice(&field_id.get().to_be_bytes());
                    }
                }
            }
        }
    }
    write_count(&mut out, authorization.len())?;
    for access in authorization {
        write_text(&mut out, &access.entity)?;
        write_strings(&mut out, &access.fields)?;
        write_strings(&mut out, &access.indexes)?;
        out.extend_from_slice(&access.maximum_rows.to_be_bytes());
    }
    out.extend_from_slice(&cost.access_steps().to_be_bytes());
    out.extend_from_slice(&cost.scanned_index_rows().to_be_bytes());
    out.extend_from_slice(&cost.point_reads().to_be_bytes());
    out.extend_from_slice(&cost.dependent_keys().to_be_bytes());
    out.extend_from_slice(&cost.intermediate_rows().to_be_bytes());
    out.extend_from_slice(&cost.projected_values().to_be_bytes());
    out.extend_from_slice(&cost.encoded_result_bytes().to_be_bytes());
    (out.len() <= MAX_QUERY_ARTIFACT_BYTES).then_some(out)
}

fn partition_set_order_start(fields: &[String], order: &[QueryRootOrderTermV1]) -> Option<usize> {
    let order_start = fields.len().checked_sub(order.len())?;
    (order_start > 0
        && fields[order_start..]
            .iter()
            .map(String::as_str)
            .eq(order.iter().map(QueryRootOrderTermV1::field)))
    .then_some(order_start)
}

fn partition_set_ir_version(steps: &[QueryAccessStep]) -> u32 {
    if steps.iter().any(|step| {
        matches!(
            step.access(),
            QueryAccessKind::PartitionSetIndex { fields, order, .. }
                if partition_set_order_start(fields, order).is_some_and(|start| start > 1)
        )
    }) {
        crate::QUERY_IR_VERSION_PARTITION_SET_EXACT_PREFIX_V1
    } else {
        crate::QUERY_IR_VERSION_PARTITION_SET_V1
    }
}

fn predicate_operator_tag(operator: QueryPredicateOperator) -> u8 {
    match operator {
        QueryPredicateOperator::Equal => 1,
        QueryPredicateOperator::NotEqual => 2,
        QueryPredicateOperator::Less => 3,
        QueryPredicateOperator::LessEqual => 4,
        QueryPredicateOperator::Greater => 5,
        QueryPredicateOperator::GreaterEqual => 6,
        QueryPredicateOperator::In => 7,
        QueryPredicateOperator::IsNull => 8,
        QueryPredicateOperator::IsNotNull => 9,
        QueryPredicateOperator::Exists => 10,
        QueryPredicateOperator::Prefix => 11,
    }
}

fn encode_predicate_value(out: &mut Vec<u8>, value: &QueryPredicateValue) -> Option<()> {
    match value {
        QueryPredicateValue::Parameter(name) => {
            out.push(1);
            write_text(out, name)
        }
        QueryPredicateValue::BindingField { binding, field } => {
            out.push(2);
            write_text(out, binding)?;
            write_text(out, field)
        }
        QueryPredicateValue::EnumVariant {
            enumeration,
            variant,
            type_id,
            variant_id,
        } => {
            out.push(3);
            write_text(out, enumeration)?;
            write_text(out, variant)?;
            out.extend_from_slice(&type_id.get().to_be_bytes());
            out.extend_from_slice(&variant_id.get().to_be_bytes());
            Some(())
        }
        QueryPredicateValue::Literal(literal) => {
            out.push(4);
            match literal {
                QueryLiteral::Unsigned(value) => {
                    out.push(1);
                    write_text(out, value)
                }
                QueryLiteral::String(value) => {
                    out.push(2);
                    write_text(out, value)
                }
                QueryLiteral::Boolean(value) => {
                    out.push(3);
                    out.push(u8::from(*value));
                    Some(())
                }
                QueryLiteral::Null => {
                    out.push(4);
                    Some(())
                }
            }
        }
        QueryPredicateValue::BindingFieldSet { binding, field } => {
            out.push(5);
            write_text(out, binding)?;
            write_text(out, field)
        }
        QueryPredicateValue::CandidateBinding { name } => {
            out.push(6);
            write_text(out, name)
        }
    }
}

/// Canonical internal binding name for one compiler-owned candidate source.
#[doc(hidden)]
#[must_use]
pub fn candidate_source_binding_name(candidate: &str, source_index: usize) -> Option<String> {
    (!candidate.is_empty() && source_index < crate::MAX_CANDIDATE_SOURCES_V1)
        .then(|| format!("@candidate:{candidate}:{source_index}"))
}

fn write_count(out: &mut Vec<u8>, value: usize) -> Option<()> {
    out.extend_from_slice(&u32::try_from(value).ok()?.to_be_bytes());
    Some(())
}

fn write_text(out: &mut Vec<u8>, value: &str) -> Option<()> {
    write_count(out, value.len())?;
    out.extend_from_slice(value.as_bytes());
    Some(())
}

fn write_strings(out: &mut Vec<u8>, values: &[String]) -> Option<()> {
    write_count(out, values.len())?;
    for value in values {
        write_text(out, value)?;
    }
    Some(())
}

fn build_explain(
    partition_route: &QueryPartitionRouteV1,
    steps: &[QueryAccessStep],
    authorization: &[AuthorizationEntityAccess],
    cost: QueryCostVectorV1,
) -> QueryPlanExplain {
    let mut lines = vec![match partition_route {
        QueryPartitionRouteV1::Exact { parameter } => format!("partition ${parameter}"),
        QueryPartitionRouteV1::FiniteSet { parameter, maximum } => {
            format!("partitions ${parameter} within {maximum}")
        }
    }];
    for step in steps {
        let access = match &step.access {
            QueryAccessKind::Point { .. } => "primary-key".to_owned(),
            QueryAccessKind::PrimaryKeyRange { direction, .. } => format!(
                "primary_key_range {}",
                match direction {
                    AccessDirection::Forward => "forward",
                    AccessDirection::Reverse => "reverse",
                }
            ),
            QueryAccessKind::DependentPointBatch {
                source_binding,
                source_field,
                ..
            } => format!("dependent primary-key batch from {source_binding}.{source_field}"),
            QueryAccessKind::Index {
                index, direction, ..
            } => format!(
                "index {index} {}",
                match direction {
                    AccessDirection::Forward => "forward",
                    AccessDirection::Reverse => "reverse",
                }
            ),
            QueryAccessKind::ExpansionIndex {
                index,
                direction,
                driver_binding,
                per_driver_maximum,
                product_maximum,
                ..
            } => format!(
                "expansion index {index} {} from {driver_binding} per {per_driver_maximum} product {product_maximum}",
                match direction {
                    AccessDirection::Forward => "forward",
                    AccessDirection::Reverse => "reverse",
                }
            ),
            QueryAccessKind::PartitionSetIndex {
                index, direction, ..
            } => format!(
                "partition-set index {index} {} global-merge",
                match direction {
                    AccessDirection::Forward => "forward",
                    AccessDirection::Reverse => "reverse",
                }
            ),
            QueryAccessKind::LongPatternCandidate { provider, pattern } => format!(
                "long-pattern {provider}.{} {:?}",
                pattern.field(),
                pattern.operator()
            ),
            QueryAccessKind::Nearest {
                vector_field, k, ..
            } => format!("nearest({vector_field}, k={k})"),
            QueryAccessKind::CandidateRootHydration {
                candidate, order, ..
            } => format!(
                "candidate {candidate} hydrate then order [{}]",
                order
                    .iter()
                    .map(|term| term.field())
                    .collect::<Vec<_>>()
                    .join(",")
            ),
        };
        lines.push(format!(
            "{}: {} via {} max {}",
            step.binding, step.entity, access, step.maximum_rows
        ));
    }
    for access in authorization {
        lines.push(format!(
            "authorize {} fields [{}] indexes [{}] max {}",
            access.entity,
            access.fields.join(","),
            access.indexes.join(","),
            access.maximum_rows
        ));
    }
    lines.push(format!(
        "cost steps={} scans={} points={} dependent_keys={} intermediates={} projected_values={} result_bytes={}",
        cost.access_steps(),
        cost.scanned_index_rows(),
        cost.point_reads(),
        cost.dependent_keys(),
        cost.intermediate_rows(),
        cost.projected_values(),
        cost.encoded_result_bytes()
    ));
    QueryPlanExplain { lines }
}

// Exhaustive non-durable ownership inventories for exact-provider admission.
riffdb_types::inspect_owned_capacity_struct_v1!(QueryWriterMaterializationV1 {
    owned: [null_fill_fields],
    inline: [writer_version, writer_bundle_hash]
});

riffdb_types::inspect_owned_capacity_struct_v1!(QueryIndexLineageRuleV1 {
    owned: [key_compatible_epochs, cover_compatible_epochs],
    inline: [index_id]
});

riffdb_types::inspect_owned_capacity_struct_v1!(QueryEntityLineageRuleV1 {
    owned: [admitted_writers, index_rules],
    inline: [entity_id]
});

riffdb_types::inspect_owned_capacity_struct_v1!(QueryLineageMaterializationV1 {
    owned: [entities],
    inline: [terminal_bundle_hash]
});

riffdb_types::inspect_owned_capacity_struct_v1!(QueryAccessProgramV1 {
    owned: [
        contract,
        surface,
        name,
        projected_source,
        projected_table_source,
        partition_route,
        steps,
        authorization,
        canonical_bytes,
        explain,
        lineage_materialization
    ],
    inline: [cost, identity],
    lifecycle: ownership_lifecycle
});

impl riffdb_types::InspectOwnedCapacityV1 for ProjectedTableSourceV1 {
    fn inspect_owned_capacity(
        &self,
        inspection: &mut riffdb_types::OwnedCapacityInspectionV1,
    ) -> Result<(), riffdb_types::OwnedCapacityInspectionErrorV1> {
        match self {
            Self::Event {
                projection_name,
                projection_id,
                freshness,
            } => {
                inspection.visit(projection_name)?;
                inspection.inline(projection_id)?;
                inspection.visit(freshness)?;
            }
            Self::Columnar {
                projection_name,
                entity,
                entity_id,
                freshness,
            } => {
                inspection.visit(projection_name)?;
                inspection.visit(entity)?;
                inspection.inline(entity_id)?;
                inspection.visit(freshness)?;
            }
        }
        Ok(())
    }
}

riffdb_types::inspect_owned_capacity_struct_v1!(ProjectedVectorSourceV1 {
    owned: [entity, field],
    inline: [entity_id, field_id, freshness]
});

riffdb_types::inspect_owned_capacity_copy_v1!(ProjectedVectorFreshnessV1);

impl riffdb_types::InspectOwnedCapacityV1 for QueryPartitionRouteV1 {
    fn inspect_owned_capacity(
        &self,
        inspection: &mut riffdb_types::OwnedCapacityInspectionV1,
    ) -> Result<(), riffdb_types::OwnedCapacityInspectionErrorV1> {
        match self {
            Self::Exact { parameter } => {
                inspection.visit(parameter)?;
            }
            Self::FiniteSet { parameter, maximum } => {
                inspection.visit(parameter)?;
                inspection.inline(maximum)?;
            }
        }
        Ok(())
    }
}

riffdb_types::inspect_owned_capacity_struct_v1!(QueryAccessStep {
    owned: [
        binding,
        entity,
        row_limit,
        access,
        predicates,
        predicate_fields,
        selected_fields,
        result_names,
        absence_outcome,
        cursor_parameter,
        dependencies,
        partition_key_schema,
        entity_key_schema,
        index_key_schema,
        operational_index_descriptor,
        covered_result_layout
    ],
    inline: [
        cardinality,
        maximum_rows,
        entity_id,
        index_id,
        distinct_dependent_keys,
        page_byte_budget
    ]
});

impl riffdb_types::InspectOwnedCapacityV1 for QueryRowLimit {
    fn inspect_owned_capacity(
        &self,
        inspection: &mut riffdb_types::OwnedCapacityInspectionV1,
    ) -> Result<(), riffdb_types::OwnedCapacityInspectionErrorV1> {
        match self {
            Self::Literal(field_0) => {
                inspection.inline(field_0)?;
            }
            Self::Parameter { name, default } => {
                inspection.visit(name)?;
                inspection.inline(default)?;
            }
            Self::BoundedParameter {
                name,
                maximum,
                default,
            } => {
                inspection.visit(name)?;
                inspection.inline(maximum)?;
                inspection.inline(default)?;
            }
            Self::CandidateComplete { maximum } => {
                inspection.inline(maximum)?;
            }
        }
        Ok(())
    }
}

impl riffdb_types::InspectOwnedCapacityV1 for QueryAccessKind {
    fn inspect_owned_capacity(
        &self,
        inspection: &mut riffdb_types::OwnedCapacityInspectionV1,
    ) -> Result<(), riffdb_types::OwnedCapacityInspectionErrorV1> {
        match self {
            Self::Point { key_fields } => {
                inspection.visit(key_fields)?;
            }
            Self::PrimaryKeyRange {
                key_fields,
                direction,
            } => {
                inspection.visit(key_fields)?;
                inspection.inline(direction)?;
            }
            Self::DependentPointBatch {
                key_fields,
                source_binding,
                source_field,
            } => {
                inspection.visit(key_fields)?;
                inspection.visit(source_binding)?;
                inspection.visit(source_field)?;
            }
            Self::Index {
                index,
                fields,
                direction,
            } => {
                inspection.visit(index)?;
                inspection.visit(fields)?;
                inspection.inline(direction)?;
            }
            Self::ExpansionIndex {
                index,
                fields,
                direction,
                driver_binding,
                driver_item,
                per_driver_maximum,
                product_maximum,
            } => {
                inspection.visit(index)?;
                inspection.visit(fields)?;
                inspection.inline(direction)?;
                inspection.visit(driver_binding)?;
                inspection.visit(driver_item)?;
                inspection.inline(per_driver_maximum)?;
                inspection.inline(product_maximum)?;
            }
            Self::PartitionSetIndex {
                index,
                fields,
                direction,
                order,
                scan_ceiling,
                key_fields,
            } => {
                inspection.visit(index)?;
                inspection.visit(fields)?;
                inspection.inline(direction)?;
                inspection.visit(order)?;
                inspection.inline(scan_ceiling)?;
                inspection.visit(key_fields)?;
            }
            Self::LongPatternCandidate { provider, pattern } => {
                inspection.visit(provider)?;
                inspection.visit(pattern)?;
            }
            Self::Nearest {
                vector_field,
                vector_parameter,
                k,
            } => {
                inspection.visit(vector_field)?;
                inspection.visit(vector_parameter)?;
                inspection.inline(k)?;
            }
            Self::CandidateRootHydration {
                candidate,
                maximum_candidates,
                key_fields,
                order,
            } => {
                inspection.visit(candidate)?;
                inspection.inline(maximum_candidates)?;
                inspection.visit(key_fields)?;
                inspection.visit(order)?;
            }
        }
        Ok(())
    }
}

riffdb_types::inspect_owned_capacity_copy_v1!(AccessDirection);

riffdb_types::inspect_owned_capacity_struct_v1!(QueryRootOrderTermV1 {
    owned: [field],
    inline: [direction, nulls_first]
});

riffdb_types::inspect_owned_capacity_struct_v1!(QueryPredicate {
    owned: [field, value],
    inline: [operator]
});

riffdb_types::inspect_owned_capacity_copy_v1!(QueryPredicateOperator);

impl riffdb_types::InspectOwnedCapacityV1 for QueryPredicateValue {
    fn inspect_owned_capacity(
        &self,
        inspection: &mut riffdb_types::OwnedCapacityInspectionV1,
    ) -> Result<(), riffdb_types::OwnedCapacityInspectionErrorV1> {
        match self {
            Self::Parameter(field_0) => {
                inspection.visit(field_0)?;
            }
            Self::BindingField { binding, field } => {
                inspection.visit(binding)?;
                inspection.visit(field)?;
            }
            Self::BindingFieldSet { binding, field } => {
                inspection.visit(binding)?;
                inspection.visit(field)?;
            }
            Self::CandidateBinding { name } => {
                inspection.visit(name)?;
            }
            Self::EnumVariant {
                enumeration,
                variant,
                type_id,
                variant_id,
            } => {
                inspection.visit(enumeration)?;
                inspection.visit(variant)?;
                inspection.inline(type_id)?;
                inspection.inline(variant_id)?;
            }
            Self::Literal(field_0) => {
                inspection.visit(field_0)?;
            }
        }
        Ok(())
    }
}

impl riffdb_types::InspectOwnedCapacityV1 for QueryLiteral {
    fn inspect_owned_capacity(
        &self,
        inspection: &mut riffdb_types::OwnedCapacityInspectionV1,
    ) -> Result<(), riffdb_types::OwnedCapacityInspectionErrorV1> {
        match self {
            Self::Unsigned(field_0) => {
                inspection.visit(field_0)?;
            }
            Self::String(field_0) => {
                inspection.visit(field_0)?;
            }
            Self::Boolean(field_0) => {
                inspection.inline(field_0)?;
            }
            Self::Null => {}
        }
        Ok(())
    }
}

riffdb_types::inspect_owned_capacity_struct_v1!(CoveredResultLayoutV1 {
    owned: [entity, index, fields, cover_field_ids],
    inline: []
});

riffdb_types::inspect_owned_capacity_struct_v1!(CoveredResultFieldV1 {
    owned: [name],
    inline: [field_id, source]
});

riffdb_types::inspect_owned_capacity_copy_v1!(CoveredResultSourceV1);

riffdb_types::inspect_owned_capacity_struct_v1!(AuthorizationEntityAccess {
    owned: [entity, fields, indexes, field_ids, index_ids],
    inline: [maximum_rows, entity_id]
});

riffdb_types::inspect_owned_capacity_copy_v1!(QueryPlanIdentity);

riffdb_types::inspect_owned_capacity_struct_v1!(QueryPlanExplain {
    owned: [lines],
    inline: []
});

#[cfg(test)]
mod absent_field_normalizer_tests {
    use super::*;

    #[test]
    fn shared_normalizer_fills_lineage_proven_absent_fields_and_rejects_unproven_ones() {
        let f1 = FieldId::new(1).expect("f1");
        let f2 = FieldId::new(2).expect("f2");
        let f3 = FieldId::new(3).expect("f3");
        let f4 = FieldId::new(4).expect("f4");
        let stored = vec![
            (f1, CanonicalValue::U64(10)),
            (f2, CanonicalValue::Bool(true)),
        ];

        let normalized = normalize_absent_fields_v1(&stored, &[f3, f1, f2], &[f3])
            .expect("lineage-proven absent optional field normalises to Null");
        assert_eq!(
            normalized,
            vec![
                (f3, CanonicalValue::Null),
                (f1, CanonicalValue::U64(10)),
                (f2, CanonicalValue::Bool(true)),
            ]
        );

        let record = normalize_absent_fields_record_v1(&stored, &[f1, f3], &[f3])
            .expect("canonical record normalises in sorted FieldId order");
        assert_eq!(
            record.fields(),
            &[(f1, CanonicalValue::U64(10)), (f3, CanonicalValue::Null)]
        );

        assert_eq!(
            normalize_absent_fields_v1(&stored, &[f1, f4], &[f3]),
            Err(AbsentFieldNormalizationErrorV1::MissingField(f4))
        );
    }
}
