#![forbid(unsafe_code)]

//! Immutable, exact-contract query modules with a strict canonical codec.

use std::collections::BTreeSet;
use std::sync::Arc;

mod application_lock;
mod application_manifest;
mod application_role;
mod application_source;
mod exact_predicate_result_set;
mod exact_text;
mod exact_text_result_set;
mod generated_surface;
mod generation;
mod go_format;
mod go_generation;
mod infallible_string_write;
mod projection_result_set;
mod python_generation;
mod reactive_module;
mod template_generation;
mod tokenized_text_result_set;

pub use application_manifest::{
    APPLICATION_MANIFEST_SCHEMA_V1, APPLICATION_MANIFEST_SCHEMA_V2, APPLICATION_MANIFEST_SCHEMA_V3,
    APPLICATION_MANIFEST_SCHEMA_V4, APPLICATION_MANIFEST_SCHEMA_V5, ApplicationManifest,
    ApplicationManifestSourceMap, MAX_APPLICATION_MANIFEST_BYTES, ManifestContract, ManifestError,
    ManifestErrorKind, ManifestGenerationTargets, ManifestQueryModule, ManifestQuerySource,
    ManifestReactiveModule, ManifestRole, ManifestSpan, ManifestTenantScope,
};
pub use application_role::{
    ApplicationRoleError, ApplicationRoleErrorKind, ApplicationRoleFactSchema,
    ApplicationRoleOperation, ApplicationRoleOperationKind, ApplicationRolePolicy,
    ApplicationRoleSecretOutput, ApplicationRoleVectorInspection, CompiledApplicationRole,
    RoleQueryBudgetDimension, RoleQueryBudgetExceeded, compile_application_role,
    compile_application_role_v2,
};
pub use application_source::{
    APPLICATION_SOURCE_SCHEMA_V1, APPLICATION_SOURCE_SCHEMA_V2, APPLICATION_SOURCE_SCHEMA_V3,
    APPLICATION_SOURCE_SCHEMA_V4, APPLICATION_SOURCE_SCHEMA_V5, APPLICATION_SOURCE_SCHEMA_V6,
    APPLICATION_SOURCE_SCHEMA_V7, ApplicationSourceContract, ApplicationSourceError,
    ApplicationSourceErrorKind, ApplicationSourceGeneration, ApplicationSourceManifest,
    ApplicationSourceMigration, ApplicationSourceQuery, ApplicationSourceQueryModule,
    ApplicationSourceReactiveModule, ApplicationSourceRole, ApplicationSourceShapeReason,
    ApplicationSourceTenantScope, ApplicationSourceV7MigrationPreview, MAX_APPLICATION_MIGRATIONS,
    MAX_APPLICATION_SOURCE_BYTES,
};
pub use exact_predicate_result_set::*;
pub use exact_text::*;
pub use exact_text_result_set::*;
pub use generated_surface::GeneratedApplicationSurface;
pub use generation::{
    DiscoverableMcpToolGroups, GeneratedMcpCommand, GeneratedMcpReactiveTool, GeneratedMcpTool,
    GeneratedVectorInspectionTool, McpToolGenerationError, generate_discoverable_mcp_tool_groups,
    generate_discoverable_mcp_tools, generate_discoverable_mcp_tools_prioritizing_visible,
    generate_mcp_commands, generate_mcp_reactive_tools, generate_mcp_tools,
    generate_rust_application_client, generate_rust_client, generate_sdk_only_query_tools,
    generate_typescript_application_client, generate_typescript_client,
    generate_vector_inspection_tools, has_legacy_mcp_tool_names,
};
pub use go_generation::{generate_go_application_client, generate_go_client};
pub use projection_result_set::*;
pub use python_generation::{
    PythonGenerationError, PythonGenerationLocation, generate_python_application_client,
    generate_python_client,
};
pub use reactive_module::{
    ReactiveArgumentBindingError, ReactiveModuleCompilationError, bind_reactive_arguments,
    canonicalize_reactive_source, compile_reactive_source, decode_and_validate_reactive_module,
    reactive_module_query_dependencies, reactive_query_catalog,
};
pub use riffdb_query_compiler::is_primary_key_range_ordered_scalar;
pub use template_generation::generate_canonical_generation_model;
pub use tokenized_text_result_set::*;

use riffdb_contract_ir::ContractBundle;
use riffdb_query_compiler::{
    compile_exact_predicate_query_v1, compile_exact_text_query_v1,
    compile_nullable_exact_predicate_query_v1, compile_operational_query_family,
    compile_order_query_family, compile_query, compile_tokenized_text_query_v1,
    exact_predicate_artifact_invariant, exact_text_artifact_invariant,
};
use riffdb_query_ir::{
    AuthorizationEntityAccess, CoveredResultLayoutV1, NamedQuerySchemas, NamedTypeSchema,
    OperationalQueryFamilyV1, OrderQueryFamilyV1, QUERY_IR_VERSION_BOUNDED_LIMIT_V1,
    QUERY_IR_VERSION_BOUNDED_RESULT_PIPELINE_V1, QUERY_IR_VERSION_COVERED_RESULT_V1,
    QUERY_IR_VERSION_EXACT_AGGREGATE_V1, QUERY_IR_VERSION_EXACT_FILTERED_RESULT_SET_V1,
    QUERY_IR_VERSION_EXACT_PREDICATE_V1, QUERY_IR_VERSION_EXACT_RESULT_SET_V1,
    QUERY_IR_VERSION_NULLABLE_EXACT_ORDER_V1, QUERY_IR_VERSION_OPERATIONAL_AGGREGATE_V1,
    QUERY_IR_VERSION_OPERATIONAL_V1, QUERY_IR_VERSION_ORDER_FAMILY_V1,
    QUERY_IR_VERSION_PARTITION_SET_EXACT_PREFIX_V1, QUERY_IR_VERSION_PARTITION_SET_V1,
    QUERY_IR_VERSION_PROJECTED_VECTOR_V1, QUERY_IR_VERSION_RELATIONAL_OPERATORS_V1,
    QUERY_IR_VERSION_SECRET_OUTPUT_V1, QUERY_IR_VERSION_TOKENIZED_TEXT_V1, QUERY_IR_VERSION_V1,
    QuerySourceMap, SecretOutputRequirement, SourceSymbolKind, SymbolicCatalog,
};
use riffdb_riffql_syntax::{
    Document, MAX_IDENTIFIER_BYTES, MAX_SOURCE_BYTES, ParseDiagnostics, RIFFQL_LANGUAGE_VERSION,
    RIFFQL_LANGUAGE_VERSION_BOUNDED_LIMIT_V1, RIFFQL_LANGUAGE_VERSION_BOUNDED_RESULT_PIPELINE_V1,
    RIFFQL_LANGUAGE_VERSION_EXACT_AGGREGATE_V1, RIFFQL_LANGUAGE_VERSION_EXACT_PREDICATE_V1,
    RIFFQL_LANGUAGE_VERSION_EXACT_RESULT_SET_V1, RIFFQL_LANGUAGE_VERSION_NULLABLE_EXACT_ORDER_V1,
    RIFFQL_LANGUAGE_VERSION_OPERATIONAL_V1, RIFFQL_LANGUAGE_VERSION_ORDER_FAMILY_V1,
    RIFFQL_LANGUAGE_VERSION_PARTITION_SET_V1, RIFFQL_LANGUAGE_VERSION_PROJECTED_VECTOR_V1,
    RIFFQL_LANGUAGE_VERSION_RELATIONAL_OPERATORS_V1, RIFFQL_LANGUAGE_VERSION_SECRET_OUTPUT_V1,
    RIFFQL_LANGUAGE_VERSION_TOKENIZED_TEXT_V1, format_query, parse_query,
};
use riffdb_types::{
    ContractBundleHash, ContractLineage, ContractVersion, QueryCostVectorV1, QueryModuleHash,
    QueryOperationName, QueryPlanHash, QuerySourceHash, hash_query_module, hash_query_source,
};
use std::fmt;

pub use riffdb_query_ir::{
    CompiledReactiveOperationV1, ProjectionResultSetPlanV1, ProjectionResultSetPlanV2,
    QueryAccessKind, QueryAccessProgramV1, QueryPredicateOperator, QueryRowLimit,
    ReactiveModulePlanV1, ReactiveOperationPlanV1, ReactivePredicateNodeV1, ResultSetOutputShapeV1,
    ResultSetWindowBoundsV2, ResultSetWindowV1,
};
pub use riffdb_types::{QueryModuleName, QueryModuleVersion};

const MODULE_MAGIC: &[u8] = b"RIFFDB-QUERY-MODULE\0";
/// Canonical query-module codec version.
pub const QUERY_MODULE_FORMAT_VERSION_V1: u32 = 1;
/// Additive module codec for finite operational plan families.
pub const QUERY_MODULE_FORMAT_VERSION_OPERATIONAL_V1: u32 = 2;
/// Additive module codec for exact operational aggregate descriptors.
pub const QUERY_MODULE_FORMAT_VERSION_OPERATIONAL_AGGREGATE_V1: u32 = 3;
/// Additive module codec carrying exact secret-output requirements.
pub const QUERY_MODULE_FORMAT_VERSION_SECRET_OUTPUT_V1: u32 = 4;
/// Additive module codec carrying exact whole-result/count/ordinal plans.
pub const QUERY_MODULE_FORMAT_VERSION_EXACT_RESULT_SET_V1: u32 = 5;
/// Additive module codec carrying a compiler-bound typed equality filter.
pub const QUERY_MODULE_FORMAT_VERSION_EXACT_FILTERED_RESULT_SET_V1: u32 = 6;
/// Additive module codec carrying compiler-sealed covered-result layouts.
pub const QUERY_MODULE_FORMAT_VERSION_COVERED_RESULT_V1: u32 = 7;
/// Additive module codec carrying compiler-owned projected vector sources.
pub const QUERY_MODULE_FORMAT_VERSION_PROJECTED_VECTOR_V1: u32 = 8;
/// Additive module codec carrying compiler-owned exact predicate/order families.
pub const QUERY_MODULE_FORMAT_VERSION_EXACT_PREDICATE_V1: u32 = 9;
/// Additive module codec carrying nullable exact-order placement.
pub const QUERY_MODULE_FORMAT_VERSION_NULLABLE_EXACT_ORDER_V1: u32 = 10;
/// Additive module codec carrying the exact aggregate core and independent budgets.
pub const QUERY_MODULE_FORMAT_VERSION_EXACT_AGGREGATE_V1: u32 = 11;
/// Additive module codec carrying compiler-declared bounded runtime page limits.
pub const QUERY_MODULE_FORMAT_VERSION_BOUNDED_LIMIT_V1: u32 = 12;
/// Additive module codec carrying compiler-sealed tokenized-text plans.
pub const QUERY_MODULE_FORMAT_VERSION_TOKENIZED_TEXT_V1: u32 = 13;
/// Additive module codec for ADR-0174 bounded filtered-result pipelines.
pub const QUERY_MODULE_FORMAT_VERSION_BOUNDED_RESULT_PIPELINE_V1: u32 = 14;
/// Additive module codec for finite contract-enum-selected order families.
pub const QUERY_MODULE_FORMAT_VERSION_ORDER_FAMILY_V1: u32 = 15;
/// Additive module codec for explicitly bounded finite partition-set routes.
pub const QUERY_MODULE_FORMAT_VERSION_PARTITION_SET_V1: u32 = 16;
/// Additive module codec for partition-set routes with invariant exact index prefixes.
pub const QUERY_MODULE_FORMAT_VERSION_PARTITION_SET_EXACT_PREFIX_V1: u32 = 17;
/// Additive module codec for bounded relational operators.
pub const QUERY_MODULE_FORMAT_VERSION_RELATIONAL_OPERATORS_V1: u32 = 18;
/// Maximum queries retained in one immutable module.
pub const MAX_MODULE_QUERIES: usize = 4_096;
/// Maximum canonical bytes for one immutable module.
pub const MAX_QUERY_MODULE_BYTES: usize = 16 * 1_024 * 1_024;
const MAX_COMPILER_ID_BYTES: usize = 64;

/// One bounded named RiffQL document awaiting exact-contract compilation.
#[derive(Clone, Eq, PartialEq)]
pub struct NamedQuerySource {
    name: String,
    source: String,
}

impl NamedQuerySource {
    /// Checks a public operation name and bounded UTF-8 source.
    pub fn new(
        name: impl Into<String>,
        source: impl Into<String>,
    ) -> Result<Self, QueryModuleError> {
        let name = name.into();
        let source = source.into();
        if !valid_name(&name) {
            return Err(QueryModuleError::new(QueryModuleErrorKind::InvalidName));
        }
        if source.is_empty() || source.len() > MAX_SOURCE_BYTES {
            return Err(QueryModuleError::new(QueryModuleErrorKind::LimitExceeded));
        }
        Ok(Self { name, source })
    }

    /// Exact declared query name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Submitted RiffQL source.
    #[must_use]
    pub fn source(&self) -> &str {
        &self.source
    }
}

impl fmt::Debug for NamedQuerySource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NamedQuerySource")
            .field("name", &self.name)
            .field("source", &"[REDACTED]")
            .field("source_bytes", &self.source.len())
            .finish()
    }
}

/// Bounded unordered module input. Compilation establishes canonical query order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryModuleCandidate {
    name: QueryModuleName,
    version: QueryModuleVersion,
    queries: Vec<NamedQuerySource>,
}

impl QueryModuleCandidate {
    /// Checks module-level collection bounds and unique names.
    pub fn new(
        name: QueryModuleName,
        version: QueryModuleVersion,
        mut queries: Vec<NamedQuerySource>,
    ) -> Result<Self, QueryModuleError> {
        if queries.len() > MAX_MODULE_QUERIES {
            return Err(QueryModuleError::new(QueryModuleErrorKind::LimitExceeded));
        }
        queries.sort_by(|left, right| left.name.cmp(&right.name));
        if queries.windows(2).any(|pair| pair[0].name >= pair[1].name) {
            return Err(QueryModuleError::new(QueryModuleErrorKind::DuplicateQuery));
        }
        Ok(Self {
            name,
            version,
            queries,
        })
    }
}

/// One exact compiled named operation in a module.
#[derive(Clone, Eq, PartialEq)]
pub struct CompiledNamedQuery {
    name: String,
    canonical_source: String,
    document: Arc<Document>,
    source_hash: QuerySourceHash,
    plan: CompiledNamedQueryPlan,
}

/// Closed versioned executable plan kind for one named query.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CompiledNamedQueryPlan {
    /// Original single bounded access program.
    V1(riffdb_types::OwnedCapacitySharedV1<QueryAccessProgramV1>),
    /// Finite optional-presence plan family.
    OperationalV1(riffdb_types::OwnedCapacitySharedV1<OperationalQueryFamilyV1>),
    /// Finite contract-enum-selected immutable result-order family.
    OrderFamilyV1(Arc<OrderQueryFamilyV1>),
    /// Exact text, whole-count, and ordinal-window result set.
    ExactTextResultV1(riffdb_types::OwnedCapacitySharedV1<CompiledExactTextResultSetV1>),
    /// Exact predicate/order semantic family awaiting or using one exact provider.
    ExactPredicateV1(riffdb_types::OwnedCapacitySharedV1<CompiledExactPredicateResultSetV1>),
    /// Exact predicate family with compiler-declared nullable order placement.
    NullableExactPredicateV1(
        riffdb_types::OwnedCapacitySharedV1<CompiledNullableExactPredicateResultSetV1>,
    ),
    /// Exact bounded tokenized-text membership over one declared index.
    TokenizedTextV1(riffdb_types::OwnedCapacitySharedV1<CompiledTokenizedTextResultSetV1>),
}

impl CompiledNamedQueryPlan {
    pub(crate) fn has_partition_set_ir(&self) -> bool {
        let program_has_partition_set = |program: &QueryAccessProgramV1| {
            program.surface().has_bounded_set()
                || matches!(
                    program.ir_version(),
                    QUERY_IR_VERSION_PARTITION_SET_V1
                        | QUERY_IR_VERSION_PARTITION_SET_EXACT_PREFIX_V1
                )
        };
        match self {
            Self::V1(program) => program_has_partition_set(program),
            Self::OperationalV1(family) => family
                .members()
                .iter()
                .any(|member| program_has_partition_set(member.program())),
            Self::OrderFamilyV1(family) => family
                .members()
                .iter()
                .any(|member| program_has_partition_set(member.program())),
            Self::ExactTextResultV1(exact) => {
                program_has_partition_set(exact.representative_program())
            }
            Self::ExactPredicateV1(exact) => {
                program_has_partition_set(exact.representative_program())
            }
            Self::NullableExactPredicateV1(exact) => {
                program_has_partition_set(exact.representative_program())
            }
            Self::TokenizedTextV1(tokenized) => {
                program_has_partition_set(tokenized.representative_program())
            }
        }
    }

    pub(crate) fn has_partition_set_exact_prefix_ir(&self) -> bool {
        let program_has_exact_prefix = |program: &QueryAccessProgramV1| {
            program.ir_version() == QUERY_IR_VERSION_PARTITION_SET_EXACT_PREFIX_V1
        };
        match self {
            Self::V1(program) => program_has_exact_prefix(program),
            Self::OperationalV1(family) => family
                .members()
                .iter()
                .any(|member| program_has_exact_prefix(member.program())),
            Self::OrderFamilyV1(family) => family
                .members()
                .iter()
                .any(|member| program_has_exact_prefix(member.program())),
            Self::ExactTextResultV1(exact) => {
                program_has_exact_prefix(exact.representative_program())
            }
            Self::ExactPredicateV1(exact) => {
                program_has_exact_prefix(exact.representative_program())
            }
            Self::NullableExactPredicateV1(exact) => {
                program_has_exact_prefix(exact.representative_program())
            }
            Self::TokenizedTextV1(tokenized) => {
                program_has_exact_prefix(tokenized.representative_program())
            }
        }
    }

    fn has_covered_result_layout(&self) -> bool {
        let program_has_cover = |program: &QueryAccessProgramV1| {
            program
                .steps()
                .iter()
                .any(|step| step.covered_result_layout().is_some())
        };
        match self {
            Self::V1(program) => program_has_cover(program),
            Self::OperationalV1(family) => family
                .members()
                .iter()
                .any(|member| program_has_cover(member.program())),
            Self::OrderFamilyV1(family) => family
                .members()
                .iter()
                .any(|member| program_has_cover(member.program())),
            Self::ExactTextResultV1(_)
            | Self::ExactPredicateV1(_)
            | Self::NullableExactPredicateV1(_)
            | Self::TokenizedTextV1(_) => false,
        }
    }

    /// Exact positional layout shared by every selectable program, when the
    /// generated operation may decode compact carriage directly.
    #[must_use]
    pub fn common_covered_result_layout(&self) -> Option<CoveredResultLayoutV1> {
        let layout = |program: &QueryAccessProgramV1| {
            if program.steps().len() != 1 || !program.surface().aggregates().is_empty() {
                return None;
            }
            let step = &program.steps()[0];
            if step.cardinality() != riffdb_riffql_syntax::Cardinality::Many
                || step.result_names().len() != 1
                || !step.dependencies().is_empty()
            {
                return None;
            }
            step.covered_result_layout().cloned()
        };
        match self {
            Self::V1(program) => layout(program),
            Self::OperationalV1(family) => {
                let first = layout(family.members().first()?.program())?;
                family
                    .members()
                    .iter()
                    .all(|member| layout(member.program()).as_ref() == Some(&first))
                    .then_some(first)
            }
            Self::OrderFamilyV1(family) => {
                let first = layout(family.members().first()?.program())?;
                family
                    .members()
                    .iter()
                    .all(|member| layout(member.program()).as_ref() == Some(&first))
                    .then_some(first)
            }
            Self::ExactTextResultV1(_)
            | Self::ExactPredicateV1(_)
            | Self::NullableExactPredicateV1(_)
            | Self::TokenizedTextV1(_) => None,
        }
    }

    /// Exact public result-field name and positional layout shared by every
    /// selectable program, when generated compact decoding is sound.
    #[must_use]
    pub fn common_covered_result(&self) -> Option<(String, CoveredResultLayoutV1, Vec<String>)> {
        let result = |program: &QueryAccessProgramV1| {
            if program.steps().len() != 1 || !program.surface().aggregates().is_empty() {
                return None;
            }
            let step = &program.steps()[0];
            if step.cardinality() != riffdb_riffql_syntax::Cardinality::Many
                || step.result_names().len() != 1
                || !step.dependencies().is_empty()
            {
                return None;
            }
            Some((
                step.result_names()[0].clone(),
                step.covered_result_layout()?.clone(),
                step.selected_fields().to_vec(),
            ))
        };
        match self {
            Self::V1(program) => result(program),
            Self::OperationalV1(family) => {
                let first = result(family.members().first()?.program())?;
                family
                    .members()
                    .iter()
                    .all(|member| result(member.program()).as_ref() == Some(&first))
                    .then_some(first)
            }
            Self::OrderFamilyV1(family) => {
                let first = result(family.members().first()?.program())?;
                family
                    .members()
                    .iter()
                    .all(|member| result(member.program()).as_ref() == Some(&first))
                    .then_some(first)
            }
            Self::ExactTextResultV1(_)
            | Self::ExactPredicateV1(_)
            | Self::NullableExactPredicateV1(_)
            | Self::TokenizedTextV1(_) => None,
        }
    }

    /// Public typed parameter/result schemas shared by every selectable plan.
    #[must_use]
    pub fn schemas(&self) -> &NamedQuerySchemas {
        match self {
            Self::V1(program) => program.surface().schemas(),
            Self::OperationalV1(family) => family.surface().schemas(),
            Self::OrderFamilyV1(family) => family.surface().schemas(),
            Self::ExactTextResultV1(exact) => exact.schemas(),
            Self::ExactPredicateV1(exact) => exact.schemas(),
            Self::NullableExactPredicateV1(exact) => exact.schemas(),
            Self::TokenizedTextV1(tokenized) => tokenized.schemas(),
        }
    }

    /// Exact compiler-derived secret outputs for the query.
    #[must_use]
    pub fn secret_outputs(&self) -> &[SecretOutputRequirement] {
        match self {
            Self::V1(program) => program.surface().secret_outputs(),
            Self::OperationalV1(family) => family.surface().secret_outputs(),
            Self::OrderFamilyV1(family) => family.surface().secret_outputs(),
            Self::ExactTextResultV1(exact) => exact.secret_outputs(),
            Self::ExactPredicateV1(exact) => exact.secret_outputs(),
            Self::NullableExactPredicateV1(exact) => exact.secret_outputs(),
            Self::TokenizedTextV1(tokenized) => tokenized.secret_outputs(),
        }
    }

    /// Plan or complete plan-family identity.
    #[must_use]
    pub fn identity(&self) -> QueryPlanHash {
        match self {
            Self::V1(program) => program.identity().hash(),
            Self::OperationalV1(family) => family.identity().hash(),
            Self::OrderFamilyV1(family) => family.identity(),
            Self::ExactTextResultV1(exact) => exact.identity(),
            Self::ExactPredicateV1(exact) => exact.identity(),
            Self::NullableExactPredicateV1(exact) => exact.identity(),
            Self::TokenizedTextV1(tokenized) => tokenized.identity(),
        }
    }

    /// Complete authorization required before runtime member selection.
    #[must_use]
    pub fn authorization(&self) -> &[AuthorizationEntityAccess] {
        match self {
            Self::V1(program) => program.authorization(),
            Self::OperationalV1(family) => family.authorization_union(),
            Self::OrderFamilyV1(family) => family.authorization_union(),
            Self::ExactTextResultV1(exact) => exact.authorization(),
            Self::ExactPredicateV1(exact) => exact.authorization(),
            Self::NullableExactPredicateV1(exact) => exact.authorization(),
            Self::TokenizedTextV1(tokenized) => tokenized.authorization(),
        }
    }

    /// Whole-plan or componentwise whole-family maximum cost.
    #[must_use]
    pub fn cost(&self) -> QueryCostVectorV1 {
        match self {
            Self::V1(program) => program.cost(),
            Self::OperationalV1(family) => family.maximum_cost(),
            Self::OrderFamilyV1(family) => family.maximum_cost(),
            Self::ExactTextResultV1(exact) => exact.cost(),
            Self::ExactPredicateV1(exact) => exact.cost(),
            Self::NullableExactPredicateV1(exact) => exact.cost(),
            Self::TokenizedTextV1(tokenized) => tokenized.cost(),
        }
    }

    /// Request-time policy charge, excluding compiler-owned background provider work.
    #[must_use]
    pub fn authorization_cost(&self) -> QueryCostVectorV1 {
        match self {
            Self::ExactTextResultV1(exact) => exact.authorization_cost(),
            Self::ExactPredicateV1(exact) => exact.authorization_cost(),
            Self::NullableExactPredicateV1(exact) => exact.authorization_cost(),
            Self::TokenizedTextV1(tokenized) => tokenized.authorization_cost(),
            _ => self.cost(),
        }
    }

    /// Canonical bytes bound by `identity`.
    #[must_use]
    pub fn canonical_bytes(&self) -> &[u8] {
        match self {
            Self::V1(program) => program.canonical_bytes(),
            Self::OperationalV1(family) => family.canonical_bytes(),
            Self::OrderFamilyV1(family) => family.canonical_bytes(),
            Self::ExactTextResultV1(exact) => exact.canonical_bytes(),
            Self::ExactPredicateV1(exact) => exact.canonical_bytes(),
            Self::NullableExactPredicateV1(exact) => exact.canonical_bytes(),
            Self::TokenizedTextV1(tokenized) => tokenized.canonical_bytes(),
        }
    }

    /// One member used only for invariant metadata shared by the complete plan.
    ///
    /// Callers must use `CompiledNamedQuery::select_program` for execution.
    #[doc(hidden)]
    #[must_use]
    pub fn representative_program(&self) -> &QueryAccessProgramV1 {
        match self {
            Self::V1(program) => program,
            Self::OperationalV1(family) => family.members()[0].program(),
            Self::OrderFamilyV1(family) => family.members()[0].program(),
            Self::ExactTextResultV1(exact) => exact.representative_program(),
            Self::ExactPredicateV1(exact) => exact.representative_program(),
            Self::NullableExactPredicateV1(exact) => exact.representative_program(),
            Self::TokenizedTextV1(tokenized) => tokenized.representative_program(),
        }
    }
}

fn cursor_routes_match_plan(plan: &CompiledNamedQueryPlan) -> bool {
    let schema_cursors = plan
        .schemas()
        .parameters()
        .iter()
        .filter_map(|parameter| {
            matches!(parameter.value_type(), NamedTypeSchema::Cursor)
                .then(|| parameter.name().to_owned())
                .or_else(|| match parameter.value_type() {
                    NamedTypeSchema::Optional(inner)
                        if matches!(inner.as_ref(), NamedTypeSchema::Cursor) =>
                    {
                        Some(parameter.name().to_owned())
                    }
                    _ => None,
                })
        })
        .collect::<BTreeSet<_>>();
    if schema_cursors.len() > 1 {
        return false;
    }
    let program_matches = |program: &QueryAccessProgramV1| {
        program
            .steps()
            .iter()
            .filter_map(|step| step.cursor_parameter().map(str::to_owned))
            .collect::<BTreeSet<_>>()
            == schema_cursors
    };

    match plan {
        CompiledNamedQueryPlan::V1(program) => program_matches(program),
        CompiledNamedQueryPlan::OperationalV1(family) => family
            .members()
            .iter()
            .all(|member| program_matches(member.program())),
        CompiledNamedQueryPlan::OrderFamilyV1(family) => family
            .members()
            .iter()
            .all(|member| program_matches(member.program())),
        CompiledNamedQueryPlan::ExactTextResultV1(exact) => {
            program_matches(exact.representative_program())
        }
        CompiledNamedQueryPlan::ExactPredicateV1(exact) => {
            program_matches(exact.representative_program())
        }
        CompiledNamedQueryPlan::NullableExactPredicateV1(exact) => {
            program_matches(exact.representative_program())
        }
        CompiledNamedQueryPlan::TokenizedTextV1(tokenized) => {
            program_matches(tokenized.representative_program())
        }
    }
}

impl CompiledNamedQuery {
    /// Exact public query name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Canonically formatted RiffQL source.
    #[must_use]
    pub fn canonical_source(&self) -> &str {
        &self.canonical_source
    }

    /// Canonical parsed syntax retained from module validation.
    ///
    /// Named execution uses this immutable document instead of reparsing the
    /// same canonical source for every request.
    #[must_use]
    pub fn document(&self) -> &Document {
        &self.document
    }

    /// Shared canonical parsed syntax retained by the checked module.
    ///
    /// Exact module identity makes the document immutable, so application
    /// execution can retain it without cloning the syntax tree.
    #[must_use]
    pub fn shared_document(&self) -> Arc<Document> {
        self.document.clone()
    }

    /// Domain-separated canonical-source hash.
    #[must_use]
    pub const fn source_hash(&self) -> QuerySourceHash {
        self.source_hash
    }

    /// Complete checked executable plan or finite family.
    #[must_use]
    pub const fn plan(&self) -> &CompiledNamedQueryPlan {
        &self.plan
    }

    /// Original V1 program, when this is not an operational family.
    #[must_use]
    pub fn ordinary_program(&self) -> Option<&QueryAccessProgramV1> {
        match &self.plan {
            CompiledNamedQueryPlan::V1(program) => Some(program),
            CompiledNamedQueryPlan::OperationalV1(_) => None,
            CompiledNamedQueryPlan::OrderFamilyV1(_) => None,
            CompiledNamedQueryPlan::ExactTextResultV1(_) => None,
            CompiledNamedQueryPlan::ExactPredicateV1(_) => None,
            CompiledNamedQueryPlan::NullableExactPredicateV1(_) => None,
            CompiledNamedQueryPlan::TokenizedTextV1(_) => None,
        }
    }

    /// Shared original V1 program, when present.
    #[must_use]
    pub fn shared_ordinary_program(
        &self,
    ) -> Option<riffdb_types::OwnedCapacitySharedV1<QueryAccessProgramV1>> {
        match &self.plan {
            CompiledNamedQueryPlan::V1(program) => Some((program).clone()),
            CompiledNamedQueryPlan::OperationalV1(_) => None,
            CompiledNamedQueryPlan::OrderFamilyV1(_) => None,
            CompiledNamedQueryPlan::ExactTextResultV1(_) => None,
            CompiledNamedQueryPlan::ExactPredicateV1(_) => None,
            CompiledNamedQueryPlan::NullableExactPredicateV1(_) => None,
            CompiledNamedQueryPlan::TokenizedTextV1(_) => None,
        }
    }

    /// Finite operational family, when present.
    #[must_use]
    pub fn operational_family(&self) -> Option<&OperationalQueryFamilyV1> {
        match &self.plan {
            CompiledNamedQueryPlan::V1(_) => None,
            CompiledNamedQueryPlan::OperationalV1(family) => Some(family),
            CompiledNamedQueryPlan::OrderFamilyV1(_) => None,
            CompiledNamedQueryPlan::ExactTextResultV1(_) => None,
            CompiledNamedQueryPlan::ExactPredicateV1(_) => None,
            CompiledNamedQueryPlan::NullableExactPredicateV1(_) => None,
            CompiledNamedQueryPlan::TokenizedTextV1(_) => None,
        }
    }

    /// Finite contract-enum-selected result-order family, when present.
    #[must_use]
    pub fn order_family(&self) -> Option<&OrderQueryFamilyV1> {
        match &self.plan {
            CompiledNamedQueryPlan::OrderFamilyV1(family) => Some(family),
            _ => None,
        }
    }

    /// Exact result-set plan, when this query uses ADR-0131 execution.
    #[must_use]
    pub fn exact_text_result(&self) -> Option<&CompiledExactTextResultSetV1> {
        match &self.plan {
            CompiledNamedQueryPlan::ExactTextResultV1(exact) => Some(exact),
            CompiledNamedQueryPlan::V1(_)
            | CompiledNamedQueryPlan::OperationalV1(_)
            | CompiledNamedQueryPlan::OrderFamilyV1(_)
            | CompiledNamedQueryPlan::ExactPredicateV1(_)
            | CompiledNamedQueryPlan::NullableExactPredicateV1(_) => None,
            CompiledNamedQueryPlan::TokenizedTextV1(_) => None,
        }
    }

    /// Shared immutable exact result-set plan for derived-provider execution.
    #[doc(hidden)]
    #[must_use]
    pub fn shared_exact_text_result(
        &self,
    ) -> Option<riffdb_types::OwnedCapacitySharedV1<CompiledExactTextResultSetV1>> {
        match &self.plan {
            CompiledNamedQueryPlan::ExactTextResultV1(exact) => Some((exact).clone()),
            CompiledNamedQueryPlan::V1(_)
            | CompiledNamedQueryPlan::OperationalV1(_)
            | CompiledNamedQueryPlan::OrderFamilyV1(_)
            | CompiledNamedQueryPlan::ExactPredicateV1(_)
            | CompiledNamedQueryPlan::NullableExactPredicateV1(_) => None,
            CompiledNamedQueryPlan::TokenizedTextV1(_) => None,
        }
    }

    /// Exact predicate/order family, when this is an ADR-0134 operation.
    #[must_use]
    pub fn exact_predicate_result(&self) -> Option<&CompiledExactPredicateResultSetV1> {
        match &self.plan {
            CompiledNamedQueryPlan::ExactPredicateV1(exact) => Some(exact),
            CompiledNamedQueryPlan::V1(_)
            | CompiledNamedQueryPlan::OperationalV1(_)
            | CompiledNamedQueryPlan::OrderFamilyV1(_)
            | CompiledNamedQueryPlan::ExactTextResultV1(_)
            | CompiledNamedQueryPlan::NullableExactPredicateV1(_) => None,
            CompiledNamedQueryPlan::TokenizedTextV1(_) => None,
        }
    }

    /// Shared immutable ADR-0134 predicate/order family for provider execution.
    #[doc(hidden)]
    #[must_use]
    pub fn shared_exact_predicate_result(
        &self,
    ) -> Option<riffdb_types::OwnedCapacitySharedV1<CompiledExactPredicateResultSetV1>> {
        match &self.plan {
            CompiledNamedQueryPlan::ExactPredicateV1(exact) => Some((exact).clone()),
            CompiledNamedQueryPlan::V1(_)
            | CompiledNamedQueryPlan::OperationalV1(_)
            | CompiledNamedQueryPlan::OrderFamilyV1(_)
            | CompiledNamedQueryPlan::ExactTextResultV1(_)
            | CompiledNamedQueryPlan::NullableExactPredicateV1(_) => None,
            CompiledNamedQueryPlan::TokenizedTextV1(_) => None,
        }
    }

    /// Nullable exact predicate/order family, when this is an ADR-0145 operation.
    #[must_use]
    pub fn nullable_exact_predicate_result(
        &self,
    ) -> Option<&CompiledNullableExactPredicateResultSetV1> {
        match &self.plan {
            CompiledNamedQueryPlan::NullableExactPredicateV1(exact) => Some(exact),
            CompiledNamedQueryPlan::V1(_)
            | CompiledNamedQueryPlan::OperationalV1(_)
            | CompiledNamedQueryPlan::OrderFamilyV1(_)
            | CompiledNamedQueryPlan::ExactTextResultV1(_)
            | CompiledNamedQueryPlan::ExactPredicateV1(_) => None,
            CompiledNamedQueryPlan::TokenizedTextV1(_) => None,
        }
    }

    /// Shared immutable ADR-0145 nullable family for provider execution.
    #[doc(hidden)]
    #[must_use]
    pub fn shared_nullable_exact_predicate_result(
        &self,
    ) -> Option<riffdb_types::OwnedCapacitySharedV1<CompiledNullableExactPredicateResultSetV1>>
    {
        match &self.plan {
            CompiledNamedQueryPlan::NullableExactPredicateV1(exact) => Some((exact).clone()),
            CompiledNamedQueryPlan::V1(_)
            | CompiledNamedQueryPlan::OperationalV1(_)
            | CompiledNamedQueryPlan::OrderFamilyV1(_)
            | CompiledNamedQueryPlan::ExactTextResultV1(_)
            | CompiledNamedQueryPlan::ExactPredicateV1(_) => None,
            CompiledNamedQueryPlan::TokenizedTextV1(_) => None,
        }
    }

    /// Shared selected member for exact compiler-ordered presence flags.
    #[must_use]
    pub fn select_program(
        &self,
        presence: &[bool],
    ) -> Option<riffdb_types::OwnedCapacitySharedV1<QueryAccessProgramV1>> {
        match &self.plan {
            CompiledNamedQueryPlan::V1(program) if presence.is_empty() => Some((program).clone()),
            CompiledNamedQueryPlan::V1(_) => None,
            CompiledNamedQueryPlan::OperationalV1(family) => family
                .select(presence)
                .map(riffdb_query_ir::OperationalPlanMemberV1::shared_program),
            CompiledNamedQueryPlan::OrderFamilyV1(_) => None,
            CompiledNamedQueryPlan::ExactTextResultV1(_) => None,
            CompiledNamedQueryPlan::ExactPredicateV1(_) => None,
            CompiledNamedQueryPlan::NullableExactPredicateV1(_) => None,
            CompiledNamedQueryPlan::TokenizedTextV1(_) => None,
        }
    }

    /// Compiler-sealed tokenized-text operation, when present.
    #[must_use]
    pub fn tokenized_text_result(&self) -> Option<&CompiledTokenizedTextResultSetV1> {
        match &self.plan {
            CompiledNamedQueryPlan::TokenizedTextV1(tokenized) => Some(tokenized),
            CompiledNamedQueryPlan::V1(_)
            | CompiledNamedQueryPlan::OperationalV1(_)
            | CompiledNamedQueryPlan::OrderFamilyV1(_)
            | CompiledNamedQueryPlan::ExactTextResultV1(_)
            | CompiledNamedQueryPlan::ExactPredicateV1(_)
            | CompiledNamedQueryPlan::NullableExactPredicateV1(_) => None,
        }
    }

    /// Shared immutable tokenized-text plan for derived-provider execution.
    #[doc(hidden)]
    #[must_use]
    pub fn shared_tokenized_text_result(
        &self,
    ) -> Option<riffdb_types::OwnedCapacitySharedV1<CompiledTokenizedTextResultSetV1>> {
        match &self.plan {
            CompiledNamedQueryPlan::TokenizedTextV1(tokenized) => Some((tokenized).clone()),
            CompiledNamedQueryPlan::V1(_)
            | CompiledNamedQueryPlan::OperationalV1(_)
            | CompiledNamedQueryPlan::OrderFamilyV1(_)
            | CompiledNamedQueryPlan::ExactTextResultV1(_)
            | CompiledNamedQueryPlan::ExactPredicateV1(_)
            | CompiledNamedQueryPlan::NullableExactPredicateV1(_) => None,
        }
    }

    /// Bounded name-only explanation of the program or complete family.
    #[must_use]
    pub fn explain_lines(&self) -> Vec<String> {
        query_explain_lines(self)
    }
}

impl fmt::Debug for CompiledNamedQuery {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CompiledNamedQuery")
            .field("name", &self.name)
            .field("source", &"[REDACTED]")
            .field("source_hash", &self.source_hash)
            .field("plan_hash", &self.plan.identity())
            .finish()
    }
}

/// Exact immutable query module.
#[derive(Clone, Eq, PartialEq)]
pub struct QueryModule {
    name: QueryModuleName,
    version: QueryModuleVersion,
    contract_lineage: ContractLineage,
    contract_version: ContractVersion,
    contract_hash: ContractBundleHash,
    contract_compiler: String,
    queries: Vec<CompiledNamedQuery>,
    canonical_bytes: Vec<u8>,
    identity: QueryModuleHash,
}

/// Extracts the declared `query <Name>` identifier from a RiffQL source document.
pub fn extract_declared_query_name(source: &str) -> Result<String, QueryModuleError> {
    let document = parse_query(source).map_err(|diagnostics| {
        QueryModuleError {
            kind: QueryModuleErrorKind::InvalidQuery,
            query_name: None,
            diagnostics: Some(QueryCompilationDiagnostics::Syntax(diagnostics)),
            source_snapshot: None,
        }
        .with_source(source)
    })?;
    let name = document
        .name
        .as_ref()
        .map(|name| name.value.as_str())
        .filter(|name| valid_name(name))
        .ok_or_else(|| QueryModuleError::new(QueryModuleErrorKind::InvalidQuery))?;
    Ok(name.to_owned())
}

impl QueryModule {
    /// Parses, resolves, type checks, plans, and canonically encodes one module.
    pub fn compile(
        candidate: QueryModuleCandidate,
        contract: &ContractBundle,
    ) -> Result<Self, QueryModuleError> {
        let catalog = SymbolicCatalog::from_bundle(contract)
            .map_err(|_| QueryModuleError::new(QueryModuleErrorKind::InvalidContract))?;
        Self::compile_with_catalog(candidate, contract, &catalog, true)
    }

    /// Compiles against a complete ordered contract lineage for presence proofs.
    pub fn compile_with_lineage(
        candidate: QueryModuleCandidate,
        contracts: &[ContractBundle],
    ) -> Result<Self, QueryModuleError> {
        let contract = contracts
            .last()
            .ok_or_else(|| QueryModuleError::new(QueryModuleErrorKind::InvalidContract))?;
        let catalog = SymbolicCatalog::from_lineage(contracts)
            .map_err(|_| QueryModuleError::new(QueryModuleErrorKind::InvalidContract))?;
        Self::compile_with_catalog(candidate, contract, &catalog, true)
    }

    fn compile_with_catalog(
        candidate: QueryModuleCandidate,
        contract: &ContractBundle,
        catalog: &SymbolicCatalog,
        enforce_mcp_tool_name_lint: bool,
    ) -> Result<Self, QueryModuleError> {
        let module_snake = generation::snake(candidate.name.as_str());
        if enforce_mcp_tool_name_lint
            && (module_snake.is_empty()
                || !module_snake.as_bytes()[0].is_ascii_lowercase()
                || module_snake == "riffdb"
                || module_snake.starts_with("riffdb_"))
        {
            return Err(QueryModuleError::new(QueryModuleErrorKind::InvalidName));
        }
        let mut mcp_tool_names = BTreeSet::new();
        let mut queries = Vec::with_capacity(candidate.queries.len());
        for submitted in candidate.queries {
            if enforce_mcp_tool_name_lint {
                let query_snake = generation::snake(submitted.name.as_str());
                let tool_name = format!("{module_snake}_{query_snake}");
                if query_snake.is_empty()
                    || tool_name.len() > 128
                    || tool_name.starts_with("riffdb_")
                {
                    return Err(QueryModuleError::named(
                        QueryModuleErrorKind::InvalidName,
                        submitted.name,
                    ));
                }
                if !mcp_tool_names.insert(tool_name) {
                    return Err(QueryModuleError::named(
                        QueryModuleErrorKind::DuplicateQuery,
                        submitted.name,
                    ));
                }
            }
            let document = parse_query(&submitted.source).map_err(|diagnostics| {
                QueryModuleError::query(
                    submitted.name.clone(),
                    QueryCompilationDiagnostics::Syntax(diagnostics),
                )
                .with_source(&submitted.source)
            })?;
            if document.name.as_ref().map(|name| name.value.as_str())
                != Some(submitted.name.as_str())
            {
                return Err(QueryModuleError::new(
                    QueryModuleErrorKind::QueryNameMismatch,
                ));
            }
            let canonical_source = format_query(&document);
            let _source_checked_plan =
                compile_document_plan(&document, catalog).map_err(|diagnostics| {
                    QueryModuleError::query(
                        submitted.name.clone(),
                        QueryCompilationDiagnostics::Planner(diagnostics),
                    )
                    .with_source(&submitted.source)
                })?;
            // The canonical text is compiler output, not the author's source.
            // The author's source already parsed and planned above, so a
            // failure here is a compiler defect: it is refused as one, without
            // diagnostics whose spans would point into text the author never
            // wrote. Reformatting the canonical document must also reproduce
            // the canonical text exactly.
            let canonical_document = parse_query(&canonical_source)
                .ok()
                .filter(|canonical| format_query(canonical) == canonical_source)
                .ok_or_else(|| {
                    QueryModuleError::named(
                        QueryModuleErrorKind::CanonicalFormMismatch,
                        submitted.name.clone(),
                    )
                })?;
            let plan = compile_document_plan(&canonical_document, catalog).map_err(|_| {
                QueryModuleError::named(
                    QueryModuleErrorKind::CanonicalFormMismatch,
                    submitted.name.clone(),
                )
            })?;
            if !cursor_routes_match_plan(&plan) {
                return Err(QueryModuleError::named(
                    QueryModuleErrorKind::InvalidQuery,
                    submitted.name,
                ));
            }
            queries.push(CompiledNamedQuery {
                name: submitted.name,
                source_hash: hash_query_source(canonical_source.as_bytes()),
                canonical_source,
                document: Arc::new(canonical_document),
                plan,
            });
        }
        let canonical_bytes =
            encode_module(&candidate.name, candidate.version, contract, &queries)?;
        let identity = hash_query_module(&canonical_bytes);
        Ok(Self {
            name: candidate.name,
            version: candidate.version,
            contract_lineage: contract.lineage().clone(),
            contract_version: contract.contract_version(),
            contract_hash: contract.bundle_hash(),
            contract_compiler: contract.compiler_version().to_owned(),
            queries,
            canonical_bytes,
            identity,
        })
    }

    /// Strictly decodes module source, recompiles it against the exact supplied
    /// contract, and byte-compares every persisted semantic field.
    pub fn decode_and_validate(
        bytes: &[u8],
        contract: &ContractBundle,
    ) -> Result<Self, QueryModuleError> {
        if bytes.is_empty() || bytes.len() > MAX_QUERY_MODULE_BYTES {
            return Err(QueryModuleError::new(QueryModuleErrorKind::LimitExceeded));
        }
        let decoded = decode_candidate(bytes)?;
        if decoded.contract_lineage != *contract.lineage()
            || decoded.contract_version != contract.contract_version()
            || decoded.contract_hash != contract.bundle_hash()
            || decoded.contract_compiler != contract.compiler_version()
        {
            return Err(QueryModuleError::new(
                QueryModuleErrorKind::ContractMismatch,
            ));
        }
        let catalog = SymbolicCatalog::from_bundle(contract)
            .map_err(|_| QueryModuleError::new(QueryModuleErrorKind::InvalidContract))?;
        let module = Self::compile_with_catalog(decoded.candidate, contract, &catalog, false)?;
        if module.canonical_bytes != bytes {
            return Err(QueryModuleError::new(
                QueryModuleErrorKind::IdentityMismatch,
            ));
        }
        Ok(module)
    }

    /// Strictly validates a module using the same complete lineage proof as compilation.
    pub fn decode_and_validate_with_lineage(
        bytes: &[u8],
        contracts: &[ContractBundle],
    ) -> Result<Self, QueryModuleError> {
        if bytes.is_empty() || bytes.len() > MAX_QUERY_MODULE_BYTES {
            return Err(QueryModuleError::new(QueryModuleErrorKind::LimitExceeded));
        }
        let contract = contracts
            .last()
            .ok_or_else(|| QueryModuleError::new(QueryModuleErrorKind::InvalidContract))?;
        let decoded = decode_candidate(bytes)?;
        if decoded.contract_lineage != *contract.lineage()
            || decoded.contract_version != contract.contract_version()
            || decoded.contract_hash != contract.bundle_hash()
            || decoded.contract_compiler != contract.compiler_version()
        {
            return Err(QueryModuleError::new(
                QueryModuleErrorKind::ContractMismatch,
            ));
        }
        let catalog = SymbolicCatalog::from_lineage(contracts)
            .map_err(|_| QueryModuleError::new(QueryModuleErrorKind::InvalidContract))?;
        let module = Self::compile_with_catalog(decoded.candidate, contract, &catalog, false)?;
        if module.canonical_bytes != bytes {
            return Err(QueryModuleError::new(
                QueryModuleErrorKind::IdentityMismatch,
            ));
        }
        Ok(module)
    }

    /// Module name.
    #[must_use]
    pub const fn name(&self) -> &QueryModuleName {
        &self.name
    }

    /// Positive module version.
    #[must_use]
    pub const fn version(&self) -> QueryModuleVersion {
        self.version
    }

    /// Exact contract lineage.
    #[must_use]
    pub const fn contract_lineage(&self) -> &ContractLineage {
        &self.contract_lineage
    }

    /// Exact contract version.
    #[must_use]
    pub const fn contract_version(&self) -> ContractVersion {
        self.contract_version
    }

    /// Exact contract bundle hash.
    #[must_use]
    pub const fn contract_hash(&self) -> ContractBundleHash {
        self.contract_hash
    }

    /// Compiler compatibility identity inherited from the exact bundle.
    #[must_use]
    pub fn contract_compiler(&self) -> &str {
        &self.contract_compiler
    }

    /// Named queries in canonical name order.
    #[must_use]
    pub fn queries(&self) -> &[CompiledNamedQuery] {
        &self.queries
    }

    /// Resolves one exact named query.
    #[must_use]
    pub fn query(&self, name: &str) -> Option<&CompiledNamedQuery> {
        self.queries
            .binary_search_by(|query| query.name.as_str().cmp(name))
            .ok()
            .map(|index| &self.queries[index])
    }

    /// Complete canonical bytes covered by the module identity.
    #[must_use]
    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical_bytes
    }

    /// Domain-separated immutable module identity.
    #[must_use]
    pub const fn identity(&self) -> QueryModuleHash {
        self.identity
    }

    /// Canonical module codec selected by its contained plan kinds.
    #[must_use]
    pub fn format_version(&self) -> u32 {
        if self.queries.iter().any(|query| {
            query.plan().representative_program().ir_version()
                == QUERY_IR_VERSION_RELATIONAL_OPERATORS_V1
        }) {
            QUERY_MODULE_FORMAT_VERSION_RELATIONAL_OPERATORS_V1
        } else if self
            .queries
            .iter()
            .any(|query| query.plan().has_partition_set_exact_prefix_ir())
        {
            QUERY_MODULE_FORMAT_VERSION_PARTITION_SET_EXACT_PREFIX_V1
        } else if self
            .queries
            .iter()
            .any(|query| query.plan().has_partition_set_ir())
        {
            QUERY_MODULE_FORMAT_VERSION_PARTITION_SET_V1
        } else if self
            .queries
            .iter()
            .any(|query| query.order_family().is_some())
        {
            QUERY_MODULE_FORMAT_VERSION_ORDER_FAMILY_V1
        } else if self.queries.iter().any(|query| {
            query
                .plan()
                .representative_program()
                .surface()
                .has_bounded_result_pipeline()
        }) {
            QUERY_MODULE_FORMAT_VERSION_BOUNDED_RESULT_PIPELINE_V1
        } else if self
            .queries
            .iter()
            .any(|query| matches!(query.plan(), CompiledNamedQueryPlan::TokenizedTextV1(_)))
        {
            QUERY_MODULE_FORMAT_VERSION_TOKENIZED_TEXT_V1
        } else if self.queries.iter().any(|query| {
            query
                .plan()
                .representative_program()
                .surface()
                .has_bounded_limit()
        }) {
            QUERY_MODULE_FORMAT_VERSION_BOUNDED_LIMIT_V1
        } else if self.queries.iter().any(|query| {
            query
                .operational_family()
                .is_some_and(|family| family.surface().has_exact_aggregate_core())
        }) {
            QUERY_MODULE_FORMAT_VERSION_EXACT_AGGREGATE_V1
        } else if self.queries.iter().any(|query| {
            matches!(
                query.plan(),
                CompiledNamedQueryPlan::NullableExactPredicateV1(_)
            )
        }) {
            QUERY_MODULE_FORMAT_VERSION_NULLABLE_EXACT_ORDER_V1
        } else if self
            .queries
            .iter()
            .any(|query| matches!(query.plan(), CompiledNamedQueryPlan::ExactPredicateV1(_)))
        {
            QUERY_MODULE_FORMAT_VERSION_EXACT_PREDICATE_V1
        } else if self.queries.iter().any(|query| {
            let program = query.plan().representative_program();
            program.projected_source().is_some() || program.projected_table_source().is_some()
        }) {
            QUERY_MODULE_FORMAT_VERSION_PROJECTED_VECTOR_V1
        } else if self
            .queries
            .iter()
            .any(|query| query.plan().has_covered_result_layout())
        {
            QUERY_MODULE_FORMAT_VERSION_COVERED_RESULT_V1
        } else if self.queries.iter().any(|query| {
            query
                .exact_text_result()
                .is_some_and(|exact| exact.filter().is_some())
        }) {
            QUERY_MODULE_FORMAT_VERSION_EXACT_FILTERED_RESULT_SET_V1
        } else if self
            .queries
            .iter()
            .any(|query| query.exact_text_result().is_some())
        {
            QUERY_MODULE_FORMAT_VERSION_EXACT_RESULT_SET_V1
        } else if self
            .queries
            .iter()
            .any(|query| !query.plan().secret_outputs().is_empty())
        {
            QUERY_MODULE_FORMAT_VERSION_SECRET_OUTPUT_V1
        } else if self.queries.iter().any(|query| {
            query
                .operational_family()
                .is_some_and(|family| !family.aggregates().is_empty())
        }) {
            QUERY_MODULE_FORMAT_VERSION_OPERATIONAL_AGGREGATE_V1
        } else if self
            .queries
            .iter()
            .any(|query| query.operational_family().is_some())
        {
            QUERY_MODULE_FORMAT_VERSION_OPERATIONAL_V1
        } else {
            QUERY_MODULE_FORMAT_VERSION_V1
        }
    }
}

impl fmt::Debug for QueryModule {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("QueryModule")
            .field("name", &self.name)
            .field("version", &self.version)
            .field("contract_lineage", &self.contract_lineage)
            .field("contract_version", &self.contract_version)
            .field("contract_hash", &self.contract_hash)
            .field("queries", &self.queries)
            .field("canonical_bytes", &"[REDACTED]")
            .field("identity", &self.identity)
            .finish()
    }
}

/// Stable redaction-safe query-module failure classification.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum QueryModuleErrorKind {
    /// A module or operation name is invalid.
    InvalidName,
    /// A module collection or byte limit was exceeded.
    LimitExceeded,
    /// Query names are repeated.
    DuplicateQuery,
    /// Declared query name and module entry name differ.
    QueryNameMismatch,
    /// Query syntax, resolution, typing, locality, or boundedness failed.
    InvalidQuery,
    /// Exact contract could not supply a symbolic catalog.
    InvalidContract,
    /// Durable bytes are malformed or non-canonical.
    InvalidEncoding,
    /// Persisted exact contract identity does not match.
    ContractMismatch,
    /// Recompilation does not reproduce the persisted semantic bytes.
    IdentityMismatch,
    /// A codec or semantic version is unsupported.
    UnsupportedVersion,
    /// The canonical form of a query that compiled does not reparse, replan,
    /// or reformat to itself. This is a compiler defect, never a source error.
    CanonicalFormMismatch,
}

/// Detailed value-free source diagnostics retained for an invalid named query.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryCompilationDiagnostics {
    /// RiffQL syntax diagnostics.
    Syntax(ParseDiagnostics),
    /// RiffQL resolution, type, locality, cardinality, or plan diagnostics.
    Planner(riffdb_query_compiler::PlannerDiagnostics),
}

/// Redaction-safe query-module failure.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryModuleError {
    kind: QueryModuleErrorKind,
    query_name: Option<String>,
    diagnostics: Option<QueryCompilationDiagnostics>,
    source_snapshot: Option<Arc<riffdb_contract_syntax::source_snapshot::SourceSnapshotMap>>,
}

impl QueryModuleError {
    const fn new(kind: QueryModuleErrorKind) -> Self {
        Self {
            kind,
            query_name: None,
            diagnostics: None,
            source_snapshot: None,
        }
    }

    fn query(name: String, diagnostics: QueryCompilationDiagnostics) -> Self {
        Self {
            kind: QueryModuleErrorKind::InvalidQuery,
            query_name: Some(name),
            diagnostics: Some(diagnostics),
            source_snapshot: None,
        }
    }

    fn named(kind: QueryModuleErrorKind, name: String) -> Self {
        Self {
            kind,
            query_name: Some(name),
            diagnostics: None,
            source_snapshot: None,
        }
    }

    fn with_source(mut self, source: &str) -> Self {
        self.source_snapshot =
            riffdb_contract_syntax::source_snapshot::SourceSnapshotMap::new(source)
                .ok()
                .map(Arc::new);
        self
    }

    /// Numeric locations from the exact original source checked by the compiler.
    #[must_use]
    pub fn source_snapshot(
        &self,
    ) -> Option<&riffdb_contract_syntax::source_snapshot::SourceSnapshotMap> {
        self.source_snapshot.as_deref()
    }

    /// Stable failure classification.
    #[must_use]
    pub const fn kind(&self) -> QueryModuleErrorKind {
        self.kind
    }

    /// Named query whose source failed, when applicable.
    #[must_use]
    pub fn query_name(&self) -> Option<&str> {
        self.query_name.as_deref()
    }

    /// Preserved value-free syntax or planner diagnostics, when applicable.
    #[must_use]
    pub const fn diagnostics(&self) -> Option<&QueryCompilationDiagnostics> {
        self.diagnostics.as_ref()
    }
}

impl fmt::Display for QueryModuleError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self.kind {
            QueryModuleErrorKind::InvalidName => "query module name is invalid",
            QueryModuleErrorKind::LimitExceeded => "query module limit exceeded",
            QueryModuleErrorKind::DuplicateQuery => "query module repeats a query name",
            QueryModuleErrorKind::QueryNameMismatch => "query declaration name does not match",
            QueryModuleErrorKind::InvalidQuery => "query module contains an invalid query",
            QueryModuleErrorKind::InvalidContract => "query module contract is invalid",
            QueryModuleErrorKind::InvalidEncoding => "query module encoding is invalid",
            QueryModuleErrorKind::ContractMismatch => "query module contract identity differs",
            QueryModuleErrorKind::IdentityMismatch => "query module identity does not reproduce",
            QueryModuleErrorKind::UnsupportedVersion => "query module version is unsupported",
            QueryModuleErrorKind::CanonicalFormMismatch => {
                "query canonical form does not reproduce the query"
            }
        })
    }
}

impl std::error::Error for QueryModuleError {}

fn valid_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_IDENTIFIER_BYTES
        && value.is_ascii()
        && value.bytes().enumerate().all(|(index, byte)| {
            byte == b'_' || byte.is_ascii_alphanumeric() && (index > 0 || !byte.is_ascii_digit())
        })
}

fn compile_document_plan(
    document: &Document,
    catalog: &SymbolicCatalog,
) -> Result<CompiledNamedQueryPlan, riffdb_query_compiler::PlannerDiagnostics> {
    let query_shape_version = riffdb_riffql_syntax::document_query_shape_language_version(document);
    if query_shape_version == RIFFQL_LANGUAGE_VERSION_TOKENIZED_TEXT_V1 {
        let compiled = compile_tokenized_text_query_v1(document, catalog)?;
        let operation = document
            .name
            .as_ref()
            .and_then(|name| QueryOperationName::new(name.value.as_str()).ok())
            .ok_or_else(|| {
                exact_text_artifact_invariant(
                    document
                        .name
                        .as_ref()
                        .map_or(riffdb_riffql_syntax::Span { start: 0, end: 0 }, |name| {
                            name.span
                        }),
                )
            })?;
        CompiledTokenizedTextResultSetV1::new(operation, compiled)
            .map(|tokenized| {
                CompiledNamedQueryPlan::TokenizedTextV1(riffdb_types::OwnedCapacitySharedV1::new(
                    tokenized,
                ))
            })
            .map_err(|_| {
                exact_text_artifact_invariant(
                    document
                        .name
                        .as_ref()
                        .map_or(riffdb_riffql_syntax::Span { start: 0, end: 0 }, |name| {
                            name.span
                        }),
                )
            })
    } else if query_shape_version == RIFFQL_LANGUAGE_VERSION_NULLABLE_EXACT_ORDER_V1 {
        let compiled = compile_nullable_exact_predicate_query_v1(document, catalog)?;
        let name = document
            .name
            .as_ref()
            .and_then(|name| QueryOperationName::new(name.value.as_str()).ok())
            .ok_or_else(|| {
                exact_predicate_artifact_invariant(
                    document
                        .name
                        .as_ref()
                        .map_or(riffdb_riffql_syntax::Span { start: 0, end: 0 }, |name| {
                            name.span
                        }),
                )
            })?;
        CompiledNullableExactPredicateResultSetV1::new(name, compiled)
            .map(|exact| {
                CompiledNamedQueryPlan::NullableExactPredicateV1(
                    riffdb_types::OwnedCapacitySharedV1::new(exact),
                )
            })
            .map_err(|_| {
                exact_predicate_artifact_invariant(
                    document
                        .name
                        .as_ref()
                        .map_or(riffdb_riffql_syntax::Span { start: 0, end: 0 }, |name| {
                            name.span
                        }),
                )
            })
    } else if query_shape_version == RIFFQL_LANGUAGE_VERSION_EXACT_PREDICATE_V1 {
        let compiled = compile_exact_predicate_query_v1(document, catalog)?;
        let name = document
            .name
            .as_ref()
            .and_then(|name| QueryOperationName::new(name.value.as_str()).ok())
            .ok_or_else(|| {
                exact_predicate_artifact_invariant(
                    document
                        .name
                        .as_ref()
                        .map_or(riffdb_riffql_syntax::Span { start: 0, end: 0 }, |name| {
                            name.span
                        }),
                )
            })?;
        CompiledExactPredicateResultSetV1::new(name, compiled)
            .map(|exact| {
                CompiledNamedQueryPlan::ExactPredicateV1(riffdb_types::OwnedCapacitySharedV1::new(
                    exact,
                ))
            })
            .map_err(|_| {
                exact_predicate_artifact_invariant(
                    document
                        .name
                        .as_ref()
                        .map_or(riffdb_riffql_syntax::Span { start: 0, end: 0 }, |name| {
                            name.span
                        }),
                )
            })
    } else if query_shape_version == RIFFQL_LANGUAGE_VERSION_EXACT_RESULT_SET_V1 {
        let compiled = compile_exact_text_query_v1(document, catalog)?;
        let name = document
            .name
            .as_ref()
            .and_then(|name| QueryOperationName::new(name.value.as_str()).ok())
            .ok_or_else(|| {
                exact_text_artifact_invariant(
                    document
                        .name
                        .as_ref()
                        .map_or(riffdb_riffql_syntax::Span { start: 0, end: 0 }, |name| {
                            name.span
                        }),
                )
            })?;
        let binding = ExactTextResultSetBindingV1::new(name, compiled.family, compiled.plan)
            .map_err(|_| {
                exact_text_artifact_invariant(
                    document
                        .name
                        .as_ref()
                        .map_or(riffdb_riffql_syntax::Span { start: 0, end: 0 }, |name| {
                            name.span
                        }),
                )
            })?;
        let filter = compiled
            .filter
            .map(|filter| {
                ExactTextFilterBindingV1::new(
                    filter.internal_field(),
                    filter.parameter().to_owned(),
                )
            })
            .transpose()
            .map_err(|_| {
                exact_text_artifact_invariant(
                    document
                        .name
                        .as_ref()
                        .map_or(riffdb_riffql_syntax::Span { start: 0, end: 0 }, |name| {
                            name.span
                        }),
                )
            })?;
        let exact = CompiledExactTextResultSetV1::new(
            binding,
            compiled.metadata,
            compiled.operator,
            compiled.order,
            compiled.needle_parameter,
            compiled.limit_parameter,
            compiled.offset_parameter,
            filter,
        )
        .map_err(|_| {
            exact_text_artifact_invariant(
                document
                    .name
                    .as_ref()
                    .map_or(riffdb_riffql_syntax::Span { start: 0, end: 0 }, |name| {
                        name.span
                    }),
            )
        })?;
        Ok(CompiledNamedQueryPlan::ExactTextResultV1(
            riffdb_types::OwnedCapacitySharedV1::new(exact),
        ))
    } else if query_shape_version == RIFFQL_LANGUAGE_VERSION_ORDER_FAMILY_V1 {
        compile_order_query_family(document, catalog)
            .map(|family| CompiledNamedQueryPlan::OrderFamilyV1(Arc::new(family)))
    } else if query_shape_version == RIFFQL_LANGUAGE_VERSION {
        compile_query(document, catalog).map(|program| {
            CompiledNamedQueryPlan::V1(riffdb_types::OwnedCapacitySharedV1::new(program))
        })
    } else {
        compile_operational_query_family(document, catalog).map(|family| {
            CompiledNamedQueryPlan::OperationalV1(riffdb_types::OwnedCapacitySharedV1::new(family))
        })
    }
}

fn query_source_map(query: &CompiledNamedQuery) -> &QuerySourceMap {
    match query.plan() {
        CompiledNamedQueryPlan::V1(program) => program.surface().source_map(),
        CompiledNamedQueryPlan::OperationalV1(family) => family.surface().source_map(),
        CompiledNamedQueryPlan::OrderFamilyV1(family) => family.surface().source_map(),
        CompiledNamedQueryPlan::ExactTextResultV1(exact) => exact.source_map(),
        CompiledNamedQueryPlan::ExactPredicateV1(exact) => exact.source_map(),
        CompiledNamedQueryPlan::NullableExactPredicateV1(exact) => exact.source_map(),
        CompiledNamedQueryPlan::TokenizedTextV1(tokenized) => tokenized.source_map(),
    }
}

fn query_explain_lines(query: &CompiledNamedQuery) -> Vec<String> {
    let mut lines = match query.plan() {
        CompiledNamedQueryPlan::V1(program) => program.explain().lines().to_vec(),
        CompiledNamedQueryPlan::OperationalV1(family) => {
            let mut lines = vec![
                format!(
                    "operational.presence_parameters={}",
                    family.presence_parameters().join(",")
                ),
                format!("operational.members={}", family.members().len()),
            ];
            for aggregate in family.aggregates() {
                lines.push(format!(
                    "operational.aggregate.{}.source={}",
                    aggregate.name(),
                    aggregate.source_binding()
                ));
                lines.push(format!(
                    "operational.aggregate.{}.maximum_groups={}",
                    aggregate.name(),
                    match aggregate.maximum_groups() {
                        riffdb_query_ir::PageBound::Literal(value) => value.to_string(),
                        riffdb_query_ir::PageBound::Parameter(name) => format!("${name}"),
                        riffdb_query_ir::PageBound::BoundedParameter { name, maximum } => {
                            format!("${name}<={maximum}")
                        }
                    }
                ));
                for measure in aggregate.measures() {
                    lines.push(format!(
                        "operational.aggregate.{}.measure.{}={}",
                        aggregate.name(),
                        measure.alias(),
                        measure
                            .function()
                            .semantic_identity()
                            .descriptor()
                            .source_spelling()
                    ));
                }
            }
            for member in family.members() {
                for line in member.program().explain().lines() {
                    lines.push(format!(
                        "operational.member.{}.{}",
                        member.presence_mask(),
                        line
                    ));
                }
            }
            lines
        }
        CompiledNamedQueryPlan::OrderFamilyV1(family) => {
            let mut lines = vec![
                format!("order_family.selector=${}", family.selector_parameter()),
                format!("order_family.members={}", family.members().len()),
            ];
            if !family.presence_parameters().is_empty() {
                lines.push(format!(
                    "order_family.presence_parameters={}",
                    family.presence_parameters().join(",")
                ));
            }
            for member in family
                .members()
                .iter()
                .filter(|member| member.presence_mask() == 0)
            {
                lines.push(format!(
                    "order_family.variant.{}=compiled",
                    member.variant_name()
                ));
            }
            lines
        }
        CompiledNamedQueryPlan::ExactTextResultV1(exact) => vec![
            format!("exact_text.operator={:?}", exact.operator()),
            format!("exact_text.order={:?}", exact.order()),
            format!("exact_text.needle_parameter=${}", exact.needle_parameter()),
            format!("exact_text.limit_parameter=${}", exact.limit_parameter()),
            format!("exact_text.offset_parameter=${}", exact.offset_parameter()),
            "exact_text.measure=exact_count".to_owned(),
        ],
        CompiledNamedQueryPlan::ExactPredicateV1(exact) => vec![
            format!(
                "exact_predicate.members={}",
                exact.program().members().len()
            ),
            format!(
                "exact_predicate.presence_parameters={}",
                exact.presence_parameters().join(",")
            ),
            format!(
                "exact_predicate.value_parameters={}",
                exact.value_parameters().join(",")
            ),
            format!(
                "exact_predicate.limit_parameter=${}",
                exact.limit_parameter()
            ),
            format!(
                "exact_predicate.offset_parameter=${}",
                exact.offset_parameter()
            ),
            "exact_predicate.measure=exact_count".to_owned(),
            "exact_predicate.provider=compiler_required".to_owned(),
        ],
        CompiledNamedQueryPlan::NullableExactPredicateV1(exact) => vec![
            format!(
                "nullable_exact_predicate.members={}",
                exact.program().members().len()
            ),
            format!(
                "nullable_exact_predicate.presence_parameters={}",
                exact.presence_parameters().join(",")
            ),
            format!(
                "nullable_exact_predicate.value_parameters={}",
                exact.value_parameters().join(",")
            ),
            format!(
                "nullable_exact_predicate.limit_parameter=${}",
                exact.limit_parameter()
            ),
            format!(
                "nullable_exact_predicate.offset_parameter=${}",
                exact.offset_parameter()
            ),
            "nullable_exact_predicate.measure=exact_count".to_owned(),
            "nullable_exact_predicate.provider=compiler_required".to_owned(),
        ],
        CompiledNamedQueryPlan::TokenizedTextV1(tokenized) => vec![
            format!(
                "tokenized_text.index={}",
                tokenized.tokenized_plan().index().get()
            ),
            format!(
                "tokenized_text.analyzer={}",
                tokenized.tokenized_plan().analyzer().as_str()
            ),
            format!(
                "tokenized_text.match={:?}",
                tokenized.tokenized_plan().kind()
            ),
            format!(
                "tokenized_text.query_parameter=${}",
                tokenized.query_parameter()
            ),
            format!(
                "tokenized_text.max_terms={}",
                tokenized.tokenized_plan().max_terms()
            ),
            format!(
                "tokenized_text.max_candidates={}",
                tokenized.tokenized_plan().max_candidates()
            ),
            format!(
                "tokenized_text.max_results={}",
                tokenized.tokenized_plan().max_results()
            ),
            "tokenized_text.provider=compiler_required".to_owned(),
        ],
    };
    lines.extend(query.plan().secret_outputs().iter().map(|requirement| {
        format!(
            "secret_output.{}={}.{}",
            requirement.result_path().join("."),
            requirement.entity(),
            requirement.field()
        )
    }));
    lines
}

/// Summarizes index coverage (`covered=true|false`, `point_reads`, `scanned_index_rows`)
/// from compiled query explain lines without altering canonical module encoding.
#[must_use]
pub fn explain_coverage_summary(plan_lines: &[String]) -> Option<(bool, u64, u64, String)> {
    let mut saw_cost = false;
    let mut max_scans = 0_u64;
    let mut max_points = 0_u64;
    for line in plan_lines {
        let trimmed = line.trim_start();
        let cost_tail = trimmed
            .strip_prefix("cost ")
            .or_else(|| trimmed.split_once(".cost ").map(|(_, tail)| tail));
        let Some(cost_tail) = cost_tail else {
            continue;
        };
        let mut scans = None;
        let mut points = None;
        for token in cost_tail.split_whitespace() {
            if let Some(value) = token.strip_prefix("scans=") {
                scans = value.parse::<u64>().ok();
            } else if let Some(value) = token.strip_prefix("points=") {
                points = value.parse::<u64>().ok();
            }
        }
        if let (Some(scans), Some(points)) = (scans, points) {
            saw_cost = true;
            max_scans = max_scans.max(scans);
            max_points = max_points.max(points);
        }
    }
    if !saw_cost {
        return None;
    }
    let covered = max_scans > 0 && max_points == 0;
    let summary = format!(
        "  index_coverage: covered={covered} point_reads={max_points} scanned_index_rows={max_scans}"
    );
    Some((covered, max_points, max_scans, summary))
}

fn encode_module(
    name: &QueryModuleName,
    version: QueryModuleVersion,
    contract: &ContractBundle,
    queries: &[CompiledNamedQuery],
) -> Result<Vec<u8>, QueryModuleError> {
    let tokenized_text = queries
        .iter()
        .any(|query| matches!(query.plan(), CompiledNamedQueryPlan::TokenizedTextV1(_)));
    let order_family = queries.iter().any(|query| query.order_family().is_some());
    let nullable_exact_order = queries.iter().any(|query| {
        matches!(
            query.plan(),
            CompiledNamedQueryPlan::NullableExactPredicateV1(_)
        )
    });
    let exact_predicate = queries
        .iter()
        .any(|query| matches!(query.plan(), CompiledNamedQueryPlan::ExactPredicateV1(_)));
    let operational = queries
        .iter()
        .any(|query| matches!(query.plan(), CompiledNamedQueryPlan::OperationalV1(_)));
    let exact_result = queries
        .iter()
        .any(|query| matches!(query.plan(), CompiledNamedQueryPlan::ExactTextResultV1(_)));
    let exact_filtered_result = queries.iter().any(|query| {
        query
            .exact_text_result()
            .is_some_and(|exact| exact.filter().is_some())
    });
    let operational_aggregate = queries.iter().any(|query| {
        query
            .operational_family()
            .is_some_and(|family| !family.aggregates().is_empty())
    });
    let exact_aggregate = queries.iter().any(|query| {
        query
            .operational_family()
            .is_some_and(|family| family.surface().has_exact_aggregate_core())
    });
    let secret_output = queries
        .iter()
        .any(|query| !query.plan().secret_outputs().is_empty());
    let covered_result = queries
        .iter()
        .any(|query| query.plan().has_covered_result_layout());
    let projected_vector = queries.iter().any(|query| {
        let program = query.plan().representative_program();
        program.projected_source().is_some() || program.projected_table_source().is_some()
    });
    let bounded_limit = queries.iter().any(|query| {
        query
            .plan()
            .representative_program()
            .surface()
            .has_bounded_limit()
    });
    let extended_bounded_limit = queries.iter().any(|query| {
        query
            .plan()
            .representative_program()
            .surface()
            .has_bounded_result_pipeline()
    });
    let partition_set = queries
        .iter()
        .any(|query| query.plan().has_partition_set_ir());
    let partition_set_exact_prefix = queries
        .iter()
        .any(|query| query.plan().has_partition_set_exact_prefix_ir());
    let relational_operators = queries.iter().any(|query| {
        query.plan().representative_program().ir_version()
            == QUERY_IR_VERSION_RELATIONAL_OPERATORS_V1
    });
    let format_version = if relational_operators {
        QUERY_MODULE_FORMAT_VERSION_RELATIONAL_OPERATORS_V1
    } else if partition_set_exact_prefix {
        QUERY_MODULE_FORMAT_VERSION_PARTITION_SET_EXACT_PREFIX_V1
    } else if partition_set {
        QUERY_MODULE_FORMAT_VERSION_PARTITION_SET_V1
    } else if order_family {
        QUERY_MODULE_FORMAT_VERSION_ORDER_FAMILY_V1
    } else if extended_bounded_limit {
        QUERY_MODULE_FORMAT_VERSION_BOUNDED_RESULT_PIPELINE_V1
    } else if tokenized_text {
        QUERY_MODULE_FORMAT_VERSION_TOKENIZED_TEXT_V1
    } else if bounded_limit {
        QUERY_MODULE_FORMAT_VERSION_BOUNDED_LIMIT_V1
    } else if exact_aggregate {
        QUERY_MODULE_FORMAT_VERSION_EXACT_AGGREGATE_V1
    } else if nullable_exact_order {
        QUERY_MODULE_FORMAT_VERSION_NULLABLE_EXACT_ORDER_V1
    } else if exact_predicate {
        QUERY_MODULE_FORMAT_VERSION_EXACT_PREDICATE_V1
    } else if projected_vector {
        QUERY_MODULE_FORMAT_VERSION_PROJECTED_VECTOR_V1
    } else if covered_result {
        QUERY_MODULE_FORMAT_VERSION_COVERED_RESULT_V1
    } else if exact_filtered_result {
        QUERY_MODULE_FORMAT_VERSION_EXACT_FILTERED_RESULT_SET_V1
    } else if exact_result {
        QUERY_MODULE_FORMAT_VERSION_EXACT_RESULT_SET_V1
    } else if secret_output {
        QUERY_MODULE_FORMAT_VERSION_SECRET_OUTPUT_V1
    } else if operational_aggregate {
        QUERY_MODULE_FORMAT_VERSION_OPERATIONAL_AGGREGATE_V1
    } else if operational {
        QUERY_MODULE_FORMAT_VERSION_OPERATIONAL_V1
    } else {
        QUERY_MODULE_FORMAT_VERSION_V1
    };
    let mut output = Vec::new();
    output.extend_from_slice(MODULE_MAGIC);
    output.extend_from_slice(&format_version.to_be_bytes());
    write_text(&mut output, name.as_str())?;
    output.extend_from_slice(&version.get().to_be_bytes());
    write_text(&mut output, contract.lineage().as_str())?;
    output.extend_from_slice(&contract.contract_version().get().to_be_bytes());
    output.extend_from_slice(contract.bundle_hash().as_bytes());
    output.extend_from_slice(
        &if relational_operators {
            RIFFQL_LANGUAGE_VERSION_RELATIONAL_OPERATORS_V1
        } else if partition_set {
            RIFFQL_LANGUAGE_VERSION_PARTITION_SET_V1
        } else if order_family {
            RIFFQL_LANGUAGE_VERSION_ORDER_FAMILY_V1
        } else if extended_bounded_limit {
            RIFFQL_LANGUAGE_VERSION_BOUNDED_RESULT_PIPELINE_V1
        } else if tokenized_text {
            RIFFQL_LANGUAGE_VERSION_TOKENIZED_TEXT_V1
        } else if bounded_limit {
            RIFFQL_LANGUAGE_VERSION_BOUNDED_LIMIT_V1
        } else if exact_aggregate {
            RIFFQL_LANGUAGE_VERSION_EXACT_AGGREGATE_V1
        } else if nullable_exact_order {
            RIFFQL_LANGUAGE_VERSION_NULLABLE_EXACT_ORDER_V1
        } else if exact_predicate {
            RIFFQL_LANGUAGE_VERSION_EXACT_PREDICATE_V1
        } else if projected_vector {
            RIFFQL_LANGUAGE_VERSION_PROJECTED_VECTOR_V1
        } else if exact_result {
            RIFFQL_LANGUAGE_VERSION_EXACT_RESULT_SET_V1
        } else if secret_output {
            RIFFQL_LANGUAGE_VERSION_SECRET_OUTPUT_V1
        } else if operational {
            RIFFQL_LANGUAGE_VERSION_OPERATIONAL_V1
        } else {
            RIFFQL_LANGUAGE_VERSION
        }
        .to_be_bytes(),
    );
    output.extend_from_slice(
        &if relational_operators {
            QUERY_IR_VERSION_RELATIONAL_OPERATORS_V1
        } else if partition_set_exact_prefix {
            QUERY_IR_VERSION_PARTITION_SET_EXACT_PREFIX_V1
        } else if partition_set {
            QUERY_IR_VERSION_PARTITION_SET_V1
        } else if order_family {
            QUERY_IR_VERSION_ORDER_FAMILY_V1
        } else if extended_bounded_limit {
            QUERY_IR_VERSION_BOUNDED_RESULT_PIPELINE_V1
        } else if tokenized_text {
            QUERY_IR_VERSION_TOKENIZED_TEXT_V1
        } else if bounded_limit {
            QUERY_IR_VERSION_BOUNDED_LIMIT_V1
        } else if exact_aggregate {
            QUERY_IR_VERSION_EXACT_AGGREGATE_V1
        } else if nullable_exact_order {
            QUERY_IR_VERSION_NULLABLE_EXACT_ORDER_V1
        } else if exact_predicate {
            QUERY_IR_VERSION_EXACT_PREDICATE_V1
        } else if projected_vector {
            QUERY_IR_VERSION_PROJECTED_VECTOR_V1
        } else if covered_result {
            QUERY_IR_VERSION_COVERED_RESULT_V1
        } else if exact_filtered_result {
            QUERY_IR_VERSION_EXACT_FILTERED_RESULT_SET_V1
        } else if exact_result {
            QUERY_IR_VERSION_EXACT_RESULT_SET_V1
        } else if secret_output {
            QUERY_IR_VERSION_SECRET_OUTPUT_V1
        } else if operational_aggregate {
            QUERY_IR_VERSION_OPERATIONAL_AGGREGATE_V1
        } else if operational {
            QUERY_IR_VERSION_OPERATIONAL_V1
        } else {
            QUERY_IR_VERSION_V1
        }
        .to_be_bytes(),
    );
    write_text(&mut output, contract.compiler_version())?;
    write_count(&mut output, queries.len())?;
    for query in queries {
        write_text(&mut output, query.name())?;
        write_bytes(&mut output, query.canonical_source().as_bytes())?;
        output.extend_from_slice(query.source_hash().as_bytes());
        if partition_set
            || tokenized_text
            || bounded_limit
            || nullable_exact_order
            || exact_predicate
            || projected_vector
            || covered_result
            || operational
            || secret_output
            || exact_result
        {
            output.push(match query.plan() {
                CompiledNamedQueryPlan::V1(_) => 1,
                CompiledNamedQueryPlan::OperationalV1(_) => 2,
                CompiledNamedQueryPlan::ExactTextResultV1(_) => 3,
                CompiledNamedQueryPlan::ExactPredicateV1(_) => 4,
                CompiledNamedQueryPlan::NullableExactPredicateV1(_) => 5,
                CompiledNamedQueryPlan::TokenizedTextV1(_) => 6,
                CompiledNamedQueryPlan::OrderFamilyV1(_) => 7,
            });
        }
        write_bytes(&mut output, query.plan().canonical_bytes())?;
        output.extend_from_slice(query.plan().identity().as_bytes());
        let explain = query_explain_lines(query);
        write_count(&mut output, explain.len())?;
        for line in &explain {
            write_text(&mut output, line)?;
        }
        let entries = query_source_map(query).entries();
        write_count(&mut output, entries.len())?;
        for entry in entries {
            output.extend_from_slice(&entry.span().start.to_be_bytes());
            output.extend_from_slice(&entry.span().end.to_be_bytes());
            output.push(source_kind_tag(entry.kind()));
            write_count(&mut output, entry.symbolic_path().len())?;
            for component in entry.symbolic_path() {
                write_text(&mut output, component)?;
            }
        }
    }
    if output.len() > MAX_QUERY_MODULE_BYTES {
        return Err(QueryModuleError::new(QueryModuleErrorKind::LimitExceeded));
    }
    Ok(output)
}

struct DecodedCandidate {
    candidate: QueryModuleCandidate,
    contract_lineage: ContractLineage,
    contract_version: ContractVersion,
    contract_hash: ContractBundleHash,
    contract_compiler: String,
}

fn decode_candidate(bytes: &[u8]) -> Result<DecodedCandidate, QueryModuleError> {
    let mut input = Reader::new(bytes);
    input.exact(MODULE_MAGIC)?;
    let format_version = input.u32()?;
    if !matches!(
        format_version,
        QUERY_MODULE_FORMAT_VERSION_V1
            | QUERY_MODULE_FORMAT_VERSION_OPERATIONAL_V1
            | QUERY_MODULE_FORMAT_VERSION_OPERATIONAL_AGGREGATE_V1
            | QUERY_MODULE_FORMAT_VERSION_SECRET_OUTPUT_V1
            | QUERY_MODULE_FORMAT_VERSION_EXACT_RESULT_SET_V1
            | QUERY_MODULE_FORMAT_VERSION_EXACT_FILTERED_RESULT_SET_V1
            | QUERY_MODULE_FORMAT_VERSION_COVERED_RESULT_V1
            | QUERY_MODULE_FORMAT_VERSION_PROJECTED_VECTOR_V1
            | QUERY_MODULE_FORMAT_VERSION_EXACT_PREDICATE_V1
            | QUERY_MODULE_FORMAT_VERSION_NULLABLE_EXACT_ORDER_V1
            | QUERY_MODULE_FORMAT_VERSION_EXACT_AGGREGATE_V1
            | QUERY_MODULE_FORMAT_VERSION_BOUNDED_LIMIT_V1
            | QUERY_MODULE_FORMAT_VERSION_TOKENIZED_TEXT_V1
            | QUERY_MODULE_FORMAT_VERSION_BOUNDED_RESULT_PIPELINE_V1
            | QUERY_MODULE_FORMAT_VERSION_ORDER_FAMILY_V1
            | QUERY_MODULE_FORMAT_VERSION_PARTITION_SET_V1
            | QUERY_MODULE_FORMAT_VERSION_PARTITION_SET_EXACT_PREFIX_V1
            | QUERY_MODULE_FORMAT_VERSION_RELATIONAL_OPERATORS_V1
    ) {
        return Err(QueryModuleError::new(
            QueryModuleErrorKind::UnsupportedVersion,
        ));
    }
    let name = QueryModuleName::new(input.text(MAX_IDENTIFIER_BYTES)?)
        .map_err(|_| QueryModuleError::new(QueryModuleErrorKind::InvalidEncoding))?;
    let version = QueryModuleVersion::new(input.u64()?)
        .ok_or_else(|| QueryModuleError::new(QueryModuleErrorKind::InvalidEncoding))?;
    let contract_lineage = ContractLineage::new(input.text(MAX_IDENTIFIER_BYTES)?)
        .map_err(|_| QueryModuleError::new(QueryModuleErrorKind::InvalidEncoding))?;
    let contract_version = ContractVersion::new(input.u64()?)
        .ok_or_else(|| QueryModuleError::new(QueryModuleErrorKind::InvalidEncoding))?;
    let contract_hash = ContractBundleHash::from_bytes(input.array()?);
    let language_version = input.u32()?;
    let ir_version = input.u32()?;
    let versions_match = match format_version {
        QUERY_MODULE_FORMAT_VERSION_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION && ir_version == QUERY_IR_VERSION_V1
        }
        QUERY_MODULE_FORMAT_VERSION_OPERATIONAL_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION_OPERATIONAL_V1
                && ir_version == QUERY_IR_VERSION_OPERATIONAL_V1
        }
        QUERY_MODULE_FORMAT_VERSION_OPERATIONAL_AGGREGATE_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION_OPERATIONAL_V1
                && ir_version == QUERY_IR_VERSION_OPERATIONAL_AGGREGATE_V1
        }
        QUERY_MODULE_FORMAT_VERSION_SECRET_OUTPUT_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION_SECRET_OUTPUT_V1
                && ir_version == QUERY_IR_VERSION_SECRET_OUTPUT_V1
        }
        QUERY_MODULE_FORMAT_VERSION_EXACT_RESULT_SET_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION_EXACT_RESULT_SET_V1
                && ir_version == QUERY_IR_VERSION_EXACT_RESULT_SET_V1
        }
        QUERY_MODULE_FORMAT_VERSION_EXACT_FILTERED_RESULT_SET_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION_EXACT_RESULT_SET_V1
                && ir_version == QUERY_IR_VERSION_EXACT_FILTERED_RESULT_SET_V1
        }
        QUERY_MODULE_FORMAT_VERSION_COVERED_RESULT_V1 => {
            matches!(
                language_version,
                RIFFQL_LANGUAGE_VERSION
                    | RIFFQL_LANGUAGE_VERSION_OPERATIONAL_V1
                    | RIFFQL_LANGUAGE_VERSION_SECRET_OUTPUT_V1
                    | RIFFQL_LANGUAGE_VERSION_EXACT_RESULT_SET_V1
            ) && ir_version == QUERY_IR_VERSION_COVERED_RESULT_V1
        }
        QUERY_MODULE_FORMAT_VERSION_PROJECTED_VECTOR_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION_PROJECTED_VECTOR_V1
                && ir_version == QUERY_IR_VERSION_PROJECTED_VECTOR_V1
        }
        QUERY_MODULE_FORMAT_VERSION_EXACT_PREDICATE_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION_EXACT_PREDICATE_V1
                && ir_version == QUERY_IR_VERSION_EXACT_PREDICATE_V1
        }
        QUERY_MODULE_FORMAT_VERSION_NULLABLE_EXACT_ORDER_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION_NULLABLE_EXACT_ORDER_V1
                && ir_version == QUERY_IR_VERSION_NULLABLE_EXACT_ORDER_V1
        }
        QUERY_MODULE_FORMAT_VERSION_EXACT_AGGREGATE_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION_EXACT_AGGREGATE_V1
                && ir_version == QUERY_IR_VERSION_EXACT_AGGREGATE_V1
        }
        QUERY_MODULE_FORMAT_VERSION_BOUNDED_LIMIT_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION_BOUNDED_LIMIT_V1
                && ir_version == QUERY_IR_VERSION_BOUNDED_LIMIT_V1
        }
        QUERY_MODULE_FORMAT_VERSION_TOKENIZED_TEXT_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION_TOKENIZED_TEXT_V1
                && ir_version == QUERY_IR_VERSION_TOKENIZED_TEXT_V1
        }
        QUERY_MODULE_FORMAT_VERSION_BOUNDED_RESULT_PIPELINE_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION_BOUNDED_RESULT_PIPELINE_V1
                && ir_version == QUERY_IR_VERSION_BOUNDED_RESULT_PIPELINE_V1
        }
        QUERY_MODULE_FORMAT_VERSION_ORDER_FAMILY_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION_ORDER_FAMILY_V1
                && ir_version == QUERY_IR_VERSION_ORDER_FAMILY_V1
        }
        QUERY_MODULE_FORMAT_VERSION_PARTITION_SET_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION_PARTITION_SET_V1
                && ir_version == QUERY_IR_VERSION_PARTITION_SET_V1
        }
        QUERY_MODULE_FORMAT_VERSION_PARTITION_SET_EXACT_PREFIX_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION_PARTITION_SET_V1
                && ir_version == QUERY_IR_VERSION_PARTITION_SET_EXACT_PREFIX_V1
        }
        QUERY_MODULE_FORMAT_VERSION_RELATIONAL_OPERATORS_V1 => {
            language_version == RIFFQL_LANGUAGE_VERSION_RELATIONAL_OPERATORS_V1
                && ir_version == QUERY_IR_VERSION_RELATIONAL_OPERATORS_V1
        }
        _ => false,
    };
    if !versions_match {
        return Err(QueryModuleError::new(
            QueryModuleErrorKind::UnsupportedVersion,
        ));
    }
    let contract_compiler = input.text(MAX_COMPILER_ID_BYTES)?;
    let query_count = input.count(MAX_MODULE_QUERIES)?;
    if query_count == 0 {
        return Err(QueryModuleError::new(QueryModuleErrorKind::InvalidEncoding));
    }
    let mut queries = Vec::with_capacity(query_count);
    for _ in 0..query_count {
        let query_name = input.text(MAX_IDENTIFIER_BYTES)?;
        let source = input.text(MAX_SOURCE_BYTES)?;
        input.skip(32)?;
        if format_version != QUERY_MODULE_FORMAT_VERSION_V1 {
            let maximum_plan_tag = if matches!(
                format_version,
                QUERY_MODULE_FORMAT_VERSION_TOKENIZED_TEXT_V1
                    | QUERY_MODULE_FORMAT_VERSION_BOUNDED_RESULT_PIPELINE_V1
                    | QUERY_MODULE_FORMAT_VERSION_ORDER_FAMILY_V1
                    | QUERY_MODULE_FORMAT_VERSION_PARTITION_SET_V1
                    | QUERY_MODULE_FORMAT_VERSION_PARTITION_SET_EXACT_PREFIX_V1
                    | QUERY_MODULE_FORMAT_VERSION_RELATIONAL_OPERATORS_V1
            ) {
                if matches!(
                    format_version,
                    QUERY_MODULE_FORMAT_VERSION_ORDER_FAMILY_V1
                        | QUERY_MODULE_FORMAT_VERSION_PARTITION_SET_V1
                        | QUERY_MODULE_FORMAT_VERSION_PARTITION_SET_EXACT_PREFIX_V1
                        | QUERY_MODULE_FORMAT_VERSION_RELATIONAL_OPERATORS_V1
                ) {
                    7
                } else {
                    6
                }
            } else {
                5
            };
            if !matches!(input.u8()?, tag if (1..=maximum_plan_tag).contains(&tag)) {
                return Err(QueryModuleError::new(QueryModuleErrorKind::InvalidEncoding));
            }
        }
        input.bytes(riffdb_query_ir::MAX_QUERY_ARTIFACT_BYTES)?;
        input.skip(32)?;
        for _ in 0..input.count(riffdb_query_ir::MAX_SOURCE_MAP_ENTRIES)? {
            input.text(MAX_SOURCE_BYTES)?;
        }
        for _ in 0..input.count(riffdb_query_ir::MAX_SOURCE_MAP_ENTRIES)? {
            input.u32()?;
            input.u32()?;
            let tag = input.u8()?;
            let maximum_tag = match format_version {
                QUERY_MODULE_FORMAT_VERSION_SECRET_OUTPUT_V1
                | QUERY_MODULE_FORMAT_VERSION_EXACT_RESULT_SET_V1
                | QUERY_MODULE_FORMAT_VERSION_EXACT_FILTERED_RESULT_SET_V1
                | QUERY_MODULE_FORMAT_VERSION_COVERED_RESULT_V1
                | QUERY_MODULE_FORMAT_VERSION_PROJECTED_VECTOR_V1
                | QUERY_MODULE_FORMAT_VERSION_EXACT_PREDICATE_V1
                | QUERY_MODULE_FORMAT_VERSION_NULLABLE_EXACT_ORDER_V1
                | QUERY_MODULE_FORMAT_VERSION_EXACT_AGGREGATE_V1
                | QUERY_MODULE_FORMAT_VERSION_TOKENIZED_TEXT_V1 => 10,
                QUERY_MODULE_FORMAT_VERSION_BOUNDED_RESULT_PIPELINE_V1
                | QUERY_MODULE_FORMAT_VERSION_ORDER_FAMILY_V1
                | QUERY_MODULE_FORMAT_VERSION_PARTITION_SET_V1
                | QUERY_MODULE_FORMAT_VERSION_PARTITION_SET_EXACT_PREFIX_V1
                | QUERY_MODULE_FORMAT_VERSION_RELATIONAL_OPERATORS_V1 => 12,
                QUERY_MODULE_FORMAT_VERSION_BOUNDED_LIMIT_V1 => 10,
                QUERY_MODULE_FORMAT_VERSION_OPERATIONAL_AGGREGATE_V1 => 9,
                _ => 7,
            };
            if !(1..=maximum_tag).contains(&tag) {
                return Err(QueryModuleError::new(QueryModuleErrorKind::InvalidEncoding));
            }
            for _ in 0..input.count(128)? {
                input.text(MAX_IDENTIFIER_BYTES)?;
            }
        }
        queries.push(NamedQuerySource::new(query_name, source)?);
    }
    input.finish()?;
    let candidate = QueryModuleCandidate::new(name, version, queries)?;
    Ok(DecodedCandidate {
        candidate,
        contract_lineage,
        contract_version,
        contract_hash,
        contract_compiler,
    })
}

fn source_kind_tag(kind: SourceSymbolKind) -> u8 {
    match kind {
        SourceSymbolKind::Parameter => 1,
        SourceSymbolKind::Entity => 2,
        SourceSymbolKind::Field => 3,
        SourceSymbolKind::Enum => 4,
        SourceSymbolKind::EnumVariant => 5,
        SourceSymbolKind::Binding => 6,
        SourceSymbolKind::ResultField => 7,
        SourceSymbolKind::Aggregate => 8,
        SourceSymbolKind::AggregateMeasure => 9,
        SourceSymbolKind::SecretOutput => 10,
        SourceSymbolKind::Candidate => 11,
        SourceSymbolKind::CandidateAccess => 12,
    }
}

fn write_count(output: &mut Vec<u8>, value: usize) -> Result<(), QueryModuleError> {
    output.extend_from_slice(
        &u32::try_from(value)
            .map_err(|_| QueryModuleError::new(QueryModuleErrorKind::LimitExceeded))?
            .to_be_bytes(),
    );
    Ok(())
}

fn write_text(output: &mut Vec<u8>, value: &str) -> Result<(), QueryModuleError> {
    write_bytes(output, value.as_bytes())
}

fn write_bytes(output: &mut Vec<u8>, value: &[u8]) -> Result<(), QueryModuleError> {
    write_count(output, value.len())?;
    output.extend_from_slice(value);
    Ok(())
}

struct Reader<'a> {
    input: &'a [u8],
    offset: usize,
}

impl<'a> Reader<'a> {
    const fn new(input: &'a [u8]) -> Self {
        Self { input, offset: 0 }
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8], QueryModuleError> {
        let end = self
            .offset
            .checked_add(length)
            .filter(|end| *end <= self.input.len())
            .ok_or_else(|| QueryModuleError::new(QueryModuleErrorKind::InvalidEncoding))?;
        let value = &self.input[self.offset..end];
        self.offset = end;
        Ok(value)
    }

    fn exact(&mut self, expected: &[u8]) -> Result<(), QueryModuleError> {
        if self.take(expected.len())? == expected {
            Ok(())
        } else {
            Err(QueryModuleError::new(QueryModuleErrorKind::InvalidEncoding))
        }
    }

    fn u8(&mut self) -> Result<u8, QueryModuleError> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, QueryModuleError> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64, QueryModuleError> {
        Ok(u64::from_be_bytes(self.array()?))
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], QueryModuleError> {
        self.take(N)?
            .try_into()
            .map_err(|_| QueryModuleError::new(QueryModuleErrorKind::InvalidEncoding))
    }

    fn count(&mut self, maximum: usize) -> Result<usize, QueryModuleError> {
        let value = usize::try_from(self.u32()?)
            .map_err(|_| QueryModuleError::new(QueryModuleErrorKind::InvalidEncoding))?;
        if value > maximum {
            return Err(QueryModuleError::new(QueryModuleErrorKind::LimitExceeded));
        }
        Ok(value)
    }

    fn bytes(&mut self, maximum: usize) -> Result<&'a [u8], QueryModuleError> {
        let length = self.count(maximum)?;
        self.take(length)
    }

    fn text(&mut self, maximum: usize) -> Result<String, QueryModuleError> {
        let bytes = self.bytes(maximum)?;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| QueryModuleError::new(QueryModuleErrorKind::InvalidEncoding))
    }

    fn skip(&mut self, length: usize) -> Result<(), QueryModuleError> {
        self.take(length).map(|_| ())
    }

    fn finish(self) -> Result<(), QueryModuleError> {
        if self.offset == self.input.len() {
            Ok(())
        } else {
            Err(QueryModuleError::new(QueryModuleErrorKind::InvalidEncoding))
        }
    }
}
pub use application_lock::{
    APPLICATION_LOCK_SCHEMA_V1, APPLICATION_LOCK_SCHEMA_V2, APPLICATION_LOCK_SCHEMA_V3,
    APPLICATION_LOCK_SCHEMA_V4, APPLICATION_LOCK_SCHEMA_V5, APPLICATION_LOCK_SCHEMA_V6,
    APPLICATION_LOCK_SCHEMA_V7, APPLICATION_LOCK_SCHEMA_V8, APPLICATION_LOCK_SCHEMA_V9,
    APPLICATION_ROLE_DEFINITION_FORMAT_V1, APPLICATION_ROLE_DEFINITION_FORMAT_V2,
    APPLICATION_ROLE_DEFINITION_FORMAT_V3, ApplicationLock, ApplicationLockError,
    ApplicationLockErrorKind, ApplicationMigrationLockInput, CONTRACT_BUNDLE_ARTIFACT_PATH,
    EXACT_MANIFEST_ARTIFACT_PATH, GeneratedApplicationArtifact, GeneratedApplicationArtifactKind,
    LockedApplicationMigration, LockedContractLineageAncestor, MAX_APPLICATION_LOCK_BYTES,
    MAX_CONTRACT_LINEAGE_ANCESTRY,
};

#[cfg(test)]
mod owned_capacity_tests;
