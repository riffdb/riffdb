#![expect(
    clippy::expect_used,
    reason = "validated projected-query result sets retain their requested page bound"
)]

//! Columnar projected-query application surface (ADR-0086 / ADR-0087 / CP2b).
//!
//! The trait lives outside the symbolic-query methods of
//! [`crate::ApplicationService`]; it is composed into `ApplicationService` as a
//! separate supertrait so adapters opt in without a generic `fn execute(`.

use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::{Duration, Instant};

use riffdb_columnar::{
    AggregateOp, ColumnPredicate, ColumnarQueryRequest, DefinitionFingerprint, DegradedReason,
    GroupBySpec, OrderSpec, OrgKey, QueryBudget, QueryError, QueryRow, QueryRows, RebuildingReason,
    SortDirection, query_snapshot_with_policy_admission,
};

pub use riffdb_columnar::{
    DegradedReason as ProjectedDegradedReason, RebuildingReason as ProjectedRebuildingReason,
    SortDirection as ProjectedSortDirection,
};
// Non-row engine results ride inside [`ExecuteProjectedQueryResult::Ready`],
// so every adapter that renders one needs these two types. Re-exporting them
// keeps the engine crate out of adapter dependency graphs — riffdb-columnar
// stays a dev-dependency of riffdb-api-grpc — instead of adding a new edge.
pub use riffdb_columnar::{AggregateValue as ProjectedAggregateValue, QueryResult};
use riffdb_errors::{
    ApplicationErrorCode, PublicError, ValidationCode, ValidationIssue, ValidationIssues,
    ValidationPath,
};
use riffdb_policy::{
    ApplicationQueryAccessRequirement, ApplicationQueryTarget,
    MAX_PROJECTED_POLICY_OBSERVATIONS_V1, OperationRequest, OperationTenantScope, PolicyScopedView,
    resolve_query_row_authorities,
};
use riffdb_types::{
    CanonicalValue, CommitToken, EntityKey, FieldId, FreshnessPolicy, FrontierPosition,
    ProjectionFrontier, QueryCostVectorV1, QueryPlanHash, RequestId, ServiceOperationV1,
    hash_query_plan,
};

use crate::columnar_notification::ColumnarWake;
use crate::orchestration::AuditScope;
use crate::query_discovery_operations::{
    ensure_contract_within_serving_window, finish_failure, finish_success,
    prepare_selected_contract,
};
use crate::symbolic_query::SymbolicContractSelector;
use crate::{
    ColumnarLifecycle, ColumnarObservation, ColumnarPortError, InternalDefect, RequestContext,
    RiffDbService, RiffDbServiceInner, ServiceAuditTargetMap, ServiceFailure, ServiceFuture,
    ServiceResult,
};

/// Maximum register/observe cycles for one causal projected-query wait.
const MAX_COLUMNAR_WAIT_OBSERVATIONS: usize = 64;

/// Default hard row bound when the request omits `limit`.
const DEFAULT_PROJECTED_ROW_LIMIT: u16 = 1_024;

/// Default encoded-byte cost estimate per returned field value.
const DEFAULT_BYTES_PER_VALUE: u64 = 64;

/// Application surface for columnar projected queries.
pub trait ProjectedQueryApplication: Send + Sync {
    /// Executes one org-scoped projected query under freshness policy.
    fn execute_projected_query(
        &self,
        context: RequestContext,
        request: ExecuteProjectedQueryRequest,
    ) -> ServiceFuture<'_, ExecuteProjectedQueryResult>;
}

impl ProjectedQueryApplication for RiffDbService {
    fn execute_projected_query(
        &self,
        context: RequestContext,
        request: ExecuteProjectedQueryRequest,
    ) -> ServiceFuture<'_, ExecuteProjectedQueryResult> {
        let inner = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::ExecuteProjectedQuery,
            ingress,
            async move { execute_projected_query(&inner, context, request).await },
        )
    }
}

/// One exact projected-query request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecuteProjectedQueryRequest {
    contract: SymbolicContractSelector,
    projection_name: String,
    body: ProjectedQueryBody,
    freshness: FreshnessPolicy,
    request_id: Option<RequestId>,
}

impl ExecuteProjectedQueryRequest {
    /// Constructs one complete projected-query request.
    #[must_use]
    pub fn new(
        contract: SymbolicContractSelector,
        projection_name: impl Into<String>,
        body: ProjectedQueryBody,
        freshness: FreshnessPolicy,
    ) -> Self {
        Self {
            contract,
            projection_name: projection_name.into(),
            body,
            freshness,
            request_id: None,
        }
    }

    /// Attaches an optional correlating request identity.
    #[must_use]
    pub const fn with_request_id(mut self, request_id: RequestId) -> Self {
        self.request_id = Some(request_id);
        self
    }

    /// Contract selection used for preparation and audit.
    #[must_use]
    pub const fn contract(&self) -> &SymbolicContractSelector {
        &self.contract
    }

    /// Columnar projection name.
    #[must_use]
    pub fn projection_name(&self) -> &str {
        &self.projection_name
    }

    /// Query body (org scope, select, predicates, …).
    #[must_use]
    pub const fn body(&self) -> &ProjectedQueryBody {
        &self.body
    }

    /// Freshness policy.
    #[must_use]
    pub const fn freshness(&self) -> &FreshnessPolicy {
        &self.freshness
    }

    /// Optional correlating request identity.
    #[must_use]
    pub const fn request_id(&self) -> Option<RequestId> {
        self.request_id
    }
}

/// Name-addressed projected query body. Field names resolve against the entity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProjectedQueryBody {
    select: Vec<String>,
    org_scope: CanonicalValue,
    predicates: Vec<ProjectedColumnPredicate>,
    order: Vec<ProjectedOrderSpec>,
    limit: Option<usize>,
    group_by: Option<ProjectedGroupBySpec>,
    aggregate: Option<ProjectedAggregateOp>,
    budget: QueryBudget,
}

impl ProjectedQueryBody {
    /// Constructs a body with required org scope and empty optional clauses.
    #[must_use]
    pub fn new(org_scope: CanonicalValue) -> Self {
        Self {
            select: Vec::new(),
            org_scope,
            predicates: Vec::new(),
            order: Vec::new(),
            limit: None,
            group_by: None,
            aggregate: None,
            budget: QueryBudget::default(),
        }
    }

    /// Sets the selected field names (empty = all projected fields).
    #[must_use]
    pub fn with_select(mut self, select: Vec<String>) -> Self {
        self.select = select;
        self
    }

    /// Sets conjunctive predicates.
    #[must_use]
    pub fn with_predicates(mut self, predicates: Vec<ProjectedColumnPredicate>) -> Self {
        self.predicates = predicates;
        self
    }

    /// Sets sort keys (primary-key tie-break always applied by the engine).
    #[must_use]
    pub fn with_order(mut self, order: Vec<ProjectedOrderSpec>) -> Self {
        self.order = order;
        self
    }

    /// Sets the post-sort limit.
    #[must_use]
    pub fn with_limit(mut self, limit: Option<usize>) -> Self {
        self.limit = limit;
        self
    }

    /// Sets optional group-by.
    #[must_use]
    pub fn with_group_by(mut self, group_by: Option<ProjectedGroupBySpec>) -> Self {
        self.group_by = group_by;
        self
    }

    /// Sets optional whole-set aggregate (without group-by).
    #[must_use]
    pub fn with_aggregate(mut self, aggregate: Option<ProjectedAggregateOp>) -> Self {
        self.aggregate = aggregate;
        self
    }

    /// Sets scan/group budgets.
    #[must_use]
    pub fn with_budget(mut self, budget: QueryBudget) -> Self {
        self.budget = budget;
        self
    }

    /// Organization scope value (single tenant partition).
    #[must_use]
    pub const fn org_scope(&self) -> &CanonicalValue {
        &self.org_scope
    }

    /// Selected field names.
    #[must_use]
    pub fn select(&self) -> &[String] {
        &self.select
    }

    /// Predicates.
    #[must_use]
    pub fn predicates(&self) -> &[ProjectedColumnPredicate] {
        &self.predicates
    }

    /// Order specs.
    #[must_use]
    pub fn order(&self) -> &[ProjectedOrderSpec] {
        &self.order
    }

    /// Optional limit.
    #[must_use]
    pub const fn limit(&self) -> Option<usize> {
        self.limit
    }

    /// Optional group-by.
    #[must_use]
    pub const fn group_by(&self) -> Option<&ProjectedGroupBySpec> {
        self.group_by.as_ref()
    }

    /// Optional aggregate.
    #[must_use]
    pub const fn aggregate(&self) -> Option<&ProjectedAggregateOp> {
        self.aggregate.as_ref()
    }

    /// Query budgets.
    #[must_use]
    pub const fn budget(&self) -> QueryBudget {
        self.budget
    }
}

/// Equality or range predicate addressed by field name.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProjectedColumnPredicate {
    /// Field equals value.
    Eq {
        /// Field name on the projected entity.
        field: String,
        /// Comparison value.
        value: CanonicalValue,
    },
    /// Inclusive lower / exclusive upper range (either bound optional).
    Range {
        /// Field name on the projected entity.
        field: String,
        /// Inclusive lower bound.
        low: Option<CanonicalValue>,
        /// Exclusive upper bound.
        high: Option<CanonicalValue>,
    },
}

/// Sort key addressed by field name.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProjectedOrderSpec {
    /// Field name (projected field or primary-key component).
    pub field: String,
    /// Sort direction.
    pub direction: SortDirection,
}

/// Name-addressed aggregate operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProjectedAggregateOp {
    /// Count of matching rows.
    Count,
    /// Count of matching rows with a non-null column value.
    CountPresent {
        /// Field name to inspect.
        field: String,
    },
    /// Count of distinct column values (including NULL).
    CountDistinct {
        /// Field name to deduplicate.
        field: String,
    },
    /// Count of distinct non-null column values.
    CountDistinctPresent {
        /// Field name to deduplicate.
        field: String,
    },
    /// Sum of a numeric column.
    Sum {
        /// Field name to sum.
        field: String,
    },
    /// Exact mean (total coefficient and count) of a numeric column.
    Mean {
        /// Field name to average.
        field: String,
    },
    /// Minimum of a column.
    Min {
        /// Field name to minimize.
        field: String,
    },
    /// Maximum of a column.
    Max {
        /// Field name to maximize.
        field: String,
    },
    /// Boolean disjunction of a boolean column.
    Any {
        /// Field name to fold.
        field: String,
    },
    /// Boolean conjunction of a boolean column.
    All {
        /// Field name to fold.
        field: String,
    },
    /// Exact nearest-rank 50th quantile (median) of a numeric column.
    Median {
        /// Field name to rank.
        field: String,
    },
    /// Exact nearest-rank 90th quantile of a numeric column.
    P90 {
        /// Field name to rank.
        field: String,
    },
    /// Exact nearest-rank 95th quantile of a numeric column.
    P95 {
        /// Field name to rank.
        field: String,
    },
    /// Exact nearest-rank 99th quantile of a numeric column.
    P99 {
        /// Field name to rank.
        field: String,
    },
    /// Exact population standard deviation of a numeric column.
    Stddev {
        /// Field name to fold.
        field: String,
    },
    /// Per-measure equality filter (`where field == value`) wrapping an aggregate operation.
    Filtered {
        /// Inner aggregate operation.
        op: Box<ProjectedAggregateOp>,
        /// Field name tested for equality.
        filter_field: String,
        /// Required value for a row to contribute to `op`.
        filter_value: CanonicalValue,
    },
}

/// Name-addressed group-by specification.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProjectedGroupBySpec {
    /// Grouping columns.
    pub keys: Vec<String>,
    /// Aggregates computed per group.
    pub aggregates: Vec<ProjectedAggregateOp>,
}

/// Typed projected-query outcomes (ADR-0086 §7).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExecuteProjectedQueryResult {
    /// Published snapshot served under the requested freshness policy.
    Ready {
        /// Selected projected field names (wire order for each row's cells).
        ///
        /// When `result` is [`QueryResult::Groups`] this carries the group-key
        /// field names in group-key order instead: a grouped result has no row
        /// cells to name, and the engine addresses group keys by field id
        /// only. Empty for a whole-set aggregate and for grouped results with
        /// no keys.
        fields: Vec<String>,
        /// Selected projected field ids aligned with [`Self::Ready::fields`].
        ///
        /// Carries group-key ids for [`QueryResult::Groups`], matching
        /// [`Self::Ready::fields`].
        field_ids: Vec<FieldId>,
        /// Entity primary-key field names aligned with each row's primary_key vector.
        ///
        /// Always empty for aggregate and grouped results.
        primary_key_fields: Vec<String>,
        /// Matching rows (empty when the engine returned aggregates/groups only).
        rows: Vec<QueryRow>,
        /// Optional non-row result (aggregate / groups).
        ///
        /// `None` means a row result; the row metadata above is authoritative.
        /// `Some` means the engine folded the matching set, and `rows` plus
        /// `primary_key_fields` are empty rather than meaningful.
        result: Option<QueryResult>,
        /// Served projection frontier.
        frontier: ProjectionFrontier,
        /// Application head known at serve time.
        head: ProjectionFrontier,
        /// Commit token corresponding to the served frontier when sequenced.
        commit_token: Option<CommitToken>,
    },
    /// Freshness policy not yet satisfied.
    Lagging {
        /// Required frontier derived from the causal token or bounded policy.
        required: ProjectionFrontier,
        /// Current projection frontier.
        current: ProjectionFrontier,
        /// Application head.
        head: ProjectionFrontier,
        /// Sequence distance backlog (head − current), when both are sequenced.
        lag_sequences: Option<u64>,
        /// Optional retry hint.
        retry_after: Option<Duration>,
    },
    /// Catch-up before first publication.
    Building {
        /// Processed position during catch-up.
        applied_through: ProjectionFrontier,
        /// Known application head.
        head: ProjectionFrontier,
    },
    /// Rebuild in progress.
    Rebuilding {
        /// Closed reason code.
        reason: RebuildingReason,
        /// Progress numerator.
        progress_applied: u64,
        /// Progress denominator (0 = unknown).
        progress_total: u64,
    },
    /// Degraded health while still identified.
    Degraded {
        /// Closed reason code.
        reason: DegradedReason,
        /// Current frontier while degraded.
        current_frontier: ProjectionFrontier,
    },
    /// Durable definition fingerprint mismatch.
    Invalid {
        /// Fingerprint expected by the registered definition.
        expected_fingerprint: DefinitionFingerprint,
        /// Fingerprint found in durable state.
        found_fingerprint: DefinitionFingerprint,
    },
}

async fn execute_projected_query(
    service: &RiffDbServiceInner,
    context: RequestContext,
    request: ExecuteProjectedQueryRequest,
) -> ServiceResult<ExecuteProjectedQueryResult> {
    const OPERATION: ServiceOperationV1 = ServiceOperationV1::ExecuteProjectedQuery;

    let Some(columnar) = service.providers.columnar.as_ref() else {
        return Err(PublicError::storage_unavailable().into());
    };

    let bundle =
        prepare_selected_contract(service, &context, request.contract().selection(), OPERATION)
            .await?;
    if !request.contract().matches(&bundle) {
        return Err(PublicError::contract_mismatch(bundle.contract_version()).into());
    }
    if matches!(
        request.contract().selection(),
        crate::ContractSelection::Exact { .. }
    ) {
        ensure_contract_within_serving_window(service, &context, &bundle)?;
    }

    let definition = match columnar.definition(request.projection_name()) {
        Some(definition) => definition,
        None => {
            return Err(application_validation_failure(
                ValidationCode::InvalidValue,
                ApplicationErrorCode::QueryInvalid,
            ));
        }
    };

    let entity = bundle
        .bundle()
        .schema()
        .entity(definition.entity_type_id())
        .ok_or_else(|| {
            application_validation_failure(
                ValidationCode::InvalidValue,
                ApplicationErrorCode::QueryInvalid,
            )
        })?;

    let mut resolved = resolve_body_fields(entity, &definition, request.body())?;

    // B7 value-level shared derivation: partition authz and engine org_scope
    // both derive from this single CanonicalValue. Codecs are distinct framings
    // (partition key envelope vs ADR-0011 document); never re-parse wire org twice.
    let org_scope = request.body().org_scope().clone();
    let partition = {
        let aggregate = bundle
            .bundle()
            .schema()
            .aggregate_for_entity(definition.entity_type_id())
            .ok_or_else(|| {
                application_validation_failure(
                    ValidationCode::InvalidValue,
                    ApplicationErrorCode::QueryInvalid,
                )
            })?;
        aggregate
            .keys()
            .partition_schema()
            .encode_partition(std::slice::from_ref(&org_scope))
            .map_err(|_| {
                application_validation_failure(
                    ValidationCode::InvalidValue,
                    ApplicationErrorCode::QueryInvalid,
                )
            })?
    };

    let maximum_rows = row_limit(request.body().limit());
    // Secret fields cannot be queried with ordering/range predicates (plaintext
    // binary-search oracle) or exposed through unrevealed aggregates/group-by
    // keys. Selected and ordered secret columns still require explicit grant
    // secret-reveal authority.
    let entity_secret_fields = bundle
        .bundle()
        .schema()
        .secret_fields_for_entity(definition.entity_type_id());
    if resolved.has_forbidden_secret_query_usage(&entity_secret_fields) {
        return Err(application_validation_failure(
            ValidationCode::InvalidValue,
            ApplicationErrorCode::QueryInvalid,
        ));
    }
    let projected_secret_fields = resolved.secret_projection_fields(&entity_secret_fields);
    let non_key_fields = resolved
        .authorization_fields(entity)
        .into_iter()
        .filter(|field| entity_secret_fields.binary_search(field).is_err())
        .collect();
    let access = ApplicationQueryAccessRequirement::new(
        definition.entity_type_id(),
        None,
        non_key_fields,
        maximum_rows,
    )
    .and_then(|access| access.with_projected_secret_fields(projected_secret_fields))
    .map_err(|_| {
        application_validation_failure(
            ValidationCode::InvalidValue,
            ApplicationErrorCode::QueryInvalid,
        )
    })?;

    let cost = projected_cost_vector(maximum_rows.get(), resolved.referenced_field_count())
        .ok_or_else(|| {
            application_validation_failure(
                ValidationCode::InvalidValue,
                ApplicationErrorCode::QueryInvalid,
            )
        })?;
    let plan_hash = projected_plan_hash(
        request.projection_name(),
        &resolved.plan_shape_fields,
        resolved.group_by.as_ref(),
        resolved.aggregate.as_ref(),
        &resolved.order,
    );
    let target = ApplicationQueryTarget::new(
        bundle.lineage().clone(),
        bundle.contract_version(),
        bundle.bundle_hash(),
        plan_hash,
        context.ingress(),
        OperationTenantScope::global_only(),
        partition,
        vec![access],
        cost,
    )
    .map_err(|_| {
        application_validation_failure(
            ValidationCode::InvalidValue,
            ApplicationErrorCode::QueryInvalid,
        )
    })?;

    let operation_request = OperationRequest::execute_projected_query(target);
    let targets =
        ServiceAuditTargetMap::symbolic_query(bundle.lineage().clone(), bundle.contract_version())
            .map_err(|_| service.internal_failure(OPERATION, InternalDefect::ProofMismatch))?;
    let begun = service
        .begin_invocation(
            &context,
            operation_request,
            targets,
            AuditScope::StandardRead,
        )
        .await?;

    // Read safe point 2 (pre-execute).
    let execution_authorization = begun
        .reauthorize_read(service, &context)
        .await?
        .into_application_query()
        .ok_or_else(|| service.internal_failure(OPERATION, InternalDefect::ProofMismatch))?;
    let (authorities, token) =
        resolve_query_row_authorities(&execution_authorization, bundle.bundle())
            .map_err(|error| service.row_policy_resolution_failure(OPERATION, error))?;
    let mut row_policy = PolicyScopedView::new(authorities, token);
    if let Ok(Ok(Some(active_catalog))) = crate::wait::wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        service
            .providers
            .catalog
            .prepare_active_catalog(context.control()),
    )
    .await
        && let Some(lineage) = active_catalog
            .lineage_materialization_for_bundle(bundle.contract_version(), bundle.bundle_hash())
    {
        row_policy = row_policy.with_lineage_materialization(lineage);
    }

    // The declared row bound must bound what the caller actually receives.
    // On unordered grouped queries (`order.is_empty()`), clamping
    // `max_group_cardinality` to the authorized row count keeps an overrun as
    // the typed `GroupCardinalityExceeded` rejection rather than a partial fold.
    // When explicit group ordering is requested (`!order.is_empty()`), the
    // engine accumulates up to `max_group_cardinality` groups, sorts by the
    // requested group-key order, and truncates to the authorized row bound.
    let mut budget = request.body().budget();
    let max_rows = usize::from(maximum_rows.get());
    if resolved.group_by.is_some() {
        if resolved.order.is_empty() {
            budget.max_group_cardinality = budget.max_group_cardinality.min(max_rows);
            resolved.limit = None;
        } else {
            resolved.limit = Some(resolved.limit.map_or(max_rows, |limit| limit.min(max_rows)));
        }
    } else {
        resolved.limit = Some(resolved.limit.map_or(max_rows, |limit| limit.min(max_rows)));
    }
    let engine_request = resolved.into_engine_request(org_scope, budget);
    let outcome = match request.freshness() {
        FreshnessPolicy::Available => {
            serve_available(
                service,
                columnar.as_ref(),
                request.projection_name(),
                &definition,
                entity,
                &engine_request,
                &row_policy,
            )
            .await
        }
        FreshnessPolicy::Bounded { max_lag_sequences } => {
            serve_bounded(
                service,
                columnar.as_ref(),
                request.projection_name(),
                &definition,
                entity,
                &engine_request,
                &row_policy,
                *max_lag_sequences,
            )
            .await
        }
        FreshnessPolicy::Causal { token, max_wait } => {
            serve_causal(
                service,
                &context,
                &begun,
                columnar.as_ref(),
                request.projection_name(),
                &definition,
                entity,
                &engine_request,
                &row_policy,
                token,
                *max_wait,
            )
            .await
        }
    };

    match outcome {
        Ok(mut result) => {
            if let Err(failure) =
                ensure_projected_enum_variants_representable(&result, service, &context, &bundle)
            {
                return Err(finish_failure(service, &context, &begun, failure).await);
            }
            // Read safe point 3 (pre-release).
            let authorization = begun.reauthorize_read(service, &context).await?;
            if authorization.internal_row_policy_authority().is_some() {
                match &mut result {
                    ExecuteProjectedQueryResult::Building {
                        applied_through, ..
                    } => {
                        *applied_through = ProjectionFrontier::new_scoped(
                            service.identity.database_id(),
                            applied_through.history_incarnation(),
                            FrontierPosition::BeforeFirst,
                        );
                    }
                    ExecuteProjectedQueryResult::Rebuilding {
                        progress_applied,
                        progress_total,
                        ..
                    } => {
                        *progress_applied = 0;
                        *progress_total = 0;
                    }
                    ExecuteProjectedQueryResult::Degraded { reason, .. }
                        if *reason == DegradedReason::MaintenanceBacklog =>
                    {
                        *reason = DegradedReason::ApplyLagSlo;
                    }
                    _ => {}
                }
            }
            finish_success(service, &context, &begun).await?;
            Ok(result)
        }
        Err(failure) => Err(finish_failure(service, &context, &begun, failure).await),
    }
}

fn ensure_projected_enum_variants_representable(
    result: &ExecuteProjectedQueryResult,
    service: &RiffDbServiceInner,
    context: &RequestContext,
    caller_bundle: &riffdb_catalog::ValidatedContractBundle,
) -> ServiceResult<()> {
    let ExecuteProjectedQueryResult::Ready {
        rows,
        result: agg_result,
        ..
    } = result
    else {
        return Ok(());
    };
    let enum_names = caller_bundle.enum_variant_names();
    let cached_active = service
        .providers
        .catalog
        .try_cached_active_catalog(context.control());
    if let Some(active) = cached_active.as_ref()
        && active.pointer().lineage() == caller_bundle.lineage()
        && (std::ptr::eq(&**enum_names, &**active.bundle().enum_variant_names())
            || enum_names.len() >= active.bundle().enum_variant_names().len())
    {
        return Ok(());
    }
    let aggregate_ok = |agg: &ProjectedAggregateValue| match agg {
        ProjectedAggregateValue::Scalar(Some(value)) => {
            crate::enum_coexistence::canonical_value_enums_representable(value, enum_names)
        }
        ProjectedAggregateValue::Scalar(None)
        | ProjectedAggregateValue::Count(_)
        | ProjectedAggregateValue::Sum(_)
        | ProjectedAggregateValue::ExactMean { .. }
        | ProjectedAggregateValue::Bool(_) => true,
    };
    let representable = rows.iter().all(|row| {
        row.cells.iter().chain(row.primary_key.iter()).all(|cell| {
            crate::enum_coexistence::canonical_value_enums_representable(cell, enum_names)
        })
    }) && agg_result.as_ref().is_none_or(|res| match res {
        QueryResult::Rows(query_rows) => query_rows.rows.iter().all(|row| {
            row.cells.iter().chain(row.primary_key.iter()).all(|cell| {
                crate::enum_coexistence::canonical_value_enums_representable(cell, enum_names)
            })
        }),
        QueryResult::Aggregate(agg) => aggregate_ok(agg),
        QueryResult::Groups { groups, .. } => groups.iter().all(|(keys, aggs)| {
            keys.iter().all(|key| {
                crate::enum_coexistence::canonical_value_enums_representable(key, enum_names)
            }) && aggs.iter().all(aggregate_ok)
        }),
    });
    if representable {
        return Ok(());
    }
    let active_version = cached_active
        .as_ref()
        .filter(|active| active.pointer().lineage() == caller_bundle.lineage())
        .map_or_else(
            || caller_bundle.contract_version(),
            |active| active.pointer().contract_version(),
        );
    Err(PublicError::contract_mismatch(active_version).into())
}

#[allow(clippy::too_many_arguments)]
async fn serve_available(
    service: &RiffDbServiceInner,
    columnar: &dyn crate::ColumnarProjectionPort,
    projection_name: &str,
    definition: &riffdb_columnar::RegisteredDefinition,
    entity: &riffdb_contract_ir::EntitySchema,
    engine_request: &ColumnarQueryRequest,
    row_policy: &PolicyScopedView,
) -> ServiceResult<ExecuteProjectedQueryResult> {
    let observation = observe_projection(service, columnar, projection_name)?;
    if let Some(result) = lifecycle_outcome(&observation) {
        return Ok(result);
    }
    query_ready(
        service,
        definition,
        entity,
        engine_request,
        row_policy,
        &observation,
    )
}

#[allow(clippy::too_many_arguments)]
async fn serve_bounded(
    service: &RiffDbServiceInner,
    columnar: &dyn crate::ColumnarProjectionPort,
    projection_name: &str,
    definition: &riffdb_columnar::RegisteredDefinition,
    entity: &riffdb_contract_ir::EntitySchema,
    engine_request: &ColumnarQueryRequest,
    row_policy: &PolicyScopedView,
    max_lag_sequences: u64,
) -> ServiceResult<ExecuteProjectedQueryResult> {
    let observation = observe_projection(service, columnar, projection_name)?;
    if let Some(result) = lifecycle_outcome(&observation) {
        return Ok(result);
    }
    let lag = observation
        .published_frontier()
        .lag_sequences(observation.head());
    match lag {
        Some(distance) if distance <= max_lag_sequences => {}
        _ => {
            // Bounded lagging reports the application head as the required fence.
            let required = observation.head().clone();
            return Ok(ExecuteProjectedQueryResult::Lagging {
                required,
                current: observation.published_frontier().clone(),
                head: observation.head().clone(),
                lag_sequences: lag,
                retry_after: None,
            });
        }
    }
    query_ready(
        service,
        definition,
        entity,
        engine_request,
        row_policy,
        &observation,
    )
}

#[allow(clippy::too_many_arguments)]
/// CAPACITY NOTE: the causal wait parks on a synchronous condvar
/// (`wait_controlled`) from within an async context, holding one runtime
/// worker thread for up to `max_wait`. Waits are deadline-bounded and
/// registrations are capped (`MAX_COLUMNAR_WAITERS`), so this is safe but
/// not free: sustained high-fanout causal reads should move this wait onto
/// a dedicated blocking pool or an async notifier before production load.
async fn serve_causal(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &crate::orchestration::BegunInvocation,
    columnar: &dyn crate::ColumnarProjectionPort,
    projection_name: &str,
    definition: &riffdb_columnar::RegisteredDefinition,
    entity: &riffdb_contract_ir::EntitySchema,
    engine_request: &ColumnarQueryRequest,
    row_policy: &PolicyScopedView,
    token: &CommitToken,
    max_wait: Duration,
) -> ServiceResult<ExecuteProjectedQueryResult> {
    let database_id = service.identity.database_id();
    if token
        .database_id()
        .is_some_and(|database| database != database_id)
        || token.history_incarnation() != service.identity.history_incarnation()
        || (service.executors.is_follower() && token.database_id().is_none())
    {
        return Err(PublicError::history_incarnation_mismatch().into());
    }
    // V1 cannot prove database scope. Only the existing primary compatibility
    // path admits it; follower reads always require an explicitly bound token.
    let legacy_scoped;
    let token = if token.database_id().is_none() {
        legacy_scoped = CommitToken::new_scoped(
            database_id,
            token.history_incarnation(),
            token.commit_sequence(),
        );
        &legacy_scoped
    } else {
        token
    };
    let wait_deadline = {
        let policy_deadline = Instant::now() + max_wait;
        let request_deadline = context.control().deadline();
        policy_deadline.min(request_deadline)
    };
    let cancellation = columnar.notifier().cancellation();
    let mut observation_count = 0usize;
    let mut last_observation: Option<ColumnarObservation> = None;

    loop {
        if context.control().is_cancelled() {
            return Err(ServiceFailure::Cancelled);
        }
        if context.control().is_deadline_exceeded() || Instant::now() >= wait_deadline {
            break;
        }

        let registration = columnar
            .notifier()
            .register(projection_name.to_owned())
            .map_err(|error| match error.kind() {
                crate::columnar_notification::ColumnarNotificationErrorKind::WaiterCapacityExceeded => {
                    PublicError::storage_unavailable().into()
                }
                crate::columnar_notification::ColumnarNotificationErrorKind::Integrity => {
                    service.internal_failure(
                        ServiceOperationV1::ExecuteProjectedQuery,
                        InternalDefect::ProofMismatch,
                    )
                }
            })?;

        let observation = observe_projection(service, columnar, projection_name)?;
        observation_count = observation_count.saturating_add(1);
        if let Some(result) = lifecycle_outcome(&observation) {
            drop(registration);
            return Ok(result);
        }
        if observation.published_frontier().satisfies(token) {
            drop(registration);
            return query_ready(
                service,
                definition,
                entity,
                engine_request,
                row_policy,
                &observation,
            );
        }

        last_observation = Some(observation);
        if observation_count >= MAX_COLUMNAR_WAIT_OBSERVATIONS {
            break;
        }
        if Instant::now() >= wait_deadline {
            drop(registration);
            break;
        }

        let wake = registration
            .wait_controlled_async(wait_deadline, &cancellation)
            .await
            .map_err(|_| {
                service.internal_failure(
                    ServiceOperationV1::ExecuteProjectedQuery,
                    InternalDefect::ProofMismatch,
                )
            })?;
        match wake {
            ColumnarWake::Cancelled => return Err(ServiceFailure::Cancelled),
            ColumnarWake::TimedOut => break,
            ColumnarWake::Notified => {
                // Mandatory post-wake safe point before the next observation.
                begun.reauthorize_read(service, context).await?;
            }
        }
    }

    let observation = match last_observation {
        Some(observation) => observation,
        None => observe_projection(service, columnar, projection_name)?,
    };
    if let Some(result) = lifecycle_outcome(&observation) {
        return Ok(result);
    }
    if observation.published_frontier().satisfies(token) {
        return query_ready(
            service,
            definition,
            entity,
            engine_request,
            row_policy,
            &observation,
        );
    }
    let required = token.frontier();
    let remaining = wait_deadline.saturating_duration_since(Instant::now());
    Ok(ExecuteProjectedQueryResult::Lagging {
        required,
        current: observation.published_frontier().clone(),
        head: observation.head().clone(),
        lag_sequences: observation
            .published_frontier()
            .lag_sequences(observation.head()),
        retry_after: Some(remaining).filter(|duration| !duration.is_zero()),
    })
}

fn observe_projection(
    service: &RiffDbServiceInner,
    columnar: &dyn crate::ColumnarProjectionPort,
    projection_name: &str,
) -> ServiceResult<ColumnarObservation> {
    columnar
        .observe(projection_name)
        .and_then(|observation| observation.scope_to_database(service.identity.database_id()))
        .map_err(|error| match error {
            ColumnarPortError::Unavailable => PublicError::storage_unavailable().into(),
            ColumnarPortError::Integrity => PublicError::storage_unavailable().into(),
        })
}

fn lifecycle_outcome(observation: &ColumnarObservation) -> Option<ExecuteProjectedQueryResult> {
    if !observation.has_published() {
        return Some(ExecuteProjectedQueryResult::Building {
            applied_through: observation.published_frontier().clone(),
            head: observation.head().clone(),
        });
    }
    match observation.lifecycle() {
        Some(ColumnarLifecycle::Building) => Some(ExecuteProjectedQueryResult::Building {
            applied_through: observation.published_frontier().clone(),
            head: observation.head().clone(),
        }),
        Some(ColumnarLifecycle::Invalid {
            expected_fingerprint,
            found_fingerprint,
        }) => Some(ExecuteProjectedQueryResult::Invalid {
            expected_fingerprint: *expected_fingerprint,
            found_fingerprint: *found_fingerprint,
        }),
        Some(ColumnarLifecycle::Rebuilding {
            reason,
            progress_applied,
            progress_total,
        }) => Some(ExecuteProjectedQueryResult::Rebuilding {
            reason: *reason,
            progress_applied: *progress_applied,
            progress_total: *progress_total,
        }),
        Some(ColumnarLifecycle::Degraded { reason }) => {
            Some(ExecuteProjectedQueryResult::Degraded {
                reason: *reason,
                current_frontier: observation.published_frontier().clone(),
            })
        }
        Some(ColumnarLifecycle::Ready) | None => None,
    }
}

pub(crate) fn projected_admission_failure(
    service: &RiffDbServiceInner,
    operation: ServiceOperationV1,
    error: riffdb_query_executor::QueryExecutionError,
) -> ServiceFailure {
    if matches!(
        error,
        riffdb_query_executor::QueryExecutionError::BoundExceeded
            | riffdb_query_executor::QueryExecutionError::BackendLimitExceeded
    ) {
        return application_validation_failure(
            ValidationCode::InvalidValue,
            ApplicationErrorCode::QueryUnavailable,
        );
    }
    crate::symbolic_query::execution_failure(service, operation, error)
}

fn query_ready(
    service: &RiffDbServiceInner,
    definition: &riffdb_columnar::RegisteredDefinition,
    entity: &riffdb_contract_ir::EntitySchema,
    engine_request: &ColumnarQueryRequest,
    row_policy: &PolicyScopedView,
    observation: &ColumnarObservation,
) -> ServiceResult<ExecuteProjectedQueryResult> {
    if !observation.has_published() {
        return Ok(ExecuteProjectedQueryResult::Building {
            applied_through: observation.published_frontier().clone(),
            head: observation.head().clone(),
        });
    }
    // Snapshot Arc was taken under the port; never hold an engine lock here.
    let snapshot = observation.snapshot_arc();
    let admission = if row_policy.protects(definition.entity_type_id()) {
        let org = OrgKey::from_value(&engine_request.org_scope)
            .map_err(|_| map_query_error(service, QueryError::InvalidOrgScope))?;
        let merged = snapshot
            .merged_org_bounded(&org, MAX_PROJECTED_POLICY_OBSERVATIONS_V1)
            .ok_or_else(|| {
                application_validation_failure(
                    ValidationCode::InvalidValue,
                    ApplicationErrorCode::QueryUnavailable,
                )
            })?;
        let candidates = merged
            .keys()
            .map(|key| {
                EntityKey::from_bytes(key.as_bytes().to_vec()).map_err(|_| {
                    service.internal_failure(
                        ServiceOperationV1::ExecuteProjectedQuery,
                        InternalDefect::ProofMismatch,
                    )
                })
            })
            .collect::<ServiceResult<Vec<_>>>()?;
        let executor = service.providers.query_executor.as_ref().ok_or_else(|| {
            service.internal_failure(
                ServiceOperationV1::ExecuteProjectedQuery,
                InternalDefect::ProofMismatch,
            )
        })?;
        executor
            .authorize_projected_candidates(definition.entity_type_id(), &candidates, row_policy)
            .map_err(|error| {
                projected_admission_failure(
                    service,
                    ServiceOperationV1::ExecuteProjectedQuery,
                    error,
                )
            })?
    } else {
        row_policy
            .authorize_unprotected_projected_admission(definition.entity_type_id())
            .map_err(|error| {
                service
                    .row_policy_resolution_failure(ServiceOperationV1::ExecuteProjectedQuery, error)
            })?
    };
    let result = query_snapshot_with_policy_admission(
        definition,
        snapshot.as_ref(),
        engine_request,
        &admission,
    )
    .map_err(|error| map_query_error(service, error))?;
    let frontier = observation.published_frontier().clone();
    let head = observation.head().clone();
    let commit_token = frontier.commit_token();
    Ok(match result {
        QueryResult::Rows(QueryRows {
            fields,
            primary_key_fields,
            rows,
        }) => ExecuteProjectedQueryResult::Ready {
            fields: field_ids_to_names(entity, &fields)?,
            field_ids: fields,
            primary_key_fields: field_ids_to_names(entity, &primary_key_fields)?,
            rows,
            result: None,
            frontier,
            head,
            commit_token,
        },
        // Grouped aggregates: the engine names group keys by field id, and the
        // wire needs names. `fields`/`field_ids` carry the group-key order for
        // this shape (there are no row cells to name). Row metadata stays
        // empty and adapters must not serialize it.
        QueryResult::Groups { key_fields, groups } => ExecuteProjectedQueryResult::Ready {
            fields: field_ids_to_names(entity, &key_fields)?,
            field_ids: key_fields.clone(),
            primary_key_fields: Vec::new(),
            rows: Vec::new(),
            result: Some(QueryResult::Groups { key_fields, groups }),
            frontier,
            head,
            commit_token,
        },
        // Whole-set aggregate: no group keys, so no names to resolve.
        aggregate @ QueryResult::Aggregate(_) => ExecuteProjectedQueryResult::Ready {
            fields: Vec::new(),
            field_ids: Vec::new(),
            primary_key_fields: Vec::new(),
            rows: Vec::new(),
            result: Some(aggregate),
            frontier,
            head,
            commit_token,
        },
    })
}

fn field_ids_to_names(
    entity: &riffdb_contract_ir::EntitySchema,
    fields: &[FieldId],
) -> ServiceResult<Vec<String>> {
    fields
        .iter()
        .map(|field_id| {
            let (base_id, bucket) = riffdb_columnar::ColumnarTimeBucket::decode_key(*field_id);
            let name = entity
                .record()
                .field(base_id)
                .map(|field| field.name().to_owned())
                .ok_or_else(|| {
                    application_validation_failure(
                        ValidationCode::InvalidValue,
                        ApplicationErrorCode::QueryInvalid,
                    )
                })?;
            Ok(match bucket {
                Some(b) => format!("{}({name})", b.as_str()),
                None => name,
            })
        })
        .collect()
}

fn map_query_error(service: &RiffDbServiceInner, error: QueryError) -> ServiceFailure {
    match error {
        QueryError::UnknownField { .. }
        | QueryError::DuplicateSelectField { .. }
        | QueryError::UnprojectedSelectField { .. }
        | QueryError::OrderNotValueOrderPreserving { .. }
        | QueryError::InvalidOrgScope
        | QueryError::OrgScopeTypeMismatch { .. } => application_validation_failure(
            ValidationCode::InvalidValue,
            ApplicationErrorCode::QueryInvalid,
        ),
        // The aggregate is well formed but its column type cannot carry the
        // fold — today `sum` accepts only i64/u64, so a decimal or money
        // column lands here. A distinct `type_mismatch` code tells the caller
        // to change the column or the function rather than the value, which
        // the generic `invalid_value` code does not.
        QueryError::InvalidAggregate(_) => application_validation_failure(
            ValidationCode::TypeMismatch,
            ApplicationErrorCode::QueryInvalid,
        ),
        // A query vector (or stored cell) whose dimension disagrees with the
        // contract-declared vector dimension, or a nearest query naming a
        // projected field that is not vector-typed: the caller addressed the
        // declared schema with a value or operator of the wrong shape.
        QueryError::VectorDimensionMismatch { .. } | QueryError::NotAVectorField { .. } => {
            application_validation_failure(
                ValidationCode::TypeMismatch,
                ApplicationErrorCode::QueryInvalid,
            )
        }
        QueryError::ScanBudgetExceeded { .. }
        | QueryError::GroupCardinalityExceeded { .. }
        | QueryError::AggregateBudgetExceeded { .. } => application_validation_failure(
            ValidationCode::InvalidValue,
            ApplicationErrorCode::QueryUnavailable,
        ),
        QueryError::PrimaryKeyDecode
        | QueryError::PolicyAdmissionMismatch
        | QueryError::PagePositionMismatch => service.internal_failure(
            ServiceOperationV1::ExecuteProjectedQuery,
            InternalDefect::ProofMismatch,
        ),
    }
}

struct ResolvedBody {
    select: Vec<FieldId>,
    predicates: Vec<ColumnPredicate>,
    order: Vec<OrderSpec>,
    limit: Option<usize>,
    group_by: Option<GroupBySpec>,
    aggregate: Option<AggregateOp>,
    plan_shape_fields: Vec<FieldId>,
    authz_fields: Vec<FieldId>,
}

impl ResolvedBody {
    fn authorization_fields(&self, entity: &riffdb_contract_ir::EntitySchema) -> Vec<FieldId> {
        let pk = entity.primary_key_fields();
        let mut fields = self
            .authz_fields
            .iter()
            .copied()
            .filter(|field| !pk.contains(field))
            .collect::<Vec<_>>();
        fields.sort_unstable();
        fields.dedup();
        fields
    }

    fn referenced_field_count(&self) -> u64 {
        self.authz_fields.len() as u64
    }

    /// Rejects secret fields in range predicates (plaintext binary-search
    /// oracle) and unrevealed aggregate/group-by inputs.
    fn has_forbidden_secret_query_usage(&self, secret_fields: &[FieldId]) -> bool {
        if secret_fields.is_empty() {
            return false;
        }
        let has_secret_range_predicate = self.predicates.iter().any(|predicate| match predicate {
            ColumnPredicate::Range { field, .. } => secret_fields.binary_search(field).is_ok(),
            ColumnPredicate::Eq { .. } => false,
        });
        if has_secret_range_predicate {
            return true;
        }
        let mut agg_fields = Vec::new();
        if let Some(op) = &self.aggregate {
            Self::collect_aggregate_fields(op, &mut agg_fields);
        }
        if let Some(group) = &self.group_by {
            for op in &group.aggregates {
                Self::collect_aggregate_fields(op, &mut agg_fields);
            }
            for key in &group.keys {
                agg_fields.push(riffdb_columnar::ColumnarTimeBucket::decode_key(*key).0);
            }
        }
        agg_fields
            .iter()
            .any(|field| secret_fields.binary_search(field).is_ok())
    }

    fn collect_aggregate_fields(op: &AggregateOp, out: &mut Vec<FieldId>) {
        match op {
            AggregateOp::Count => {}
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
            | AggregateOp::All { field } => out.push(*field),
            AggregateOp::Filtered {
                op, filter_field, ..
            } => {
                out.push(*filter_field);
                Self::collect_aggregate_fields(op, out);
            }
        }
    }

    /// Secret-classified fields whose VALUES this query would release or
    /// make efficiently recoverable (ADR-0118): selected columns, aggregate
    /// inputs, group-by keys, ORDER BY keys, and range predicates. Equality
    /// predicates compare without returning and stay exempt per the ADR.
    fn secret_projection_fields(&self, secret_fields: &[FieldId]) -> Vec<FieldId> {
        let mut agg_fields = Vec::new();
        if let Some(op) = &self.aggregate {
            Self::collect_aggregate_fields(op, &mut agg_fields);
        }
        if let Some(group) = &self.group_by {
            for op in &group.aggregates {
                Self::collect_aggregate_fields(op, &mut agg_fields);
            }
        }
        let mut fields: Vec<FieldId> = self
            .select
            .iter()
            .copied()
            .chain(self.order.iter().filter_map(|spec| {
                if OrderSpec::decode_measure_index(spec.field).is_some() {
                    None
                } else {
                    Some(riffdb_columnar::ColumnarTimeBucket::decode_key(spec.field).0)
                }
            }))
            .chain(
                self.predicates
                    .iter()
                    .filter_map(|predicate| match predicate {
                        ColumnPredicate::Range { field, .. } => Some(*field),
                        ColumnPredicate::Eq { .. } => None,
                    }),
            )
            .chain(agg_fields)
            .chain(self.group_by.iter().flat_map(|group| {
                group
                    .keys
                    .iter()
                    .map(|key| riffdb_columnar::ColumnarTimeBucket::decode_key(*key).0)
            }))
            .filter(|field| secret_fields.binary_search(field).is_ok())
            .collect();
        fields.sort_unstable();
        fields.dedup();
        fields
    }

    fn into_engine_request(
        self,
        org_scope: CanonicalValue,
        budget: QueryBudget,
    ) -> ColumnarQueryRequest {
        ColumnarQueryRequest {
            org_scope,
            select: self.select,
            predicates: self.predicates,
            order: self.order,
            limit: self.limit,
            group_by: self.group_by,
            aggregate: self.aggregate,
            budget,
        }
    }
}

fn resolve_body_fields(
    entity: &riffdb_contract_ir::EntitySchema,
    definition: &riffdb_columnar::RegisteredDefinition,
    body: &ProjectedQueryBody,
) -> ServiceResult<ResolvedBody> {
    let mut authz_fields = Vec::new();
    let mut plan_shape_fields = Vec::new();

    let select = if body.select().is_empty() {
        let fields = definition.projected_fields().to_vec();
        authz_fields.extend(fields.iter().copied());
        plan_shape_fields.extend(fields.iter().copied());
        fields
    } else {
        let mut fields = Vec::with_capacity(body.select().len());
        for name in body.select() {
            let field = resolve_field_name(entity, name)?;
            ensure_projected(definition, field)?;
            fields.push(field);
            authz_fields.push(field);
            plan_shape_fields.push(field);
        }
        fields
    };

    let mut predicates = Vec::with_capacity(body.predicates().len());
    for predicate in body.predicates() {
        match predicate {
            ProjectedColumnPredicate::Eq { field, value } => {
                let field_id = resolve_field_name(entity, field)?;
                ensure_projected(definition, field_id)?;
                authz_fields.push(field_id);
                plan_shape_fields.push(field_id);
                predicates.push(ColumnPredicate::Eq {
                    field: field_id,
                    value: value.clone(),
                });
            }
            ProjectedColumnPredicate::Range { field, low, high } => {
                let field_id = resolve_field_name(entity, field)?;
                ensure_projected(definition, field_id)?;
                authz_fields.push(field_id);
                plan_shape_fields.push(field_id);
                predicates.push(ColumnPredicate::Range {
                    field: field_id,
                    low: low.clone(),
                    high: high.clone(),
                });
            }
        }
    }

    let aggregate = body
        .aggregate()
        .map(|op| {
            resolve_aggregate_op(
                entity,
                definition,
                op,
                &mut authz_fields,
                &mut plan_shape_fields,
            )
        })
        .transpose()?;

    let mut order = Vec::with_capacity(body.order().len());
    let group_by = match body.group_by() {
        None => {
            for spec in body.order() {
                let field_id = resolve_field_name(entity, &spec.field)?;
                ensure_orderable(definition, field_id)?;
                authz_fields.push(field_id);
                plan_shape_fields.push(field_id);
                order.push(OrderSpec {
                    field: field_id,
                    direction: spec.direction,
                });
            }
            None
        }
        Some(spec) => {
            let mut keys = Vec::with_capacity(spec.keys.len());
            for name in &spec.keys {
                if let Some((bucket, field_name)) =
                    riffdb_columnar::ColumnarTimeBucket::parse_key_expr(name)
                {
                    let field_id = resolve_field_name(entity, field_name)?;
                    ensure_projected(definition, field_id)?;
                    authz_fields.push(field_id);
                    plan_shape_fields.push(field_id);
                    keys.push(riffdb_columnar::ColumnarTimeBucket::bucketed_key(
                        field_id, bucket,
                    ));
                } else {
                    let field_id = resolve_field_name(entity, name)?;
                    ensure_projected(definition, field_id)?;
                    authz_fields.push(field_id);
                    plan_shape_fields.push(field_id);
                    keys.push(field_id);
                }
            }
            let mut aggregates = Vec::with_capacity(spec.aggregates.len());
            for op in &spec.aggregates {
                aggregates.push(resolve_aggregate_op(
                    entity,
                    definition,
                    op,
                    &mut authz_fields,
                    &mut plan_shape_fields,
                )?);
            }
            for order_spec in body.order() {
                if let Some(idx_str) = order_spec.field.strip_prefix('#') {
                    let measure_idx = idx_str.parse::<usize>().map_err(|_| {
                        application_validation_failure(
                            ValidationCode::InvalidValue,
                            ApplicationErrorCode::QueryInvalid,
                        )
                    })?;
                    if measure_idx >= aggregates.len() {
                        return Err(application_validation_failure(
                            ValidationCode::InvalidValue,
                            ApplicationErrorCode::QueryInvalid,
                        ));
                    }
                    order.push(OrderSpec::measure(measure_idx, order_spec.direction));
                } else if let Some((bucket, field_name)) =
                    riffdb_columnar::ColumnarTimeBucket::parse_key_expr(&order_spec.field)
                {
                    let field_id = resolve_field_name(entity, field_name)?;
                    let encoded =
                        riffdb_columnar::ColumnarTimeBucket::bucketed_key(field_id, bucket);
                    if !keys.contains(&encoded) {
                        return Err(application_validation_failure(
                            ValidationCode::InvalidValue,
                            ApplicationErrorCode::QueryInvalid,
                        ));
                    }
                    order.push(OrderSpec {
                        field: encoded,
                        direction: order_spec.direction,
                    });
                } else {
                    let field_id = resolve_field_name(entity, &order_spec.field)?;
                    if !keys.contains(&field_id) {
                        return Err(application_validation_failure(
                            ValidationCode::InvalidValue,
                            ApplicationErrorCode::QueryInvalid,
                        ));
                    }
                    authz_fields.push(field_id);
                    plan_shape_fields.push(field_id);
                    order.push(OrderSpec {
                        field: field_id,
                        direction: order_spec.direction,
                    });
                }
            }
            Some(GroupBySpec { keys, aggregates })
        }
    };

    plan_shape_fields.sort_unstable();
    plan_shape_fields.dedup();
    authz_fields.sort_unstable();
    authz_fields.dedup();

    Ok(ResolvedBody {
        select,
        predicates,
        order,
        limit: body.limit(),
        group_by,
        aggregate,
        plan_shape_fields,
        authz_fields,
    })
}

fn resolve_aggregate_op(
    entity: &riffdb_contract_ir::EntitySchema,
    definition: &riffdb_columnar::RegisteredDefinition,
    op: &ProjectedAggregateOp,
    authz_fields: &mut Vec<FieldId>,
    plan_shape_fields: &mut Vec<FieldId>,
) -> ServiceResult<AggregateOp> {
    let mut resolve_column = |field: &str| -> ServiceResult<FieldId> {
        let field_id = resolve_field_name(entity, field)?;
        ensure_projected(definition, field_id)?;
        authz_fields.push(field_id);
        plan_shape_fields.push(field_id);
        Ok(field_id)
    };
    Ok(match op {
        ProjectedAggregateOp::Count => AggregateOp::Count,
        ProjectedAggregateOp::CountPresent { field } => AggregateOp::CountPresent {
            field: resolve_column(field)?,
        },
        ProjectedAggregateOp::CountDistinct { field } => AggregateOp::CountDistinct {
            field: resolve_column(field)?,
        },
        ProjectedAggregateOp::CountDistinctPresent { field } => AggregateOp::CountDistinctPresent {
            field: resolve_column(field)?,
        },
        ProjectedAggregateOp::Sum { field } => AggregateOp::Sum {
            field: resolve_column(field)?,
        },
        ProjectedAggregateOp::Mean { field } => AggregateOp::Mean {
            field: resolve_column(field)?,
        },
        ProjectedAggregateOp::Min { field } => AggregateOp::Min {
            field: resolve_column(field)?,
        },
        ProjectedAggregateOp::Max { field } => AggregateOp::Max {
            field: resolve_column(field)?,
        },
        ProjectedAggregateOp::Any { field } => AggregateOp::Any {
            field: resolve_column(field)?,
        },
        ProjectedAggregateOp::All { field } => AggregateOp::All {
            field: resolve_column(field)?,
        },
        ProjectedAggregateOp::Median { field } => AggregateOp::Median {
            field: resolve_column(field)?,
        },
        ProjectedAggregateOp::P90 { field } => AggregateOp::P90 {
            field: resolve_column(field)?,
        },
        ProjectedAggregateOp::P95 { field } => AggregateOp::P95 {
            field: resolve_column(field)?,
        },
        ProjectedAggregateOp::P99 { field } => AggregateOp::P99 {
            field: resolve_column(field)?,
        },
        ProjectedAggregateOp::Stddev { field } => AggregateOp::Stddev {
            field: resolve_column(field)?,
        },
        ProjectedAggregateOp::Filtered {
            op,
            filter_field,
            filter_value,
        } => {
            let filter_field_id = resolve_column(filter_field)?;
            let inner =
                resolve_aggregate_op(entity, definition, op, authz_fields, plan_shape_fields)?;
            AggregateOp::Filtered {
                op: Box::new(inner),
                filter_field: filter_field_id,
                filter_value: filter_value.clone(),
            }
        }
    })
}

fn resolve_field_name(
    entity: &riffdb_contract_ir::EntitySchema,
    name: &str,
) -> ServiceResult<FieldId> {
    entity
        .record()
        .fields()
        .iter()
        .find(|field| field.name() == name)
        .map(riffdb_contract_ir::FieldSchema::id)
        .ok_or_else(|| {
            application_validation_failure(
                ValidationCode::InvalidValue,
                ApplicationErrorCode::QueryInvalid,
            )
        })
}

fn ensure_projected(
    definition: &riffdb_columnar::RegisteredDefinition,
    field: FieldId,
) -> ServiceResult<()> {
    if definition.projected_fields().contains(&field) {
        Ok(())
    } else {
        Err(application_validation_failure(
            ValidationCode::InvalidValue,
            ApplicationErrorCode::QueryInvalid,
        ))
    }
}

fn ensure_orderable(
    definition: &riffdb_columnar::RegisteredDefinition,
    field: FieldId,
) -> ServiceResult<()> {
    if definition.projected_fields().contains(&field)
        || definition.primary_key_fields().contains(&field)
    {
        Ok(())
    } else {
        Err(application_validation_failure(
            ValidationCode::InvalidValue,
            ApplicationErrorCode::QueryInvalid,
        ))
    }
}

fn row_limit(limit: Option<usize>) -> NonZeroU16 {
    let raw = limit
        .and_then(|value| u16::try_from(value).ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_PROJECTED_ROW_LIMIT);
    NonZeroU16::new(raw).expect("DEFAULT_PROJECTED_ROW_LIMIT is nonzero")
}

fn projected_cost_vector(rows: u16, fields: u64) -> Option<QueryCostVectorV1> {
    let rows = u64::from(rows);
    let projected_values = rows.saturating_mul(fields.max(1));
    let encoded_bytes = projected_values
        .saturating_mul(DEFAULT_BYTES_PER_VALUE)
        .max(1);
    QueryCostVectorV1::new(1, rows, 0, 0, rows, projected_values, encoded_bytes)
}

/// Plan identity for one projected query.
///
/// The plan shape is the projection name plus the sorted, deduplicated set of
/// referenced fields, then the result shape. Result shape matters because a
/// filter and an aggregate over the same fields read the same columns but are
/// different access programs; without it they collide on one plan hash.
///
/// ROW-shaped plans (no group keys, no aggregate) append nothing, so every
/// hash minted before aggregates had wire carriage stays byte-identical — see
/// `row_plan_hashes_are_unchanged_by_the_aggregate_shape_extension`.
fn projected_plan_hash(
    projection_name: &str,
    fields: &[FieldId],
    group_by: Option<&GroupBySpec>,
    aggregate: Option<&AggregateOp>,
    order: &[OrderSpec],
) -> QueryPlanHash {
    let mut payload = Vec::with_capacity(8 + projection_name.len() + fields.len() * 4);
    payload.extend_from_slice(b"cp2b-projected\0");
    payload.extend_from_slice(&(projection_name.len() as u32).to_be_bytes());
    payload.extend_from_slice(projection_name.as_bytes());
    for field in fields {
        payload.extend_from_slice(&field.get().to_be_bytes());
    }
    if group_by.is_none() && aggregate.is_none() {
        return hash_query_plan(&payload);
    }
    payload.extend_from_slice(b"\0shape\0");
    match group_by {
        None => payload.push(0),
        Some(spec) => {
            payload.push(1);
            payload.extend_from_slice(&(spec.keys.len() as u32).to_be_bytes());
            for key in &spec.keys {
                payload.extend_from_slice(&key.get().to_be_bytes());
            }
            payload.extend_from_slice(&(spec.aggregates.len() as u32).to_be_bytes());
            for op in &spec.aggregates {
                extend_with_aggregate_shape(&mut payload, op);
            }
        }
    }
    match aggregate {
        None => payload.push(0),
        Some(op) => {
            payload.push(1);
            extend_with_aggregate_shape(&mut payload, op);
        }
    }
    if group_by.is_some() && !order.is_empty() {
        payload.extend_from_slice(b"\0group_order\0");
        payload.extend_from_slice(&(order.len() as u32).to_be_bytes());
        for spec in order {
            payload.extend_from_slice(&spec.field.get().to_be_bytes());
            payload.push(match spec.direction {
                riffdb_columnar::SortDirection::Asc => 0,
                riffdb_columnar::SortDirection::Desc => 1,
            });
        }
    }
    hash_query_plan(&payload)
}

/// Appends one aggregate's kind and column to a plan-shape payload.
///
/// Order-sensitive by design: `[sum(a), min(b)]` and `[min(b), sum(a)]` return
/// their values in the requested order, so they are different access programs.
fn extend_with_aggregate_shape(payload: &mut Vec<u8>, op: &AggregateOp) {
    let (kind, field) = match op {
        AggregateOp::Count => (1_u8, None),
        AggregateOp::Sum { field } => (2, Some(*field)),
        AggregateOp::Min { field } => (3, Some(*field)),
        AggregateOp::Max { field } => (4, Some(*field)),
        AggregateOp::CountPresent { field } => (5, Some(*field)),
        AggregateOp::CountDistinct { field } => (6, Some(*field)),
        AggregateOp::CountDistinctPresent { field } => (7, Some(*field)),
        AggregateOp::Mean { field } => (8, Some(*field)),
        AggregateOp::Any { field } => (9, Some(*field)),
        AggregateOp::All { field } => (10, Some(*field)),
        AggregateOp::Median { field } => (11, Some(*field)),
        AggregateOp::P90 { field } => (12, Some(*field)),
        AggregateOp::P95 { field } => (13, Some(*field)),
        AggregateOp::P99 { field } => (14, Some(*field)),
        AggregateOp::Stddev { field } => (15, Some(*field)),
        AggregateOp::Filtered {
            op: inner,
            filter_field,
            ..
        } => {
            payload.push(16);
            payload.extend_from_slice(&filter_field.get().to_be_bytes());
            extend_with_aggregate_shape(payload, inner);
            return;
        }
    };
    payload.push(kind);
    match field {
        None => payload.extend_from_slice(&0_u32.to_be_bytes()),
        Some(field) => payload.extend_from_slice(&field.get().to_be_bytes()),
    }
}

fn application_validation_failure(
    code: ValidationCode,
    application_code: ApplicationErrorCode,
) -> ServiceFailure {
    let error = PublicError::validation(ValidationIssues::one(ValidationIssue::new(
        code,
        ValidationPath::root(),
    )));
    match error.with_application_code_hint(application_code) {
        Ok(error) => error.into(),
        Err(_) => ServiceFailure::from(PublicError::validation(ValidationIssues::one(
            ValidationIssue::new(ValidationCode::InvalidValue, ValidationPath::root()),
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffdb_columnar::{OrgKey, encode_org_scope_key};
    use riffdb_contract_ir::{KeyComponentSchema, KeyPurpose, KeySchema, ValueType};
    use riffdb_types::{
        AggregateTypeId, CanonicalBytes, CanonicalString, Date, Timestamp, encode_canonical_value,
    };

    /// B7: org-scope scalar value-level equivalence between partition codec and OrgKey.
    ///
    /// Does **not** claim `OrgKey.as_bytes() == PartitionKey.as_bytes()` — those are
    /// distinct framings of the same `CanonicalValue`.
    #[test]
    fn org_partition_value_level_equivalence() {
        let aggregate = AggregateTypeId::first();
        let samples: Vec<(ValueType, Vec<CanonicalValue>)> = vec![
            (
                ValueType::bool(),
                vec![CanonicalValue::Bool(false), CanonicalValue::Bool(true)],
            ),
            (
                ValueType::u64(),
                vec![
                    CanonicalValue::U64(0),
                    CanonicalValue::U64(1),
                    CanonicalValue::U64(u64::MAX),
                ],
            ),
            (
                ValueType::i64(),
                vec![
                    CanonicalValue::I64(0),
                    CanonicalValue::I64(-1),
                    CanonicalValue::I64(i64::MAX),
                ],
            ),
            (
                ValueType::uuid(),
                vec![
                    CanonicalValue::Uuid([0; 16]),
                    CanonicalValue::Uuid([0xff; 16]),
                    CanonicalValue::Uuid([
                        0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x10, 0x32, 0x54, 0x76,
                        0x98, 0xba, 0xdc, 0xfe,
                    ]),
                ],
            ),
            (
                ValueType::string(64).expect("string type"),
                vec![
                    CanonicalValue::String(CanonicalString::new("a").expect("string")),
                    CanonicalValue::String(CanonicalString::new("org-b").expect("string")),
                ],
            ),
            (
                ValueType::bytes(64).expect("bytes type"),
                vec![
                    CanonicalValue::Bytes(CanonicalBytes::new(vec![0x00]).expect("bytes")),
                    CanonicalValue::Bytes(CanonicalBytes::new(vec![0xde, 0xad]).expect("bytes")),
                ],
            ),
            (
                ValueType::timestamp(),
                vec![
                    CanonicalValue::Timestamp(Timestamp::new(0, 0).expect("ts")),
                    CanonicalValue::Timestamp(Timestamp::new(1, 1_000_000).expect("ts")),
                ],
            ),
            (
                ValueType::date(),
                vec![
                    CanonicalValue::Date(Date::new(0)),
                    CanonicalValue::Date(Date::new(19_000)),
                ],
            ),
        ];

        for (value_type, values) in samples {
            let component =
                KeyComponentSchema::new(value_type.clone(), vec![]).expect("key component");
            let partition_schema =
                KeySchema::new(KeyPurpose::Partition(aggregate), vec![component])
                    .expect("partition schema");

            let mut org_keys = Vec::with_capacity(values.len());
            for value in &values {
                // (a) partition codec round-trips the value.
                let partition = partition_schema
                    .encode_partition(std::slice::from_ref(value))
                    .expect("encode_partition");
                let decoded = partition_schema
                    .decode_partition(&partition)
                    .expect("decode_partition");
                assert_eq!(
                    decoded.as_slice(),
                    std::slice::from_ref(value),
                    "partition decode must recover the exact CanonicalValue for {value_type:?}"
                );

                // (b) OrgKey::from_value equals encode_canonical_value / encode_org_scope_key.
                let org = OrgKey::from_value(value).expect("OrgKey::from_value");
                let via_hook = encode_org_scope_key(value).expect("encode_org_scope_key");
                let direct = encode_canonical_value(value).expect("encode_canonical_value");
                assert_eq!(org, via_hook);
                assert_eq!(org.as_bytes(), direct.as_slice());

                // (c) Document codecs are distinct framings — full bytes need not match.
                // Inequality is expected and acceptable; equality would also be fine for
                // some accidental encodings, so we only assert both succeed.
                let _ = (partition.as_bytes(), org.as_bytes());
                org_keys.push(org);
            }

            // Distinct values never collide on OrgKey.
            for (i, left) in org_keys.iter().enumerate() {
                for (j, right) in org_keys.iter().enumerate() {
                    if i != j {
                        assert_ne!(
                            left, right,
                            "distinct org-scope values must not share an OrgKey for {value_type:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn projected_plan_hash_is_stable_for_same_shape() {
        let a = projected_plan_hash("board", &[FieldId::first()], None, None, &[]);
        let b = projected_plan_hash("board", &[FieldId::first()], None, None, &[]);
        let c = projected_plan_hash("other", &[FieldId::first()], None, None, &[]);
        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    fn hex_plan_hash(hash: QueryPlanHash) -> String {
        hash.as_bytes()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    /// R6 compatibility pin. Extending the plan hash with the result shape must
    /// not move any hash that already existed. Only ROW-shaped plans existed:
    /// the wire rejected every aggregate and grouped body until this package,
    /// so no aggregate plan hash was ever minted.
    ///
    /// The two literals were computed from the pre-extension implementation at
    /// base commit `687cda3f`. If this test fails, the row plan identity moved
    /// and every persisted or audited projected plan hash changed with it.
    #[test]
    fn row_plan_hashes_are_unchanged_by_the_aggregate_shape_extension() {
        let fields = [
            FieldId::new(2).expect("field id"),
            FieldId::new(5).expect("field id"),
            FieldId::new(9).expect("field id"),
        ];
        assert_eq!(
            hex_plan_hash(projected_plan_hash("board", &fields, None, None, &[])),
            "ed07880b5ed67c801ce42129f8e16366de6800eabd2bb77ddaa27df6bfeca977",
            "row plan hash for (board, [2,5,9]) moved"
        );
        assert_eq!(
            hex_plan_hash(projected_plan_hash("board", &[], None, None, &[])),
            "dd7fde99353b0c1dc474fae3c21249088412e7076a319b78c6e228177642e29f",
            "row plan hash for (board, []) moved"
        );
    }

    /// The collision R6 exists to remove: a filter and an aggregate over the
    /// same columns are different access programs and must not share one plan
    /// identity. Every distinct shape below must hash differently.
    #[test]
    fn aggregate_and_group_shapes_do_not_collide_with_rows_or_each_other() {
        let field = FieldId::new(2).expect("field id");
        let other = FieldId::new(5).expect("field id");
        let shapes: Vec<QueryPlanHash> = vec![
            projected_plan_hash("board", &[field], None, None, &[]),
            projected_plan_hash("board", &[field], None, Some(&AggregateOp::Count), &[]),
            projected_plan_hash(
                "board",
                &[field],
                None,
                Some(&AggregateOp::Sum { field }),
                &[],
            ),
            projected_plan_hash(
                "board",
                &[field],
                None,
                Some(&AggregateOp::Min { field }),
                &[],
            ),
            projected_plan_hash(
                "board",
                &[field],
                None,
                Some(&AggregateOp::Max { field }),
                &[],
            ),
            projected_plan_hash(
                "board",
                &[field],
                Some(&GroupBySpec {
                    keys: vec![field],
                    aggregates: vec![AggregateOp::Count],
                }),
                None,
                &[],
            ),
            projected_plan_hash(
                "board",
                &[field],
                Some(&GroupBySpec {
                    keys: vec![other],
                    aggregates: vec![AggregateOp::Count],
                }),
                None,
                &[],
            ),
            projected_plan_hash(
                "board",
                &[field],
                Some(&GroupBySpec {
                    keys: vec![field],
                    aggregates: vec![AggregateOp::Sum { field }, AggregateOp::Count],
                }),
                None,
                &[],
            ),
            // Same aggregate multiset, different requested order: the response
            // column order differs, so the plan differs.
            projected_plan_hash(
                "board",
                &[field],
                Some(&GroupBySpec {
                    keys: vec![field],
                    aggregates: vec![AggregateOp::Count, AggregateOp::Sum { field }],
                }),
                None,
                &[],
            ),
            projected_plan_hash(
                "board",
                &[field],
                Some(&GroupBySpec {
                    keys: vec![field],
                    aggregates: vec![AggregateOp::Count],
                }),
                None,
                &[OrderSpec {
                    field,
                    direction: riffdb_columnar::SortDirection::Desc,
                }],
            ),
        ];
        for (left_index, left) in shapes.iter().enumerate() {
            for (right_index, right) in shapes.iter().enumerate() {
                if left_index != right_index {
                    assert_ne!(
                        left, right,
                        "plan shapes {left_index} and {right_index} collide"
                    );
                }
            }
        }
    }

    #[test]
    fn max_columnar_waiters_matches_notification_bound() {
        assert_eq!(crate::columnar_notification::MAX_COLUMNAR_WAITERS, 256);
    }

    #[test]
    fn projected_query_rejects_range_predicate_and_aggregate_on_secret_field() {
        let secret_field = FieldId::new(7).expect("secret field");
        let plain_field = FieldId::new(8).expect("plain field");
        let secret_fields = vec![secret_field];
        let body =
            |predicates: Vec<ColumnPredicate>, aggregate: Option<AggregateOp>| ResolvedBody {
                select: vec![plain_field],
                predicates,
                order: Vec::new(),
                limit: None,
                group_by: None,
                aggregate,
                authz_fields: vec![plain_field, secret_field],
                plan_shape_fields: vec![plain_field],
            };

        // Equality predicate on secret field remains allowed (ADR-0118).
        let eq_only = body(
            vec![ColumnPredicate::Eq {
                field: secret_field,
                value: CanonicalValue::string("tok").expect("str"),
            }],
            None,
        );
        assert!(!eq_only.has_forbidden_secret_query_usage(&secret_fields));

        // Range predicate on secret field is forbidden (D-08).
        let range_secret = body(
            vec![ColumnPredicate::Range {
                field: secret_field,
                low: Some(CanonicalValue::string("a").expect("str")),
                high: None,
            }],
            None,
        );
        assert!(range_secret.has_forbidden_secret_query_usage(&secret_fields));

        // Aggregate over secret field is forbidden (F-155 / D-08).
        let agg_secret = body(
            Vec::new(),
            Some(AggregateOp::Min {
                field: secret_field,
            }),
        );
        assert!(agg_secret.has_forbidden_secret_query_usage(&secret_fields));
    }
}
