//! Runtime-agnostic bounded server-streaming query state machine (`ADR-0436`).
//!
//! Resolves the contract/module/program, parameters, capability authorization,
//! and `ADR-0428` row-policy view once, executes page 1 immediately (capturing
//! `application_head` and validating all preconditions fail-closed before
//! returning the stream), and pulls pages `2..=max_pages` directly on demand
//! pinned to page 1's snapshot epoch. Dropping `QueryPageStream` immediately
//! releases every handle with no background tasks.

use super::*;
use crate::{LongPatternProjectionPort, RequestControl};

fn check_stream_control(control: &RequestControl) -> ServiceResult<()> {
    if control.is_cancelled() {
        return Err(ServiceFailure::Cancelled);
    }
    if control.is_deadline_exceeded() {
        return Err(ServiceFailure::DeadlineExceeded);
    }
    Ok(())
}

/// Inclusive upper bound on pages a single `StreamQuery` invocation may emit
/// (`ADR-0436` Decision 2).
pub const MAX_STREAMED_QUERY_PAGES: u32 = 256;

/// Bounded pull-driven server-side page stream produced by
/// `SymbolicQueryApplication::stream_*`.
pub struct QueryPageStream {
    application_head: u64,
    first: Option<ExecuteSymbolicQueryResult>,
    continuation: Option<StreamContinuation>,
}

enum StreamContinuation {
    Compiled(Box<CompiledStreamState>),
    CursorLoop(Box<CursorLoopStreamState>),
}

struct CompiledStreamState {
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    bundle: riffdb_catalog::ValidatedContractBundle,
    begun: crate::orchestration::BegunInvocation,
    execution_authorization: AuthorizedApplicationQuery,
    executor: Arc<dyn riffdb_query_executor::QueryExecutionPort>,
    long_pattern_provider: Option<Arc<dyn LongPatternProjectionPort>>,
    program: riffdb_types::OwnedCapacitySharedV1<QueryAccessProgramV1>,
    aggregates: CompiledQueryAggregates,
    parameters: QueryParameters,
    row_policy: riffdb_types::OwnedCapacitySharedV1<PolicyScopedView>,
    cursor_lookup: QueryCursorLookup,
    current_state: Option<QueryCursorState>,
    pinned_head: u64,
    minimum_application_head: Option<u64>,
    admission_head_fenced: bool,
    module_hash: Option<QueryModuleHash>,
    named_response_plan_hash: Option<QueryPlanHash>,
    retain_compact_result: bool,
    retain_packed_result: bool,
    remaining_pages: u32,
    audit_finished: bool,
}

struct CursorLoopStreamState {
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    request: NamedSymbolicQueryRequest,
    next_cursor: Option<CursorToken>,
    pinned_head: u64,
    remaining_pages: u32,
}

impl QueryPageStream {
    pub(crate) fn single(page: ExecuteSymbolicQueryResult) -> Self {
        Self {
            application_head: page.application_head(),
            first: Some(page),
            continuation: None,
        }
    }

    fn with_compiled(first: ExecuteSymbolicQueryResult, state: CompiledStreamState) -> Self {
        Self {
            application_head: first.application_head(),
            first: Some(first),
            continuation: Some(StreamContinuation::Compiled(Box::new(state))),
        }
    }

    fn with_cursor_loop(first: ExecuteSymbolicQueryResult, state: CursorLoopStreamState) -> Self {
        Self {
            application_head: first.application_head(),
            first: Some(first),
            continuation: Some(StreamContinuation::CursorLoop(Box::new(state))),
        }
    }

    pub(crate) fn first_page(&self) -> Option<&ExecuteSymbolicQueryResult> {
        self.first.as_ref()
    }

    /// Snapshot head pinned by page 1 of this stream.
    #[must_use]
    pub const fn application_head(&self) -> u64 {
        self.application_head
    }

    /// Pulls the next bounded page, or returns `None` once the stream is
    /// exhausted or reaches `max_pages`.
    pub async fn next_page(&mut self) -> Option<ServiceResult<ExecuteSymbolicQueryResult>> {
        if let Some(first) = self.first.take() {
            return Some(Ok(first));
        }
        let continuation = self.continuation.as_mut()?;
        match continuation {
            StreamContinuation::Compiled(state) => {
                if state.remaining_pages == 0 {
                    if !state.audit_finished {
                        state.audit_finished = true;
                        let _ = finish_success(&state.service, &state.context, &state.begun).await;
                    }
                    self.continuation = None;
                    return None;
                }
                let Some(prior_state) = state.current_state.take() else {
                    if !state.audit_finished {
                        state.audit_finished = true;
                        let _ = finish_success(&state.service, &state.context, &state.begun).await;
                    }
                    self.continuation = None;
                    return None;
                };
                if let Err(failure) = check_stream_control(state.context.control()) {
                    state.audit_finished = true;
                    let final_failure =
                        finish_failure(&state.service, &state.context, &state.begun, failure).await;
                    self.continuation = None;
                    return Some(Err(final_failure));
                }
                let page_result = execute_one_stream_page(
                    &state.service,
                    &state.context,
                    &state.bundle,
                    &state.begun,
                    &state.execution_authorization,
                    state.executor.as_ref(),
                    state.long_pattern_provider.as_deref(),
                    &state.program,
                    &state.aggregates,
                    &state.parameters,
                    &state.row_policy,
                    &state.cursor_lookup,
                    Some(&prior_state),
                    Some(state.pinned_head),
                    state.minimum_application_head,
                    state.admission_head_fenced,
                    state.module_hash,
                    state.named_response_plan_hash,
                    state.retain_compact_result,
                    state.retain_packed_result,
                )
                .await;
                match page_result {
                    Ok((page, next_state)) => {
                        state.remaining_pages = state.remaining_pages.saturating_sub(1);
                        state.current_state = next_state;
                        if state.remaining_pages == 0 || state.current_state.is_none() {
                            state.audit_finished = true;
                            let _ =
                                finish_success(&state.service, &state.context, &state.begun).await;
                            self.continuation = None;
                        }
                        Some(Ok(page))
                    }
                    Err(failure) => {
                        state.audit_finished = true;
                        let final_failure =
                            finish_failure(&state.service, &state.context, &state.begun, failure)
                                .await;
                        self.continuation = None;
                        Some(Err(final_failure))
                    }
                }
            }
            StreamContinuation::CursorLoop(state) => {
                if state.remaining_pages == 0 {
                    self.continuation = None;
                    return None;
                }
                let Some(next_cursor) = state.next_cursor.take() else {
                    self.continuation = None;
                    return None;
                };
                if let Err(failure) = check_stream_control(state.context.control()) {
                    self.continuation = None;
                    return Some(Err(failure));
                }
                state.request.cursor = Some(next_cursor);
                state.request.minimum_application_head = Some(state.pinned_head);
                match execute_named_query(
                    Arc::clone(&state.service),
                    state.context.fork_for_stream_page(),
                    state.request.clone(),
                )
                .await
                {
                    Ok(page) => {
                        if page.application_head() != state.pinned_head {
                            self.continuation = None;
                            return Some(Err(application_validation_failure(
                                ValidationCode::InvalidValue,
                                ApplicationErrorCode::CursorInvalid,
                            )));
                        }
                        state.remaining_pages = state.remaining_pages.saturating_sub(1);
                        state.next_cursor = page.next_cursor();
                        if state.remaining_pages == 0 || state.next_cursor.is_none() {
                            self.continuation = None;
                        }
                        Some(Ok(page))
                    }
                    Err(failure) => {
                        self.continuation = None;
                        Some(Err(failure))
                    }
                }
            }
        }
    }
}

pub(crate) fn validate_stream_max_pages(max_pages: u32) -> ServiceResult<u32> {
    if max_pages == 0 || max_pages > MAX_STREAMED_QUERY_PAGES {
        return Err(application_validation_failure(
            ValidationCode::InvalidValue,
            ApplicationErrorCode::InvalidRequest,
        ));
    }
    Ok(max_pages)
}

pub(super) async fn stream_query(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    request: ExecuteSymbolicQueryRequest,
    max_pages: u32,
) -> ServiceResult<QueryPageStream> {
    const OPERATION: ServiceOperationV1 = ServiceOperationV1::ExecuteQuery;
    let max_pages = validate_stream_max_pages(max_pages)?;
    let (bundle, active_snapshot) = prepare_selected_contract_for_query(
        &service,
        &context,
        request.contract().selection(),
        OPERATION,
    )
    .await?;
    ensure_selected_hash(request.contract(), &bundle)?;
    let compiled = compile_parts(request.source().as_str(), bundle.bundle()).map_err(|_| {
        application_validation_failure(
            ValidationCode::InvalidValue,
            ApplicationErrorCode::QueryInvalid,
        )
    })?;
    stream_compiled_query(
        service,
        context,
        bundle,
        active_snapshot,
        riffdb_types::OwnedCapacitySharedV1::new(compiled.program),
        CompiledQueryAggregates::Empty,
        Arc::new(compiled.document),
        None,
        None,
        None,
        QueryAuthority::AdHoc,
        request.parameters,
        request.cursor,
        request.minimum_application_head,
        request.consistency,
        false,
        false,
        max_pages,
    )
    .await
}

pub(super) async fn stream_named_query(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    request: NamedSymbolicQueryRequest,
    max_pages: u32,
) -> ServiceResult<QueryPageStream> {
    const OPERATION: ServiceOperationV1 = ServiceOperationV1::ExecuteQuery;
    let max_pages = validate_stream_max_pages(max_pages)?;
    let plan_lookup_started = Instant::now();
    let query_name = QueryOperationName::new(request.query_name.clone())
        .map_err(|_| validation_failure(ValidationCode::InvalidValue))?;
    let fast_resolution = match (
        service.providers.query_modules.as_ref(),
        request.contract.exact_identity(),
        request.module_hash,
    ) {
        (Some(modules), Some((lineage, version, contract_hash)), Some(module_hash)) => {
            match modules.prepare_exact_named_query_borrowed(
                context.control(),
                lineage,
                version,
                contract_hash,
                module_hash,
                &query_name,
            ) {
                Ok(resolution) => resolution,
                Err(crate::QueryModuleReadError::Unavailable) => {
                    return Err(PublicError::storage_unavailable().into());
                }
                Err(crate::QueryModuleReadError::Integrity) => {
                    return Err(service.internal_failure(OPERATION, InternalDefect::ProofMismatch));
                }
            }
        }
        _ => None,
    };
    let (bundle, active_snapshot, module, query_index) = if let Some(resolution) = fast_resolution {
        let (bundle, module, query_index) = resolution.into_parts();
        ensure_selected_hash(&request.contract, &bundle)?;
        let active_snapshot = ensure_contract_within_serving_window(&service, &context, &bundle)?;
        (bundle, active_snapshot, module, query_index)
    } else {
        let (mut bundle, active_snapshot) = prepare_selected_contract_for_query(
            &service,
            &context,
            request.contract.selection(),
            OPERATION,
        )
        .await?;
        ensure_selected_hash(&request.contract, &bundle)?;
        let mut loaded = load_query_module(
            &service,
            &context,
            bundle.clone(),
            request.module_hash,
            OPERATION,
        )
        .await?;
        if loaded.is_none()
            && matches!(request.contract.selection(), ContractSelection::Active)
            && request.module_hash.is_some()
            && let Some(active) = active_snapshot.as_ref()
        {
            for candidate in active.serving_window_bundles().iter().rev().skip(1) {
                if let Some(found) = load_query_module(
                    &service,
                    &context,
                    candidate.clone(),
                    request.module_hash,
                    OPERATION,
                )
                .await?
                {
                    bundle = candidate.clone();
                    loaded = Some(found);
                    break;
                }
            }
        }
        let module = loaded.ok_or_else(|| {
            application_validation_failure(
                ValidationCode::InvalidValue,
                ApplicationErrorCode::ModuleUnavailable,
            )
        })?;
        let query_index = module
            .module()
            .queries()
            .binary_search_by(|query| query.name().cmp(query_name.as_str()))
            .map_err(|_| {
                application_validation_failure(
                    ValidationCode::InvalidValue,
                    ApplicationErrorCode::QueryUnavailable,
                )
            })?;
        (bundle, active_snapshot, module, query_index)
    };
    let module_hash = module.identity();
    let query = &module.module().queries()[query_index];
    service
        .providers
        .telemetry
        .record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
            stage: ReadPipelineStage::PlanLookup,
            elapsed: plan_lookup_started.elapsed(),
        });

    let is_specialized_family = query.shared_exact_predicate_result().is_some()
        || query.shared_nullable_exact_predicate_result().is_some()
        || query.shared_exact_text_result().is_some()
        || query.shared_tokenized_text_result().is_some();
    if is_specialized_family {
        return stream_named_query_via_cursor_loop(service, context, request, max_pages).await;
    }

    let presence = query
        .operational_family()
        .map(riffdb_query_ir::OperationalQueryFamilyV1::presence_parameters)
        .or_else(|| {
            query
                .order_family()
                .map(riffdb_query_ir::OrderQueryFamilyV1::presence_parameters)
        })
        .map(|parameters| {
            parameters
                .iter()
                .map(|name| {
                    request
                        .parameters
                        .get(name)
                        .is_some_and(|value| !matches!(value, SubmittedValue::Null))
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let order_program = query.order_family().and_then(|family| {
        let submitted = request.parameters.get(family.selector_parameter())?;
        let member = match submitted {
            SubmittedValue::Enum(value) => match (value.type_id(), value.variant_id()) {
                (Some(type_id), Some(variant_id)) => {
                    family.select_with_presence(&presence, type_id, variant_id)
                }
                _ => value
                    .name()
                    .and_then(|name| family.select_name_with_presence(&presence, name.as_str())),
            },
            SubmittedValue::String(value) => {
                family.select_name_with_presence(&presence, value.as_str())
            }
            _ => None,
        }?;
        Some(member.shared_program())
    });
    let program = order_program
        .or_else(|| query.select_program(&presence))
        .ok_or_else(|| {
            application_validation_failure(
                ValidationCode::InvalidValue,
                ApplicationErrorCode::QueryInvalid,
            )
        })?;
    if program.projected_source().is_some() || program.projected_table_source().is_some() {
        return stream_named_query_via_cursor_loop(service, context, request, max_pages).await;
    }
    if program
        .steps()
        .iter()
        .any(|step| matches!(step.access(), QueryAccessKind::Nearest { .. }))
    {
        return Err(application_validation_failure(
            ValidationCode::InvalidValue,
            ApplicationErrorCode::ProjectedSourceRequired,
        ));
    }
    let (response_plan_hash, cursor_plan_hash) = named_query_plan_hashes(query, &program);
    let family_aggregates = query
        .operational_family()
        .map(riffdb_query_ir::OperationalQueryFamilyV1::aggregates)
        .or_else(|| {
            query
                .order_family()
                .map(riffdb_query_ir::OrderQueryFamilyV1::aggregates)
        })
        .unwrap_or(&[]);
    let aggregates = if family_aggregates.is_empty() {
        CompiledQueryAggregates::Empty
    } else if !program.surface().aggregates().is_empty()
        && program.surface().aggregates().len() == family_aggregates.len()
    {
        CompiledQueryAggregates::ProgramSurface
    } else {
        CompiledQueryAggregates::Explicit(Arc::from(family_aggregates))
    };
    stream_compiled_query(
        service,
        context,
        bundle,
        active_snapshot,
        program,
        aggregates,
        query.shared_document(),
        Some(module_hash),
        Some(response_plan_hash),
        Some(cursor_plan_hash),
        QueryAuthority::Named {
            module_hash,
            query_name,
        },
        request.parameters,
        request.cursor,
        request.minimum_application_head,
        request.consistency,
        request.accepts_compact_result_v1,
        request.accepts_packed_result_v1,
        max_pages,
    )
    .await
}

async fn stream_named_query_via_cursor_loop(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    request: NamedSymbolicQueryRequest,
    max_pages: u32,
) -> ServiceResult<QueryPageStream> {
    let first = execute_named_query(
        Arc::clone(&service),
        context.fork_for_stream_page(),
        request.clone(),
    )
    .await?;
    let Some(next_cursor) = first.next_cursor() else {
        return Ok(QueryPageStream::single(first));
    };
    if max_pages == 1 {
        return Ok(QueryPageStream::single(first));
    }
    let pinned_head = first.application_head();
    Ok(QueryPageStream::with_cursor_loop(
        first,
        CursorLoopStreamState {
            service,
            context,
            request,
            next_cursor: Some(next_cursor),
            pinned_head,
            remaining_pages: max_pages - 1,
        },
    ))
}

#[allow(clippy::too_many_arguments)]
async fn stream_compiled_query(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    bundle: riffdb_catalog::ValidatedContractBundle,
    active_snapshot: Option<riffdb_catalog::ActiveCatalogSnapshot>,
    program: riffdb_types::OwnedCapacitySharedV1<QueryAccessProgramV1>,
    aggregates: CompiledQueryAggregates,
    document: Arc<Document>,
    module_hash: Option<QueryModuleHash>,
    named_response_plan_hash: Option<QueryPlanHash>,
    named_cursor_plan_hash: Option<QueryPlanHash>,
    authority: QueryAuthority,
    submitted: SymbolicQueryParameters,
    cursor: Option<CursorToken>,
    minimum_application_head: Option<u64>,
    consistency: Option<QueryConsistencyV1>,
    retain_compact_result: bool,
    retain_packed_result: bool,
    max_pages: u32,
) -> ServiceResult<QueryPageStream> {
    const OPERATION: ServiceOperationV1 = ServiceOperationV1::ExecuteQuery;
    if program.steps().len() > MAX_SYMBOLIC_QUERY_STEPS {
        return Err(validation_failure(ValidationCode::InvalidValue));
    }
    let program = if let Some(active) = active_snapshot.as_ref()
        && active.pointer().lineage() == program.contract().lineage()
    {
        let bound = active
            .bind_query_program(&program)
            .map_err(|_| PublicError::contract_mismatch(active.pointer().contract_version()))?;
        riffdb_types::OwnedCapacitySharedV1::new(bound)
    } else {
        program
    };
    let consistency =
        effective_query_consistency(!program.surface().candidates().is_empty(), consistency);
    let parameters = materialize_query_parameters_for_plan(
        &service,
        OPERATION,
        bundle.bundle(),
        program.identity().hash(),
        &document,
        &submitted,
    )?;
    let target =
        application_query_target(bundle.bundle(), &program, &parameters, context.ingress())
            .ok_or_else(|| validation_failure(ValidationCode::InvalidValue))?;
    let operation_request = match authority {
        QueryAuthority::AdHoc => OperationRequest::execute_ad_hoc_query(target),
        QueryAuthority::Named {
            module_hash,
            query_name,
        } => OperationRequest::execute_named_query(
            bundle.lineage().clone(),
            module_hash,
            query_name,
            target,
        )
        .map_err(|_| service.internal_failure(OPERATION, InternalDefect::ProofMismatch))?,
    };
    let cursor_plan_hash = named_cursor_plan_hash.unwrap_or_else(|| program.identity().hash());
    let cursor_parameter_hash = query_cursor_parameter_hash(&program, &parameters)
        .ok_or_else(|| validation_failure(ValidationCode::InvalidValue))?;
    let cursor_lookup = QueryCursorLookup::new(
        CursorContractIdentity::new(
            program.contract().lineage().clone(),
            program.contract().version(),
            program.contract().bundle_hash(),
        ),
        module_hash,
        cursor_plan_hash,
        cursor_parameter_hash,
        context.principal().capability_id(),
        context.principal().capability_revision(),
    );

    let begun = begin_symbolic(&service, &context, &bundle, operation_request, OPERATION).await?;
    let prior = match cursor {
        Some(token) => match service.cursors.resolve_query(
            token,
            context.principal().principal_id(),
            &cursor_lookup,
        ) {
            Ok(state) => Some(state),
            Err(CursorAccessError::InvalidCursor) => {
                let failure = application_validation_failure(
                    ValidationCode::InvalidValue,
                    ApplicationErrorCode::CursorInvalid,
                );
                return Err(finish_failure(&service, &context, &begun, failure).await);
            }
            Err(CursorAccessError::Unavailable) => {
                let failure = PublicError::storage_unavailable().into();
                return Err(finish_failure(&service, &context, &begun, failure).await);
            }
        },
        None => None,
    };
    let Some(executor) = service.providers.query_executor.clone() else {
        let failure = PublicError::storage_unavailable().into();
        return Err(finish_failure(&service, &context, &begun, failure).await);
    };
    let empty_partition_set = program.partition_route().is_finite_set()
        && matches!(
            parameters.get(program.partition_parameter()),
            Some(CanonicalValue::List(values)) if values.values().is_empty()
        );
    let has_long_pattern = !empty_partition_set
        && program
            .steps()
            .iter()
            .any(|step| matches!(step.access(), QueryAccessKind::LongPatternCandidate { .. }));
    let long_pattern_provider = if has_long_pattern {
        let Some(provider) = service.providers.long_pattern.clone() else {
            let failure = PublicError::storage_unavailable().into();
            return Err(finish_failure(&service, &context, &begun, failure).await);
        };
        Some(provider)
    } else {
        None
    };

    let execution_authorization = begun
        .reauthorize_read(&service, &context)
        .await?
        .into_application_query()
        .ok_or_else(|| service.internal_failure(OPERATION, InternalDefect::ProofMismatch))?;
    let initial_pinned_head = prior.as_deref().and_then(|state| {
        (state.admission_head_fenced() || minimum_application_head == Some(state.snapshot_head()))
            .then_some(state.snapshot_head())
    });
    let (minimum_application_head, admission_head_fenced) = match prior.as_deref() {
        Some(prior) => {
            let Some(frozen) =
                resume_query_consistency(prior, minimum_application_head, consistency)
            else {
                let failure = application_validation_failure(
                    ValidationCode::InvalidValue,
                    ApplicationErrorCode::CursorInvalid,
                );
                return Err(finish_failure(&service, &context, &begun, failure).await);
            };
            frozen
        }
        None => {
            let floor = match resolve_admission_head_floor(
                &service,
                &context,
                minimum_application_head,
                consistency,
            )
            .await
            {
                Ok(floor) => floor,
                Err(failure) => {
                    return Err(finish_failure(&service, &context, &begun, failure).await);
                }
            };
            (
                floor,
                consistency == Some(QueryConsistencyV1::AdmissionHead),
            )
        }
    };
    let execution_authorization = match crate::application_head_wait::wait_for_application_head(
        &service,
        &context,
        minimum_application_head,
    )
    .await
    {
        Ok(false) => execution_authorization,
        Ok(true) => begun
            .reauthorize_read(&service, &context)
            .await?
            .into_application_query()
            .ok_or_else(|| service.internal_failure(OPERATION, InternalDefect::ProofMismatch))?,
        Err(failure) => return Err(finish_failure(&service, &context, &begun, failure).await),
    };
    let row_policy = riffdb_types::OwnedCapacitySharedV1::new(resolve_query_view_for_program(
        &service,
        OPERATION,
        &execution_authorization,
        bundle.bundle(),
        &program,
    )?);

    // Execute page 1 before returning the stream so every authorization,
    // cursor, policy, and freshness error fails the RPC cleanly.
    let (first_result, next_state) = match execute_one_stream_page(
        &service,
        &context,
        &bundle,
        &begun,
        &execution_authorization,
        executor.as_ref(),
        long_pattern_provider.as_deref(),
        &program,
        &aggregates,
        &parameters,
        &row_policy,
        &cursor_lookup,
        prior.as_deref(),
        initial_pinned_head,
        minimum_application_head,
        admission_head_fenced,
        module_hash,
        named_response_plan_hash,
        retain_compact_result,
        retain_packed_result,
    )
    .await
    {
        Ok(page) => page,
        Err(failure) => return Err(finish_failure(&service, &context, &begun, failure).await),
    };

    let supports_cursor = program
        .steps()
        .iter()
        .any(|step| step.cursor_parameter().is_some());
    let Some(next_state) = next_state.filter(|_| supports_cursor) else {
        finish_success(&service, &context, &begun).await?;
        return Ok(QueryPageStream::single(first_result));
    };
    if max_pages == 1 {
        finish_success(&service, &context, &begun).await?;
        return Ok(QueryPageStream::single(first_result));
    }

    let pinned_head = first_result.application_head();
    Ok(QueryPageStream::with_compiled(
        first_result,
        CompiledStreamState {
            service,
            context,
            bundle,
            begun,
            execution_authorization,
            executor,
            long_pattern_provider,
            program,
            aggregates,
            parameters,
            row_policy,
            cursor_lookup,
            current_state: Some(next_state),
            pinned_head,
            minimum_application_head,
            admission_head_fenced,
            module_hash,
            named_response_plan_hash,
            retain_compact_result,
            retain_packed_result,
            remaining_pages: max_pages - 1,
            audit_finished: false,
        },
    ))
}

#[allow(clippy::too_many_arguments)]
async fn execute_one_stream_page(
    service: &Arc<RiffDbServiceInner>,
    context: &RequestContext,
    bundle: &riffdb_catalog::ValidatedContractBundle,
    begun: &crate::orchestration::BegunInvocation,
    execution_authorization: &AuthorizedApplicationQuery,
    executor: &dyn riffdb_query_executor::QueryExecutionPort,
    long_pattern_provider: Option<&dyn LongPatternProjectionPort>,
    program: &riffdb_types::OwnedCapacitySharedV1<QueryAccessProgramV1>,
    aggregates: &CompiledQueryAggregates,
    parameters: &QueryParameters,
    row_policy: &riffdb_types::OwnedCapacitySharedV1<PolicyScopedView>,
    cursor_lookup: &QueryCursorLookup,
    prior_state: Option<&QueryCursorState>,
    pinned_head: Option<u64>,
    minimum_application_head: Option<u64>,
    admission_head_fenced: bool,
    module_hash: Option<QueryModuleHash>,
    named_response_plan_hash: Option<QueryPlanHash>,
    retain_compact_result: bool,
    retain_packed_result: bool,
) -> ServiceResult<(ExecuteSymbolicQueryResult, Option<QueryCursorState>)> {
    const OPERATION: ServiceOperationV1 = ServiceOperationV1::ExecuteQuery;
    let aggregates_slice: &[riffdb_query_ir::OperationalAggregateV1] = match aggregates {
        CompiledQueryAggregates::Empty => &[],
        CompiledQueryAggregates::ProgramSurface => program.surface().aggregates(),
        CompiledQueryAggregates::Explicit(explicit) => explicit.as_ref(),
    };
    let (snapshot, cursor_guard, next_cursor_state) = crate::read_retry::with_read_retry(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        service.providers.telemetry.as_ref(),
        OPERATION,
        |_attempt| {
            let prior_cont = prior_state.map(QueryCursorState::continuation);
            async move {
                let mut provider_leases = crate::cursor::QueryProviderEpochLeases::default();
                let executed = if let Some(provider) = long_pattern_provider {
                    let prepared = execute_provider_with_readiness(
                        context.control(),
                        service.providers.deadline_scheduler.as_ref(),
                        || {
                            service.cursors.active_count().map_err(|_| {
                                LongPatternPreparationError::Provider(
                                    ExactTextProjectionPortError::Unavailable,
                                )
                            })?;
                            prepare_long_pattern_participants(
                                execution_authorization,
                                provider,
                                program,
                                parameters,
                                prior_state,
                                row_policy,
                                minimum_application_head,
                            )
                        },
                        long_pattern_readiness_error,
                        || async {
                            begun.reauthorize_read(service, context).await?;
                            Ok(())
                        },
                    )
                    .await;
                    let prepared = match prepared {
                        Ok(prepared) => prepared,
                        Err(failure) => return Err(Err(failure)),
                    };
                    match prepared {
                        Ok((proof, batches, policy_shape, leases)) => {
                            provider_leases = leases;
                            execute_authorized_provider_query_page(
                                execution_authorization,
                                executor,
                                program,
                                aggregates_slice,
                                parameters,
                                prior_cont,
                                row_policy,
                                policy_shape,
                                &proof,
                                &batches,
                            )
                        }
                        Err(LongPatternPreparationError::Query(error)) => Err(error),
                        Err(LongPatternPreparationError::Provider(error)) => {
                            let Some(code) = exact_projection_application_code(error) else {
                                return Err(Err(service
                                    .internal_failure(OPERATION, InternalDefect::ProofMismatch)));
                            };
                            return Err(Err(application_validation_failure(
                                ValidationCode::InvalidValue,
                                code,
                            )));
                        }
                    }
                } else {
                    execute_authorized_query_page(
                        execution_authorization,
                        executor,
                        program,
                        aggregates_slice,
                        parameters,
                        prior_cont,
                        row_policy,
                    )
                };
                let snapshot = match executed {
                    Ok(snapshot) => snapshot,
                    Err(QueryExecutionError::BackendUnavailable) => {
                        return Err(Ok(
                            crate::read_retry::RetryableReadFault::BackendUnavailable,
                        ));
                    }
                    Err(error) => {
                        return Err(Err(execution_failure(service, OPERATION, error)));
                    }
                };
                if pinned_head.is_some_and(|head| head != snapshot.application_head()) {
                    return Err(Err(application_validation_failure(
                        ValidationCode::InvalidValue,
                        ApplicationErrorCode::CursorInvalid,
                    )));
                }
                if minimum_application_head
                    .is_some_and(|minimum| snapshot.application_head() < minimum)
                {
                    return Err(Err(application_validation_failure(
                        ValidationCode::InvalidValue,
                        ApplicationErrorCode::FreshnessUnsatisfied,
                    )));
                }
                let continuation = match (snapshot.continuation_binding(), snapshot.continuation())
                {
                    (Some(binding), Some(lower)) => QueryContinuation::checked(
                        binding.to_owned(),
                        lower.to_vec(),
                        snapshot.index_epochs().clone(),
                    ),
                    (None, None) => None,
                    _ => {
                        return Err(Err(
                            service.internal_failure(OPERATION, InternalDefect::ProofMismatch)
                        ));
                    }
                };
                let (cursor_guard, next_state) = match continuation {
                    Some(continuation) => {
                        let next_state = QueryCursorState::new(
                            continuation.clone(),
                            snapshot.application_head(),
                            minimum_application_head,
                            admission_head_fenced,
                        );
                        let state_for_registry = QueryCursorState::new(
                            continuation,
                            snapshot.application_head(),
                            minimum_application_head,
                            admission_head_fenced,
                        )
                        .with_provider_leases(provider_leases);
                        match service.cursors.register_query_unpublished(
                            context.principal().principal_id(),
                            cursor_lookup.clone(),
                            state_for_registry,
                        ) {
                            Ok(guard) => {
                                if guard.capacity_evicted() {
                                    service
                                        .providers
                                        .telemetry
                                        .record(ServiceTelemetryEvent::CursorEvicted);
                                }
                                (Some(guard), Some(next_state))
                            }
                            Err(_) => {
                                return Err(Ok(
                                    crate::read_retry::RetryableReadFault::CursorUnavailable,
                                ));
                            }
                        }
                    }
                    None => (None, None),
                };
                Ok((snapshot, cursor_guard, next_state))
            }
        },
    )
    .await?;

    begun.reauthorize_read(service, context).await?;
    let mut result = ExecuteSymbolicQueryResult::from_snapshot(
        program,
        snapshot,
        (bundle.enum_variant_names()).clone(),
        retain_compact_result && module_hash.is_some(),
        retain_packed_result && module_hash.is_some(),
    );
    if let Some(module_hash) = module_hash {
        result.identity.module_hash = Some(module_hash);
        result.identity.plan_hash =
            named_response_plan_hash.unwrap_or_else(|| program.identity().hash());
    }
    result.ensure_enum_variants_representable(service, context, bundle)?;
    result.next_cursor = cursor_guard.map(crate::CursorPublicationGuard::publish);
    Ok((result, next_cursor_state))
}
