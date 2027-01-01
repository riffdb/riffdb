//! Named-query reads over event projections: a bounded, paced causal wait
//! for the caller's commit, then the projection pages at one frontier.

use super::*;
use crate::wait::{
    MAX_PROJECTION_WAIT_OBSERVATIONS_PER_WINDOW, PROJECTION_WAIT_OBSERVATION_WINDOW,
    ProjectionOperationWaitError, poll_projection_operation_once, wait_for_projection_operation,
};

#[allow(clippy::too_many_arguments)]
pub(super) async fn fetch_event_projection_candidate_rows(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &crate::orchestration::BegunInvocation,
    bundle: &riffdb_contract_ir::ContractBundle,
    step: &riffdb_query_ir::QueryAccessStep,
    parameters: &QueryParameters,
    projection_name: &str,
    projection_id: riffdb_types::ProjectionId,
    freshness: &ProjectedVectorFreshnessV1,
    minimum_application_head: Option<u64>,
    admission_head_fenced: bool,
) -> ServiceResult<(Vec<QueryRow>, u64, String, u64)> {
    const OPERATION: ServiceOperationV1 = ServiceOperationV1::ExecuteQuery;
    let bound_schema = bundle
        .bound_projection_group_schema(projection_id)
        .ok_or_else(|| service.internal_failure(OPERATION, InternalDefect::ProofMismatch))?;
    let projection = bound_schema.schema();
    let group_key_names: &[String] = match step.access() {
        riffdb_query_ir::QueryAccessKind::Point { key_fields }
        | riffdb_query_ir::QueryAccessKind::PrimaryKeyRange { key_fields, .. } => {
            key_fields.as_slice()
        }
        riffdb_query_ir::QueryAccessKind::Index { fields, .. } => fields.as_slice(),
        _ => return Err(service.internal_failure(OPERATION, InternalDefect::ProofMismatch)),
    };
    let mut leading_components = Vec::new();
    for (comp_index, comp_name) in group_key_names.iter().enumerate() {
        let Some(eq_pred) = step.predicates().iter().find(|pred| {
            pred.field() == comp_name && pred.operator() == QueryPredicateOperator::Equal
        }) else {
            break;
        };
        let expected_tag = projection
            .group_components()
            .get(comp_index)
            .map(|component| {
                let value_type = component.value_type();
                value_type.optional_inner().unwrap_or(value_type).tag()
            });
        let value = resolve_static_or_param_value(eq_pred.value(), parameters, expected_tag)
            .ok_or_else(|| validation_failure(ValidationCode::InvalidValue))?;
        leading_components.push(value);
    }
    let inherited_minimum = match freshness {
        ProjectedVectorFreshnessV1::Causal {
            inherit_session_commit: true,
            ..
        } => minimum_application_head,
        ProjectedVectorFreshnessV1::Available
        | ProjectedVectorFreshnessV1::Bounded { .. }
        | ProjectedVectorFreshnessV1::Causal { .. } => None,
    };
    let required_sequence = admission_head_fenced
        .then_some(minimum_application_head)
        .flatten()
        .or(inherited_minimum)
        .map(|val| {
            CommitSequence::new(val).ok_or_else(|| validation_failure(ValidationCode::InvalidValue))
        })
        .transpose()?;
    let max_wait = if admission_head_fenced {
        EXACT_PROVIDER_READINESS_WAIT
    } else if let ProjectedVectorFreshnessV1::Causal { max_wait_ms, .. } = freshness {
        Duration::from_millis(u64::from(*max_wait_ms))
    } else {
        Duration::ZERO
    };
    let wait_deadline = (Instant::now() + max_wait).min(context.control().deadline());
    // A zero wait is one immediate observation, bounded by the request deadline
    // alone. A real bounded wait owns this one absolute deadline across every
    // observation; only it ends the wait.
    let projection_wait_deadline = (!max_wait.is_zero()).then_some(wait_deadline);
    let limit = crate::PageLimit::new(256).expect("256 is within PageLimit::MAX");
    let max_candidates =
        usize::try_from(riffdb_query_executor::MAX_QUERY_SCANNED_ROWS).unwrap_or(65_535);
    let max_pages = (max_candidates / 256).saturating_add(2);

    let measure_fields = projection.measures().fields();
    let mut measure_names = BTreeMap::new();
    for measure in measure_fields {
        measure_names.insert(measure.id(), measure.name().to_owned());
    }

    let mut candidate_rows = Vec::new();
    let mut continuation: Option<crate::ProjectionContinuation> = None;
    let mut pinned_generation: Option<riffdb_types::ProjectionGeneration> = None;
    let mut pinned_frontier: Option<FrontierPosition> = None;
    let mut pages_fetched = 0usize;

    loop {
        pages_fetched += 1;
        if pages_fetched > max_pages {
            return Err(ServiceFailure::ResponseTooLarge);
        }
        // Once the projection wait deadline elapses, the service makes one
        // final observation of the same request. Its deadline has passed, so
        // the provider answers at once; a projection still behind then is the
        // typed `FreshnessUnsatisfied`, never a storage or deadline failure.
        let mut final_observation = false;
        let mut window_end = Instant::now()
            .checked_add(PROJECTION_WAIT_OBSERVATION_WINDOW)
            .ok_or_else(|| service.internal_failure(OPERATION, InternalDefect::ProofMismatch))?;
        let mut window_observations = 0usize;
        let ready = loop {
            let page_required_sequence = if continuation.is_none() {
                required_sequence
            } else {
                None
            };
            // Capacity for a page that waits for the caller's commit is part
            // of that wait: saturation through the wait deadline is a wait
            // still behind at its end, the typed `FreshnessUnsatisfied`, never
            // the request deadline. After that deadline the final observation
            // takes capacity only when it is free at once.
            let reservation_deadline = page_required_sequence.and(projection_wait_deadline);
            let reservation = service
                .providers
                .projection
                .reserve_query_projection(context.control());
            let reserved = if final_observation && reservation_deadline.is_some() {
                poll_projection_operation_once(context.control(), reservation)
                    .await
                    .map_err(controlled_failure)?
            } else {
                match wait_for_projection_operation(
                    context.control(),
                    service.providers.deadline_scheduler.as_ref(),
                    reservation_deadline,
                    reservation,
                )
                .await
                {
                    Ok(reserved) => Some(reserved),
                    Err(ProjectionOperationWaitError::Controlled(err)) => {
                        return Err(controlled_failure(err));
                    }
                    Err(ProjectionOperationWaitError::ProjectionDeadlineElapsed) => None,
                }
            };
            let permit = match reserved {
                Some(Ok(permit)) => permit,
                Some(Err(_)) => return Err(PublicError::storage_unavailable().into()),
                None => {
                    return Err(application_validation_failure(
                        ValidationCode::InvalidValue,
                        ApplicationErrorCode::FreshnessUnsatisfied,
                    ));
                }
            };
            begun.reauthorize_read(service, context).await?;
            let lower_request = crate::ProjectionPortRequest::new(
                bound_schema.identity().clone(),
                leading_components.clone(),
                page_required_sequence,
                wait_deadline,
                limit,
                continuation.clone(),
            )
            .map_err(|_| service.internal_failure(OPERATION, InternalDefect::ProofMismatch))?;
            let receipt = permit
                .submit(lower_request)
                .map_err(|_| PublicError::storage_unavailable())?;
            // Only a page that waits for a required sequence is bounded by
            // the projection wait deadline; a continuation page is answered at
            // once and bounded by the request deadline.
            let observation_deadline = if final_observation || page_required_sequence.is_none() {
                None
            } else {
                projection_wait_deadline
            };
            let observed = match wait_for_projection_operation(
                context.control(),
                service.providers.deadline_scheduler.as_ref(),
                observation_deadline,
                receipt,
            )
            .await
            {
                Ok(Ok(Ok(result))) => result,
                Ok(Ok(Err(_))) | Ok(Err(PortDriverStopped)) => {
                    return Err(PublicError::storage_unavailable().into());
                }
                Err(ProjectionOperationWaitError::Controlled(err)) => {
                    return Err(controlled_failure(err));
                }
                Err(ProjectionOperationWaitError::ProjectionDeadlineElapsed) => {
                    // The provider has not answered by the wait deadline. Its
                    // receipt is dropped and the final observation answers.
                    final_observation = true;
                    continue;
                }
            };
            match observed {
                crate::ProjectionPortResult::Ready(ready) => break ready,
                crate::ProjectionPortResult::PendingObservation { .. } => {
                    begun.reauthorize_read(service, context).await?;
                    if final_observation {
                        // Still behind after the wait deadline.
                        return Err(application_validation_failure(
                            ValidationCode::InvalidValue,
                            ApplicationErrorCode::FreshnessUnsatisfied,
                        ));
                    }
                    window_observations += 1;
                    if window_observations >= MAX_PROJECTION_WAIT_OBSERVATIONS_PER_WINDOW {
                        // The window's observations are used: wait for the
                        // next window. A window that has already ended
                        // resolves at once.
                        let scheduler = service.providers.deadline_scheduler.as_ref();
                        match wait_for_projection_operation(
                            context.control(),
                            scheduler,
                            projection_wait_deadline,
                            scheduler.wait_until(window_end),
                        )
                        .await
                        {
                            Ok(()) => {}
                            Err(ProjectionOperationWaitError::Controlled(err)) => {
                                return Err(controlled_failure(err));
                            }
                            Err(ProjectionOperationWaitError::ProjectionDeadlineElapsed) => {
                                final_observation = true;
                            }
                        }
                        window_end = Instant::now()
                            .checked_add(PROJECTION_WAIT_OBSERVATION_WINDOW)
                            .ok_or_else(|| {
                                service.internal_failure(OPERATION, InternalDefect::ProofMismatch)
                            })?;
                        window_observations = 0;
                    }
                }
                crate::ProjectionPortResult::WaitTimedOut { .. } => {
                    return Err(application_validation_failure(
                        ValidationCode::InvalidValue,
                        ApplicationErrorCode::FreshnessUnsatisfied,
                    ));
                }
                crate::ProjectionPortResult::Degraded { .. }
                | crate::ProjectionPortResult::Invalid { .. }
                | crate::ProjectionPortResult::ContinuationInvalidated => {
                    return Err(application_validation_failure(
                        ValidationCode::InvalidValue,
                        ApplicationErrorCode::QueryUnavailable,
                    ));
                }
            }
        };

        if let (Some(expected_gen), Some(expected_frontier)) = (pinned_generation, pinned_frontier)
        {
            if ready.generation() != expected_gen || ready.frontier() != expected_frontier {
                return Err(application_validation_failure(
                    ValidationCode::InvalidValue,
                    ApplicationErrorCode::QueryUnavailable,
                ));
            }
        } else {
            let head = match ready.frontier() {
                FrontierPosition::BeforeFirst => 0,
                FrontierPosition::AppliedThrough(seq) => seq.get(),
            };
            if required_sequence.is_some_and(|req| head < req.get()) {
                return Err(application_validation_failure(
                    ValidationCode::InvalidValue,
                    ApplicationErrorCode::FreshnessUnsatisfied,
                ));
            }
            pinned_generation = Some(ready.generation());
            pinned_frontier = Some(ready.frontier());
        }

        if candidate_rows
            .len()
            .checked_add(ready.rows().len())
            .is_none_or(|total| total > max_candidates)
        {
            return Err(ServiceFailure::ResponseTooLarge);
        }
        for row in ready.rows() {
            let mut fields = BTreeMap::new();
            for (comp_name, value) in group_key_names.iter().zip(row.group().iter()) {
                fields.insert(comp_name.clone(), value.clone());
            }
            for (field_id, value) in row.values().clone().into_fields() {
                if let Some(name) = measure_names.get(&field_id) {
                    fields.insert(name.clone(), value);
                }
            }
            let qrow = QueryRow::checked(step.entity().to_owned(), fields).ok_or_else(|| {
                service.internal_failure(OPERATION, InternalDefect::ProofMismatch)
            })?;
            candidate_rows.push(qrow);
        }

        let Some(next_continuation) = ready.continuation().cloned() else {
            break;
        };
        if candidate_rows.len() >= max_candidates {
            return Err(ServiceFailure::ResponseTooLarge);
        }
        if continuation
            .as_ref()
            .is_some_and(|prev| prev == &next_continuation)
        {
            return Err(service.internal_failure(OPERATION, InternalDefect::ProofMismatch));
        }
        continuation = Some(next_continuation);
    }

    let application_head = match pinned_frontier.unwrap_or(FrontierPosition::BeforeFirst) {
        FrontierPosition::BeforeFirst => 0,
        FrontierPosition::AppliedThrough(seq) => seq.get(),
    };
    Ok((
        candidate_rows,
        application_head,
        format!("projection.{projection_name}"),
        application_head,
    ))
}
