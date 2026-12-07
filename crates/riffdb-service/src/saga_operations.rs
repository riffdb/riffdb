//! Fenced multi-step durable saga orchestration and step recovery (`ADR-0334`).

use std::sync::Arc;
use std::time::{Duration, Instant};

use riffdb_auth::{AuthenticatedPrincipal, SagaExecutionDelegation, SagaStepAuthority};
use riffdb_catalog::ValidatedContractBundle;
use riffdb_commit::{
    CommandExecutionPreparation, CommandExecutionResult as CoordinatorCommandResult,
    CommandIdempotencyConfirmationError, CommandIdempotencyInspectionRequest,
    CommandIdempotencyPlanSelection,
};
use riffdb_contract_ir::{
    ExecutionClass, ExprId, FieldSchema, OutcomeSchema, RecordSchema, RecordTypeRef, RoleSchemaV1,
    SagaBranchTransitionV1, SagaCommandCallPlanV1, SagaOutcomeEffectClassV1, SagaPlanV1,
    SagaTerminalOutcomePlanV1, ValueType,
};
use riffdb_errors::{
    PublicError, ValidationCode, ValidationIssue, ValidationIssues, ValidationPath,
};
use riffdb_invariant::derive_input_command_facts;
use riffdb_policy::{CommandExecutionClass, Decision, OperationRequest, UntrustedInvocationClaims};
use riffdb_types::{
    CanonicalRecord, CanonicalString, CanonicalValue, CommandId, CommittedSagaStepRecordV1,
    FieldId, OutcomeId, PendingStepInvocationV1, RequestId, SagaAdmissionStorageOutcomeV1,
    SagaCasOutcomeV1, SagaCompareExpectedV1, SagaCompensationStuckReasonV1,
    SagaDropPendingOutcomeV1, SagaFencingToken, SagaId, SagaLeaseStateV1, SagaLifecycleStatusV1,
    SagaRetainedAuthorityV1, SagaRevision, SagaRowFormatV1, SagaStepDirectionV1,
    SagaStepEffectDispositionV1, SagaStepFence, SagaTerminalOutcomeRecordV1, ServiceIngressKindV1,
    ServiceOperationV1, StoredSagaInstancePartsV2, StoredSagaInstanceV2, Timestamp,
    compute_saga_partition_hash, decode_canonical_value, derive_saga_step_idempotency_uuid,
    encode_canonical_record, format_saga_delegated_actor_id,
};

use crate::command_operations::{
    SagaCompensationPostEvaluationCommandAuthorizer, SagaStepPostEvaluationCommandAuthorizer,
    admit_command_capacity_with_control, command_operation, load_plan_with_control,
    normalize_saga_input,
};
use crate::service::{InternalDefect, RiffDbServiceInner};
use crate::wait::{ControlledWaitError, wait_with_control};
use crate::{
    AuthoritativeOutcomeRequest, AuthoritativeOutcomeSnapshot, AwaitSagaRequest, CancelSagaRequest,
    CatalogExecutablePlanRequest, DeclaredOutcomeView, ExecuteCommandRequest, ExecuteCommandResult,
    GetSagaRequest, GetSagaResult, OutcomePlanBinding, PortDriverStopped, ReadOnlyCommandResult,
    RequestContext, RequestControl, ResumeSagaRequest, RiffDbService, SagaApplication,
    SagaCoordinationPort, SagaInstanceView, SagaPortError, ServiceFailure, ServiceFuture,
    ServiceResult, SourceName, StartSagaDisposition, StartSagaRequest, StartSagaResult,
    SubmittedField, SubmittedFieldIdentity, SubmittedRecord, SubmittedValue,
    ensure_response_budget,
};

const SAGA_INLINE_LEASE_SECS: i64 = 30;
const SAGA_AWAIT_POLL_INTERVAL: Duration = Duration::from_millis(25);
const MAX_SAGA_INLINE_TRANSITIONS: usize = 64;

impl SagaApplication for RiffDbService {
    fn start_saga(
        &self,
        context: RequestContext,
        request: StartSagaRequest,
    ) -> ServiceFuture<'_, StartSagaResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::ExecuteCommand,
            ingress,
            async move { start_saga_impl(service, &context, request).await },
        )
    }

    fn get_saga(
        &self,
        context: RequestContext,
        request: GetSagaRequest,
    ) -> ServiceFuture<'_, GetSagaResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::ResolveCommandOutcome,
            ingress,
            async move { get_saga_impl(service, &context, request, None).await },
        )
    }

    fn await_saga(
        &self,
        context: RequestContext,
        request: AwaitSagaRequest,
    ) -> ServiceFuture<'_, GetSagaResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::ResolveCommandOutcome,
            ingress,
            async move { await_saga_impl(service, &context, request, None).await },
        )
    }

    fn cancel_saga(
        &self,
        context: RequestContext,
        request: CancelSagaRequest,
    ) -> ServiceFuture<'_, GetSagaResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::ExecuteCommand,
            ingress,
            async move { cancel_saga_impl(service, &context, request, None).await },
        )
    }

    fn resume_saga(
        &self,
        context: RequestContext,
        request: ResumeSagaRequest,
    ) -> ServiceFuture<'_, GetSagaResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::ExecuteCommand,
            ingress,
            async move { resume_saga_impl(service, &context, request, None).await },
        )
    }
}

impl RiffDbService {
    pub(crate) fn abandon_saga_operation(
        &self,
        context: RequestContext,
        request: crate::AbandonSagaRequest,
    ) -> ServiceFuture<'_, GetSagaResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::AbandonSaga,
            ingress,
            async move { abandon_saga_impl(service, &context, request).await },
        )
    }
}

/// `ADR-0381` decision 9: one fenced transition of a `CompensationFailed`
/// V2 saga to terminal `AbortedUncompensated`, audited before and after with
/// the operator, reason and uncompensated steps. No command runs.
async fn abandon_saga_impl(
    service: Arc<RiffDbServiceInner>,
    context: &RequestContext,
    request: crate::AbandonSagaRequest,
) -> ServiceResult<GetSagaResult> {
    if request.reason().trim().is_empty() {
        return Err(invalid_saga_request(ValidationCode::MissingRequiredValue).into());
    }
    if request.reason().len() > riffdb_types::MAX_SAGA_ABANDON_REASON_BYTES_V1 {
        return Err(invalid_saga_request(ValidationCode::TooLong).into());
    }
    let port = saga_port(&service)?;
    authorize_saga_before_lookup(&service, context, None, true).await?;
    let Some(current) = wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        port.read_saga(request.saga_id(), context.control()),
    )
    .await
    .map_err(map_wait_error)?
    .map_err(|error| map_saga_port_error(&service, error))?
    else {
        return Ok(GetSagaResult::NotFound);
    };
    if authorize_visible_saga(&service, context, &current, true)
        .await?
        .is_none()
    {
        return Ok(GetSagaResult::NotFound);
    }
    // A replay returns the recorded abandon. When it retries the request
    // whose transition is durable but whose terminal audit row was never
    // written (a crash between the two), it appends that `Succeeded` row:
    // storage admits a terminal row only for this request's open `Started`
    // row with the same operator and targets, so it is written exactly once
    // and any other replay writes nothing.
    if let Some(record) = current.abandon_record() {
        let target = riffdb_types::SagaAbandonAuditTargetV1::new(
            current.saga_id(),
            record.reason(),
            record.uncompensated_steps().to_vec(),
        )
        .map_err(|_| invalid_saga_request(ValidationCode::InvalidValue))?;
        let targets = riffdb_types::ServiceAuditTargetsV1::new([
            riffdb_types::ServiceAuditTargetV1::SagaAbandon(target),
        ])
        .map_err(|_| {
            service.internal_failure(
                ServiceOperationV1::AbandonSaga,
                InternalDefect::ProofMismatch,
            )
        })?;
        service
            .complete_saga_administration_audit(
                context,
                ServiceOperationV1::AbandonSaga,
                riffdb_types::ServiceAuditPhaseV1::Succeeded,
                targets,
            )
            .await?;
        let result = GetSagaResult::Found(Box::new(SagaInstanceView::from_stored(&current)));
        ensure_response_budget(&result)?;
        return Ok(result);
    }
    // A compensation "can still run" exactly when the saga is not
    // `CompensationFailed`; a catalog V2 store keeps its V1 saga behaviour
    // and has no abandon until it is converted.
    if current.row_format() != SagaRowFormatV1::V2
        || current.lifecycle_status() != SagaLifecycleStatusV1::CompensationFailed
    {
        return Err(invalid_saga_request(ValidationCode::InvalidValue).into());
    }
    let uncompensated = current.uncompensated_effectful_steps();
    let target = riffdb_types::SagaAbandonAuditTargetV1::new(
        current.saga_id(),
        request.reason(),
        uncompensated.clone(),
    )
    .map_err(|_| invalid_saga_request(ValidationCode::InvalidValue))?;
    let targets = riffdb_types::ServiceAuditTargetsV1::new([
        riffdb_types::ServiceAuditTargetV1::SagaAbandon(target),
    ])
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::AbandonSaga,
            InternalDefect::ProofMismatch,
        )
    })?;
    service
        .append_saga_administration_audit(
            context,
            ServiceOperationV1::AbandonSaga,
            riffdb_types::ServiceAuditPhaseV1::Started,
            targets.clone(),
        )
        .await?;
    let now = sample_logical_now(context.principal());
    let principal = context.principal();
    let record = riffdb_types::SagaAbandonRecordV1::new(
        principal.principal_id().clone(),
        principal.capability_id(),
        request.reason(),
        now,
        uncompensated,
    )
    .map_err(|_| invalid_saga_request(ValidationCode::InvalidValue))?;
    let abandoned = {
        let mut parts = current.to_parts();
        parts.revision = current
            .revision()
            .checked_next()
            .ok_or_else(PublicError::storage_unavailable)?;
        parts.fencing_token = current
            .fencing_token()
            .checked_next()
            .ok_or_else(PublicError::storage_unavailable)?;
        parts.lifecycle_status = SagaLifecycleStatusV1::AbortedUncompensated;
        parts.lease = None;
        parts.pending_invocation = None;
        parts.retry_count = 0;
        parts.next_wakeup_at = now;
        parts.diagnostic_reason = None;
        parts.abandon = Some(record);
        parts.updated_at = now;
        successor(parts)
    }
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::AbandonSaga,
            InternalDefect::ProofMismatch,
        )
    })?;
    let outcome = wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        port.compare_and_swap_saga(
            SagaCompareExpectedV1::fenced(current.revision(), current.fencing_token()),
            abandoned,
            context.control(),
        ),
    )
    .await
    .map_err(map_wait_error)?
    .map_err(|error| map_saga_port_error(&service, error));
    #[cfg(feature = "test-fixtures")]
    if matches!(outcome, Ok(SagaCasOutcomeV1::Applied(_))) {
        crate::saga_test_probe::observe_saga(
            crate::saga_test_probe::SagaStepTestPoint::AbandonApplied,
            current.saga_id(),
        );
    }
    let (phase, result) = match outcome {
        Ok(SagaCasOutcomeV1::Applied(applied)) => (
            riffdb_types::ServiceAuditPhaseV1::Succeeded,
            Ok(GetSagaResult::Found(Box::new(
                SagaInstanceView::from_stored(&applied),
            ))),
        ),
        // The saga moved on (a resume or another abandon): nothing changed.
        Ok(SagaCasOutcomeV1::Conflict(_)) => (
            riffdb_types::ServiceAuditPhaseV1::Failed,
            Err(invalid_saga_request(ValidationCode::InvalidValue).into()),
        ),
        Err(error) => (
            riffdb_types::ServiceAuditPhaseV1::OutcomeUncertain,
            Err(error),
        ),
    };
    service
        .append_saga_administration_audit(context, ServiceOperationV1::AbandonSaga, phase, targets)
        .await?;
    let result = result?;
    ensure_response_budget(&result)?;
    Ok(result)
}

impl RiffDbService {
    /// Drives one already-claimed durable saga instance through bounded `PrepareSagaStep` / `AdvanceSagaStep` turns.
    pub fn advance_claimed_saga(
        &self,
        instance: StoredSagaInstanceV2,
        worker_now: Timestamp,
    ) -> ServiceFuture<'_, StoredSagaInstanceV2> {
        let service = Arc::clone(&self.inner);
        Box::pin(async move {
            let (control, _cancel) = RequestControl::new(
                Instant::now() + Duration::from_secs(SAGA_INLINE_LEASE_SECS as u64),
            );
            advance_saga_loop(&service, &control, instance, worker_now).await
        })
    }

    /// Executes one already-prepared saga step invocation without writing `AdvanceSagaStep`,
    /// used by crash-recovery tests between step execution and step advancement.
    #[doc(hidden)]
    pub fn execute_prepared_saga_step_for_test(
        &self,
        instance: StoredSagaInstanceV2,
    ) -> ServiceFuture<'_, ()> {
        let service = Arc::clone(&self.inner);
        Box::pin(async move {
            let (control, _cancel) = RequestControl::new(
                Instant::now() + Duration::from_secs(SAGA_INLINE_LEASE_SECS as u64),
            );
            let bundle = load_saga_bundle(&service, &control, &instance).await?;
            let Some(saga_plan) = bundle
                .bundle()
                .schema()
                .saga_plan(instance.saga_name())
                .filter(|plan| plan.plan_hash() == instance.saga_plan_hash())
            else {
                return Err(service.internal_failure(
                    ServiceOperationV1::ExecuteCommand,
                    InternalDefect::LowerIntegrity,
                ));
            };
            let saga_delegation =
                build_saga_execution_delegation(&service, &bundle, saga_plan, &instance)?;
            let Some(invocation) = instance.pending_invocation() else {
                return Err(service.internal_failure(
                    ServiceOperationV1::ExecuteCommand,
                    InternalDefect::ProofMismatch,
                ));
            };
            let outcome = execute_or_resolve_saga_step(
                &service,
                &control,
                None,
                instance.saga_id(),
                instance.fencing_token(),
                invocation,
                instance.retained_authority(),
                &saga_delegation,
                true,
                instance.row_format(),
                compensation_pin(&instance, invocation),
                &bundle,
            )
            .await?;
            match outcome {
                StepExecutionOutcome::Committed { .. } => Ok(()),
                _ => Err(service.internal_failure(
                    ServiceOperationV1::ExecuteCommand,
                    InternalDefect::ProofMismatch,
                )),
            }
        })
    }
}

fn saga_port(service: &RiffDbServiceInner) -> ServiceResult<&Arc<dyn SagaCoordinationPort>> {
    if service.executors.is_follower() {
        return Err(PublicError::follower_mode().into());
    }
    service
        .providers
        .saga_coordinator
        .as_ref()
        .ok_or_else(|| PublicError::storage_unavailable().into())
}

fn map_saga_port_error(service: &RiffDbServiceInner, error: SagaPortError) -> ServiceFailure {
    match error {
        SagaPortError::Unavailable | SagaPortError::SequenceExhausted => {
            PublicError::storage_unavailable().into()
        }
        SagaPortError::Integrity => service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::LowerIntegrity,
        ),
    }
}

fn map_wait_error(error: ControlledWaitError) -> ServiceFailure {
    match error {
        ControlledWaitError::Cancelled => ServiceFailure::Cancelled,
        ControlledWaitError::DeadlineExceeded => ServiceFailure::DeadlineExceeded,
    }
}

/// Validates a successor row built from the row it replaces. A V2 row keeps
/// a stuck reason only while it stays `CompensationFailed` (`ADR-0381`
/// decision 7); a transition into that state sets its reason explicitly.
fn successor(
    mut parts: StoredSagaInstancePartsV2,
) -> Result<StoredSagaInstanceV2, riffdb_types::SagaInstanceErrorV1> {
    if parts.lifecycle_status != SagaLifecycleStatusV1::CompensationFailed {
        parts.stuck_reason = None;
    }
    parts.build()
}

/// Sets the stuck reason of a successor entering `CompensationFailed`. A V1
/// row (catalog V2 store) records none and keeps today's behaviour.
fn park_compensation(parts: &mut StoredSagaInstancePartsV2, reason: SagaCompensationStuckReasonV1) {
    parts.lifecycle_status = SagaLifecycleStatusV1::CompensationFailed;
    parts.stuck_reason = (parts.row_format == SagaRowFormatV1::V2).then_some(reason);
}

/// A by-identity operation dispatched through `ExecuteCommand`
/// (`ADR-0409` Amendment 1): the compiled saga name it was sent under, if
/// any, and the instance's pinned contract bundle, kept from the load that
/// authorized the caller so the answer is built without loading it again.
struct ByIdentityScope<'a> {
    saga_name: Option<&'a str>,
    pinned_bundle: Option<ValidatedContractBundle>,
}

impl<'a> ByIdentityScope<'a> {
    fn new(saga_name: Option<&'a str>) -> Self {
        Self {
            saga_name,
            pinned_bundle: None,
        }
    }

    /// Checks the instance's saga name and keeps its authorizing bundle.
    fn admit(
        &mut self,
        instance: &StoredSagaInstanceV2,
        bundle: ValidatedContractBundle,
    ) -> ServiceResult<()> {
        ensure_saga_name(instance, self.saga_name)?;
        self.pinned_bundle = Some(bundle);
        Ok(())
    }
}

/// `ADR-0409` Amendment 1 decision 2: a by-identity operation sent under a
/// compiled saga name must name the instance's own saga. The check runs after
/// the caller is authorized for the instance and before anything is written.
fn ensure_saga_name(
    instance: &StoredSagaInstanceV2,
    expected_saga_name: Option<&str>,
) -> ServiceResult<()> {
    match expected_saga_name {
        Some(name) if name != instance.saga_name() => {
            Err(invalid_saga_request(ValidationCode::InvalidValue).into())
        }
        _ => Ok(()),
    }
}

fn invalid_saga_request(code: ValidationCode) -> PublicError {
    PublicError::validation(ValidationIssues::one(ValidationIssue::new(
        code,
        ValidationPath::root(),
    )))
}

fn authorize_saga_role(
    service: &RiffDbServiceInner,
    principal: &AuthenticatedPrincipal,
    lineage: &riffdb_types::ContractLineage,
    saga_name: &str,
    role: &RoleSchemaV1,
) -> ServiceResult<bool> {
    if role.commands().is_empty() {
        return Err(PublicError::authorization_denied().into());
    }
    current_saga_authority(service, principal, lineage, saga_name)?
        .ok_or_else(|| PublicError::authorization_denied().into())
}

/// Live `ExecuteSaga` authorization and whether its scope is unbounded by partitions or rows.
fn current_saga_authority(
    service: &RiffDbServiceInner,
    principal: &AuthenticatedPrincipal,
    lineage: &riffdb_types::ContractLineage,
    saga_name: &str,
) -> ServiceResult<Option<bool>> {
    let saga_name =
        riffdb_types::SagaName::new(saga_name).map_err(|_| PublicError::authorization_denied())?;
    let op = OperationRequest::execute_saga(lineage.clone(), saga_name);
    match service.providers.policy.authorize(principal, op) {
        Ok(Decision::Allow(proof)) => Ok(Some(
            proof.internal_has_all_partition_scope()
                && proof.internal_row_policy_authority().is_none(),
        )),
        Ok(Decision::Deny(_)) | Ok(Decision::PrepareCapabilityMutation(_)) => Ok(None),
        Err(_) => Err(PublicError::storage_unavailable().into()),
    }
}

async fn authorize_saga_before_lookup(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    named_saga: Option<&str>,
    require_unscoped: bool,
) -> ServiceResult<()> {
    let active = wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        service
            .providers
            .catalog
            .prepare_active_catalog(context.control()),
    )
    .await
    .map_err(map_wait_error)?
    .map_err(|_| PublicError::storage_unavailable())?;
    let active = active.ok_or_else(PublicError::authorization_denied)?;
    let lineage = active.pointer().lineage();
    if let Some(name) = named_saga {
        return current_saga_authority(service, context.principal(), lineage, name)?
            .filter(|unscoped| !require_unscoped || *unscoped)
            .map(|_| ())
            .ok_or_else(|| PublicError::authorization_denied().into());
    }
    for bundle in active.serving_window_bundles() {
        for saga_plan in bundle.bundle().schema().saga_plans() {
            if current_saga_authority(service, context.principal(), lineage, saga_plan.name())?
                .is_some_and(|unscoped| !require_unscoped || unscoped)
            {
                return Ok(());
            }
        }
    }
    Err(PublicError::authorization_denied().into())
}

fn sample_logical_now(principal: &AuthenticatedPrincipal) -> Timestamp {
    principal.authenticated_at()
}

async fn start_saga_impl(
    service: Arc<RiffDbServiceInner>,
    context: &RequestContext,
    request: StartSagaRequest,
) -> ServiceResult<StartSagaResult> {
    start_saga_with_version_impl(service, context, request, None).await
}

async fn start_saga_with_version_impl(
    service: Arc<RiffDbServiceInner>,
    context: &RequestContext,
    request: StartSagaRequest,
    requested_version: Option<riffdb_types::ContractVersion>,
) -> ServiceResult<StartSagaResult> {
    let port = saga_port(&service)?;
    let active = wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        service
            .providers
            .catalog
            .prepare_active_catalog(context.control()),
    )
    .await
    .map_err(map_wait_error)?
    .map_err(|_| PublicError::storage_unavailable())?
    .ok_or_else(|| invalid_saga_request(ValidationCode::InvalidValue))?;

    if active.pointer().lineage() != request.lineage() {
        return Err(invalid_saga_request(ValidationCode::InvalidValue).into());
    }
    let target_version = requested_version.unwrap_or_else(|| active.pointer().contract_version());
    let Some(bundle) = active.serving_window_bundle(target_version) else {
        return Err(PublicError::contract_mismatch(active.pointer().contract_version()).into());
    };
    let Some(saga_plan) = bundle
        .bundle()
        .schema()
        .saga_plan(request.saga_name().as_str())
    else {
        return Err(invalid_saga_request(ValidationCode::InvalidValue).into());
    };
    let Some(role_schema) = bundle
        .bundle()
        .schema()
        .role_spec(saga_plan.execution_role())
    else {
        return Err(service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        ));
    };

    authorize_saga_role(
        &service,
        context.principal(),
        request.lineage(),
        saga_plan.name(),
        role_schema,
    )?;

    let (normalized_input, caller_idempotency_key) = normalize_saga_input(
        saga_plan,
        bundle.bundle().schema(),
        request.saga_id(),
        request.input(),
    )?;
    let saga_input_bytes = encode_canonical_record(&normalized_input)
        .map_err(|_| invalid_saga_request(ValidationCode::TooLong))?;
    let saga_plan_hash = saga_plan.plan_hash();
    let delegated_actor_id = format_saga_delegated_actor_id(
        request.lineage(),
        saga_plan.name(),
        saga_plan.execution_role(),
    )
    .map_err(|_| invalid_saga_request(ValidationCode::InvalidValue))?;
    let partition_hash = compute_saga_partition_hash(
        service.identity.database_id(),
        context.principal().tenant_scope(),
        request.lineage(),
        saga_plan.name(),
        request.saga_id(),
    );
    let now = sample_logical_now(context.principal());
    let retained_authority = SagaRetainedAuthorityV1::new(
        context.principal().capability_id(),
        context.principal().capability_revision(),
        context.principal().principal_id().clone(),
        context.principal().actor_kind(),
        context.principal().audience().clone(),
        context.principal().tenant_scope().clone(),
        context.principal().authenticated_at(),
    );
    let has_inline_await = request.await_window().is_some_and(|w| !w.is_zero());
    let initial_lease = if has_inline_await {
        let lease_expires_at = Timestamp::new(
            now.seconds().saturating_add(SAGA_INLINE_LEASE_SECS),
            now.nanoseconds(),
        )
        .unwrap_or(now);
        Some(SagaLeaseStateV1::new(
            request.saga_id().into_bytes(),
            SagaFencingToken::first(),
            lease_expires_at,
        ))
    } else {
        None
    };
    let mut candidate = StoredSagaInstancePartsV2 {
        saga_id: request.saga_id(),
        database_id: service.identity.database_id(),
        environment: service.identity.environment().clone(),
        tenant_scope: context.principal().tenant_scope().clone(),
        contract_lineage: request.lineage().clone(),
        contract_version: bundle.contract_version(),
        contract_bundle_hash: bundle.bundle_hash(),
        saga_plan_hash,
        saga_name: saga_plan.name().to_owned(),
        execution_role: saga_plan.execution_role().to_owned(),
        delegated_actor_id,
        partition_hash,
        caller_idempotency_key,
        starter_principal_id: context.principal().principal_id().clone(),
        starter_lineage_id: context.principal().lineage_id(),
        retained_authority,
        revision: SagaRevision::first(),
        fencing_token: SagaFencingToken::first(),
        lifecycle_status: SagaLifecycleStatusV1::RunningForward,
        current_step_index: 0,
        cancel_requested: false,
        retry_count: 0,
        next_wakeup_at: now,
        lease: initial_lease,
        saga_input_bytes,
        pending_invocation: None,
        step_ledger: Vec::new(),
        terminal_outcome: None,
        diagnostic_reason: None,
        created_at: now,
        updated_at: now,
        row_format: SagaRowFormatV1::V2,
        stuck_reason: None,
        abandon: None,
    }
    .build()
    .map_err(|_| invalid_saga_request(ValidationCode::TooLong))?;
    if has_inline_await && let Some(first_step) = saga_plan.steps().first() {
        let first_pending = build_pending_step_invocation(
            &service,
            bundle,
            saga_plan,
            &candidate,
            &normalized_input,
            &[],
            0,
            SagaStepDirectionV1::Forward,
            first_step.forward_command(),
        )?;
        let mut parts = candidate.to_parts();
        parts.pending_invocation = Some(first_pending);
        candidate = parts
            .build()
            .map_err(|_| invalid_saga_request(ValidationCode::TooLong))?;
    }

    let admission = wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        port.admit_or_get_saga(candidate, saga_plan.saga_id_field(), context.control()),
    )
    .await
    .map_err(map_wait_error)?
    .map_err(|error| map_saga_port_error(&service, error))?;

    if !matches!(admission, SagaAdmissionStorageOutcomeV1::Admitted(_)) {
        authorize_saga_role(
            &service,
            context.principal(),
            request.lineage(),
            saga_plan.name(),
            role_schema,
        )?;
    }
    let (disposition, mut current) = match admission {
        SagaAdmissionStorageOutcomeV1::Admitted(admitted) => {
            (StartSagaDisposition::Admitted, *admitted)
        }
        SagaAdmissionStorageOutcomeV1::Replayed(existing) => {
            (StartSagaDisposition::Replayed, *existing)
        }
        SagaAdmissionStorageOutcomeV1::KeyHeldByAnotherCapability => {
            return Err(PublicError::idempotency_key_reuse_with_diagnostic(
                riffdb_errors::IdempotencyDiagnosticCode::KeyHeldByAnotherCapability,
            )
            .into());
        }
        SagaAdmissionStorageOutcomeV1::ConflictingIdempotencyKey
        | SagaAdmissionStorageOutcomeV1::ConflictingInstanceId => {
            return Err(PublicError::idempotency_key_reuse().into());
        }
    };

    if let Some(window) = request.await_window()
        && !window.is_zero()
        && !current.lifecycle_status().is_terminal()
    {
        let freshly_prepared =
            disposition == StartSagaDisposition::Admitted && current.pending_invocation().is_some();
        current = drive_or_await_saga(
            &service,
            context.control(),
            current,
            now,
            window,
            Some(&active),
            freshly_prepared,
        )
        .await?;
        if disposition == StartSagaDisposition::Replayed {
            authorize_saga_role(
                &service,
                context.principal(),
                request.lineage(),
                saga_plan.name(),
                role_schema,
            )?;
        }
    }

    if !current.lifecycle_status().is_terminal() {
        port.notify_work();
    }

    let result = StartSagaResult::new(disposition, SagaInstanceView::from_stored(&current));
    ensure_response_budget(&result)?;
    Ok(result)
}

async fn get_saga_impl(
    service: Arc<RiffDbServiceInner>,
    context: &RequestContext,
    request: GetSagaRequest,
    by_identity: Option<&mut ByIdentityScope<'_>>,
) -> ServiceResult<GetSagaResult> {
    let port = saga_port(&service)?;
    authorize_saga_before_lookup(
        &service,
        context,
        by_identity.as_ref().and_then(|scope| scope.saga_name),
        false,
    )
    .await?;
    let Some(instance) = wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        port.read_saga(request.saga_id(), context.control()),
    )
    .await
    .map_err(map_wait_error)?
    .map_err(|error| map_saga_port_error(&service, error))?
    else {
        let result = GetSagaResult::NotFound;
        ensure_response_budget(&result)?;
        return Ok(result);
    };

    let Some(bundle) = authorize_visible_saga(&service, context, &instance, false).await? else {
        return Ok(GetSagaResult::NotFound);
    };
    if let Some(scope) = by_identity {
        scope.admit(&instance, bundle)?;
    }
    let result = GetSagaResult::Found(Box::new(SagaInstanceView::from_stored(&instance)));
    ensure_response_budget(&result)?;
    Ok(result)
}

async fn await_saga_impl(
    service: Arc<RiffDbServiceInner>,
    context: &RequestContext,
    request: AwaitSagaRequest,
    by_identity: Option<&mut ByIdentityScope<'_>>,
) -> ServiceResult<GetSagaResult> {
    let port = saga_port(&service)?;
    authorize_saga_before_lookup(
        &service,
        context,
        by_identity.as_ref().and_then(|scope| scope.saga_name),
        false,
    )
    .await?;
    let Some(initial) = wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        port.read_saga(request.saga_id(), context.control()),
    )
    .await
    .map_err(map_wait_error)?
    .map_err(|error| map_saga_port_error(&service, error))?
    else {
        let result = GetSagaResult::NotFound;
        ensure_response_budget(&result)?;
        return Ok(result);
    };

    let Some(bundle) = authorize_visible_saga(&service, context, &initial, false).await? else {
        return Ok(GetSagaResult::NotFound);
    };
    if let Some(scope) = by_identity {
        scope.admit(&initial, bundle)?;
    }
    let now = sample_logical_now(context.principal());
    let current = if initial.lifecycle_status().is_terminal() || request.maximum_wait().is_zero() {
        initial
    } else {
        let observed = drive_or_await_saga(
            &service,
            context.control(),
            initial,
            now,
            request.maximum_wait(),
            None,
            false,
        )
        .await?;
        current_saga_authority(
            &service,
            context.principal(),
            observed.contract_lineage(),
            observed.saga_name(),
        )?
        .ok_or_else(PublicError::authorization_denied)?;
        observed
    };
    let result = GetSagaResult::Found(Box::new(SagaInstanceView::from_stored(&current)));
    ensure_response_budget(&result)?;
    Ok(result)
}

async fn cancel_saga_impl(
    service: Arc<RiffDbServiceInner>,
    context: &RequestContext,
    request: CancelSagaRequest,
    mut by_identity: Option<&mut ByIdentityScope<'_>>,
) -> ServiceResult<GetSagaResult> {
    let port = saga_port(&service)?;
    authorize_saga_before_lookup(
        &service,
        context,
        by_identity.as_ref().and_then(|scope| scope.saga_name),
        false,
    )
    .await?;
    let mut current = match wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        port.read_saga(request.saga_id(), context.control()),
    )
    .await
    .map_err(map_wait_error)?
    .map_err(|error| map_saga_port_error(&service, error))?
    {
        Some(instance) => instance,
        None => {
            let result = GetSagaResult::NotFound;
            ensure_response_budget(&result)?;
            return Ok(result);
        }
    };

    let now = sample_logical_now(context.principal());

    for _ in 0..8 {
        // Owner isolation is checked against the revision each attempt replaces.
        let Some(bundle) = authorize_visible_saga(&service, context, &current, false).await? else {
            return Ok(GetSagaResult::NotFound);
        };
        // A saga's name never changes, so a mismatch refuses the first attempt
        // before anything is written.
        if let Some(scope) = by_identity.as_deref_mut() {
            scope.admit(&current, bundle)?;
        }
        if current.lifecycle_status().is_terminal()
            || current.lifecycle_status() == SagaLifecycleStatusV1::CompensationFailed
        {
            break;
        }
        // `BlockedAuthority` does not by itself prove that the pending forward
        // step never committed, and a read of its outcome cannot prove that it
        // never will: a command queued under the invocation leaves no durable
        // trace until the writer processes it. So cancel does not look the
        // outcome up. It asks the saga writer to drop the invocation in one
        // transaction that also reads the step identity's admission state
        // (`ADR-0378`). Every command commit is ordered with that transaction:
        // a step ordered before it is seen and compensated, and a step ordered
        // after it is refused by its saga step fence, because the drop
        // advances the fencing token and removes the invocation.
        let blocked_forward_pending = current
            .pending_invocation()
            .filter(|pending| {
                current.lifecycle_status() == SagaLifecycleStatusV1::BlockedAuthority
                    && pending.direction() == SagaStepDirectionV1::Forward
            })
            .cloned();
        // Decided against the exact revision this attempt replaces.
        // `ADR-0381` decision 8: on a V2 row cancel never changes retained
        // authority; compensation runs under each step's pin. A V1 row keeps
        // the `ADR-0378` rebinding until the store is converted.
        let next_authority = if current.row_format() == SagaRowFormatV1::V2 {
            current.retained_authority().clone()
        } else {
            cancelled_retained_authority(&service, context, &current).await?
        };
        let mut blocked_step_committed = false;
        if let Some(pending) = blocked_forward_pending {
            let dropped = cancelled_saga_successor(
                &service,
                &current,
                &next_authority,
                now,
                CancelDisposition::DropBlockedForwardStep,
            )?;
            #[cfg(feature = "test-fixtures")]
            if crate::saga_test_probe::observe(
                crate::saga_test_probe::SagaStepTestPoint::BlockedStepDrop,
                current.saga_id(),
                &pending,
            ) == crate::saga_test_probe::SagaStepProbeAction::DropUnavailable
            {
                return Err(PublicError::storage_unavailable().into());
            }
            match wait_with_control(
                context.control(),
                service.providers.deadline_scheduler.as_ref(),
                port.drop_pending_if_no_terminal(
                    current.revision(),
                    dropped,
                    pending,
                    context.control(),
                ),
            )
            .await
            .map_err(map_wait_error)?
            // A request that ran out of time or was cancelled inside the
            // storage port is reported as that, not as unavailable storage.
            // Either way nothing was written.
            .map_err(|error| {
                if context.control().is_cancelled() {
                    ServiceFailure::Cancelled
                } else if context.control().is_deadline_exceeded() {
                    ServiceFailure::DeadlineExceeded
                } else {
                    map_saga_port_error(&service, error)
                }
            })? {
                // Final: no step under the dropped invocation can commit.
                SagaDropPendingOutcomeV1::Dropped(applied) => {
                    current = *applied;
                    break;
                }
                // The saga changed between the read and the drop (a resume,
                // another cancel, or a claim). Re-read, re-authorize, retry.
                SagaDropPendingOutcomeV1::Conflict(Some(latest)) => {
                    current = *latest;
                    continue;
                }
                SagaDropPendingOutcomeV1::Conflict(None) => {
                    return Ok(GetSagaResult::NotFound);
                }
                // The step reached a durable terminal outcome and nothing was
                // dropped. Keep the invocation and hand it to the executor,
                // which records the stored outcome so compensation covers it.
                SagaDropPendingOutcomeV1::TerminalOutcomeExists => {
                    blocked_step_committed = true;
                }
            }
        }
        let updated = cancelled_saga_successor(
            &service,
            &current,
            &next_authority,
            now,
            if blocked_step_committed {
                CancelDisposition::CompensateCommittedBlockedStep
            } else {
                CancelDisposition::RecordRequest
            },
        )?;
        match wait_with_control(
            context.control(),
            service.providers.deadline_scheduler.as_ref(),
            port.compare_and_swap_saga(
                SagaCompareExpectedV1::revision_only(current.revision()),
                updated,
                context.control(),
            ),
        )
        .await
        .map_err(map_wait_error)?
        .map_err(|error| map_saga_port_error(&service, error))?
        {
            SagaCasOutcomeV1::Applied(applied) => {
                current = *applied;
                break;
            }
            SagaCasOutcomeV1::Conflict(Some(latest)) => {
                current = *latest;
            }
            SagaCasOutcomeV1::Conflict(None) => {
                return Ok(GetSagaResult::NotFound);
            }
        }
    }

    port.notify_work();
    let result = GetSagaResult::Found(Box::new(SagaInstanceView::from_stored(&current)));
    ensure_response_budget(&result)?;
    Ok(result)
}

/// How one `cancel_saga` attempt replaces the instance it read.
#[derive(Clone, Copy, Eq, PartialEq)]
enum CancelDisposition {
    /// Record the request. A pending invocation, its status, and its lease are
    /// kept; with nothing pending the saga starts compensating or ends.
    RecordRequest,
    /// The blocked forward step is dropped by the atomic drop (`ADR-0378`).
    DropBlockedForwardStep,
    /// The blocked forward step has a stored outcome: keep it pending and let
    /// the executor record and compensate it.
    CompensateCommittedBlockedStep,
}

/// Builds the instance one `cancel_saga` attempt writes over `current`. Every
/// attempt advances the fencing token, so an executor that still holds the
/// previous token can neither advance the saga nor commit a step for it.
fn cancelled_saga_successor(
    service: &RiffDbServiceInner,
    current: &StoredSagaInstanceV2,
    next_authority: &SagaRetainedAuthorityV1,
    now: Timestamp,
    disposition: CancelDisposition,
) -> ServiceResult<StoredSagaInstanceV2> {
    let next_revision = current
        .revision()
        .checked_next()
        .ok_or_else(PublicError::storage_unavailable)?;
    let next_fencing = current
        .fencing_token()
        .checked_next()
        .ok_or_else(PublicError::storage_unavailable)?;
    // A pending invocation of unknown commit status is never dropped here
    // (ADR-0334); only the atomic drop may remove one.
    let next_pending = match disposition {
        CancelDisposition::DropBlockedForwardStep => None,
        CancelDisposition::RecordRequest | CancelDisposition::CompensateCommittedBlockedStep => {
            current.pending_invocation().cloned()
        }
    };
    let (next_status, next_step, next_lease) =
        if disposition == CancelDisposition::CompensateCommittedBlockedStep {
            (
                SagaLifecycleStatusV1::Compensating,
                current.current_step_index(),
                None,
            )
        } else if next_pending.is_none() {
            if let Some(comp_idx) = current.next_uncompensated_effectful_step_index() {
                (SagaLifecycleStatusV1::Compensating, comp_idx, None)
            } else {
                (
                    SagaLifecycleStatusV1::AbortedClean,
                    current.current_step_index(),
                    None,
                )
            }
        } else if current.row_format() == SagaRowFormatV1::V2
            && current.lifecycle_status() == SagaLifecycleStatusV1::BlockedAuthority
            && next_pending
                .as_ref()
                .is_some_and(|pending| pending.direction() == SagaStepDirectionV1::Compensate)
        {
            // A blocked compensation runs under its pin once cancelled
            // (`ADR-0381` decision 8).
            (
                SagaLifecycleStatusV1::Compensating,
                current.current_step_index(),
                None,
            )
        } else {
            (
                current.lifecycle_status(),
                current.current_step_index(),
                current.lease().copied(),
            )
        };
    // The reason a step was blocked no longer describes a saga that left
    // `BlockedAuthority`.
    let next_diagnostic = match disposition {
        CancelDisposition::RecordRequest
            if next_status != SagaLifecycleStatusV1::BlockedAuthority
                && current.lifecycle_status() == SagaLifecycleStatusV1::BlockedAuthority =>
        {
            None
        }
        CancelDisposition::RecordRequest => current.diagnostic_reason().map(str::to_owned),
        CancelDisposition::DropBlockedForwardStep
        | CancelDisposition::CompensateCommittedBlockedStep => None,
    };
    {
        let mut parts = current.to_parts();
        parts.retained_authority = next_authority.clone();
        parts.revision = next_revision;
        parts.fencing_token = next_fencing;
        parts.lifecycle_status = next_status;
        parts.current_step_index = next_step;
        parts.cancel_requested = true;
        parts.retry_count = 0;
        parts.next_wakeup_at = now;
        parts.lease = next_lease;
        parts.pending_invocation = next_pending;
        parts.diagnostic_reason = next_diagnostic;
        parts.updated_at = now;
        successor(parts)
    }
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })
}

async fn resume_saga_impl(
    service: Arc<RiffDbServiceInner>,
    context: &RequestContext,
    request: ResumeSagaRequest,
    mut by_identity: Option<&mut ByIdentityScope<'_>>,
) -> ServiceResult<GetSagaResult> {
    let port = saga_port(&service)?;
    authorize_saga_before_lookup(
        &service,
        context,
        by_identity.as_ref().and_then(|scope| scope.saga_name),
        false,
    )
    .await?;
    let mut current = match wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        port.read_saga(request.saga_id(), context.control()),
    )
    .await
    .map_err(map_wait_error)?
    .map_err(|error| map_saga_port_error(&service, error))?
    {
        Some(instance) => instance,
        None => {
            let result = GetSagaResult::NotFound;
            ensure_response_budget(&result)?;
            return Ok(result);
        }
    };

    let now = sample_logical_now(context.principal());

    for _ in 0..8 {
        // Owner isolation and the authority decision are both taken against the
        // exact revision this compare-and-swap replaces, so a concurrent status
        // or authority change is re-evaluated, never reused.
        let Some(bundle) = authorize_visible_saga(&service, context, &current, false).await? else {
            return Ok(GetSagaResult::NotFound);
        };
        // A saga's name never changes, so a mismatch refuses the first attempt
        // before anything is written.
        if let Some(scope) = by_identity.as_deref_mut() {
            scope.admit(&current, bundle)?;
        }
        // `ADR-0381` decision 8: on a V2 row a compensation denied under its
        // pin is retried by resume under the same, still vacant identity.
        let retry_denied_compensation = current.row_format() == SagaRowFormatV1::V2
            && current.lifecycle_status() == SagaLifecycleStatusV1::CompensationFailed
            && current.stuck_reason() == Some(SagaCompensationStuckReasonV1::DeniedUnderPin);
        // A known failed compensation cannot be retried under a new command
        // identity. Keep the failure inspectable with its committed evidence.
        if current.lifecycle_status().is_terminal()
            || (current.lifecycle_status() == SagaLifecycleStatusV1::CompensationFailed
                && !retry_denied_compensation)
        {
            break;
        }
        // A V2 saga that is compensating runs under its pins: resume makes no
        // authority comparison and changes no authority (`ADR-0381` decision 8).
        let compensating = current.row_format() == SagaRowFormatV1::V2
            && (retry_denied_compensation
                || current.lifecycle_status() == SagaLifecycleStatusV1::Compensating
                || current.cancel_requested()
                || current
                    .pending_invocation()
                    .is_some_and(|pending| pending.direction() == SagaStepDirectionV1::Compensate));
        let next_authority = if compensating {
            current.retained_authority().clone()
        } else {
            resumed_retained_authority(&service, context, &current).await?
        };
        // Only a parked saga has no live executor to supersede. Resuming one
        // that is running is authorised but changes nothing: no fencing bump,
        // no lease release, no retry reset, and no authority replacement, so
        // no caller can fence out the executor that currently holds it.
        if !current.lifecycle_status().is_resumable() && !retry_denied_compensation {
            break;
        }
        let next_revision = current
            .revision()
            .checked_next()
            .ok_or_else(PublicError::storage_unavailable)?;
        let next_fencing = current
            .fencing_token()
            .checked_next()
            .ok_or_else(PublicError::storage_unavailable)?;
        let next_status = match current.lifecycle_status() {
            SagaLifecycleStatusV1::BlockedAuthority | SagaLifecycleStatusV1::BlockedRetryable => {
                if current
                    .pending_invocation()
                    .is_some_and(|p| p.direction() == SagaStepDirectionV1::Compensate)
                    || current.cancel_requested()
                {
                    SagaLifecycleStatusV1::Compensating
                } else {
                    SagaLifecycleStatusV1::RunningForward
                }
            }
            SagaLifecycleStatusV1::CompensationFailed => SagaLifecycleStatusV1::Compensating,
            other => other,
        };
        let updated = {
            let mut parts = current.to_parts();
            parts.retained_authority = next_authority.clone();
            parts.revision = next_revision;
            parts.fencing_token = next_fencing;
            parts.lifecycle_status = next_status;
            parts.retry_count = 0;
            parts.next_wakeup_at = now;
            parts.lease = None;
            parts.diagnostic_reason = None;
            parts.updated_at = now;
            successor(parts)
        }
        .map_err(|_| {
            service.internal_failure(
                ServiceOperationV1::ExecuteCommand,
                InternalDefect::ProofMismatch,
            )
        })?;
        match wait_with_control(
            context.control(),
            service.providers.deadline_scheduler.as_ref(),
            port.compare_and_swap_saga(
                SagaCompareExpectedV1::revision_only(current.revision()),
                updated,
                context.control(),
            ),
        )
        .await
        .map_err(map_wait_error)?
        .map_err(|error| map_saga_port_error(&service, error))?
        {
            SagaCasOutcomeV1::Applied(applied) => {
                current = *applied;
                break;
            }
            SagaCasOutcomeV1::Conflict(Some(latest)) => {
                current = *latest;
            }
            SagaCasOutcomeV1::Conflict(None) => {
                return Ok(GetSagaResult::NotFound);
            }
        }
    }

    port.notify_work();
    let result = GetSagaResult::Found(Box::new(SagaInstanceView::from_stored(&current)));
    ensure_response_budget(&result)?;
    Ok(result)
}

/// Checks visibility before loading the pinned contract or comparing the
/// requested saga name. A visible saga gets a separate live role check.
async fn authorize_visible_saga(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    instance: &StoredSagaInstanceV2,
    require_unscoped: bool,
) -> ServiceResult<Option<ValidatedContractBundle>> {
    let principal = context.principal();
    if service.identity.database_id() != instance.database_id()
        || service.identity.environment() != instance.environment()
        || principal.tenant_scope() != instance.tenant_scope()
    {
        return Ok(None);
    }
    let starter = principal.principal_id() == instance.starter_principal_id()
        && principal.lineage_id() == instance.starter_lineage_id();
    let needs_orchestrator = require_unscoped || !starter;
    if needs_orchestrator
        && current_saga_authority(
            service,
            principal,
            instance.contract_lineage(),
            instance.saga_name(),
        )? != Some(true)
    {
        return Ok(None);
    }
    let bundle = load_saga_bundle(service, context.control(), instance).await?;
    let Some(role_schema) = bundle
        .bundle()
        .schema()
        .role_spec(instance.execution_role())
    else {
        return Err(PublicError::authorization_denied().into());
    };
    let caller_is_unscoped = authorize_saga_role(
        service,
        principal,
        instance.contract_lineage(),
        instance.saga_name(),
        role_schema,
    )?;
    if needs_orchestrator && !caller_is_unscoped {
        return Err(PublicError::authorization_denied().into());
    }
    Ok(Some(bundle))
}

/// Retained authority a `resume_saga` call leaves on the instance (`F-76`).
///
/// Retained authority is replaced only by the same capability, or by a
/// different capability whose live grant is no wider than the retained one
/// while the saga is `BlockedAuthority`. Matching `principal_id` alone is
/// never ownership. A different capability that is wider is denied in every
/// state; one that is no wider leaves a non-blocked saga's authority unchanged.
async fn resumed_retained_authority(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    current: &StoredSagaInstanceV2,
) -> ServiceResult<SagaRetainedAuthorityV1> {
    let principal = context.principal();
    let retained = current.retained_authority();
    if principal.capability_id() == retained.capability_id() {
        return Ok(SagaRetainedAuthorityV1::new(
            principal.capability_id(),
            principal.capability_revision(),
            principal.principal_id().clone(),
            principal.actor_kind(),
            principal.audience().clone(),
            principal.tenant_scope().clone(),
            principal.authenticated_at(),
        ));
    }
    let retained_snapshot = read_capability_snapshot(service, context, retained.capability_id());
    let caller_snapshot = read_capability_snapshot(service, context, principal.capability_id());
    let (
        crate::CapabilityRevokeTargetSnapshot::Present(retained_capability),
        crate::CapabilityRevokeTargetSnapshot::Present(caller_capability),
    ) = (retained_snapshot.await?, caller_snapshot.await?)
    else {
        return Err(PublicError::authorization_denied().into());
    };
    // The saga keeps the actor kind and audience it was admitted under; a
    // different capability must already carry both rather than supply its own.
    // `grant_subset` is the one canonical "no wider" relation (the same one
    // capability delegation uses). Expiry is deliberately not compared: the
    // usual resume is a renewal that outlives an expired capability, and every
    // step re-checks the live capability's validity before it executes.
    if !riffdb_policy::grant_subset(caller_capability.grant(), retained_capability.grant())
        || caller_capability.actor_kind() != retained.actor_kind()
        || !caller_capability.audiences().contains(retained.audience())
    {
        return Err(PublicError::authorization_denied().into());
    }
    if current.lifecycle_status() != SagaLifecycleStatusV1::BlockedAuthority {
        return Ok(retained.clone());
    }
    Ok(SagaRetainedAuthorityV1::new(
        principal.capability_id(),
        principal.capability_revision(),
        principal.principal_id().clone(),
        retained.actor_kind(),
        retained.audience().clone(),
        principal.tenant_scope().clone(),
        principal.authenticated_at(),
    ))
}

/// Retained authority a `cancel_saga` call leaves on the instance (`ADR-0378`).
///
/// Cancel moves the saga onto the canceller's capability under the rule
/// `resume_saga` uses, so compensation can run after the original capability
/// was revoked or expired: the same capability, or a different one whose
/// live grant is no wider than the retained one and that carries the retained
/// actor kind and audience. Where resume would deny a wider capability,
/// cancel still records the request (an unscoped orchestrator may always
/// stop a saga) but leaves the retained authority exactly as it was, so
/// neither operation ever widens what a saga may do.
async fn cancelled_retained_authority(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    current: &StoredSagaInstanceV2,
) -> ServiceResult<SagaRetainedAuthorityV1> {
    let principal = context.principal();
    let retained = current.retained_authority();
    if principal.capability_id() == retained.capability_id() {
        return Ok(SagaRetainedAuthorityV1::new(
            principal.capability_id(),
            principal.capability_revision(),
            principal.principal_id().clone(),
            principal.actor_kind(),
            principal.audience().clone(),
            principal.tenant_scope().clone(),
            principal.authenticated_at(),
        ));
    }
    let retained_snapshot = read_capability_snapshot(service, context, retained.capability_id());
    let caller_snapshot = read_capability_snapshot(service, context, principal.capability_id());
    let (
        crate::CapabilityRevokeTargetSnapshot::Present(retained_capability),
        crate::CapabilityRevokeTargetSnapshot::Present(caller_capability),
    ) = (retained_snapshot.await?, caller_snapshot.await?)
    else {
        return Ok(retained.clone());
    };
    if !riffdb_policy::grant_subset(caller_capability.grant(), retained_capability.grant())
        || caller_capability.actor_kind() != retained.actor_kind()
        || !caller_capability.audiences().contains(retained.audience())
    {
        return Ok(retained.clone());
    }
    Ok(SagaRetainedAuthorityV1::new(
        principal.capability_id(),
        principal.capability_revision(),
        principal.principal_id().clone(),
        retained.actor_kind(),
        retained.audience().clone(),
        principal.tenant_scope().clone(),
        principal.authenticated_at(),
    ))
}

async fn read_capability_snapshot(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    capability_id: riffdb_types::CapabilityId,
) -> ServiceResult<crate::CapabilityRevokeTargetSnapshot> {
    wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        service
            .providers
            .authoritative
            .read_capability_revoke_target(context.control(), capability_id),
    )
    .await
    .map_err(map_wait_error)?
    .map_err(|_| PublicError::storage_unavailable().into())
}

async fn load_saga_bundle(
    service: &RiffDbServiceInner,
    control: &RequestControl,
    instance: &StoredSagaInstanceV2,
) -> ServiceResult<ValidatedContractBundle> {
    load_pinned_contract_bundle(
        service,
        control,
        instance.contract_lineage(),
        instance.contract_version(),
        instance.contract_bundle_hash(),
    )
    .await
}

/// Loads the exact contract bundle a saga instance is pinned to.
async fn load_pinned_contract_bundle(
    service: &RiffDbServiceInner,
    control: &RequestControl,
    lineage: &riffdb_types::ContractLineage,
    version: riffdb_types::ContractVersion,
    bundle_hash: riffdb_types::ContractBundleHash,
) -> ServiceResult<ValidatedContractBundle> {
    let bundle = wait_with_control(
        control,
        service.providers.deadline_scheduler.as_ref(),
        service
            .providers
            .catalog
            .prepare_contract_version(control, lineage.clone(), version),
    )
    .await
    .map_err(map_wait_error)?
    .map_err(|_| PublicError::storage_unavailable())?
    .ok_or_else(|| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::LowerIntegrity,
        )
    })?;
    if bundle.bundle_hash() != bundle_hash {
        return Err(service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::LowerIntegrity,
        ));
    }
    Ok(bundle)
}

async fn drive_or_await_saga(
    service: &RiffDbServiceInner,
    control: &RequestControl,
    mut current: StoredSagaInstanceV2,
    now: Timestamp,
    window: Duration,
    active_catalog: Option<&riffdb_catalog::ActiveCatalogSnapshot>,
    initial_step_freshly_prepared: bool,
) -> ServiceResult<StoredSagaInstanceV2> {
    let port = saga_port(service)?;
    let deadline = Instant::now()
        .checked_add(window)
        .unwrap_or_else(Instant::now)
        .min(control.deadline());

    // If already leased inline by this start_saga call, advance directly without an extra claim CAS.
    if current
        .lifecycle_status()
        .is_auto_claimable(current.retry_count())
        && current.next_wakeup_at() <= now
        && current.lease().is_some_and(|lease| {
            *lease.owner_id() == current.saga_id().into_bytes()
                && lease.fencing_token() == current.fencing_token()
                && lease.expires_at() > now
        })
    {
        current = advance_saga_loop_with_catalog(
            service,
            control,
            current,
            now,
            active_catalog,
            initial_step_freshly_prepared,
        )
        .await?;
        if current.lifecycle_status().is_terminal()
            || matches!(
                current.lifecycle_status(),
                SagaLifecycleStatusV1::BlockedAuthority | SagaLifecycleStatusV1::CompensationFailed
            )
            || !current
                .lifecycle_status()
                .is_auto_claimable(current.retry_count())
        {
            return Ok(current);
        }
    }

    // Attempt to claim or advance directly if unleased or lease-expired.
    if current
        .lifecycle_status()
        .is_auto_claimable(current.retry_count())
        && current.next_wakeup_at() <= now
        && current
            .lease()
            .is_none_or(|lease| lease.expires_at() <= now)
        && let Some(claimed) = try_claim_single_saga(service, control, &current, now).await?
    {
        current =
            advance_saga_loop_with_catalog(service, control, claimed, now, active_catalog, false)
                .await?;
        if current.lifecycle_status().is_terminal()
            || matches!(
                current.lifecycle_status(),
                SagaLifecycleStatusV1::BlockedAuthority | SagaLifecycleStatusV1::CompensationFailed
            )
            || !current
                .lifecycle_status()
                .is_auto_claimable(current.retry_count())
        {
            return Ok(current);
        }
    }

    while Instant::now() < deadline {
        if control.is_cancelled() {
            return Err(ServiceFailure::Cancelled);
        }
        let Some(latest) = wait_with_control(
            control,
            service.providers.deadline_scheduler.as_ref(),
            port.read_saga(current.saga_id(), control),
        )
        .await
        .map_err(map_wait_error)?
        .map_err(|error| map_saga_port_error(service, error))?
        else {
            break;
        };
        current = latest;
        if current.lifecycle_status().is_terminal()
            || matches!(
                current.lifecycle_status(),
                SagaLifecycleStatusV1::BlockedAuthority | SagaLifecycleStatusV1::CompensationFailed
            )
            || !current
                .lifecycle_status()
                .is_auto_claimable(current.retry_count())
        {
            return Ok(current);
        }
        if current
            .lifecycle_status()
            .is_auto_claimable(current.retry_count())
            && current.next_wakeup_at() <= now
            && current
                .lease()
                .is_none_or(|lease| lease.expires_at() <= now)
            && let Some(claimed) = try_claim_single_saga(service, control, &current, now).await?
        {
            current = advance_saga_loop_with_catalog(
                service,
                control,
                claimed,
                now,
                active_catalog,
                false,
            )
            .await?;
            if current.lifecycle_status().is_terminal()
                || matches!(
                    current.lifecycle_status(),
                    SagaLifecycleStatusV1::BlockedAuthority
                        | SagaLifecycleStatusV1::CompensationFailed
                )
                || !current
                    .lifecycle_status()
                    .is_auto_claimable(current.retry_count())
            {
                return Ok(current);
            }
        }
        let sleep_until = (Instant::now() + SAGA_AWAIT_POLL_INTERVAL).min(deadline);
        let _ = wait_with_control(
            control,
            service.providers.deadline_scheduler.as_ref(),
            async {
                service
                    .providers
                    .deadline_scheduler
                    .wait_until(sleep_until)
                    .await;
                Ok::<(), ()>(())
            },
        )
        .await;
    }

    Ok(current)
}

async fn try_claim_single_saga(
    service: &RiffDbServiceInner,
    control: &RequestControl,
    current: &StoredSagaInstanceV2,
    now: Timestamp,
) -> ServiceResult<Option<StoredSagaInstanceV2>> {
    if !current
        .lifecycle_status()
        .is_auto_claimable(current.retry_count())
    {
        return Ok(None);
    }
    let port = saga_port(service)?;
    let Some(next_revision) = current.revision().checked_next() else {
        return Ok(None);
    };
    let Some(next_fencing) = current.fencing_token().checked_next() else {
        return Ok(None);
    };
    let lease_expires_at = Timestamp::new(
        now.seconds().saturating_add(SAGA_INLINE_LEASE_SECS),
        now.nanoseconds(),
    )
    .unwrap_or(now);
    let next_status = match current.lifecycle_status() {
        SagaLifecycleStatusV1::BlockedRetryable => {
            if current
                .pending_invocation()
                .is_some_and(|p| p.direction() == SagaStepDirectionV1::Compensate)
                || current.cancel_requested()
            {
                SagaLifecycleStatusV1::Compensating
            } else {
                SagaLifecycleStatusV1::RunningForward
            }
        }
        other => other,
    };
    let lease = SagaLeaseStateV1::new(
        current.saga_id().into_bytes(),
        next_fencing,
        lease_expires_at,
    );
    let updated = {
        let mut parts = current.to_parts();
        parts.revision = next_revision;
        parts.fencing_token = next_fencing;
        parts.lifecycle_status = next_status;
        parts.lease = Some(lease);
        parts.updated_at = now;
        successor(parts)
    }
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;
    match wait_with_control(
        control,
        service.providers.deadline_scheduler.as_ref(),
        port.compare_and_swap_saga(
            SagaCompareExpectedV1::fenced(current.revision(), current.fencing_token()),
            updated,
            control,
        ),
    )
    .await
    .map_err(map_wait_error)?
    .map_err(|error| map_saga_port_error(service, error))?
    {
        SagaCasOutcomeV1::Applied(claimed) => Ok(Some(*claimed)),
        SagaCasOutcomeV1::Conflict(_) => Ok(None),
    }
}

pub(crate) async fn advance_saga_loop(
    service: &RiffDbServiceInner,
    control: &RequestControl,
    current: StoredSagaInstanceV2,
    now: Timestamp,
) -> ServiceResult<StoredSagaInstanceV2> {
    advance_saga_loop_with_catalog(service, control, current, now, None, false).await
}

fn build_saga_execution_delegation(
    service: &RiffDbServiceInner,
    bundle: &ValidatedContractBundle,
    saga_plan: &SagaPlanV1,
    current: &StoredSagaInstanceV2,
) -> ServiceResult<SagaExecutionDelegation> {
    let Some(role_schema) = bundle
        .bundle()
        .schema()
        .role_spec(saga_plan.execution_role())
        .filter(|_| saga_plan.execution_role() == current.execution_role())
    else {
        return Err(service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::LowerIntegrity,
        ));
    };
    SagaExecutionDelegation::new(
        current.contract_lineage().clone(),
        saga_plan.name(),
        saga_plan.execution_role(),
        role_schema.commands().to_vec(),
    )
    .ok()
    .filter(|delegation| delegation.delegated_actor_id() == current.delegated_actor_id())
    .ok_or_else(|| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::LowerIntegrity,
        )
    })
}

async fn advance_saga_loop_with_catalog(
    service: &RiffDbServiceInner,
    control: &RequestControl,
    mut current: StoredSagaInstanceV2,
    now: Timestamp,
    active_catalog: Option<&riffdb_catalog::ActiveCatalogSnapshot>,
    mut pending_is_freshly_prepared: bool,
) -> ServiceResult<StoredSagaInstanceV2> {
    let bundle = if let Some(active) = active_catalog
        && active.bundle().bundle_hash() == current.contract_bundle_hash()
    {
        active.bundle().clone()
    } else {
        load_saga_bundle(service, control, &current).await?
    };
    let Some(saga_plan) = bundle
        .bundle()
        .schema()
        .saga_plan(current.saga_name())
        .filter(|plan| plan.plan_hash() == current.saga_plan_hash())
    else {
        return Err(service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::LowerIntegrity,
        ));
    };
    let saga_delegation = build_saga_execution_delegation(service, &bundle, saga_plan, &current)?;
    let CanonicalValue::Record(saga_input_record) =
        decode_canonical_value(current.saga_input_bytes()).map_err(|_| {
            service.internal_failure(
                ServiceOperationV1::ExecuteCommand,
                InternalDefect::LowerIntegrity,
            )
        })?
    else {
        return Err(service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::LowerIntegrity,
        ));
    };

    for _ in 0..MAX_SAGA_INLINE_TRANSITIONS {
        if current.lifecycle_status().is_terminal()
            || matches!(
                current.lifecycle_status(),
                SagaLifecycleStatusV1::BlockedAuthority
                    | SagaLifecycleStatusV1::BlockedRetryable
                    | SagaLifecycleStatusV1::CompensationFailed
            )
        {
            break;
        }

        if current.pending_invocation().is_none() {
            let Some(prepared) = prepare_saga_step(
                service,
                control,
                &bundle,
                saga_plan,
                &saga_input_record,
                &current,
                now,
            )
            .await?
            else {
                break;
            };
            current = prepared;
            pending_is_freshly_prepared = true;
            if current.lifecycle_status().is_terminal() {
                break;
            }
        }

        let Some(invocation) = current.pending_invocation().cloned() else {
            continue;
        };

        #[cfg(feature = "test-fixtures")]
        if crate::saga_test_probe::observe(
            crate::saga_test_probe::SagaStepTestPoint::BeforeStepExecution,
            current.saga_id(),
            &invocation,
        ) == crate::saga_test_probe::SagaStepProbeAction::DeferStep
        {
            break;
        }
        let step_outcome = execute_or_resolve_saga_step(
            service,
            control,
            active_catalog,
            current.saga_id(),
            current.fencing_token(),
            &invocation,
            current.retained_authority(),
            &saga_delegation,
            pending_is_freshly_prepared,
            current.row_format(),
            compensation_pin(&current, &invocation),
            &bundle,
        )
        .await?;
        // ADR-0378: the saga moved on while this executor's step was in
        // flight, and the writer refused the step with nothing written. This
        // executor no longer holds the saga: it stops and changes nothing.
        // Whoever holds the current fencing token re-drives the invocation
        // under the same idempotency identity.
        if matches!(step_outcome, StepExecutionOutcome::Superseded) {
            break;
        }
        #[cfg(feature = "test-fixtures")]
        if invocation.direction() == SagaStepDirectionV1::Compensate
            && matches!(step_outcome, StepExecutionOutcome::Committed { .. })
        {
            crate::saga_test_probe::observe(
                crate::saga_test_probe::SagaStepTestPoint::CompensatingStepCommitted,
                current.saga_id(),
                &invocation,
            );
        }
        #[cfg(feature = "test-fixtures")]
        let step_outcome = if pending_is_freshly_prepared
            && invocation.direction() == SagaStepDirectionV1::Forward
            && matches!(step_outcome, StepExecutionOutcome::Committed { .. })
            && crate::saga_test_probe::observe(
                crate::saga_test_probe::SagaStepTestPoint::ForwardStepCommitted,
                current.saga_id(),
                &invocation,
            ) == crate::saga_test_probe::SagaStepProbeAction::RecordBlockedAuthority
        {
            StepExecutionOutcome::BlockedAuthority(
                "saga step command denied by current capability or policy".to_owned(),
            )
        } else {
            step_outcome
        };

        let Some(advanced) = advance_saga_step(
            service,
            control,
            &bundle,
            saga_plan,
            &saga_input_record,
            &current,
            &invocation,
            step_outcome,
            now,
        )
        .await?
        else {
            break;
        };
        pending_is_freshly_prepared = advanced.pending_invocation().is_some();
        current = advanced;
    }

    Ok(current)
}

async fn prepare_saga_step(
    service: &RiffDbServiceInner,
    control: &RequestControl,
    bundle: &ValidatedContractBundle,
    saga_plan: &SagaPlanV1,
    saga_input_record: &CanonicalRecord,
    current: &StoredSagaInstanceV2,
    now: Timestamp,
) -> ServiceResult<Option<StoredSagaInstanceV2>> {
    let port = saga_port(service)?;
    let next_revision = current
        .revision()
        .checked_next()
        .ok_or_else(PublicError::storage_unavailable)?;

    let updated = match current.lifecycle_status() {
        SagaLifecycleStatusV1::RunningForward => {
            if current.cancel_requested() {
                let (next_status, next_step, next_lease) =
                    if let Some(comp_idx) = current.next_uncompensated_effectful_step_index() {
                        (
                            SagaLifecycleStatusV1::Compensating,
                            comp_idx,
                            current.lease().copied(),
                        )
                    } else {
                        (
                            SagaLifecycleStatusV1::AbortedClean,
                            current.current_step_index(),
                            None,
                        )
                    };
                {
                    let mut parts = current.to_parts();
                    parts.revision = next_revision;
                    parts.lifecycle_status = next_status;
                    parts.current_step_index = next_step;
                    parts.cancel_requested = true;
                    parts.retry_count = 0;
                    parts.next_wakeup_at = now;
                    parts.lease = next_lease;
                    parts.pending_invocation = None;
                    parts.updated_at = now;
                    successor(parts)
                }
            } else {
                let step_index = current.current_step_index();
                let step_plan =
                    saga_plan
                        .steps()
                        .get(usize::from(step_index))
                        .ok_or_else(|| {
                            service.internal_failure(
                                ServiceOperationV1::ExecuteCommand,
                                InternalDefect::ProofMismatch,
                            )
                        })?;
                let invocation = build_pending_step_invocation(
                    service,
                    bundle,
                    saga_plan,
                    current,
                    saga_input_record,
                    current.step_ledger(),
                    step_index,
                    SagaStepDirectionV1::Forward,
                    step_plan.forward_command(),
                )?;
                {
                    let mut parts = current.to_parts();
                    parts.revision = next_revision;
                    parts.lifecycle_status = SagaLifecycleStatusV1::RunningForward;
                    parts.current_step_index = step_index;
                    parts.next_wakeup_at = now;
                    parts.pending_invocation = Some(invocation);
                    parts.updated_at = now;
                    successor(parts)
                }
            }
        }
        SagaLifecycleStatusV1::Compensating => {
            if let Some(comp_idx) = current.next_uncompensated_effectful_step_index() {
                let step_plan = saga_plan
                    .steps()
                    .get(usize::from(comp_idx))
                    .ok_or_else(|| {
                        service.internal_failure(
                            ServiceOperationV1::ExecuteCommand,
                            InternalDefect::ProofMismatch,
                        )
                    })?;
                // `ADR-0381` decision 7: on a V2 row a step that cannot be
                // compensated parks the saga in strict reverse order, instead
                // of failing the executor on every claim.
                if current.row_format() == SagaRowFormatV1::V2 {
                    let park_reason = if step_plan.compensation().is_none() {
                        Some(SagaCompensationStuckReasonV1::NoHandler)
                    } else if current
                        .committed_forward_step(comp_idx)
                        .and_then(CommittedSagaStepRecordV1::authority_pin)
                        .is_none_or(|pin| pin.pinned().is_none())
                    {
                        Some(SagaCompensationStuckReasonV1::AuthorityUnderivable)
                    } else {
                        None
                    };
                    if let Some(reason) = park_reason {
                        return park_saga_compensation(
                            service, control, current, comp_idx, reason, now,
                        )
                        .await;
                    }
                }
                let comp_call = step_plan.compensation().ok_or_else(|| {
                    service.internal_failure(
                        ServiceOperationV1::ExecuteCommand,
                        InternalDefect::ProofMismatch,
                    )
                })?;
                let invocation = build_pending_step_invocation(
                    service,
                    bundle,
                    saga_plan,
                    current,
                    saga_input_record,
                    current.step_ledger(),
                    comp_idx,
                    SagaStepDirectionV1::Compensate,
                    comp_call,
                )?;
                {
                    let mut parts = current.to_parts();
                    parts.revision = next_revision;
                    parts.lifecycle_status = SagaLifecycleStatusV1::Compensating;
                    parts.current_step_index = comp_idx;
                    parts.next_wakeup_at = now;
                    parts.pending_invocation = Some(invocation);
                    parts.updated_at = now;
                    successor(parts)
                }
            } else {
                let any_compensated = current
                    .step_ledger()
                    .iter()
                    .any(|entry| entry.direction() == SagaStepDirectionV1::Compensate);
                let terminal_status = if any_compensated {
                    SagaLifecycleStatusV1::Compensated
                } else {
                    SagaLifecycleStatusV1::AbortedClean
                };
                {
                    let mut parts = current.to_parts();
                    parts.revision = next_revision;
                    parts.lifecycle_status = terminal_status;
                    parts.retry_count = 0;
                    parts.next_wakeup_at = now;
                    parts.lease = None;
                    parts.pending_invocation = None;
                    parts.updated_at = now;
                    successor(parts)
                }
            }
        }
        _ => return Ok(None),
    }
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;

    match wait_with_control(
        control,
        service.providers.deadline_scheduler.as_ref(),
        port.compare_and_swap_saga(
            SagaCompareExpectedV1::fenced(current.revision(), current.fencing_token()),
            updated,
            control,
        ),
    )
    .await
    .map_err(map_wait_error)?
    .map_err(|error| map_saga_port_error(service, error))?
    {
        SagaCasOutcomeV1::Applied(applied) => Ok(Some(*applied)),
        SagaCasOutcomeV1::Conflict(_) => Ok(None),
    }
}

/// Parks a V2 saga as `CompensationFailed` at `step` with `reason`, under the
/// executor's fence (`ADR-0381` decision 7). Nothing is pending afterwards.
async fn park_saga_compensation(
    service: &RiffDbServiceInner,
    control: &RequestControl,
    current: &StoredSagaInstanceV2,
    step: u16,
    reason: SagaCompensationStuckReasonV1,
    now: Timestamp,
) -> ServiceResult<Option<StoredSagaInstanceV2>> {
    let port = saga_port(service)?;
    let mut parts = current.to_parts();
    parts.revision = current
        .revision()
        .checked_next()
        .ok_or_else(PublicError::storage_unavailable)?;
    park_compensation(&mut parts, reason);
    parts.current_step_index = step;
    parts.retry_count = 0;
    parts.next_wakeup_at = now;
    parts.lease = None;
    parts.pending_invocation = None;
    parts.diagnostic_reason = Some(format!(
        "compensation of step {step} cannot proceed: {}",
        reason.as_str()
    ));
    parts.updated_at = now;
    let parked = successor(parts).map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;
    match wait_with_control(
        control,
        service.providers.deadline_scheduler.as_ref(),
        port.compare_and_swap_saga(
            SagaCompareExpectedV1::fenced(current.revision(), current.fencing_token()),
            parked,
            control,
        ),
    )
    .await
    .map_err(map_wait_error)?
    .map_err(|error| map_saga_port_error(service, error))?
    {
        SagaCasOutcomeV1::Applied(applied) => Ok(Some(*applied)),
        SagaCasOutcomeV1::Conflict(_) => Ok(None),
    }
}

/// One step's invocation, by the single derivation the compensation
/// authorizer also uses (`ADR-0381` decision 3).
#[allow(clippy::too_many_arguments)]
fn build_pending_step_invocation(
    service: &RiffDbServiceInner,
    bundle: &ValidatedContractBundle,
    saga_plan: &SagaPlanV1,
    current: &StoredSagaInstanceV2,
    saga_input_record: &CanonicalRecord,
    step_ledger: &[CommittedSagaStepRecordV1],
    step_index: u16,
    direction: SagaStepDirectionV1,
    call_plan: &SagaCommandCallPlanV1,
) -> ServiceResult<PendingStepInvocationV1> {
    riffdb_policy::derive_saga_step_invocation(
        bundle.bundle(),
        saga_plan,
        current,
        saga_input_record,
        step_ledger,
        step_index,
        direction,
        call_plan,
    )
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })
}

fn evaluate_saga_expression(
    service: &RiffDbServiceInner,
    bundle: &ValidatedContractBundle,
    saga_plan: &SagaPlanV1,
    saga_input_record: &CanonicalRecord,
    step_ledger: &[CommittedSagaStepRecordV1],
    expr_id: ExprId,
) -> ServiceResult<CanonicalValue> {
    riffdb_policy::evaluate_saga_expression(
        bundle.bundle(),
        saga_plan,
        saga_input_record,
        step_ledger,
        expr_id,
    )
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })
}

enum StepExecutionOutcome {
    Committed {
        outcome_id: OutcomeId,
        outcome_record: CanonicalRecord,
        /// The authority the step's own commit was admitted under, which a
        /// forward entry on a V2 row is pinned to (`ADR-0381` decision 2).
        commit_pin: riffdb_types::StepAuthorityPinV1,
    },
    ExecutionFailed(riffdb_types::ExecutionFailureCode),
    BlockedAuthority(String),
    RetryableTransient(String),
    /// The writer refused the step because the saga no longer carries the
    /// fencing token or pending invocation it was submitted under
    /// (`ADR-0378`). Nothing was written.
    Superseded,
    /// A compensating step was denied under its pin before anything
    /// committed (`ADR-0381` decision 7).
    DeniedUnderPin(String),
}

/// The capability pinned on the step a pending compensation undoes.
fn compensation_pin(
    current: &StoredSagaInstanceV2,
    invocation: &PendingStepInvocationV1,
) -> Option<(riffdb_types::CapabilityId, std::num::NonZeroU64)> {
    current
        .committed_forward_step(invocation.step_index())
        .and_then(CommittedSagaStepRecordV1::authority_pin)
        .and_then(riffdb_types::StepAuthorityPinV1::pinned)
}

/// Adds the authority pin to a ledger entry of a V2 row (`ADR-0381`
/// decision 2): a forward entry is pinned to the capability and revision its
/// own commit was admitted under (`commit_pin`), and a compensating entry
/// carries the pin of the step it undid.
fn pinned_ledger_entry(
    current: &StoredSagaInstanceV2,
    entry: CommittedSagaStepRecordV1,
    commit_pin: riffdb_types::StepAuthorityPinV1,
) -> CommittedSagaStepRecordV1 {
    if current.row_format() != SagaRowFormatV1::V2 {
        return entry;
    }
    let pin = match entry.direction() {
        SagaStepDirectionV1::Forward => commit_pin,
        SagaStepDirectionV1::Compensate => current
            .committed_forward_step(entry.step_index())
            .and_then(CommittedSagaStepRecordV1::authority_pin)
            .unwrap_or(riffdb_types::StepAuthorityPinV1::Underivable),
    };
    entry.with_authority_pin(pin)
}

/// The authority a committed step's own commit was admitted under
/// (`ADR-0381` decision 2). An executor that prepared the invocation and
/// received the commit uses the values it submitted. Any other executor, one
/// that recovered the invocation, reads the principal from the audit lifecycle
/// of the commit itself: the retained authority may have been replaced by a
/// resume since the commit. No retained audit lifecycle gives `Underivable`,
/// which fails closed. A read that cannot complete is `Err`, and the step
/// stays retryable.
async fn committed_step_pin(
    service: &RiffDbServiceInner,
    control: &RequestControl,
    saga_id: SagaId,
    invocation: &PendingStepInvocationV1,
    retained_authority: &SagaRetainedAuthorityV1,
    pending_is_freshly_prepared: bool,
    row_format: SagaRowFormatV1,
) -> ServiceResult<Result<riffdb_types::StepAuthorityPinV1, String>> {
    let submitted = riffdb_types::StepAuthorityPinV1::Pinned {
        capability_id: retained_authority.capability_id(),
        capability_revision: retained_authority.capability_revision(),
    };
    if row_format != SagaRowFormatV1::V2
        || invocation.direction() != SagaStepDirectionV1::Forward
        || pending_is_freshly_prepared
    {
        return Ok(Ok(submitted));
    }
    let port = saga_port(service)?;
    let request_id =
        derive_step_request_id(saga_id, invocation.step_index(), invocation.direction())?;
    Ok(
        match port
            .read_command_commit_capability(request_id, control)
            .await
        {
            Ok(Some((capability_id, capability_revision))) => {
                Ok(riffdb_types::StepAuthorityPinV1::Pinned {
                    capability_id,
                    capability_revision,
                })
            }
            Ok(None) => Ok(riffdb_types::StepAuthorityPinV1::Underivable),
            Err(_) => Err("committed step audit temporarily unavailable".to_owned()),
        },
    )
}

fn derive_step_request_id(
    saga_id: SagaId,
    step_index: u16,
    direction: SagaStepDirectionV1,
) -> ServiceResult<RequestId> {
    // The one derivation the offline conversion also uses to find a step
    // commit's audit rows (`ADR-0381` decision 12).
    riffdb_types::derive_saga_step_request_id(saga_id, step_index, direction)
        .map_err(|_| PublicError::storage_unavailable().into())
}

/// Why a pending invocation's durable outcome could not be observed.
#[derive(Clone, Copy, Eq, PartialEq)]
enum OutcomeLookupUnavailable {
    /// Read capacity was not granted.
    NotAdmitted,
    /// The admitted read failed, or its driver or the request stopped.
    ReadFailed,
}

/// Reads the durable outcome stored under the exact persisted idempotency
/// identity of one pending step invocation.
///
/// An error means the lookup could not be completed; the commit status is then
/// unknown and callers must not treat it as absence.
#[cfg_attr(
    not(feature = "test-fixtures"),
    expect(
        unused_variables,
        reason = "the saga id only identifies the lookup to the fixture probe"
    )
)]
async fn lookup_pending_invocation_outcome(
    service: &RiffDbServiceInner,
    control: &RequestControl,
    saga_id: SagaId,
    invocation: &PendingStepInvocationV1,
) -> Result<Option<AuthoritativeOutcomeSnapshot>, OutcomeLookupUnavailable> {
    #[cfg(feature = "test-fixtures")]
    if crate::saga_test_probe::observe(
        crate::saga_test_probe::SagaStepTestPoint::OutcomeLookup,
        saga_id,
        invocation,
    ) == crate::saga_test_probe::SagaStepProbeAction::OutcomeLookupUnavailable
    {
        return Err(OutcomeLookupUnavailable::NotAdmitted);
    }
    let permit = wait_with_control(
        control,
        service.providers.deadline_scheduler.as_ref(),
        service
            .providers
            .authoritative
            .reserve_read_outcome(control),
    )
    .await
    .map_err(|_| OutcomeLookupUnavailable::NotAdmitted)?
    .map_err(|_| OutcomeLookupUnavailable::NotAdmitted)?;
    let lookup = AuthoritativeOutcomeRequest::raw_key(
        invocation.contract_lineage().clone(),
        invocation.command_id(),
        invocation.delegated_actor_id().clone(),
        invocation.tenant_scope().clone(),
        invocation.caller_idempotency_key().clone(),
    );
    let receipt = permit
        .submit(lookup)
        .map_err(|_| OutcomeLookupUnavailable::NotAdmitted)?;
    match wait_with_control(
        control,
        service.providers.deadline_scheduler.as_ref(),
        receipt,
    )
    .await
    {
        Ok(Ok(Ok(snapshot))) => Ok(snapshot),
        Ok(Ok(Err(_))) | Ok(Err(PortDriverStopped)) | Err(_) => {
            Err(OutcomeLookupUnavailable::ReadFailed)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_or_resolve_saga_step(
    service: &RiffDbServiceInner,
    control: &RequestControl,
    active_catalog: Option<&riffdb_catalog::ActiveCatalogSnapshot>,
    saga_id: SagaId,
    fencing_token: SagaFencingToken,
    invocation: &PendingStepInvocationV1,
    retained_authority: &SagaRetainedAuthorityV1,
    saga_delegation: &SagaExecutionDelegation,
    pending_is_freshly_prepared: bool,
    row_format: SagaRowFormatV1,
    compensation_pin: Option<(riffdb_types::CapabilityId, std::num::NonZeroU64)>,
    pinned_bundle: &ValidatedContractBundle,
) -> ServiceResult<StepExecutionOutcome> {
    // `ADR-0381` decisions 3 and 6: on a V2 row a compensating step is
    // authorized under the capability pinned on the step it undoes, checked
    // per step against the pinned plan; the role-wide command allowance and
    // the live retained capability apply to forward steps only.
    let pinned_compensation = row_format == SagaRowFormatV1::V2
        && invocation.direction() == SagaStepDirectionV1::Compensate;
    if saga_delegation.delegated_actor_id() != invocation.delegated_actor_id()
        || saga_delegation.contract_lineage() != invocation.contract_lineage()
        || (!pinned_compensation
            && !saga_delegation
                .allowed_commands()
                .contains(&invocation.command_id()))
    {
        return Err(service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::LowerIntegrity,
        ));
    }
    // Step 1: Check whether a committed or failed outcome already exists in authoritative storage
    // under the exact persisted IdempotencyIdentity when recovering an existing PendingStepInvocationV1.
    // This guarantees crash recovery between PrepareSagaStep and AdvanceSagaStep even if the capability
    // was later revoked.
    let mut recovered_outcome_unknown = false;
    if !pending_is_freshly_prepared {
        match lookup_pending_invocation_outcome(service, control, saga_id, invocation).await {
            Ok(Some(AuthoritativeOutcomeSnapshot::Journaled { result, .. })) => {
                let commit_pin = match committed_step_pin(
                    service,
                    control,
                    saga_id,
                    invocation,
                    retained_authority,
                    pending_is_freshly_prepared,
                    row_format,
                )
                .await?
                {
                    Ok(pin) => pin,
                    Err(reason) => return Ok(StepExecutionOutcome::RetryableTransient(reason)),
                };
                return Ok(StepExecutionOutcome::Committed {
                    outcome_id: result.outcome_id(),
                    outcome_record: result.value().clone(),
                    commit_pin,
                });
            }
            Ok(Some(AuthoritativeOutcomeSnapshot::ExecutionFailed { code, .. })) => {
                return Ok(StepExecutionOutcome::ExecutionFailed(code));
            }
            Ok(Some(AuthoritativeOutcomeSnapshot::Pending(_))) => {
                return Ok(StepExecutionOutcome::RetryableTransient(
                    "step command outcome is pending".to_owned(),
                ));
            }
            Ok(None) => {}
            Err(OutcomeLookupUnavailable::ReadFailed) => {
                return Ok(StepExecutionOutcome::RetryableTransient(
                    "outcome lookup temporarily unavailable".to_owned(),
                ));
            }
            // The read was never admitted. Resubmitting under the same identity
            // is still safe, but a denial may no longer be reported as "denied
            // before commit".
            Err(OutcomeLookupUnavailable::NotAdmitted) => recovered_outcome_unknown = true,
        }
    }
    // `BlockedAuthority` asserts that this invocation has no durable outcome.
    // A recovery that could not complete its lookup cannot make that claim.
    let blocked_authority = |reason: &str| {
        if pinned_compensation && !recovered_outcome_unknown {
            // Compensation never produces `BlockedAuthority` (decision 7).
            return StepExecutionOutcome::DeniedUnderPin(reason.to_owned());
        }
        if recovered_outcome_unknown {
            // Stay retryable, but do not hide why the step cannot proceed: an
            // operator must see that authority, not only availability, blocks it.
            StepExecutionOutcome::RetryableTransient(format!(
                "{reason}; outcome lookup temporarily unavailable, so whether the step \
                 already committed is unconfirmed"
            ))
        } else {
            StepExecutionOutcome::BlockedAuthority(reason.to_owned())
        }
    };

    // Step 2: Verify live capability and role authority before submitting a new command execution.
    // ADR-0378: the step is authorized, prepared, and committed as this
    // executor's attempt at this invocation. The fencing token is the one on
    // the saga instance this executor read; the writer refuses the command if
    // the instance carries another token or another invocation when it commits.
    let step_authority = SagaStepAuthority::new(
        SagaStepFence::new(
            saga_id,
            fencing_token,
            invocation.step_index(),
            invocation.direction(),
        ),
        retained_authority.capability_id(),
        retained_authority.capability_revision(),
        retained_authority.principal_id().clone(),
        retained_authority.actor_kind(),
        retained_authority.audience().clone(),
        invocation.tenant_scope().clone(),
        retained_authority.authenticated_at(),
        saga_delegation.clone(),
    );
    let empty_claims = UntrustedInvocationClaims::new(None, None, None, None, None);
    let step_request_id =
        derive_step_request_id(saga_id, invocation.step_index(), invocation.direction())?;
    let step_ingress = ServiceIngressKindV1::Grpc;
    let (step_control, _step_cancel) = RequestControl::new(control.deadline());
    let step_control = step_control.with_observation(step_request_id, step_ingress);

    let resolved = if let Some(active) = active_catalog
        && active.pointer().lineage() == invocation.contract_lineage()
        && let Ok(resolved) = active.resolve_lineage_plan(&riffdb_catalog::ExecutablePlanRef::new(
            invocation.contract_lineage().clone(),
            invocation.contract_version(),
            invocation.contract_bundle_hash(),
            invocation.command_id(),
            invocation.command_plan_hash(),
        )) {
        resolved
    } else {
        let plan_request = CatalogExecutablePlanRequest::new(
            invocation.contract_lineage().clone(),
            invocation.contract_version(),
            invocation.contract_bundle_hash(),
            invocation.command_id(),
            invocation.command_plan_hash(),
        );
        load_plan_with_control(
            service,
            &step_control,
            ServiceOperationV1::ExecuteCommand,
            plan_request,
        )
        .await?
    };

    let CanonicalValue::Record(normalized) = decode_canonical_value(invocation.input_bytes())
        .map_err(|_| {
            service.internal_failure(
                ServiceOperationV1::ExecuteCommand,
                InternalDefect::ProofMismatch,
            )
        })?
    else {
        return Err(service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        ));
    };

    if resolved.plan().execution_class() != ExecutionClass::IdempotentMutation {
        return Err(service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        ));
    }
    let facts = derive_input_command_facts(resolved.plan(), normalized.clone()).map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;
    let operation = command_operation(&resolved, CommandExecutionClass::Mutation, &facts);

    let step_fence = SagaStepFence::new(
        saga_id,
        fencing_token,
        invocation.step_index(),
        invocation.direction(),
    );
    // `ADR-0381` decision 3: the authority names only the saga and fence;
    // the policy derives the declared compensation from the pinned bundle
    // and the stored row itself.
    let compensation_authority =
        pinned_compensation.then(|| riffdb_auth::SagaCompensationAuthority::new(step_fence));
    let decision = match &compensation_authority {
        Some(authority) => service.providers.policy.authorize_saga_compensation(
            authority,
            pinned_bundle.bundle(),
            operation.clone(),
        ),
        None => service
            .providers
            .policy
            .authorize_saga_step(&step_authority, operation.clone()),
    };
    let authorization = match decision {
        Ok(Decision::Allow(auth)) => auth,
        Ok(Decision::Deny(_)) | Ok(Decision::PrepareCapabilityMutation(_)) => {
            return Ok(blocked_authority(
                "saga step command denied by current capability or policy",
            ));
        }
        Err(_) => {
            return Ok(StepExecutionOutcome::RetryableTransient(
                "policy evaluation temporarily unavailable".to_owned(),
            ));
        }
    };
    let command_authorization = match authorization.into_command_execution(
        empty_claims.clone(),
        service.identity.agent_session_policy(),
    ) {
        Ok(auth) => auth,
        Err(_) => {
            return Ok(blocked_authority(
                "saga delegated actor context rejected by session policy",
            ));
        }
    };

    let inspection_request = CommandIdempotencyInspectionRequest::new(
        service.identity.database_id(),
        service.identity.environment().clone(),
        invocation.tenant_scope().clone(),
        invocation.delegated_actor_id().clone(),
        invocation.contract_lineage().clone(),
        invocation.command_id(),
        invocation.caller_idempotency_key().clone(),
    );
    let inspection = match wait_with_control(
        &step_control,
        service.providers.deadline_scheduler.as_ref(),
        service
            .executors
            .writer()?
            .idempotency
            .inspect(inspection_request),
    )
    .await
    {
        Ok(Ok(inspection)) => inspection,
        Ok(Err(_)) | Err(_) => {
            return Ok(StepExecutionOutcome::RetryableTransient(
                "idempotency inspection unavailable".to_owned(),
            ));
        }
    };
    if matches!(
        inspection.plan_selection(),
        CommandIdempotencyPlanSelection::HeldByAnotherCapability
    ) {
        return Err(PublicError::idempotency_key_reuse_with_diagnostic(
            riffdb_errors::IdempotencyDiagnosticCode::KeyHeldByAnotherCapability,
        )
        .into());
    }
    if matches!(
        inspection.plan_selection(),
        CommandIdempotencyPlanSelection::Historical(reference)
            if reference != resolved.reference()
    ) {
        return Err(PublicError::idempotency_key_reuse().into());
    }
    let idempotency_field = resolved.plan().idempotency_input().ok_or_else(|| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;
    let prepared_idempotency = match inspection.confirm_selected_plan(
        &normalized,
        idempotency_field,
        resolved.reference().clone(),
    ) {
        Ok(prepared) => prepared,
        Err(CommandIdempotencyConfirmationError::IdempotencyKeyMismatch) => {
            return Err(PublicError::idempotency_key_reuse().into());
        }
        Err(_) => {
            return Err(service.internal_failure(
                ServiceOperationV1::ExecuteCommand,
                InternalDefect::ProofMismatch,
            ));
        }
    };

    let permit = match admit_command_capacity_with_control(
        service,
        &step_control,
        step_ingress,
        &normalized,
    )
    .await
    {
        Ok(permit) => permit,
        Err(_) => {
            return Ok(StepExecutionOutcome::RetryableTransient(
                "command execution capacity temporarily overloaded".to_owned(),
            ));
        }
    };
    let cmd_control = step_control.command_control().map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;
    let post_evaluation_authorizer: Box<dyn riffdb_commit::PostEvaluationCommandAuthorizer> =
        match compensation_authority {
            Some(authority) => Box::new(SagaCompensationPostEvaluationCommandAuthorizer {
                policy: Arc::clone(&service.providers.policy),
                authority,
                pinned_bundle: pinned_bundle.clone(),
                request: operation,
                claims: empty_claims,
                agent_session_policy: service.identity.agent_session_policy(),
            }),
            None => Box::new(SagaStepPostEvaluationCommandAuthorizer {
                policy: Arc::clone(&service.providers.policy),
                authority: step_authority.clone(),
                request: operation,
                claims: empty_claims,
                agent_session_policy: service.identity.agent_session_policy(),
            }),
        };
    // A compensating commit's audit row carries the discriminator naming the
    // saga, step, pinned capability and revision it ran under, which may
    // since be revoked or expired, and its principal names that capability
    // (`ADR-0381` decision 10).
    let targets = match (pinned_compensation, compensation_pin) {
        (true, Some((capability_id, capability_revision))) => {
            crate::ServiceAuditTargetMap::compensating_command(
                invocation.contract_lineage().clone(),
                invocation.contract_version(),
                invocation.command_id(),
                riffdb_types::SagaCompensationAuditTargetV1::new(
                    saga_id,
                    invocation.step_index(),
                    capability_id,
                    capability_revision,
                ),
            )
        }
        _ => crate::ServiceAuditTargetMap::execute_command(
            invocation.contract_lineage().clone(),
            invocation.contract_version(),
            invocation.command_id(),
        ),
    }
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;
    let audit_authority = match (pinned_compensation, compensation_pin) {
        (true, Some((capability_id, capability_revision))) => SagaStepAuthority::new(
            step_fence,
            capability_id,
            capability_revision,
            retained_authority.principal_id().clone(),
            retained_authority.actor_kind(),
            retained_authority.audience().clone(),
            invocation.tenant_scope().clone(),
            retained_authority.authenticated_at(),
            saga_delegation.clone(),
        ),
        _ => step_authority.clone(),
    };
    let started = crate::ServiceAuditInput::new_saga_step(
        step_request_id,
        &audit_authority,
        step_ingress,
        ServiceOperationV1::ExecuteCommand,
        riffdb_types::ServiceAuditPhaseV1::Started,
        targets,
        command_authorization.provenance().approval_id().cloned(),
        riffdb_types::ServiceAuditLinkV1::None,
    )
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;
    let preparation = CommandExecutionPreparation::new(
        service.identity.database_id(),
        service.identity.environment(),
        resolved,
        normalized,
        prepared_idempotency,
        facts,
        command_authorization,
        step_request_id,
        step_ingress,
        cmd_control,
    )
    .and_then(|prep| prep.with_audited_lifecycle(Box::new(started)))
    .and_then(|prep| prep.with_post_evaluation_authorizer(post_evaluation_authorizer))
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;

    #[cfg(feature = "test-fixtures")]
    if pending_is_freshly_prepared
        && crate::saga_test_probe::observe(
            crate::saga_test_probe::SagaStepTestPoint::StepCommandPrepared,
            saga_id,
            invocation,
        ) == crate::saga_test_probe::SagaStepProbeAction::DetachSubmission
    {
        let detached_invocation = invocation.clone();
        service.providers.spawner.spawn(Box::pin(async move {
            crate::saga_test_probe::observe(
                crate::saga_test_probe::SagaStepTestPoint::DetachedStepCommandRelease,
                saga_id,
                &detached_invocation,
            );
            let completion = match permit.submit(preparation) {
                Ok(receipt) => Some(receipt.completion().await),
                Err(_) => None,
            };
            crate::saga_test_probe::observe_completion(
                saga_id,
                &detached_invocation,
                step_command_outcome_class(completion.as_ref()),
            );
        }));
        // Recorded as a denial: `BlockedAuthority` for a forward step, and
        // `DeniedUnderPin` for a pinned compensation (decision 7).
        return Ok(blocked_authority(
            "saga step command denied by current capability or policy",
        ));
    }
    let receipt = match permit.submit(preparation) {
        Ok(receipt) => receipt,
        Err(_) => {
            return Ok(StepExecutionOutcome::RetryableTransient(
                "command coordinator submission temporarily unavailable".to_owned(),
            ));
        }
    };
    let completion = receipt.completion().await;
    #[cfg(feature = "test-fixtures")]
    crate::saga_test_probe::observe_completion(
        saga_id,
        invocation,
        step_command_outcome_class(Some(&completion)),
    );
    match completion {
        Ok(CoordinatorCommandResult::Committed(committed)) => {
            // A recovered invocation may receive the replay of a commit that
            // an earlier authority made, so only a fresh one trusts its own
            // submission.
            let commit_pin = match committed_step_pin(
                service,
                control,
                saga_id,
                invocation,
                retained_authority,
                pending_is_freshly_prepared,
                row_format,
            )
            .await?
            {
                Ok(pin) => pin,
                Err(reason) => return Ok(StepExecutionOutcome::RetryableTransient(reason)),
            };
            Ok(StepExecutionOutcome::Committed {
                outcome_id: committed.stored_outcome().declared_outcome().outcome_id(),
                outcome_record: committed
                    .stored_outcome()
                    .declared_outcome()
                    .value()
                    .clone(),
                commit_pin,
            })
        }
        Ok(CoordinatorCommandResult::ExecutionFailed(failed)) => {
            Ok(StepExecutionOutcome::ExecutionFailed(failed.code()))
        }
        Ok(CoordinatorCommandResult::InputMismatch) => {
            Err(PublicError::idempotency_key_reuse().into())
        }
        Ok(CoordinatorCommandResult::KeyHeldByAnotherCapability) => {
            Err(PublicError::idempotency_key_reuse_with_diagnostic(
                riffdb_errors::IdempotencyDiagnosticCode::KeyHeldByAnotherCapability,
            )
            .into())
        }
        Ok(CoordinatorCommandResult::PreparationChanged) => Ok(
            StepExecutionOutcome::RetryableTransient("command preparation changed".to_owned()),
        ),
        Err(error) => match error.kind() {
            riffdb_commit::CommandExecutionErrorKind::AuthorizationDenied => Ok(blocked_authority(
                "saga step denied by post-evaluation row policy or revoked capability",
            )),
            riffdb_commit::CommandExecutionErrorKind::ResourceLimit => {
                Ok(StepExecutionOutcome::ExecutionFailed(
                    riffdb_types::ExecutionFailureCode::ResourceLimit,
                ))
            }
            riffdb_commit::CommandExecutionErrorKind::SagaStepSuperseded => {
                Ok(StepExecutionOutcome::Superseded)
            }
            _ => Ok(StepExecutionOutcome::RetryableTransient(
                "command execution transient contention or timeout".to_owned(),
            )),
        },
    }
}

/// Fixture-only classification of one step command result for the probe.
#[cfg(feature = "test-fixtures")]
fn step_command_outcome_class(
    completion: Option<&Result<CoordinatorCommandResult, riffdb_commit::CommandExecutionError>>,
) -> crate::saga_test_probe::SagaStepCommandOutcome {
    use crate::saga_test_probe::SagaStepCommandOutcome;
    match completion {
        Some(Ok(CoordinatorCommandResult::Committed(_))) => SagaStepCommandOutcome::Committed,
        Some(Err(error))
            if error.kind() == riffdb_commit::CommandExecutionErrorKind::SagaStepSuperseded =>
        {
            SagaStepCommandOutcome::Superseded
        }
        _ => SagaStepCommandOutcome::Other,
    }
}

#[allow(clippy::too_many_arguments)]
async fn advance_saga_step(
    service: &RiffDbServiceInner,
    control: &RequestControl,
    bundle: &ValidatedContractBundle,
    saga_plan: &SagaPlanV1,
    saga_input_record: &CanonicalRecord,
    current: &StoredSagaInstanceV2,
    invocation: &PendingStepInvocationV1,
    outcome: StepExecutionOutcome,
    now: Timestamp,
) -> ServiceResult<Option<StoredSagaInstanceV2>> {
    let port = saga_port(service)?;
    let next_revision = current
        .revision()
        .checked_next()
        .ok_or_else(PublicError::storage_unavailable)?;

    let updated = match outcome {
        // A superseded executor writes nothing (`ADR-0378`).
        StepExecutionOutcome::Superseded => return Ok(None),
        StepExecutionOutcome::Committed {
            outcome_id,
            outcome_record,
            commit_pin,
        } => {
            let outcome_payload_bytes = encode_canonical_record(&outcome_record).map_err(|_| {
                service.internal_failure(
                    ServiceOperationV1::ExecuteCommand,
                    InternalDefect::ProofMismatch,
                )
            })?;
            let step_index = invocation.step_index();
            let step_plan = saga_plan
                .steps()
                .get(usize::from(step_index))
                .ok_or_else(|| {
                    service.internal_failure(
                        ServiceOperationV1::ExecuteCommand,
                        InternalDefect::ProofMismatch,
                    )
                })?;

            match invocation.direction() {
                SagaStepDirectionV1::Forward => {
                    let forward_cmd = bundle
                        .bundle()
                        .commands()
                        .iter()
                        .find(|cmd| cmd.command_id() == invocation.command_id())
                        .ok_or_else(|| {
                            service.internal_failure(
                                ServiceOperationV1::ExecuteCommand,
                                InternalDefect::ProofMismatch,
                            )
                        })?;
                    let _outcome_schema = forward_cmd
                        .outcomes()
                        .iter()
                        .find(|o| o.id() == outcome_id)
                        .ok_or_else(|| {
                            service.internal_failure(
                                ServiceOperationV1::ExecuteCommand,
                                InternalDefect::ProofMismatch,
                            )
                        })?;
                    let branch = step_plan.branch(outcome_id).ok_or_else(|| {
                        service.internal_failure(
                            ServiceOperationV1::ExecuteCommand,
                            InternalDefect::ProofMismatch,
                        )
                    })?;
                    let effect_disposition = match branch.effect_class() {
                        SagaOutcomeEffectClassV1::Effectful => {
                            SagaStepEffectDispositionV1::Effectful
                        }
                        SagaOutcomeEffectClassV1::NoEffect => SagaStepEffectDispositionV1::NoEffect,
                    };
                    let mut ledger = current.step_ledger().to_vec();
                    let ledger_entry = CommittedSagaStepRecordV1::new(
                        step_index,
                        SagaStepDirectionV1::Forward,
                        outcome_id,
                        effect_disposition,
                        outcome_payload_bytes,
                    )
                    .map_err(|_| {
                        service.internal_failure(
                            ServiceOperationV1::ExecuteCommand,
                            InternalDefect::ProofMismatch,
                        )
                    })?;
                    ledger.push(pinned_ledger_entry(current, ledger_entry, commit_pin));

                    if current.cancel_requested() {
                        let (next_status, next_step, next_lease) = if let Some(comp_idx) =
                            find_next_uncompensated_effectful_step(&ledger)
                        {
                            (
                                SagaLifecycleStatusV1::Compensating,
                                comp_idx,
                                current.lease().copied(),
                            )
                        } else {
                            (SagaLifecycleStatusV1::AbortedClean, step_index, None)
                        };
                        {
                            let mut parts = current.to_parts();
                            parts.revision = next_revision;
                            parts.lifecycle_status = next_status;
                            parts.current_step_index = next_step;
                            parts.cancel_requested = true;
                            parts.retry_count = 0;
                            parts.next_wakeup_at = now;
                            parts.lease = next_lease;
                            parts.pending_invocation = None;
                            parts.step_ledger = ledger;
                            parts.diagnostic_reason = None;
                            parts.updated_at = now;
                            successor(parts)
                        }
                    } else {
                        match branch.transition() {
                            SagaBranchTransitionV1::Next(next_step_index) => {
                                let next_step_plan = saga_plan
                                    .steps()
                                    .get(usize::from(*next_step_index))
                                    .ok_or_else(|| {
                                        service.internal_failure(
                                            ServiceOperationV1::ExecuteCommand,
                                            InternalDefect::ProofMismatch,
                                        )
                                    })?;
                                let next_pending = build_pending_step_invocation(
                                    service,
                                    bundle,
                                    saga_plan,
                                    current,
                                    saga_input_record,
                                    &ledger,
                                    *next_step_index,
                                    SagaStepDirectionV1::Forward,
                                    next_step_plan.forward_command(),
                                )?;
                                {
                                    let mut parts = current.to_parts();
                                    parts.revision = next_revision;
                                    parts.lifecycle_status = SagaLifecycleStatusV1::RunningForward;
                                    parts.current_step_index = *next_step_index;
                                    parts.cancel_requested = false;
                                    parts.retry_count = 0;
                                    parts.next_wakeup_at = now;
                                    parts.pending_invocation = Some(next_pending);
                                    parts.step_ledger = ledger;
                                    parts.terminal_outcome = None;
                                    parts.diagnostic_reason = None;
                                    parts.updated_at = now;
                                    successor(parts)
                                }
                            }
                            SagaBranchTransitionV1::Complete(terminal_plan) => {
                                let terminal = build_terminal_outcome_record(
                                    service,
                                    bundle,
                                    saga_plan,
                                    saga_input_record,
                                    &ledger,
                                    terminal_plan,
                                )?;
                                {
                                    let mut parts = current.to_parts();
                                    parts.revision = next_revision;
                                    parts.lifecycle_status = SagaLifecycleStatusV1::Completed;
                                    parts.current_step_index = step_index;
                                    parts.cancel_requested = false;
                                    parts.retry_count = 0;
                                    parts.next_wakeup_at = now;
                                    parts.lease = None;
                                    parts.pending_invocation = None;
                                    parts.step_ledger = ledger;
                                    parts.terminal_outcome = Some(terminal);
                                    parts.diagnostic_reason = None;
                                    parts.updated_at = now;
                                    successor(parts)
                                }
                            }
                            SagaBranchTransitionV1::Compensate(terminal_plan) => {
                                let terminal = build_terminal_outcome_record(
                                    service,
                                    bundle,
                                    saga_plan,
                                    saga_input_record,
                                    &ledger,
                                    terminal_plan,
                                )?;
                                let (next_status, next_step, next_lease, next_pending) =
                                    if let Some(comp_idx) =
                                        find_next_uncompensated_effectful_step(&ledger)
                                    {
                                        let comp_pending = if let Some(comp_call) = saga_plan
                                            .steps()
                                            .get(usize::from(comp_idx))
                                            .and_then(|s| s.compensation())
                                        {
                                            Some(build_pending_step_invocation(
                                                service,
                                                bundle,
                                                saga_plan,
                                                current,
                                                saga_input_record,
                                                &ledger,
                                                comp_idx,
                                                SagaStepDirectionV1::Compensate,
                                                comp_call,
                                            )?)
                                        } else {
                                            None
                                        };
                                        (
                                            SagaLifecycleStatusV1::Compensating,
                                            comp_idx,
                                            current.lease().copied(),
                                            comp_pending,
                                        )
                                    } else {
                                        (
                                            SagaLifecycleStatusV1::AbortedClean,
                                            step_index,
                                            None,
                                            None,
                                        )
                                    };
                                {
                                    let mut parts = current.to_parts();
                                    parts.revision = next_revision;
                                    parts.lifecycle_status = next_status;
                                    parts.current_step_index = next_step;
                                    parts.retry_count = 0;
                                    parts.next_wakeup_at = now;
                                    parts.lease = next_lease;
                                    parts.pending_invocation = next_pending;
                                    parts.step_ledger = ledger;
                                    parts.terminal_outcome = Some(terminal);
                                    parts.diagnostic_reason = None;
                                    parts.updated_at = now;
                                    successor(parts)
                                }
                            }
                            SagaBranchTransitionV1::AbortClean(terminal_plan) => {
                                let terminal = build_terminal_outcome_record(
                                    service,
                                    bundle,
                                    saga_plan,
                                    saga_input_record,
                                    &ledger,
                                    terminal_plan,
                                )?;
                                {
                                    let mut parts = current.to_parts();
                                    parts.revision = next_revision;
                                    parts.lifecycle_status = SagaLifecycleStatusV1::AbortedClean;
                                    parts.current_step_index = step_index;
                                    parts.retry_count = 0;
                                    parts.next_wakeup_at = now;
                                    parts.lease = None;
                                    parts.pending_invocation = None;
                                    parts.step_ledger = ledger;
                                    parts.terminal_outcome = Some(terminal);
                                    parts.diagnostic_reason = None;
                                    parts.updated_at = now;
                                    successor(parts)
                                }
                            }
                            SagaBranchTransitionV1::AbortUncompensated(terminal_plan) => {
                                let terminal = build_terminal_outcome_record(
                                    service,
                                    bundle,
                                    saga_plan,
                                    saga_input_record,
                                    &ledger,
                                    terminal_plan,
                                )?;
                                {
                                    let mut parts = current.to_parts();
                                    parts.revision = next_revision;
                                    parts.lifecycle_status =
                                        SagaLifecycleStatusV1::AbortedUncompensated;
                                    parts.current_step_index = step_index;
                                    parts.retry_count = 0;
                                    parts.next_wakeup_at = now;
                                    parts.lease = None;
                                    parts.pending_invocation = None;
                                    parts.step_ledger = ledger;
                                    parts.terminal_outcome = Some(terminal);
                                    parts.diagnostic_reason = None;
                                    parts.updated_at = now;
                                    successor(parts)
                                }
                            }
                        }
                    }
                }
                SagaStepDirectionV1::Compensate => {
                    let comp_cmd = bundle
                        .bundle()
                        .commands()
                        .iter()
                        .find(|cmd| cmd.command_id() == invocation.command_id())
                        .ok_or_else(|| {
                            service.internal_failure(
                                ServiceOperationV1::ExecuteCommand,
                                InternalDefect::ProofMismatch,
                            )
                        })?;
                    let outcome_schema = comp_cmd
                        .outcomes()
                        .iter()
                        .find(|o| o.id() == outcome_id)
                        .ok_or_else(|| {
                            service.internal_failure(
                                ServiceOperationV1::ExecuteCommand,
                                InternalDefect::ProofMismatch,
                            )
                        })?;
                    let mut ledger = current.step_ledger().to_vec();
                    let ledger_entry = CommittedSagaStepRecordV1::new(
                        step_index,
                        SagaStepDirectionV1::Compensate,
                        outcome_id,
                        SagaStepEffectDispositionV1::Effectful,
                        outcome_payload_bytes,
                    )
                    .map_err(|_| {
                        service.internal_failure(
                            ServiceOperationV1::ExecuteCommand,
                            InternalDefect::ProofMismatch,
                        )
                    })?;
                    ledger.push(pinned_ledger_entry(current, ledger_entry, commit_pin));

                    if outcome_id == comp_cmd.success_outcome() {
                        let (next_status, next_step, next_lease, next_pending) =
                            if let Some(next_comp_idx) =
                                find_next_uncompensated_effectful_step(&ledger)
                            {
                                let comp_pending = if let Some(comp_call) = saga_plan
                                    .steps()
                                    .get(usize::from(next_comp_idx))
                                    .and_then(|s| s.compensation())
                                {
                                    Some(build_pending_step_invocation(
                                        service,
                                        bundle,
                                        saga_plan,
                                        current,
                                        saga_input_record,
                                        &ledger,
                                        next_comp_idx,
                                        SagaStepDirectionV1::Compensate,
                                        comp_call,
                                    )?)
                                } else {
                                    None
                                };
                                (
                                    SagaLifecycleStatusV1::Compensating,
                                    next_comp_idx,
                                    current.lease().copied(),
                                    comp_pending,
                                )
                            } else {
                                (SagaLifecycleStatusV1::Compensated, step_index, None, None)
                            };
                        {
                            let mut parts = current.to_parts();
                            parts.revision = next_revision;
                            parts.lifecycle_status = next_status;
                            parts.current_step_index = next_step;
                            parts.retry_count = 0;
                            parts.next_wakeup_at = now;
                            parts.lease = next_lease;
                            parts.pending_invocation = next_pending;
                            parts.step_ledger = ledger;
                            parts.diagnostic_reason = None;
                            parts.updated_at = now;
                            successor(parts)
                        }
                    } else {
                        let reason = if current.row_format() == SagaRowFormatV1::V2 {
                            format!(
                                "compensation of step {} cannot proceed: {}: outcome {}",
                                step_index,
                                SagaCompensationStuckReasonV1::OutcomeNotSuccess.as_str(),
                                outcome_schema.name()
                            )
                        } else {
                            format!(
                                "compensating command for step {} returned non-success outcome {}",
                                step_index,
                                outcome_schema.name()
                            )
                        };
                        {
                            let mut parts = current.to_parts();
                            parts.revision = next_revision;
                            park_compensation(
                                &mut parts,
                                SagaCompensationStuckReasonV1::OutcomeNotSuccess,
                            );
                            parts.current_step_index = step_index;
                            parts.retry_count = 0;
                            parts.next_wakeup_at = now;
                            parts.lease = None;
                            parts.pending_invocation = None;
                            parts.step_ledger = ledger;
                            parts.diagnostic_reason = Some(reason);
                            parts.updated_at = now;
                            successor(parts)
                        }
                    }
                }
            }
        }
        // Nothing committed: the same invocation stays pending, so a resume
        // re-drives the same, still vacant identity (`ADR-0381` decision 8).
        StepExecutionOutcome::DeniedUnderPin(reason) => {
            let mut parts = current.to_parts();
            parts.revision = next_revision;
            park_compensation(&mut parts, SagaCompensationStuckReasonV1::DeniedUnderPin);
            parts.retry_count = 0;
            parts.next_wakeup_at = now;
            parts.lease = None;
            parts.pending_invocation = Some(invocation.clone());
            parts.diagnostic_reason = Some(format!(
                "compensation of step {} cannot proceed: {}: {reason}",
                invocation.step_index(),
                SagaCompensationStuckReasonV1::DeniedUnderPin.as_str()
            ));
            parts.updated_at = now;
            successor(parts)
        }
        StepExecutionOutcome::BlockedAuthority(reason) => {
            let mut parts = current.to_parts();
            parts.revision = next_revision;
            parts.lifecycle_status = SagaLifecycleStatusV1::BlockedAuthority;
            parts.next_wakeup_at = now;
            parts.lease = None;
            parts.pending_invocation = Some(invocation.clone());
            parts.diagnostic_reason = Some(reason);
            parts.updated_at = now;
            successor(parts)
        }
        StepExecutionOutcome::ExecutionFailed(code) => match invocation.direction() {
            SagaStepDirectionV1::Forward => {
                let reason = format!(
                    "forward step {} execution failed: {code:?}",
                    invocation.step_index(),
                );
                let (next_status, next_step, next_lease) =
                    if let Some(comp_idx) = current.next_uncompensated_effectful_step_index() {
                        (
                            SagaLifecycleStatusV1::Compensating,
                            comp_idx,
                            current.lease().copied(),
                        )
                    } else {
                        (
                            SagaLifecycleStatusV1::AbortedClean,
                            invocation.step_index(),
                            None,
                        )
                    };
                {
                    let mut parts = current.to_parts();
                    parts.revision = next_revision;
                    parts.lifecycle_status = next_status;
                    parts.current_step_index = next_step;
                    parts.retry_count = 0;
                    parts.next_wakeup_at = now;
                    parts.lease = next_lease;
                    parts.pending_invocation = None;
                    parts.diagnostic_reason = Some(reason);
                    parts.updated_at = now;
                    successor(parts)
                }
            }
            SagaStepDirectionV1::Compensate => {
                let reason = if current.row_format() == SagaRowFormatV1::V2 {
                    format!(
                        "compensation of step {} cannot proceed: {}: execution failed: {code:?}",
                        invocation.step_index(),
                        SagaCompensationStuckReasonV1::OutcomeNotSuccess.as_str(),
                    )
                } else {
                    format!(
                        "compensation step {} execution failed: {code:?}",
                        invocation.step_index(),
                    )
                };
                {
                    let mut parts = current.to_parts();
                    parts.revision = next_revision;
                    park_compensation(&mut parts, SagaCompensationStuckReasonV1::OutcomeNotSuccess);
                    parts.current_step_index = invocation.step_index();
                    parts.retry_count = 0;
                    parts.next_wakeup_at = now;
                    parts.lease = None;
                    parts.pending_invocation = None;
                    parts.diagnostic_reason = Some(reason);
                    parts.updated_at = now;
                    successor(parts)
                }
            }
        },
        StepExecutionOutcome::RetryableTransient(reason) => {
            let next_retry = current
                .retry_count()
                .saturating_add(1)
                .min(riffdb_types::MAX_SAGA_RETRY_COUNT_V1);
            let backoff_secs = 1_i64 << u32::from(next_retry.min(6));
            let wakeup = Timestamp::new(
                now.seconds().saturating_add(backoff_secs),
                now.nanoseconds(),
            )
            .unwrap_or(now);
            {
                let mut parts = current.to_parts();
                parts.revision = next_revision;
                parts.lifecycle_status = SagaLifecycleStatusV1::BlockedRetryable;
                parts.retry_count = next_retry;
                parts.next_wakeup_at = wakeup;
                parts.lease = None;
                parts.pending_invocation = Some(invocation.clone());
                parts.diagnostic_reason = Some(reason);
                parts.updated_at = now;
                successor(parts)
            }
        }
    }
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;

    match wait_with_control(
        control,
        service.providers.deadline_scheduler.as_ref(),
        port.compare_and_swap_saga(
            SagaCompareExpectedV1::fenced(current.revision(), current.fencing_token()),
            updated,
            control,
        ),
    )
    .await
    .map_err(map_wait_error)?
    .map_err(|error| map_saga_port_error(service, error))?
    {
        SagaCasOutcomeV1::Applied(applied) => Ok(Some(*applied)),
        SagaCasOutcomeV1::Conflict(_) => Ok(None),
    }
}

fn find_next_uncompensated_effectful_step(ledger: &[CommittedSagaStepRecordV1]) -> Option<u16> {
    for entry in ledger.iter().rev() {
        if entry.direction() == SagaStepDirectionV1::Forward
            && entry.effect_disposition() == SagaStepEffectDispositionV1::Effectful
        {
            let step_idx = entry.step_index();
            let already_compensated = ledger.iter().any(|other| {
                other.direction() == SagaStepDirectionV1::Compensate
                    && other.step_index() == step_idx
            });
            if !already_compensated {
                return Some(step_idx);
            }
        }
    }
    None
}

fn build_terminal_outcome_record(
    service: &RiffDbServiceInner,
    bundle: &ValidatedContractBundle,
    saga_plan: &SagaPlanV1,
    saga_input_record: &CanonicalRecord,
    ledger: &[CommittedSagaStepRecordV1],
    terminal_plan: &SagaTerminalOutcomePlanV1,
) -> ServiceResult<SagaTerminalOutcomeRecordV1> {
    let mut ordered = Vec::with_capacity(terminal_plan.fields().len());
    for (idx, field_plan) in terminal_plan.fields().iter().enumerate() {
        let field_id = u32::try_from(idx + 1)
            .ok()
            .and_then(FieldId::new)
            .ok_or_else(|| {
                service.internal_failure(
                    ServiceOperationV1::ExecuteCommand,
                    InternalDefect::ProofMismatch,
                )
            })?;
        let value = evaluate_saga_expression(
            service,
            bundle,
            saga_plan,
            saga_input_record,
            ledger,
            field_plan.value(),
        )?;
        ordered.push((field_id, value));
    }
    let record = CanonicalRecord::new(ordered).map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;
    let payload_bytes = encode_canonical_record(&record).map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;
    SagaTerminalOutcomeRecordV1::new(
        OutcomeId::first(),
        terminal_plan.outcome_name(),
        payload_bytes,
    )
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum SagaCommandDispatchOp {
    Start(String),
    Get(Option<String>),
    Await(Option<String>),
    Cancel(Option<String>),
    Resume(Option<String>),
}

/// Dispatches a saga lifecycle operation (`start`, `get`, `await`, `cancel`, `resume`)
/// submitted through `ExecuteCommand` across gRPC, MCP `riffdb_run_command`, CLI,
/// `DriverHost`, and generated SDKs (`ADR-0334`).
pub(crate) async fn try_execute_saga_command(
    service: &Arc<RiffDbServiceInner>,
    context: &RequestContext,
    request: &ExecuteCommandRequest,
) -> ServiceResult<Option<ExecuteCommandResult>> {
    let command_str = request.command().as_str();
    // `ADR-0409` decision 2: a saga operation names the compiled saga and
    // carries `__saga_op`. The `__saga_<op>__` form is accepted only with an
    // empty suffix, for the operator CLI's by-identity path; a named suffix,
    // and a start without a saga name, are invalid input.
    let explicit_op = if command_str.starts_with("__saga_start__") {
        return Err(invalid_saga_request(ValidationCode::InvalidValue).into());
    } else if let Some(rest) = command_str.strip_prefix("__saga_get__") {
        by_identity_saga_operation(rest, SagaCommandDispatchOp::Get(None))?
    } else if let Some(rest) = command_str.strip_prefix("__saga_await__") {
        by_identity_saga_operation(rest, SagaCommandDispatchOp::Await(None))?
    } else if let Some(rest) = command_str.strip_prefix("__saga_cancel__") {
        by_identity_saga_operation(rest, SagaCommandDispatchOp::Cancel(None))?
    } else if let Some(rest) = command_str.strip_prefix("__saga_resume__") {
        by_identity_saga_operation(rest, SagaCommandDispatchOp::Resume(None))?
    } else {
        None
    };

    let active = match wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        service
            .providers
            .catalog
            .prepare_active_catalog(context.control()),
    )
    .await
    .map_err(map_wait_error)?
    {
        Ok(Some(active)) => active,
        Ok(None) => {
            if explicit_op.is_some() {
                return Err(PublicError::authorization_denied().into());
            }
            return Ok(None);
        }
        Err(_) => {
            if explicit_op.is_some() {
                return Err(PublicError::storage_unavailable().into());
            }
            return Ok(None);
        }
    };

    // `ADR-0409` Amendment 1 decision 1: only `start` binds a contract
    // version. get, await, cancel, and resume act on an instance that is
    // already pinned, carry no expected version, and get no serving-window
    // check; an expected version sent with one is not consulted.
    let requested_version = request
        .expected_contract_version()
        .unwrap_or_else(|| active.pointer().contract_version());
    let candidate_bundle = active
        .serving_window_bundle(requested_version)
        .or_else(|| active.lineage_bundle(requested_version))
        .unwrap_or_else(|| active.bundle());

    let has_explicit_prefix = explicit_op.is_some();
    let submitted_saga_op = extract_submitted_string_field(request.input(), "__saga_op")?;
    let has_explicit_saga_op_field = submitted_saga_op.is_some();
    let op = if let Some(op) = explicit_op {
        op
    } else {
        // Start and ordinary commands resolve against their own version. Only
        // a by-identity operation, which carries no version, may name a saga
        // that only an older serving-window version still compiles.
        let by_identity = matches!(
            submitted_saga_op.as_deref(),
            Some("get" | "await" | "cancel" | "resume")
        );
        let names_saga = candidate_bundle
            .bundle()
            .schema()
            .saga_plan(command_str)
            .is_some()
            || (by_identity && serving_window_saga_plan(&active, command_str).is_some());
        if !names_saga {
            return Ok(None);
        }
        match submitted_saga_op.as_deref().unwrap_or("start") {
            "start" => SagaCommandDispatchOp::Start(command_str.to_owned()),
            "get" => SagaCommandDispatchOp::Get(Some(command_str.to_owned())),
            "await" => SagaCommandDispatchOp::Await(Some(command_str.to_owned())),
            "cancel" => SagaCommandDispatchOp::Cancel(Some(command_str.to_owned())),
            "resume" => SagaCommandDispatchOp::Resume(Some(command_str.to_owned())),
            _ => return Err(invalid_saga_request(ValidationCode::InvalidValue).into()),
        }
    };

    let (by_identity_op, saga_name) = match op {
        SagaCommandDispatchOp::Start(saga_name) => {
            let Some(target_bundle) = active.serving_window_bundle(requested_version) else {
                return Err(
                    PublicError::contract_mismatch(active.pointer().contract_version()).into(),
                );
            };
            let Some(saga_plan) = target_bundle.bundle().schema().saga_plan(&saga_name) else {
                return Err(invalid_saga_request(ValidationCode::InvalidValue).into());
            };
            let saga_id = match extract_submitted_saga_id(request.input(), Some(saga_plan))? {
                Some(id) => id,
                None => SagaId::from_bytes(context.request_id().into_bytes())
                    .map_err(|_| invalid_saga_request(ValidationCode::InvalidValue))?,
            };
            let default_await = context.ingress().is_hosted_http()
                || (!has_explicit_prefix && !has_explicit_saga_op_field);
            let await_window = extract_submitted_await_window(request.input(), default_await)?;
            let cleaned_input =
                sanitize_saga_start_submitted_record(request.input(), saga_plan, saga_id)?;
            let source_name = SourceName::new(saga_name.clone())
                .map_err(|_| invalid_saga_request(ValidationCode::InvalidValue))?;
            let mut start_req = StartSagaRequest::new(
                saga_id,
                active.pointer().lineage().clone(),
                source_name,
                cleaned_input,
            );
            if let Some(window) = await_window {
                start_req = start_req
                    .with_await_window(window)
                    .map_err(|_| invalid_saga_request(ValidationCode::OutOfRange))?;
            }
            let result = start_saga_with_version_impl(
                Arc::clone(service),
                context,
                start_req,
                Some(requested_version),
            )
            .await?;
            let disposition = match result.disposition() {
                StartSagaDisposition::Admitted => "admitted",
                StartSagaDisposition::Replayed => "replayed",
            };
            let cmd_result = build_saga_command_result(
                service,
                target_bundle,
                Some(saga_plan),
                result.instance().saga_id(),
                &saga_name,
                disposition,
                Some(result.instance()),
            )?;
            return Ok(Some(cmd_result));
        }
        SagaCommandDispatchOp::Get(saga_name) => (SagaByIdentityOp::Get, saga_name),
        SagaCommandDispatchOp::Await(saga_name) => (SagaByIdentityOp::Await, saga_name),
        SagaCommandDispatchOp::Cancel(saga_name) => (SagaByIdentityOp::Cancel, saga_name),
        SagaCommandDispatchOp::Resume(saga_name) => (SagaByIdentityOp::Resume, saga_name),
    };
    execute_saga_by_identity(
        service,
        context,
        request,
        &active,
        by_identity_op,
        saga_name.as_deref(),
    )
    .await
    .map(Some)
}

#[derive(Clone, Copy)]
enum SagaByIdentityOp {
    Get,
    Await,
    Cancel,
    Resume,
}

/// The newest serving-window plan compiled under `saga_name`, if any.
fn serving_window_saga_plan<'a>(
    active: &'a riffdb_catalog::ActiveCatalogSnapshot,
    saga_name: &str,
) -> Option<&'a SagaPlanV1> {
    active
        .serving_window_bundles()
        .iter()
        .rev()
        .find_map(|bundle| bundle.bundle().schema().saga_plan(saga_name))
}

/// Runs get, await, cancel, or resume on one saga instance and answers with
/// the instance's own identity: the contract version and saga plan hash it
/// was started under, never the active bundle's (`ADR-0409` Amendment 1).
async fn execute_saga_by_identity(
    service: &Arc<RiffDbServiceInner>,
    context: &RequestContext,
    request: &ExecuteCommandRequest,
    active: &riffdb_catalog::ActiveCatalogSnapshot,
    op: SagaByIdentityOp,
    saga_name: Option<&str>,
) -> ServiceResult<ExecuteCommandResult> {
    let saga_plan_hint = saga_name.and_then(|name| serving_window_saga_plan(active, name));
    let Some(saga_id) = extract_submitted_saga_id(request.input(), saga_plan_hint)? else {
        return Err(invalid_saga_request(ValidationCode::MissingRequiredValue).into());
    };
    let mut scope = ByIdentityScope::new(saga_name);
    let result = match op {
        SagaByIdentityOp::Get => {
            get_saga_impl(
                Arc::clone(service),
                context,
                GetSagaRequest::new(saga_id),
                Some(&mut scope),
            )
            .await?
        }
        SagaByIdentityOp::Await => {
            let max_wait = extract_submitted_await_window(request.input(), true)?
                .unwrap_or_else(|| Duration::from_secs(5));
            let await_req = AwaitSagaRequest::new(saga_id, max_wait)
                .map_err(|_| invalid_saga_request(ValidationCode::OutOfRange))?;
            await_saga_impl(Arc::clone(service), context, await_req, Some(&mut scope)).await?
        }
        SagaByIdentityOp::Cancel => {
            cancel_saga_impl(
                Arc::clone(service),
                context,
                CancelSagaRequest::new(saga_id),
                Some(&mut scope),
            )
            .await?
        }
        SagaByIdentityOp::Resume => {
            resume_saga_impl(
                Arc::clone(service),
                context,
                ResumeSagaRequest::new(saga_id),
                Some(&mut scope),
            )
            .await?
        }
    };
    let GetSagaResult::Found(view) = &result else {
        return build_saga_command_result(
            service,
            active.bundle(),
            saga_plan_hint,
            saga_id,
            saga_name.unwrap_or("unknown"),
            "not_found",
            None,
        );
    };
    let view = view.as_ref();
    // The instance's pinned bundle, loaded once while authorizing the caller.
    let Some(bundle) = scope.pinned_bundle.as_ref() else {
        return Err(service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::LowerIntegrity,
        ));
    };
    let saga_plan = bundle
        .bundle()
        .schema()
        .saga_plan(view.saga_name())
        .filter(|plan| plan.plan_hash() == view.saga_plan_hash());
    build_saga_command_result(
        service,
        bundle,
        saga_plan,
        saga_id,
        view.saga_name(),
        "observed",
        Some(view),
    )
}

/// Accepts the by-identity `__saga_<op>__` form only with an empty suffix
/// (`ADR-0409` decision 2).
fn by_identity_saga_operation(
    suffix: &str,
    operation: SagaCommandDispatchOp,
) -> ServiceResult<Option<SagaCommandDispatchOp>> {
    if suffix.is_empty() {
        Ok(Some(operation))
    } else {
        Err(invalid_saga_request(ValidationCode::InvalidValue).into())
    }
}

fn submitted_field_matches(
    field: &SubmittedField,
    target_name: &str,
    target_id: Option<FieldId>,
) -> bool {
    if let Some(name) = field.identity().name()
        && name.as_str() == target_name
    {
        return true;
    }
    if let (Some(actual_id), Some(expected_id)) = (field.identity().field_id(), target_id)
        && actual_id == expected_id
    {
        return true;
    }
    false
}

fn extract_submitted_string_field(
    submitted: &SubmittedRecord,
    target_name: &str,
) -> ServiceResult<Option<String>> {
    for field in submitted.fields() {
        if submitted_field_matches(field, target_name, None) {
            return match field.value() {
                SubmittedValue::String(s) => Ok(Some(s.as_str().to_owned())),
                SubmittedValue::Null => Ok(None),
                _ => Err(invalid_saga_request(ValidationCode::InvalidValue).into()),
            };
        }
    }
    Ok(None)
}

fn extract_submitted_await_window(
    submitted: &SubmittedRecord,
    default_for_mcp: bool,
) -> ServiceResult<Option<Duration>> {
    for field in submitted.fields() {
        // `ADR-0409` decision 2: `__await_millis` is the one wait hint;
        // `await_millis` is ordinary saga input.
        if submitted_field_matches(field, "__await_millis", None) {
            let millis = match field.value() {
                SubmittedValue::U64(v) => *v,
                SubmittedValue::I64(v) if *v >= 0 => *v as u64,
                SubmittedValue::Null => return Ok(None),
                _ => return Err(invalid_saga_request(ValidationCode::InvalidValue).into()),
            };
            let duration = Duration::from_millis(millis);
            if duration > crate::MAX_SAGA_AWAIT_WINDOW {
                return Err(invalid_saga_request(ValidationCode::OutOfRange).into());
            }
            return Ok(Some(duration));
        }
    }
    if default_for_mcp {
        Ok(Some(Duration::from_secs(5)))
    } else {
        Ok(None)
    }
}

fn extract_submitted_saga_id(
    submitted: &SubmittedRecord,
    saga_plan: Option<&SagaPlanV1>,
) -> ServiceResult<Option<SagaId>> {
    let saga_id_field_id = saga_plan.map(SagaPlanV1::saga_id_field);
    for field in submitted.fields() {
        if submitted_field_matches(field, "saga_id", saga_id_field_id) {
            return match field.value() {
                SubmittedValue::Uuid(bytes) => SagaId::from_bytes(*bytes)
                    .map(Some)
                    .map_err(|_| invalid_saga_request(ValidationCode::InvalidValue).into()),
                SubmittedValue::String(text) => parse_uuid_bytes(text.as_str())
                    .and_then(|bytes| SagaId::from_bytes(bytes).ok())
                    .map(Some)
                    .ok_or_else(|| invalid_saga_request(ValidationCode::InvalidValue).into()),
                SubmittedValue::Null => Ok(None),
                _ => Err(invalid_saga_request(ValidationCode::InvalidValue).into()),
            };
        }
    }
    Ok(None)
}

fn sanitize_saga_start_submitted_record(
    submitted: &SubmittedRecord,
    saga_plan: &SagaPlanV1,
    saga_id: SagaId,
) -> ServiceResult<SubmittedRecord> {
    let saga_id_field_id = saga_plan.saga_id_field();
    let mut cleaned = Vec::with_capacity(submitted.fields().len());
    let mut saw_saga_id = false;
    for field in submitted.fields() {
        // Only the two hints are stripped; every other field, `await_millis`
        // included, is saga input and normalized against the saga's inputs.
        if submitted_field_matches(field, "__saga_op", None)
            || submitted_field_matches(field, "__await_millis", None)
        {
            continue;
        }
        if submitted_field_matches(field, "saga_id", Some(saga_id_field_id)) {
            saw_saga_id = true;
            cleaned.push(SubmittedField::new(
                SubmittedFieldIdentity::Id(saga_id_field_id),
                SubmittedValue::Uuid(saga_id.into_bytes()),
            ));
            continue;
        }
        cleaned.push(field.clone());
    }
    if !saw_saga_id {
        cleaned.push(SubmittedField::new(
            SubmittedFieldIdentity::Id(saga_id_field_id),
            SubmittedValue::Uuid(saga_id.into_bytes()),
        ));
    }
    SubmittedRecord::new_command_input(cleaned)
        .map_err(|_| invalid_saga_request(ValidationCode::TooLong).into())
}

fn parse_uuid_bytes(text: &str) -> Option<[u8; 16]> {
    let trimmed = text.trim();
    if trimmed.len() != 36 && trimmed.len() != 32 {
        return None;
    }
    let mut out = [0_u8; 16];
    let mut hex_index = 0_usize;
    let mut high_nibble: Option<u8> = None;
    for (idx, byte) in trimmed.bytes().enumerate() {
        if trimmed.len() == 36 && matches!(idx, 8 | 13 | 18 | 23) {
            if byte != b'-' {
                return None;
            }
            continue;
        } else if byte == b'-' {
            return None;
        }
        let nibble = match byte {
            b'0'..=b'9' => byte - b'0',
            b'a'..=b'f' => byte - b'a' + 10,
            b'A'..=b'F' => byte - b'A' + 10,
            _ => return None,
        };
        if let Some(hi) = high_nibble.take() {
            if hex_index >= 16 {
                return None;
            }
            out[hex_index] = (hi << 4) | nibble;
            hex_index += 1;
        } else {
            high_nibble = Some(nibble);
        }
    }
    (hex_index == 16 && high_nibble.is_none()).then_some(out)
}

fn lower_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    out
}

fn format_uuid_bytes(bytes: &[u8; 16]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(36);
    for (idx, byte) in bytes.iter().enumerate() {
        if matches!(idx, 4 | 6 | 8 | 10) {
            out.push('-');
        }
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    out
}

fn canonical_value_to_json(value: &CanonicalValue) -> serde_json::Value {
    match value {
        CanonicalValue::Null => serde_json::Value::Null,
        CanonicalValue::Bool(v) => serde_json::Value::Bool(*v),
        CanonicalValue::I64(v) => serde_json::json!(*v),
        CanonicalValue::U64(v) => serde_json::json!(*v),
        CanonicalValue::Decimal(v) => serde_json::Value::String(format!("{v:?}")),
        CanonicalValue::Money(v) => serde_json::Value::String(format!("{v:?}")),
        CanonicalValue::String(v) => serde_json::Value::String(v.as_str().to_owned()),
        CanonicalValue::Bytes(v) => serde_json::json!(v.as_bytes()),
        CanonicalValue::Timestamp(v) => serde_json::json!({
            "seconds": v.seconds(),
            "nanoseconds": v.nanoseconds(),
        }),
        CanonicalValue::Date(v) => serde_json::json!(v.days_since_unix_epoch()),
        CanonicalValue::Uuid(v) => serde_json::Value::String(format_uuid_bytes(v)),
        CanonicalValue::Enum { variant_id, .. } => serde_json::json!(variant_id.get()),
        CanonicalValue::List(items) => {
            serde_json::Value::Array(items.values().iter().map(canonical_value_to_json).collect())
        }
        CanonicalValue::Record(record) => {
            let mut map = serde_json::Map::new();
            for (field_id, field_val) in record.fields() {
                map.insert(
                    field_id.get().to_string(),
                    canonical_value_to_json(field_val),
                );
            }
            serde_json::Value::Object(map)
        }
        CanonicalValue::Vector(vec) => serde_json::json!(vec.components()),
    }
}

fn build_saga_command_result(
    service: &RiffDbServiceInner,
    bundle: &ValidatedContractBundle,
    saga_plan: Option<&SagaPlanV1>,
    saga_id: SagaId,
    fallback_saga_name: &str,
    disposition: &str,
    instance: Option<&SagaInstanceView>,
) -> ServiceResult<ExecuteCommandResult> {
    let command_id = CommandId::new(1_000_000).unwrap_or_else(CommandId::first);
    let outcome_id = OutcomeId::first();
    let plan_hash = instance
        .map(SagaInstanceView::saga_plan_hash)
        .or_else(|| saga_plan.map(SagaPlanV1::plan_hash))
        .unwrap_or_else(|| riffdb_types::PlanHash::from_bytes([0_u8; 32]));

    let saga_id_str = format_uuid_bytes(&saga_id.into_bytes());
    let saga_name_str = instance
        .map(SagaInstanceView::saga_name)
        .or_else(|| saga_plan.map(SagaPlanV1::name))
        .unwrap_or(fallback_saga_name);
    let execution_role_str = instance
        .map(SagaInstanceView::execution_role)
        .or_else(|| saga_plan.map(SagaPlanV1::execution_role))
        .unwrap_or("unknown");
    let status_str = instance.map_or("not_found", |view| view.lifecycle_status().as_str());
    let revision_val = instance.map_or(0_u64, |view| view.revision().get());
    let fencing_val = instance.map_or(0_u64, |view| view.fencing_token().get());
    let current_step_val = instance.map_or(0_u64, |view| u64::from(view.current_step_index()));
    let cancel_requested_val = instance.is_some_and(SagaInstanceView::cancel_requested);
    let retry_count_val = instance.map_or(0_u64, |view| u64::from(view.retry_count()));
    let step_count_val = instance.map_or(0_u64, |view| view.step_ledger().len() as u64);
    // `ADR-0409` Amendment 1 decision 3: the identity the instance was started
    // under, carried as data so every transport reports it.
    let contract_version_val = instance.map_or_else(
        || bundle.contract_version().get(),
        |view| view.contract_version().get(),
    );
    let plan_hash_hex = lower_hex(plan_hash.as_bytes());

    let step_ledger_json = if let Some(view) = instance {
        let entries = view
            .step_ledger()
            .iter()
            .map(|entry| {
                let step_plan = saga_plan.and_then(|plan| plan.step(entry.step_index()));
                let step_name = step_plan.map_or("unknown", |s| s.name());
                let command_id_opt = step_plan.and_then(|s| match entry.direction() {
                    SagaStepDirectionV1::Forward => Some(s.forward_command().command_id()),
                    SagaStepDirectionV1::Compensate => {
                        s.compensation().map(SagaCommandCallPlanV1::command_id)
                    }
                });
                let command_schema = command_id_opt.and_then(|cid| bundle.bundle().command(cid));
                let command_name = command_schema.map_or("unknown", |c| c.name());
                let outcome_name = command_schema
                    .and_then(|c| c.outcomes().iter().find(|o| o.id() == entry.outcome_id()))
                    .map_or("unknown", |o| o.name());
                let step_key_uuid = derive_saga_step_idempotency_uuid(
                    view.saga_id(),
                    entry.step_index(),
                    entry.direction(),
                );
                let step_key_str = format_uuid_bytes(&step_key_uuid);
                let effect_str = match entry.effect_disposition() {
                    SagaStepEffectDispositionV1::Effectful => "effectful",
                    SagaStepEffectDispositionV1::NoEffect => "no_op",
                };
                serde_json::json!({
                    "step_index": entry.step_index(),
                    "step_name": step_name,
                    "direction": entry.direction().as_str(),
                    "command_name": command_name,
                    "outcome_id": entry.outcome_id().get(),
                    "outcome_name": outcome_name,
                    "effect_disposition": effect_str,
                    "step_idempotency_key": step_key_str,
                })
            })
            .collect::<Vec<_>>();
        serde_json::to_string(&entries).unwrap_or_else(|_| "[]".to_owned())
    } else {
        "[]".to_owned()
    };

    let decoded_terminal_record = instance
        .and_then(SagaInstanceView::terminal_outcome)
        .and_then(|term| match decode_canonical_value(term.payload_bytes()) {
            Ok(CanonicalValue::Record(rec)) => Some(rec),
            _ => None,
        });

    let terminal_outcome_json = if let Some(ref rec) = decoded_terminal_record {
        let terminal_plan = instance
            .and_then(SagaInstanceView::terminal_outcome)
            .and_then(|term| {
                saga_plan?
                    .steps()
                    .iter()
                    .flat_map(riffdb_contract_ir::SagaStepPlanV1::branches)
                    .find_map(|branch| match branch.transition() {
                        SagaBranchTransitionV1::Complete(tp)
                        | SagaBranchTransitionV1::Compensate(tp)
                        | SagaBranchTransitionV1::AbortClean(tp)
                        | SagaBranchTransitionV1::AbortUncompensated(tp)
                            if tp.outcome_name() == term.outcome_name() =>
                        {
                            Some(tp)
                        }
                        _ => None,
                    })
            });
        let mut map = serde_json::Map::new();
        for (field_id, val) in rec.fields() {
            let key = terminal_plan
                .and_then(|tp| tp.fields().get(usize::try_from(field_id.get() - 1).ok()?))
                .map_or_else(
                    || field_id.get().to_string(),
                    |field_plan| field_plan.name().to_owned(),
                );
            map.insert(key, canonical_value_to_json(val));
        }
        serde_json::Value::Object(map).to_string()
    } else {
        "{}".to_owned()
    };

    let make_field_id = |id: u32| {
        FieldId::new(id).ok_or_else(|| {
            service.internal_failure(
                ServiceOperationV1::ExecuteCommand,
                InternalDefect::ProofMismatch,
            )
        })
    };
    let make_str_type = |bound: usize| {
        ValueType::string(bound).map_err(|_| {
            service.internal_failure(
                ServiceOperationV1::ExecuteCommand,
                InternalDefect::ProofMismatch,
            )
        })
    };
    let make_opt_str_type = |bound: usize| {
        let inner = make_str_type(bound)?;
        ValueType::optional(inner).map_err(|_| {
            service.internal_failure(
                ServiceOperationV1::ExecuteCommand,
                InternalDefect::ProofMismatch,
            )
        })
    };
    let make_str_val = |s: &str| {
        CanonicalString::new(s)
            .map(CanonicalValue::String)
            .map_err(|_| {
                service.internal_failure(
                    ServiceOperationV1::ExecuteCommand,
                    InternalDefect::ProofMismatch,
                )
            })
    };

    let field_schemas = vec![
        FieldSchema::new(make_field_id(1)?, "saga_id", make_str_type(64)?),
        FieldSchema::new(make_field_id(2)?, "saga_name", make_str_type(128)?),
        FieldSchema::new(make_field_id(3)?, "execution_role", make_str_type(128)?),
        FieldSchema::new(make_field_id(4)?, "status", make_str_type(64)?),
        FieldSchema::new(make_field_id(5)?, "disposition", make_str_type(32)?),
        FieldSchema::new(make_field_id(6)?, "revision", ValueType::u64()),
        FieldSchema::new(make_field_id(7)?, "fencing_token", ValueType::u64()),
        FieldSchema::new(make_field_id(8)?, "current_step_index", ValueType::u64()),
        FieldSchema::new(make_field_id(9)?, "cancel_requested", ValueType::bool()),
        FieldSchema::new(make_field_id(10)?, "retry_count", ValueType::u64()),
        FieldSchema::new(make_field_id(11)?, "step_count", ValueType::u64()),
        FieldSchema::new(
            make_field_id(12)?,
            "terminal_outcome_name",
            make_opt_str_type(128)?,
        ),
        FieldSchema::new(
            make_field_id(13)?,
            "diagnostic_reason",
            make_opt_str_type(1024)?,
        ),
        FieldSchema::new(
            make_field_id(14)?,
            "step_ledger_json",
            make_str_type(65536)?,
        ),
        FieldSchema::new(
            make_field_id(15)?,
            "terminal_outcome_json",
            make_str_type(65536)?,
        ),
        FieldSchema::new(make_field_id(16)?, "contract_version", ValueType::u64()),
        FieldSchema::new(make_field_id(17)?, "plan_hash", make_str_type(64)?),
    ]
    .into_iter()
    .collect::<Result<Vec<_>, _>>()
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;

    let terminal_outcome_name_val = match instance.and_then(SagaInstanceView::terminal_outcome) {
        Some(term) => make_str_val(term.outcome_name())?,
        None => CanonicalValue::Null,
    };
    let diagnostic_reason_val = match instance.and_then(SagaInstanceView::diagnostic_reason) {
        Some(reason) => make_str_val(reason)?,
        None => CanonicalValue::Null,
    };

    let field_values = vec![
        (make_field_id(1)?, make_str_val(&saga_id_str)?),
        (make_field_id(2)?, make_str_val(saga_name_str)?),
        (make_field_id(3)?, make_str_val(execution_role_str)?),
        (make_field_id(4)?, make_str_val(status_str)?),
        (make_field_id(5)?, make_str_val(disposition)?),
        (make_field_id(6)?, CanonicalValue::U64(revision_val)),
        (make_field_id(7)?, CanonicalValue::U64(fencing_val)),
        (make_field_id(8)?, CanonicalValue::U64(current_step_val)),
        (
            make_field_id(9)?,
            CanonicalValue::Bool(cancel_requested_val),
        ),
        (make_field_id(10)?, CanonicalValue::U64(retry_count_val)),
        (make_field_id(11)?, CanonicalValue::U64(step_count_val)),
        (make_field_id(12)?, terminal_outcome_name_val),
        (make_field_id(13)?, diagnostic_reason_val),
        (make_field_id(14)?, make_str_val(&step_ledger_json)?),
        (make_field_id(15)?, make_str_val(&terminal_outcome_json)?),
        (
            make_field_id(16)?,
            CanonicalValue::U64(contract_version_val),
        ),
        (make_field_id(17)?, make_str_val(&plan_hash_hex)?),
    ];

    let payload_schema = RecordSchema::new(
        RecordTypeRef::CommandOutcome {
            command_id,
            outcome_id,
        },
        field_schemas,
    )
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;
    let outcome_schema = OutcomeSchema::new(command_id, outcome_id, "SagaStatus", payload_schema)
        .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;
    let record = CanonicalRecord::new(field_values).map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;
    let declared_outcome = DeclaredOutcomeView::from_checked_schema(
        OutcomePlanBinding::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            command_id,
            plan_hash,
            ExecutionClass::ReadOnly,
        ),
        bundle.bundle().schema(),
        &outcome_schema,
        record,
    )
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;
    let read_only = ReadOnlyCommandResult::new(declared_outcome).map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;
    let result = ExecuteCommandResult::ReadOnlyExecuted(read_only);
    ensure_response_budget(&result)?;
    Ok(result)
}
