#![expect(
    clippy::expect_used,
    reason = "the bounded mutation loop begins exactly once before it can consume the retained invocation"
)]

//! Checked command execution and uncertainty-recovery orchestration.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use riffdb_auth::AuthenticatedPrincipal;
use riffdb_catalog::{
    CatalogError, CatalogErrorKind, ResolvedExecutablePlan, ValidatedContractBundle,
};
use riffdb_commit::{
    CommandExecutionAdmissionError, CommandExecutionCapacityPermit, CommandExecutionErrorKind,
    CommandExecutionPreparation, CommandExecutionResult as CoordinatorCommandResult,
    CommandIdempotencyConfirmationError, CommandIdempotencyInspectionErrorKind,
    CommandIdempotencyInspectionRequest, CommandIdempotencyPlanSelection, CommittedOutcome,
    CommittedOutcomeDisposition, CoordinatorDurability, PostEvaluationAuthorizationError,
    PostEvaluationCommandAuthorizer, ReadOnlyExecutionPreparation, ReadOnlyExecutionResult,
    queued_preparation_units,
};
use riffdb_contract_ir::{
    CommandPlan, ExecutionClass, ExpressionKind, Instruction, McpCommandToolNameV2, RecordSchema,
    RecordTypeRef, SchemaIr, ValueType, ValueTypeTag,
};
use riffdb_errors::{
    MAX_VALIDATION_ISSUES, MAX_VALIDATION_PATH_SEGMENTS, PublicError, PublicErrorKind,
    ValidationCode, ValidationIssue, ValidationIssues, ValidationPath, ValidationPathSegment,
};
use riffdb_invariant::{EvaluationError, derive_input_command_facts};
use riffdb_policy::{
    AgentSessionAdmissionPolicy, AuthorizedApplicationReimportV1, AuthorizedCommandExecution,
    AuthorizedOperation, CommandExecutionClass, Decision, OperationRequest, OperationTenantScope,
    OutputClassification, PartitionConstraint, UntrustedInvocationClaims,
};
use riffdb_types::{
    CanonicalCodecError, CanonicalList, CanonicalRecord, CanonicalValue, CommandId, Decimal,
    DecimalSpec, FieldId, GeneratedArtifactHash, IdempotencyKey, MAX_DECIMAL_PRECISION, Money,
    OutcomeId, ScopedPartitionV1, ServiceAuditLinkV1, ServiceAuditPhaseV1, ServiceAuditTargetsV1,
    ServiceOperationV1, TenantScope, encode_canonical_command_input, encode_canonical_value,
    hash_generated_artifact,
};

use crate::orchestration::{AuditFailureCause, AuditScope, BegunInvocation};
use crate::wait::{
    AdmissionWaitError, ControlledWaitError, wait_for_admission_capacity, wait_with_control,
};
use crate::{
    AuthoritativeOutcomeRequest, AuthoritativeOutcomeSnapshot, AuthoritativeReadError,
    AuthoritativeReadinessFailure, CapacityRejectionStage, CatalogExecutablePlanRequest,
    CommandApplication, CommandDurability, CurrentPolicyPort, DeclaredOutcomeView,
    ExecuteCommandRequest, ExecuteCommandResult, InternalDefect, JournaledCommandResult,
    JournaledCompletion, OutcomeLocatorDigestEvidence, OutcomePlanBinding, OutcomeResourceLocator,
    PendingTerminalResponse, PortAdmissionError, PortDriverStopped, ReadOnlyCommandResult,
    RecoveredJournaledCommandResult, RequestContext, RequestControl, ResolveCommandOutcomeRequest,
    ResolveCommandOutcomeResult, ResolveCommandOutcomeSelectorRef, RiffDbService,
    RiffDbServiceInner, ServiceAuditTargetMap, ServiceFailure, ServiceFuture, ServiceResult,
    ServiceTelemetryEvent, SubmittedFieldIdentity, SubmittedRecord, SubmittedValue,
    WriteServiceStage, ensure_response_budget,
};

/// Absolute closed admission wait across queue-depth and retained-byte stages
/// (ADR-0071: at most one group-commit turn at depth). Both stages share one
/// deadline computed at the first wait; a queue wait that consumes the budget
/// leaves retained-byte acquisition with no additional wait window.
///
/// Fairness note: Tokio's mpsc semaphore grants released permits to parked
/// FIFO waiters before the free pool, so `try_reserve` does not barge ahead of
/// an already-parked `reserve_capacity` waiter. Rejections under sustained depth
/// therefore still favor callers that have not yet entered the wait.
const COMMAND_ADMISSION_MAX_WAIT: Duration = Duration::from_millis(150);
/// Below this remaining client deadline, reject immediately rather than wait.
const COMMAND_ADMISSION_MIN_REMAINING: Duration = Duration::from_millis(25);

/// Executes one exact compiler-owned reimport record through ordinary commit semantics.
///
/// The surrounding page operation owns service audit. This helper owns only
/// idempotency inspection, deterministic evaluation, transaction-current row
/// policy, and the authoritative command commit.
pub(crate) async fn execute_reimport_record(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    resolved: ResolvedExecutablePlan,
    normalized: CanonicalRecord,
    authorization: Box<AuthorizedApplicationReimportV1>,
    server_key: IdempotencyKey,
) -> ServiceResult<(bool, GeneratedArtifactHash)> {
    if !resolved.plan().is_reimport() || resolved.plan().idempotency_input().is_some() {
        return Err(service.internal_failure(
            ServiceOperationV1::ApplyApplicationReimportPage,
            InternalDefect::ProofMismatch,
        ));
    }
    let facts = derive_input_command_facts(resolved.plan(), normalized.clone()).map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ApplyApplicationReimportPage,
            InternalDefect::ProofMismatch,
        )
    })?;
    let inspection_request = CommandIdempotencyInspectionRequest::new(
        service.identity.database_id(),
        service.identity.environment().clone(),
        authorization.obligations().effective_tenant_scope().clone(),
        authorization.principal_id().clone(),
        resolved.reference().contract_lineage().clone(),
        resolved.reference().command_id(),
        server_key,
    )
    .with_caller_lineage_id(context.principal().lineage_id());
    let inspection = wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        service
            .executors
            .writer()?
            .idempotency
            .inspect(inspection_request),
    )
    .await
    .map_err(map_controlled_wait)?
    .map_err(|error| map_idempotency_inspection(service, error.kind()))?;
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
    let prepared_idempotency = inspection
        .confirm_server_derived_selected_plan(&normalized, resolved.reference().clone())
        .map_err(|error| match error {
            CommandIdempotencyConfirmationError::IdempotencyKeyMismatch
            | CommandIdempotencyConfirmationError::SelectedPlanMismatch => {
                ServiceFailure::from(PublicError::idempotency_key_reuse())
            }
            _ => service.internal_failure(
                ServiceOperationV1::ApplyApplicationReimportPage,
                InternalDefect::ProofMismatch,
            ),
        })?;
    let permit =
        admit_command_capacity(service, context.control(), context.ingress(), &normalized).await?;
    let control = context.control().command_control().map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ApplyApplicationReimportPage,
            InternalDefect::ProofMismatch,
        )
    })?;
    let command_authorization = authorization
        .into_command_execution(
            resolved.reference().contract_version(),
            resolved.reference().command_id(),
            facts.partition_key().clone(),
        )
        .map_err(|_| {
            service.internal_failure(
                ServiceOperationV1::ApplyApplicationReimportPage,
                InternalDefect::ProofMismatch,
            )
        })?;
    let preparation = CommandExecutionPreparation::new_reimport(
        service.identity.database_id(),
        service.identity.environment(),
        resolved.clone(),
        normalized,
        prepared_idempotency,
        facts,
        command_authorization,
        context.request_id(),
        context.ingress(),
        control,
    )
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ApplyApplicationReimportPage,
            InternalDefect::ProofMismatch,
        )
    })?;
    let receipt = permit
        .submit(preparation)
        .map_err(|error| map_command_admission(service, error))?;
    let result = receipt.completion().await.map_err(|error| {
        map_command_execution(service, ExecutionClass::IdempotentMutation, error.kind()).0
    })?;
    if matches!(result, CoordinatorCommandResult::KeyHeldByAnotherCapability) {
        return Err(PublicError::idempotency_key_reuse_with_diagnostic(
            riffdb_errors::IdempotencyDiagnosticCode::KeyHeldByAnotherCapability,
        )
        .into());
    }
    let CoordinatorCommandResult::Committed(outcome) = result else {
        return Err(
            PublicError::validation(ValidationIssues::one(ValidationIssue::new(
                ValidationCode::InvalidValue,
                ValidationPath::root(),
            )))
            .into(),
        );
    };
    let declared_outcome = outcome.stored_outcome().declared_outcome();
    if declared_outcome.outcome_id() != resolved.plan().success_outcome() {
        return Err(
            PublicError::validation(ValidationIssues::one(ValidationIssue::new(
                ValidationCode::InvalidValue,
                ValidationPath::root(),
            )))
            .into(),
        );
    }
    let mut outcome_preimage = Vec::with_capacity(4 + declared_outcome.value_encoded_len());
    outcome_preimage.extend_from_slice(&declared_outcome.outcome_id().get().to_be_bytes());
    outcome_preimage.extend_from_slice(declared_outcome.value_encoded());
    Ok((
        outcome.disposition() == CommittedOutcomeDisposition::Replay,
        hash_generated_artifact(&outcome_preimage),
    ))
}

/// Returns whether `failure` is the typed capacity rejection (queue or bytes).
fn is_capacity_overload(failure: &ServiceFailure) -> bool {
    matches!(
        failure.public_error().map(PublicError::kind),
        Some(PublicErrorKind::Overloaded | PublicErrorKind::StorageCapacityExhausted)
    )
}

impl CommandApplication for RiffDbService {
    fn execute_command(
        &self,
        context: RequestContext,
        request: ExecuteCommandRequest,
    ) -> ServiceFuture<'_, ExecuteCommandResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::ExecuteCommand,
            ingress,
            async move {
                if let Some(result) =
                    crate::saga_operations::try_execute_saga_command(&service, &context, &request)
                        .await?
                {
                    return Ok(result);
                }
                execute_command(
                    service.as_ref(),
                    &context,
                    &request,
                    CommandInvocationMode::Ordinary,
                )
                .await
            },
        )
    }

    fn resolve_command_outcome(
        &self,
        context: RequestContext,
        request: ResolveCommandOutcomeRequest,
    ) -> ServiceFuture<'_, ResolveCommandOutcomeResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::ResolveCommandOutcome,
            ingress,
            async move { resolve_command_outcome(service.as_ref(), context, request, None).await },
        )
    }

    fn recover_command_outcome(
        &self,
        context: RequestContext,
        request: ExecuteCommandRequest,
    ) -> ServiceFuture<'_, ResolveCommandOutcomeResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::RecoverCommandOutcome,
            ingress,
            async move { recover_command_outcome(service.as_ref(), context, request).await },
        )
    }
}

struct ActiveCommand {
    snapshot: riffdb_catalog::ActiveCatalogSnapshot,
    resolved: ResolvedExecutablePlan,
    catalog_request: CatalogExecutablePlanRequest,
}

pub(crate) struct ServicePostEvaluationCommandAuthorizer {
    pub(crate) policy: Arc<dyn CurrentPolicyPort>,
    pub(crate) principal: AuthenticatedPrincipal,
    pub(crate) request: OperationRequest,
    pub(crate) claims: UntrustedInvocationClaims,
    pub(crate) agent_session_policy: AgentSessionAdmissionPolicy,
}

impl PostEvaluationCommandAuthorizer for ServicePostEvaluationCommandAuthorizer {
    fn authorize(&self) -> Result<AuthorizedCommandExecution, PostEvaluationAuthorizationError> {
        match self.policy.authorize(&self.principal, self.request.clone()) {
            Ok(Decision::Allow(authorization)) => authorization
                .into_command_execution(self.claims.clone(), self.agent_session_policy)
                .map_err(|_| PostEvaluationAuthorizationError::Integrity),
            Ok(Decision::Deny(_)) => Err(PostEvaluationAuthorizationError::Denied),
            Ok(Decision::PrepareCapabilityMutation(_)) => {
                Err(PostEvaluationAuthorizationError::Integrity)
            }
            Err(_) => Err(PostEvaluationAuthorizationError::Unavailable),
        }
    }
}

pub(crate) struct SagaStepPostEvaluationCommandAuthorizer {
    pub(crate) policy: Arc<dyn CurrentPolicyPort>,
    pub(crate) authority: riffdb_auth::SagaStepAuthority,
    pub(crate) request: OperationRequest,
    pub(crate) claims: UntrustedInvocationClaims,
    pub(crate) agent_session_policy: AgentSessionAdmissionPolicy,
}

impl PostEvaluationCommandAuthorizer for SagaStepPostEvaluationCommandAuthorizer {
    fn authorize(&self) -> Result<AuthorizedCommandExecution, PostEvaluationAuthorizationError> {
        match self
            .policy
            .authorize_saga_step(&self.authority, self.request.clone())
        {
            Ok(Decision::Allow(authorization)) => authorization
                .into_command_execution(self.claims.clone(), self.agent_session_policy)
                .map_err(|_| PostEvaluationAuthorizationError::Integrity),
            Ok(Decision::Deny(_)) => Err(PostEvaluationAuthorizationError::Denied),
            Ok(Decision::PrepareCapabilityMutation(_)) => {
                Err(PostEvaluationAuthorizationError::Integrity)
            }
            Err(_) => Err(PostEvaluationAuthorizationError::Unavailable),
        }
    }
}

/// The post-evaluation twin of `ADR-0381` decision 4: a compensating step
/// repeats the pinned-capability decision against transaction-current state,
/// in place of the live-capability check forward steps use. The policy
/// derives the declared compensation again from `pinned_bundle` and the
/// transaction-current row.
pub(crate) struct SagaCompensationPostEvaluationCommandAuthorizer {
    pub(crate) policy: Arc<dyn CurrentPolicyPort>,
    pub(crate) authority: riffdb_auth::SagaCompensationAuthority,
    pub(crate) pinned_bundle: riffdb_catalog::ValidatedContractBundle,
    pub(crate) request: OperationRequest,
    pub(crate) claims: UntrustedInvocationClaims,
    pub(crate) agent_session_policy: AgentSessionAdmissionPolicy,
}

impl PostEvaluationCommandAuthorizer for SagaCompensationPostEvaluationCommandAuthorizer {
    fn authorize(&self) -> Result<AuthorizedCommandExecution, PostEvaluationAuthorizationError> {
        match self.policy.authorize_saga_compensation(
            &self.authority,
            self.pinned_bundle.bundle(),
            self.request.clone(),
        ) {
            Ok(Decision::Allow(authorization)) => authorization
                .into_command_execution(self.claims.clone(), self.agent_session_policy)
                .map_err(|_| PostEvaluationAuthorizationError::Integrity),
            Ok(Decision::Deny(_)) => Err(PostEvaluationAuthorizationError::Denied),
            Ok(Decision::PrepareCapabilityMutation(_)) => {
                Err(PostEvaluationAuthorizationError::Integrity)
            }
            Err(_) => Err(PostEvaluationAuthorizationError::Unavailable),
        }
    }
}

struct CheckedOutcomeCatalog {
    plan: OutcomePlanBinding,
    command_id: CommandId,
    bundle: ValidatedContractBundle,
    active_bundle: ValidatedContractBundle,
    tool_name: Option<McpCommandToolNameV2>,
}

impl CheckedOutcomeCatalog {
    fn from_resolved(resolved: &ResolvedExecutablePlan) -> Self {
        let reference = resolved.reference();
        Self {
            plan: OutcomePlanBinding::new(
                reference.contract_lineage().clone(),
                reference.contract_version(),
                reference.command_id(),
                reference.command_plan_hash(),
                resolved.plan().execution_class(),
            ),
            command_id: reference.command_id(),
            bundle: resolved.bundle().clone(),
            active_bundle: resolved.active_bundle().clone(),
            tool_name: resolved
                .bundle()
                .bundle()
                .mcp_command_names()
                .get(reference.command_id())
                .map(|entry| entry.tool_name().clone()),
        }
    }
}

pub(crate) struct TrustedCommandCausation {
    pub(crate) causing_event_id: riffdb_types::EventId,
    pub(crate) root_request_id: riffdb_types::RequestId,
    pub(crate) policy: Option<std::sync::Arc<riffdb_policy::PolicyScopedView>>,
    pub(crate) partition: riffdb_types::PartitionKeyHash,
    pub(crate) observed_at: riffdb_types::Timestamp,
    pub(crate) trigger_bundle: riffdb_catalog::ValidatedContractBundle,
}

pub(crate) enum CommandInvocationMode {
    Ordinary,
    Contextual {
        causation: TrustedCommandCausation,
        admit_new: bool,
    },
}

impl CommandInvocationMode {
    const fn admits_new(&self) -> bool {
        matches!(
            self,
            Self::Ordinary
                | Self::Contextual {
                    admit_new: true,
                    ..
                }
        )
    }
}

pub(crate) async fn execute_command(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    request: &ExecuteCommandRequest,
    mode: CommandInvocationMode,
) -> ServiceResult<ExecuteCommandResult> {
    let service_started = Instant::now();
    let census_started = crate::command_census::stage_start();
    let prepare_started = crate::command_census::stage_start();
    let active = prepare_active_command(service, context, request).await?;
    riffdb_observability::record_current_request_command(
        active.resolved.plan().command_id(),
        active.catalog_request.version(),
        active.resolved.plan().plan_hash(),
    );
    crate::command_census::charge(crate::command_census::SVC_PREPARE_ACTIVE, prepare_started);
    let targets = ServiceAuditTargetMap::execute_command(
        active.catalog_request.lineage().clone(),
        active.catalog_request.version(),
        active.resolved.plan().command_id(),
    )
    .map_err(|_| {
        service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        )
    })?;

    #[cfg(feature = "test-fixtures")]
    let (fixture_is_mutation, fixture_is_delete) = {
        let _ =
            riffdb_policy::leak_fixture::take_hidden_row_denied(context.principal().principal_id());
        (
            active.resolved.plan().execution_class() == ExecutionClass::IdempotentMutation,
            active.resolved.plan().name().starts_with("Delete"),
        )
    };

    let result = match active.resolved.plan().execution_class() {
        ExecutionClass::ReadOnly => {
            if matches!(mode, CommandInvocationMode::Ordinary) {
                execute_read_only(service, context, request, active, targets).await
            } else {
                Err(crate::consumer_operations::invalid_consumer_request())
            }
        }
        ExecutionClass::IdempotentMutation => {
            let outcome = execute_mutation(
                service,
                context,
                request,
                active,
                targets,
                mode,
                service_started,
            )
            .await;
            crate::command_census::finish_command(census_started);
            outcome
        }
    };

    #[cfg(feature = "test-fixtures")]
    if fixture_is_mutation
        && riffdb_policy::leak_fixture::take_hidden_row_denied(context.principal().principal_id())
    {
        if fixture_is_delete
            && riffdb_policy::leak_fixture::is_armed(
                context.principal().principal_id(),
                riffdb_policy::leak_fixture::LeakClassFixtureV1::DeleteDenied,
            )
        {
            return Err(PublicError::authorization_denied().into());
        }
        if riffdb_policy::leak_fixture::is_armed(
            context.principal().principal_id(),
            riffdb_policy::leak_fixture::LeakClassFixtureV1::WriteSetBound,
        ) {
            return Err(PublicError::command_execution_failed(
                riffdb_types::ExecutionFailureCode::ResourceLimit,
            )
            .into());
        }
    }

    result
}

async fn prepare_active_command(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    request: &ExecuteCommandRequest,
) -> ServiceResult<ActiveCommand> {
    let snapshot = wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        service
            .providers
            .catalog
            .prepare_active_catalog(context.control()),
    )
    .await
    .map_err(map_controlled_wait)?
    .map_err(|error| map_catalog_error(service, ServiceOperationV1::ExecuteCommand, error))?
    .ok_or_else(|| invalid_root(ValidationCode::InvalidValue))?;

    let pointer = snapshot.pointer();
    let requested_version = request
        .expected_contract_version()
        .unwrap_or_else(|| pointer.contract_version());
    let Some(target_bundle) = snapshot.serving_window_bundle(requested_version) else {
        return Err(PublicError::contract_mismatch(pointer.contract_version()).into());
    };

    let plan = target_bundle
        .bundle()
        .commands()
        .iter()
        .find(|plan| !plan.is_reimport() && plan.name() == request.command().as_str())
        .cloned()
        .ok_or_else(|| invalid_root(ValidationCode::InvalidValue))?;
    let catalog_request = CatalogExecutablePlanRequest::new(
        target_bundle.lineage().clone(),
        target_bundle.contract_version(),
        target_bundle.bundle_hash(),
        plan.command_id(),
        plan.plan_hash(),
    );
    let resolved = snapshot
        .resolve_serving_command(
            target_bundle.contract_version(),
            plan.command_id(),
            plan.plan_hash(),
        )
        .map_err(|error| map_catalog_error(service, ServiceOperationV1::ExecuteCommand, error))?;
    Ok(ActiveCommand {
        snapshot,
        resolved,
        catalog_request,
    })
}

async fn execute_read_only(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    request: &ExecuteCommandRequest,
    active: ActiveCommand,
    targets: ServiceAuditTargetsV1,
) -> ServiceResult<ExecuteCommandResult> {
    let initial = active.resolved;
    let normalized = normalize_command_input(
        initial.plan(),
        initial.bundle().bundle().schema(),
        initial.plan(),
        request.input(),
    )
    .map_err(|error| input_error(service, ServiceOperationV1::ExecuteCommand, error))?;
    let facts = derive_input_command_facts(initial.plan(), normalized.clone())
        .map_err(|error| evaluation_error(service, ServiceOperationV1::ExecuteCommand, error))?;
    observe_command_targets(&facts);
    // Capacity admission precedes audit start, re-authorization, and preparation.
    // Rejecting before begin_invocation avoids a durable Started with no terminal
    // when the scarce channel cannot host a Failed append (ADR-0071 / I4).
    let permit =
        match admit_command_capacity(service, context.control(), context.ingress(), &normalized)
            .await
        {
            Ok(permit) => permit,
            Err(failure) => return Err(failure),
        };
    let operation = command_operation(&initial, CommandExecutionClass::ReadOnly, &facts);
    let begun = service
        .begin_invocation(context, operation, targets, AuditScope::StandardRead)
        .await?;

    let expected_plan = active.catalog_request.clone();
    let resolved = initial;
    let operation = command_operation(&resolved, CommandExecutionClass::ReadOnly, &facts);
    let return_operation = operation.clone();
    let outcome_catalog = CheckedOutcomeCatalog::from_resolved(&resolved);
    let control = match context.control().command_control() {
        Ok(control) => control,
        Err(_) => {
            let failure = service.internal_failure(
                ServiceOperationV1::ExecuteCommand,
                InternalDefect::ProofMismatch,
            );
            return Err(
                finish_failure(service, context, &begun, failure, TerminalKind::Ordinary).await,
            );
        }
    };
    let authorization = begun
        .reauthorize_request(service, context, operation)
        .await?;
    let authorization = match authorization.into_command_execution(
        context.claims().clone(),
        service.identity.agent_session_policy(),
    ) {
        Ok(authorization) => authorization,
        Err(_) => {
            let failure = service.internal_failure(
                ServiceOperationV1::ExecuteCommand,
                InternalDefect::ProofMismatch,
            );
            return Err(
                finish_failure(service, context, &begun, failure, TerminalKind::Ordinary).await,
            );
        }
    };
    let preparation = match ReadOnlyExecutionPreparation::new(
        service.identity.database_id(),
        service.identity.environment(),
        resolved,
        normalized,
        facts,
        authorization,
        context.request_id(),
        context.ingress(),
        control,
    ) {
        Ok(preparation) => preparation,
        Err(_) => {
            let failure = service.internal_failure(
                ServiceOperationV1::ExecuteCommand,
                InternalDefect::ProofMismatch,
            );
            return Err(
                finish_failure(service, context, &begun, failure, TerminalKind::Ordinary).await,
            );
        }
    };
    let receipt = match permit.submit_read_only(preparation) {
        Ok(receipt) => receipt,
        Err(error) => {
            let failure = map_command_admission(service, error);
            return Err(
                finish_failure(service, context, &begun, failure, TerminalKind::Ordinary).await,
            );
        }
    };
    match receipt.completion().await {
        Ok(ReadOnlyExecutionResult::Executed(executed)) => {
            let return_authorization = begun
                .reauthorize_request(service, context, return_operation)
                .await?;
            if return_authorization
                .into_command_execution(
                    context.claims().clone(),
                    service.identity.agent_session_policy(),
                )
                .is_err()
            {
                let failure = service.internal_failure(
                    ServiceOperationV1::ExecuteCommand,
                    InternalDefect::ProofMismatch,
                );
                return Err(finish_failure(
                    service,
                    context,
                    &begun,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
            let (plan, outcome) = executed.into_parts();
            if plan.contract_lineage() != expected_plan.lineage()
                || plan.contract_version() != expected_plan.version()
                || plan.contract_bundle_hash() != expected_plan.bundle_hash()
                || plan.command_id() != expected_plan.command_id()
                || plan.command_plan_hash() != expected_plan.plan_hash()
            {
                let failure = service.internal_failure(
                    ServiceOperationV1::ExecuteCommand,
                    InternalDefect::ProofMismatch,
                );
                return Err(finish_failure(
                    service,
                    context,
                    &begun,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
            let outcome = match declared_outcome_view(
                service,
                ServiceOperationV1::ExecuteCommand,
                &outcome_catalog,
                outcome.outcome_id(),
                outcome.value().clone(),
            ) {
                Ok(outcome) => outcome,
                Err(failure) => {
                    return Err(finish_failure(
                        service,
                        context,
                        &begun,
                        failure,
                        TerminalKind::Ordinary,
                    )
                    .await);
                }
            };
            let result = match ReadOnlyCommandResult::new(outcome) {
                Ok(result) => result,
                Err(_) => {
                    let failure = service.internal_failure(
                        ServiceOperationV1::ExecuteCommand,
                        InternalDefect::ProofMismatch,
                    );
                    return Err(finish_failure(
                        service,
                        context,
                        &begun,
                        failure,
                        TerminalKind::Ordinary,
                    )
                    .await);
                }
            };
            riffdb_observability::record_current_readonly_outcome(result.outcome().outcome_id());
            let result = ExecuteCommandResult::ReadOnlyExecuted(result);
            if let Err(failure) = ensure_response_budget(&result) {
                return Err(finish_failure(
                    service,
                    context,
                    &begun,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
            finish_success(service, context, &begun, ServiceAuditLinkV1::None, false).await?;
            Ok(result)
        }
        Ok(ReadOnlyExecutionResult::ExecutionFailed(code)) => {
            let failure = PublicError::command_execution_failed(code).into();
            Err(finish_failure(service, context, &begun, failure, TerminalKind::Ordinary).await)
        }
        Err(error) => {
            let (failure, terminal) =
                map_command_execution(service, ExecutionClass::ReadOnly, error.kind());
            Err(finish_failure(service, context, &begun, failure, terminal).await)
        }
    }
}

async fn execute_mutation(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    request: &ExecuteCommandRequest,
    active: ActiveCommand,
    targets: ServiceAuditTargetsV1,
    mode: CommandInvocationMode,
    service_started: Instant,
) -> ServiceResult<ExecuteCommandResult> {
    service.classify_intrinsic_prestart(
        context,
        ServiceOperationV1::ExecuteCommand,
        targets.clone(),
    )?;
    let caller_key = match extract_submitted_idempotency_key(
        active.resolved.plan(),
        active.resolved.bundle().bundle().schema(),
        request.input(),
    ) {
        Ok(caller_key) => caller_key,
        Err(error) => {
            let failure = input_error(service, ServiceOperationV1::ExecuteCommand, error);
            return Err(terminate_mutation(
                service,
                context,
                None,
                &targets,
                failure,
                TerminalKind::Ordinary,
            )
            .await);
        }
    };

    let mut begun: Option<BegunInvocation> = None;
    for _ in 0..crate::MAX_COMMAND_PREPARATION_ATTEMPTS {
        let inspection_request = CommandIdempotencyInspectionRequest::new(
            service.identity.database_id(),
            service.identity.environment().clone(),
            OperationTenantScope::grammar_v1_global()
                .tenant_scope()
                .clone(),
            context.principal().principal_id().clone(),
            active.catalog_request.lineage().clone(),
            active.catalog_request.command_id(),
            caller_key.clone(),
        )
        .with_caller_lineage_id(context.principal().lineage_id());
        let snapshot_started = crate::command_census::stage_start();
        let inspection = match wait_with_control(
            context.control(),
            service.providers.deadline_scheduler.as_ref(),
            service
                .executors
                .writer()?
                .idempotency
                .inspect(inspection_request),
        )
        .await
        {
            Ok(Ok(inspection)) => {
                crate::command_census::charge(
                    crate::command_census::SVC_SNAPSHOT_WAIT,
                    snapshot_started,
                );
                inspection
            }
            Ok(Err(error)) => {
                let failure = map_idempotency_inspection(service, error.kind());
                return Err(terminate_mutation(
                    service,
                    context,
                    begun.as_ref(),
                    &targets,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
            Err(error) => {
                let failure = map_controlled_wait(error);
                return Err(terminate_mutation(
                    service,
                    context,
                    begun.as_ref(),
                    &targets,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
        };

        let selected_request = match inspection.plan_selection() {
            CommandIdempotencyPlanSelection::Absent
            | CommandIdempotencyPlanSelection::HeldByAnotherCapability => {
                active.catalog_request.clone()
            }
            CommandIdempotencyPlanSelection::Historical(reference) => {
                CatalogExecutablePlanRequest::new(
                    reference.contract_lineage().clone(),
                    reference.contract_version(),
                    reference.contract_bundle_hash(),
                    reference.command_id(),
                    reference.command_plan_hash(),
                )
            }
        };
        let selected = match inspection.plan_selection() {
            CommandIdempotencyPlanSelection::Absent
            | CommandIdempotencyPlanSelection::HeldByAnotherCapability => active.resolved.clone(),
            CommandIdempotencyPlanSelection::Historical(_) => match load_plan(
                service,
                context,
                ServiceOperationV1::ExecuteCommand,
                selected_request.clone(),
            )
            .await
            {
                Ok(selected) => selected,
                Err(failure) => {
                    return Err(terminate_mutation(
                        service,
                        context,
                        begun.as_ref(),
                        &targets,
                        failure,
                        TerminalKind::Ordinary,
                    )
                    .await);
                }
            },
        };
        let normalize_started = crate::command_census::stage_start();
        let normalized = match normalize_command_input_with_schema(
            selected.plan(),
            selected.bundle().bundle().schema(),
            active.resolved.plan(),
            active.resolved.bundle().bundle().schema(),
            request.input(),
        ) {
            Ok(normalized) => normalized,
            Err(error) => {
                let failure = input_error(service, ServiceOperationV1::ExecuteCommand, error);
                return Err(terminate_mutation(
                    service,
                    context,
                    begun.as_ref(),
                    &targets,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
        };
        crate::command_census::charge(
            crate::command_census::SVC_NORMALIZE_INPUT,
            normalize_started,
        );
        let facts_started = crate::command_census::stage_start();
        let facts = match derive_input_command_facts(selected.plan(), normalized.clone()) {
            Ok(facts) => facts,
            Err(error) => {
                let failure = evaluation_error(service, ServiceOperationV1::ExecuteCommand, error);
                return Err(terminate_mutation(
                    service,
                    context,
                    begun.as_ref(),
                    &targets,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
        };
        observe_command_targets(&facts);
        crate::command_census::charge(crate::command_census::SVC_INPUT_FACTS, facts_started);
        let operation = command_operation(&selected, CommandExecutionClass::Mutation, &facts);
        let audit_started = crate::command_census::stage_start();
        if begun.is_none() {
            begun = Some(
                service
                    .begin_compound_command_invocation(context, operation.clone(), targets.clone())
                    .await?,
            );
        }
        crate::command_census::charge(crate::command_census::SVC_AUDIT_BEGIN, audit_started);

        let invocation = begun.as_ref().expect("mutation begins before admission");
        if matches!(
            inspection.plan_selection(),
            CommandIdempotencyPlanSelection::Absent
        ) && !mode.admits_new()
        {
            return Err(finish_failure(
                service,
                context,
                invocation,
                PublicError::authorization_denied().into(),
                TerminalKind::Ordinary,
            )
            .await);
        }
        // Capacity admission precedes re-authorization and preparation construction.
        // Per preparation-attempt item: never hold item N capacity while admitting N+1.
        let admit_started = crate::command_census::stage_start();
        let permit = match admit_command_capacity(
            service,
            context.control(),
            context.ingress(),
            &normalized,
        )
        .await
        {
            Ok(permit) => {
                crate::command_census::charge(
                    crate::command_census::SVC_ADMIT_CAPACITY,
                    admit_started,
                );
                permit
            }
            Err(failure) => {
                // ADR-0071: capacity-only audit skip when no durable Started.
                // Draining/Stopped/Fenced/Cancelled still append via finish_failure.
                if is_capacity_overload(&failure) && invocation.is_deferred_start_pending() {
                    invocation.settle_pre_admission_rejection();
                    return Err(failure);
                }
                return Err(finish_failure(
                    service,
                    context,
                    invocation,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
        };

        // The selected plan, canonical input, and input-derived facts are
        // immutable exact artifacts. The capacity wait does not grant catalog
        // or policy authority, so retain them and perform the required fresh
        // authorization below instead of loading, cloning, normalizing, and
        // evaluating the same material again.
        let resolved = selected;
        let outcome_catalog = CheckedOutcomeCatalog::from_resolved(&resolved);
        let caller_outcome_catalog = CheckedOutcomeCatalog::from_resolved(&active.resolved);
        let idempotency_field = match resolved.plan().idempotency_input() {
            Some(field) => field,
            None => {
                let failure = service.internal_failure(
                    ServiceOperationV1::ExecuteCommand,
                    InternalDefect::ProofMismatch,
                );
                return Err(finish_failure(
                    service,
                    context,
                    invocation,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
        };
        let prepared_idempotency = match inspection.confirm_selected_plan(
            &normalized,
            idempotency_field,
            resolved.reference().clone(),
        ) {
            Ok(prepared) => prepared,
            Err(CommandIdempotencyConfirmationError::IdempotencyKeyMismatch) => {
                let failure = PublicError::idempotency_key_reuse().into();
                return Err(finish_failure(
                    service,
                    context,
                    invocation,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
            Err(_) => {
                let failure = service.internal_failure(
                    ServiceOperationV1::ExecuteCommand,
                    InternalDefect::ProofMismatch,
                );
                return Err(finish_failure(
                    service,
                    context,
                    invocation,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
        };
        let control = match context.control().command_control() {
            Ok(control) => control,
            Err(_) => {
                let failure = service.internal_failure(
                    ServiceOperationV1::ExecuteCommand,
                    InternalDefect::ProofMismatch,
                );
                return Err(finish_failure(
                    service,
                    context,
                    invocation,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
        };
        let post_evaluation_authorizer = ServicePostEvaluationCommandAuthorizer {
            policy: Arc::clone(&service.providers.policy),
            principal: context.principal().clone(),
            request: operation.clone(),
            claims: context.claims().clone(),
            agent_session_policy: service.identity.agent_session_policy(),
        };
        let authorization = invocation
            .reauthorize_request(service, context, operation)
            .await?;
        let authorization = match authorization.into_command_execution(
            context.claims().clone(),
            service.identity.agent_session_policy(),
        ) {
            Ok(authorization) => authorization,
            Err(_) => {
                let failure = service.internal_failure(
                    ServiceOperationV1::ExecuteCommand,
                    InternalDefect::ProofMismatch,
                );
                return Err(finish_failure(
                    service,
                    context,
                    invocation,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
        };
        let started = match invocation.compound_started_input(context) {
            Ok(started) => started,
            Err(_) => {
                let failure = service.internal_failure(
                    ServiceOperationV1::ExecuteCommand,
                    InternalDefect::ProofMismatch,
                );
                return Err(finish_failure(
                    service,
                    context,
                    invocation,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
        };
        let preparation = match CommandExecutionPreparation::new(
            service.identity.database_id(),
            service.identity.environment(),
            resolved,
            normalized,
            prepared_idempotency,
            facts,
            authorization,
            context.request_id(),
            context.ingress(),
            control,
        )
        .and_then(|preparation| preparation.with_audited_lifecycle(Box::new(started)))
        .and_then(|preparation| {
            preparation.with_post_evaluation_authorizer(Box::new(post_evaluation_authorizer))
        })
        .and_then(|preparation| match &mode {
            CommandInvocationMode::Ordinary => Ok(preparation),
            CommandInvocationMode::Contextual {
                causation,
                admit_new,
            } => {
                let preparation = match &causation.policy {
                    Some(policy) if *admit_new => preparation.with_protected_cause(
                        causation.causing_event_id,
                        causation.root_request_id,
                        causation.partition,
                        causation.observed_at,
                        policy.clone(),
                        &causation.trigger_bundle,
                    ),
                    _ => preparation
                        .with_causation(causation.causing_event_id, causation.root_request_id),
                }?;
                // A reaction without a live lease replays only; it cannot
                // resume or start command execution or recompute a rank.
                Ok(if *admit_new {
                    preparation
                } else {
                    preparation.replay_only()
                })
            }
        }) {
            Ok(preparation) => preparation,
            Err(_) => {
                let failure = service.internal_failure(
                    ServiceOperationV1::ExecuteCommand,
                    InternalDefect::ProofMismatch,
                );
                return Err(finish_failure(
                    service,
                    context,
                    invocation,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
        };
        let receipt = match permit.submit(preparation) {
            Ok(receipt) => receipt,
            Err(error) => {
                let failure = map_command_admission(service, error);
                return Err(finish_failure(
                    service,
                    context,
                    invocation,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
        };
        service
            .providers
            .telemetry
            .record(ServiceTelemetryEvent::WriteServiceStageCompleted {
                stage: WriteServiceStage::ServicePrepare,
                elapsed: service_started.elapsed(),
            });
        let coordinator_started = Instant::now();
        let commit_started = crate::command_census::stage_start();
        let completion = receipt.completion().await;
        crate::command_census::charge(crate::command_census::SVC_COMMIT_WAIT, commit_started);
        service
            .providers
            .telemetry
            .record(ServiceTelemetryEvent::WriteServiceStageCompleted {
                stage: WriteServiceStage::CoordinatorAwait,
                elapsed: coordinator_started.elapsed(),
            });
        match completion {
            Ok(CoordinatorCommandResult::Committed(outcome)) => {
                let finish_started = Instant::now();
                let release_started = crate::command_census::stage_start();
                let (result, link) = match map_committed_outcome(
                    outcome,
                    &selected_request,
                    outcome_catalog.tool_name.as_ref(),
                    |defect| service.internal_failure(ServiceOperationV1::ExecuteCommand, defect),
                    |outcome_id, value| {
                        if selected_request.version() != active.catalog_request.version() {
                            let (projected_id, projected_value) = active
                                .snapshot
                                .project_declared_outcome_for_command(
                                    selected_request.version(),
                                    active.catalog_request.version(),
                                    active.catalog_request.command_id(),
                                    outcome_id,
                                    &value,
                                )
                                .map_err(|_| {
                                    service.internal_failure(
                                        ServiceOperationV1::ExecuteCommand,
                                        InternalDefect::ProofMismatch,
                                    )
                                })?;
                            declared_outcome_view(
                                service,
                                ServiceOperationV1::ExecuteCommand,
                                &caller_outcome_catalog,
                                projected_id,
                                projected_value,
                            )
                        } else {
                            declared_outcome_view(
                                service,
                                ServiceOperationV1::ExecuteCommand,
                                &outcome_catalog,
                                outcome_id,
                                value,
                            )
                        }
                    },
                ) {
                    Ok(mapped) => mapped,
                    Err(failure) => {
                        return Err(finish_failure(
                            service,
                            context,
                            invocation,
                            failure,
                            TerminalKind::KnownCommitMappingFailure,
                        )
                        .await);
                    }
                };
                riffdb_observability::record_current_journaled_outcome(
                    result.commit_sequence(),
                    result.outcome().outcome_id(),
                    result.completion() == JournaledCompletion::Replayed,
                );
                let first_commit = result.completion() == JournaledCompletion::Committed;
                let result = ExecuteCommandResult::Journaled(result);
                let pending = PendingTerminalResponse::new(result, link, ensure_response_budget);
                if first_commit {
                    invocation
                        .confirm_compound_success(pending.terminal())
                        .map_err(|_| {
                            service.internal_failure(
                                ServiceOperationV1::ExecuteCommand,
                                InternalDefect::ProofMismatch,
                            )
                        })?;
                } else {
                    finish_success(service, context, invocation, pending.terminal(), true).await?;
                }
                let response = pending.into_response();
                service.providers.telemetry.record(
                    ServiceTelemetryEvent::WriteServiceStageCompleted {
                        stage: WriteServiceStage::ServiceFinish,
                        elapsed: finish_started.elapsed(),
                    },
                );
                crate::command_census::charge(crate::command_census::SVC_RELEASE, release_started);
                return response;
            }
            Ok(CoordinatorCommandResult::ExecutionFailed(outcome)) => {
                let failure =
                    journaled_execution_failure(outcome.code(), outcome.execution_resource());
                if outcome.disposition() == CommittedOutcomeDisposition::FirstCommit {
                    invocation.confirm_compound_failure().map_err(|_| {
                        service.internal_failure(
                            ServiceOperationV1::ExecuteCommand,
                            InternalDefect::ProofMismatch,
                        )
                    })?;
                    return Err(failure);
                }
                return Err(finish_failure(
                    service,
                    context,
                    invocation,
                    failure,
                    TerminalKind::DurableFailure,
                )
                .await);
            }
            Ok(CoordinatorCommandResult::InputMismatch) => {
                let failure = PublicError::idempotency_key_reuse().into();
                return Err(finish_failure(
                    service,
                    context,
                    invocation,
                    failure,
                    TerminalKind::DurableFailure,
                )
                .await);
            }
            Ok(CoordinatorCommandResult::KeyHeldByAnotherCapability) => {
                let failure = PublicError::idempotency_key_reuse_with_diagnostic(
                    riffdb_errors::IdempotencyDiagnosticCode::KeyHeldByAnotherCapability,
                )
                .into();
                return Err(finish_failure(
                    service,
                    context,
                    invocation,
                    failure,
                    TerminalKind::DurableFailure,
                )
                .await);
            }
            Ok(CoordinatorCommandResult::PreparationChanged) => {}
            Err(error) => {
                let (failure, terminal) = map_command_execution(
                    service,
                    ExecutionClass::IdempotentMutation,
                    error.kind(),
                );
                return Err(finish_failure(service, context, invocation, failure, terminal).await);
            }
        }
    }

    let invocation = begun.as_ref().expect("bounded mutation loop always begins");
    let failure = PublicError::concurrency_deadline_exceeded().into();
    Err(finish_failure(
        service,
        context,
        invocation,
        failure,
        TerminalKind::Ordinary,
    )
    .await)
}

fn observe_command_targets(facts: &riffdb_invariant::InputDerivedCommandFacts) {
    riffdb_observability::record_current_request_targets(
        riffdb_types::hash_partition_key(facts.partition_key().as_bytes()),
        // Distinct keys: a command declares duplicates, which the acquisition
        // and the 256-key ceiling count once (ADR-0177 decision 2).
        facts
            .declared_conflict_keys()
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
    );
}

pub(crate) fn command_operation(
    resolved: &ResolvedExecutablePlan,
    class: CommandExecutionClass,
    facts: &riffdb_invariant::InputDerivedCommandFacts,
) -> OperationRequest {
    OperationRequest::execute_command(
        resolved.reference().contract_lineage().clone(),
        resolved.reference().contract_version(),
        resolved.reference().command_id(),
        class,
        facts.partition_key().clone(),
    )
}

/// One resubmitted command whose stored outcome is being recovered.
///
/// The key-only lookup answers for whatever input the durable record holds.
/// Recovery after an uncertain submission must answer only for the request
/// that was sent, so it carries that request and the lookup releases an
/// outcome only when the record's stored canonical input hash equals the hash
/// admission would derive for this submission.
struct RecoverySubmission {
    active: ActiveCommand,
    request: ExecuteCommandRequest,
    caller_key: IdempotencyKey,
}

/// Closed result of comparing one submission with the stored admission.
enum RecoveryInputMatch {
    Equal,
    Different,
}

impl RecoverySubmission {
    /// Derives the submission's canonical input hash under the stored plan.
    ///
    /// The stored plan is the historical plan `execute_mutation` selects for
    /// an existing record, normalization is the same call, and the hash is
    /// the admission derivation itself. Nothing is admitted, reserved, or
    /// evaluated.
    fn compare(
        &self,
        service: &RiffDbServiceInner,
        stored: &ResolvedExecutablePlan,
        stored_hash: riffdb_types::CanonicalInputHash,
    ) -> Result<RecoveryInputMatch, ServiceFailure> {
        let normalized = normalize_command_input_with_schema(
            stored.plan(),
            stored.bundle().bundle().schema(),
            self.active.resolved.plan(),
            self.active.resolved.bundle().bundle().schema(),
            self.request.input(),
        )
        .map_err(|error| input_error(service, ServiceOperationV1::RecoverCommandOutcome, error))?;
        let Some(idempotency_field) = stored.plan().idempotency_input() else {
            return Err(service.internal_failure(
                ServiceOperationV1::RecoverCommandOutcome,
                InternalDefect::ProofMismatch,
            ));
        };
        match riffdb_commit::recovery_canonical_input_hash(
            &normalized,
            idempotency_field,
            &self.caller_key,
        ) {
            Ok(hash) if hash == stored_hash => Ok(RecoveryInputMatch::Equal),
            Ok(_) | Err(CommandIdempotencyConfirmationError::IdempotencyKeyMismatch) => {
                Ok(RecoveryInputMatch::Different)
            }
            Err(_) => Err(service.internal_failure(
                ServiceOperationV1::RecoverCommandOutcome,
                InternalDefect::ProofMismatch,
            )),
        }
    }
}

/// Recovers the stored outcome of one exact resubmitted command.
///
/// Input validation and key extraction are those of execution. The lookup is
/// then the ordinary same-key outcome resolution, with its pre-lookup and
/// stored-fact authorizations, bound to this submission's input.
async fn recover_command_outcome(
    service: &RiffDbServiceInner,
    context: RequestContext,
    request: ExecuteCommandRequest,
) -> ServiceResult<ResolveCommandOutcomeResult> {
    let active = prepare_active_command(service, &context, &request).await?;
    if active.resolved.plan().execution_class() != ExecutionClass::IdempotentMutation {
        return Err(invalid_root(ValidationCode::InvalidValue).into());
    }
    let caller_key = extract_submitted_idempotency_key(
        active.resolved.plan(),
        active.resolved.bundle().bundle().schema(),
        request.input(),
    )
    .map_err(|error| input_error(service, ServiceOperationV1::RecoverCommandOutcome, error))?;
    let lookup = ResolveCommandOutcomeRequest::new(
        active.catalog_request.lineage().clone(),
        request.command().clone(),
        caller_key.clone(),
    );
    let submission = RecoverySubmission {
        active,
        request,
        caller_key,
    };
    resolve_command_outcome(service, context, lookup, Some(submission)).await
}

async fn resolve_command_outcome(
    service: &RiffDbServiceInner,
    context: RequestContext,
    request: ResolveCommandOutcomeRequest,
    submission: Option<RecoverySubmission>,
) -> ServiceResult<ResolveCommandOutcomeResult> {
    // An input-bound recovery is its own audited operation; it is authorized
    // with exactly the permission and stored-fact checks of a key lookup.
    let operation = if submission.is_some() {
        ServiceOperationV1::RecoverCommandOutcome
    } else {
        ServiceOperationV1::ResolveCommandOutcome
    };
    let (lineage, command_id) = match request.selector() {
        ResolveCommandOutcomeSelectorRef::RawKey {
            lineage,
            source_command,
            idempotency_key: _,
        } => {
            let active = wait_with_control(
                context.control(),
                service.providers.deadline_scheduler.as_ref(),
                service
                    .providers
                    .catalog
                    .prepare_active_catalog(context.control()),
            )
            .await
            .map_err(map_controlled_wait)?
            .map_err(|error| map_catalog_error(service, operation, error))?
            .ok_or_else(|| invalid_root(ValidationCode::InvalidValue))?;
            if active.pointer().lineage() != lineage {
                return Err(invalid_root(ValidationCode::InvalidValue).into());
            }
            let command_id = active
                .serving_window_bundles()
                .iter()
                .rev()
                .find_map(|member| {
                    member
                        .bundle()
                        .commands()
                        .iter()
                        .find(|plan| !plan.is_reimport() && plan.name() == source_command.as_str())
                        .filter(|plan| plan.execution_class() == ExecutionClass::IdempotentMutation)
                        .map(CommandPlan::command_id)
                })
                .or_else(|| {
                    active
                        .bundle()
                        .bundle()
                        .ledger()
                        .allocations()
                        .iter()
                        .find(|allocation| {
                            allocation.namespace().tag()
                                == riffdb_contract_ir::StableIdNamespaceTag::Command
                                && allocation.namespace().owner_kind() == 0
                                && allocation.namespace().owner_ids().is_empty()
                        })
                        .and_then(|allocation| {
                            allocation
                                .entries()
                                .iter()
                                .find(|entry| entry.name() == source_command.as_str())
                        })
                        .and_then(|entry| CommandId::new(entry.id()))
                })
                .ok_or_else(|| invalid_root(ValidationCode::InvalidValue))?;
            (lineage.clone(), command_id)
        }
        ResolveCommandOutcomeSelectorRef::Locator(locator) => {
            (locator.lineage().clone(), locator.command_id())
        }
    };
    if submission
        .as_ref()
        .is_some_and(|submission| submission.active.catalog_request.command_id() != command_id)
    {
        return Err(invalid_root(ValidationCode::InvalidValue).into());
    }
    let targets = ServiceAuditTargetMap::resolve_command_outcome(lineage.clone(), command_id)
        .map_err(|_| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
    let mut policy_request =
        OperationRequest::resolve_command_outcome_pre_lookup(lineage.clone(), command_id);
    if submission.is_some() {
        policy_request = policy_request.for_recovery();
    }
    let begun = service
        .begin_invocation(
            &context,
            policy_request.clone(),
            targets,
            AuditScope::StandardRead,
        )
        .await?;
    let permit = match wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        service
            .providers
            .authoritative
            .reserve_read_outcome(context.control()),
    )
    .await
    {
        Ok(Ok(permit)) => permit,
        Ok(Err(error)) => {
            let failure = map_port_admission(error);
            return Err(
                finish_failure(service, &context, &begun, failure, TerminalKind::Ordinary).await,
            );
        }
        Err(error) => {
            let failure = map_controlled_wait(error);
            return Err(
                finish_failure(service, &context, &begun, failure, TerminalKind::Ordinary).await,
            );
        }
    };
    let authorization = begun.reauthorize(service, &context).await?;
    if !outcome_authorization_matches(service, &authorization, &policy_request, None) {
        let failure = service.internal_failure(operation, InternalDefect::ProofMismatch);
        return Err(
            finish_failure(service, &context, &begun, failure, TerminalKind::Ordinary).await,
        );
    }
    if matches!(
        request.selector(),
        ResolveCommandOutcomeSelectorRef::Locator(locator)
            if locator.owner_principal_id() != context.principal().principal_id()
    ) {
        return finish_outcome_not_found(service, &context, &begun).await;
    }
    let lower_request = match request.selector() {
        ResolveCommandOutcomeSelectorRef::RawKey {
            lineage,
            source_command: _,
            idempotency_key,
        } => AuthoritativeOutcomeRequest::raw_key(
            lineage.clone(),
            command_id,
            context.principal().principal_id().clone(),
            OperationTenantScope::grammar_v1_global()
                .tenant_scope()
                .clone(),
            idempotency_key.clone(),
        ),
        ResolveCommandOutcomeSelectorRef::Locator(locator) => {
            AuthoritativeOutcomeRequest::digested(
                locator.lineage().clone(),
                locator.command_id(),
                context.principal().principal_id().clone(),
                OperationTenantScope::grammar_v1_global()
                    .tenant_scope()
                    .clone(),
                locator.digest_evidence().clone(),
            )
        }
    };
    let receipt = match permit.submit(lower_request) {
        Ok(receipt) => receipt,
        Err(error) => {
            let failure = map_port_admission(error);
            return Err(
                finish_failure(service, &context, &begun, failure, TerminalKind::Ordinary).await,
            );
        }
    };
    let snapshot = match wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        receipt,
    )
    .await
    {
        Ok(Ok(Ok(snapshot))) => snapshot,
        Ok(Ok(Err(error))) => {
            let failure = map_authoritative_error(service, operation, error);
            return Err(
                finish_failure(service, &context, &begun, failure, TerminalKind::Ordinary).await,
            );
        }
        Ok(Err(PortDriverStopped)) => {
            let failure = service.internal_failure(operation, InternalDefect::LowerIntegrity);
            return Err(
                finish_failure(service, &context, &begun, failure, TerminalKind::Ordinary).await,
            );
        }
        Err(error) => {
            let failure = map_controlled_wait(error);
            return Err(
                finish_failure(service, &context, &begun, failure, TerminalKind::Ordinary).await,
            );
        }
    };

    let Some(snapshot) = snapshot else {
        return finish_outcome_not_found(service, &context, &begun).await;
    };
    let facts = snapshot.facts().clone();
    let facts_mismatch = facts.lineage() != &lineage
        || facts.command_id() != command_id
        || facts.owner_principal_id() != context.principal().principal_id()
        || facts.owner_tenant_scope() != &TenantScope::Global;
    if facts_mismatch
        && matches!(
            request.selector(),
            ResolveCommandOutcomeSelectorRef::Locator(_)
        )
    {
        return finish_outcome_not_found(service, &context, &begun).await;
    }
    if facts_mismatch {
        let failure = service.internal_failure(operation, InternalDefect::LowerIntegrity);
        return Err(
            finish_failure(service, &context, &begun, failure, TerminalKind::Ordinary).await,
        );
    }
    if matches!(request.selector(), ResolveCommandOutcomeSelectorRef::Locator(locator)
        if locator.digest_evidence() != facts.locator_digest())
    {
        return finish_outcome_not_found(service, &context, &begun).await;
    }
    let plan_request = CatalogExecutablePlanRequest::new(
        facts.lineage().clone(),
        facts.contract_version(),
        facts.bundle_hash(),
        facts.command_id(),
        facts.plan_hash(),
    );
    let resolved = match load_plan(service, &context, operation, plan_request).await {
        Ok(resolved) => resolved,
        Err(failure) => {
            return Err(finish_failure(
                service,
                &context,
                &begun,
                failure,
                TerminalKind::KnownCommitMappingFailure,
            )
            .await);
        }
    };
    let recovered_outcome_catalog = CheckedOutcomeCatalog::from_resolved(&resolved);
    let Some(historical_tool_name) = recovered_outcome_catalog.tool_name.as_ref() else {
        let failure = service.internal_failure(operation, InternalDefect::LowerIntegrity);
        return Err(finish_failure(
            service,
            &context,
            &begun,
            failure,
            TerminalKind::KnownCommitMappingFailure,
        )
        .await);
    };
    if matches!(request.selector(), ResolveCommandOutcomeSelectorRef::Locator(locator)
        if locator.tool_name() != historical_tool_name.as_str())
    {
        return finish_outcome_not_found(service, &context, &begun).await;
    }
    if facts
        .owner_lineage_id()
        .is_some_and(|owner_lineage_id| owner_lineage_id != context.principal().lineage_id())
    {
        let failure = PublicError::idempotency_key_reuse_with_diagnostic(
            riffdb_errors::IdempotencyDiagnosticCode::KeyHeldByAnotherCapability,
        )
        .into();
        return Err(
            finish_failure(service, &context, &begun, failure, TerminalKind::Ordinary).await,
        );
    }
    let mut full_request = OperationRequest::resolve_command_outcome(
        facts.lineage().clone(),
        facts.contract_version(),
        facts.command_id(),
        facts.owner_principal_id().clone(),
        facts.owner_tenant_scope().clone(),
        facts.partition().clone(),
    );
    if submission.is_some() {
        full_request = full_request.for_recovery();
    }
    let expected_partition =
        ScopedPartitionV1::new(facts.lineage().clone(), facts.partition().clone());
    let authorization = begun
        .reauthorize_request(service, &context, full_request.clone())
        .await?;
    if !outcome_authorization_matches(
        service,
        &authorization,
        &full_request,
        Some(&expected_partition),
    ) {
        let failure = service.internal_failure(operation, InternalDefect::ProofMismatch);
        return Err(
            finish_failure(service, &context, &begun, failure, TerminalKind::Ordinary).await,
        );
    }
    if let Some(submission) = &submission {
        match submission.compare(service, &resolved, facts.canonical_input_hash()) {
            Ok(RecoveryInputMatch::Equal) => {}
            Ok(RecoveryInputMatch::Different) => {
                let failure = PublicError::idempotency_key_reuse().into();
                return Err(finish_failure(
                    service,
                    &context,
                    &begun,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
            Err(failure) => {
                return Err(finish_failure(
                    service,
                    &context,
                    &begun,
                    failure,
                    TerminalKind::Ordinary,
                )
                .await);
            }
        }
    }
    match snapshot {
        AuthoritativeOutcomeSnapshot::Pending(_) => {
            let failure = PublicError::outcome_unknown().into();
            Err(finish_failure(
                service,
                &context,
                &begun,
                failure,
                TerminalKind::OutcomeUncertain,
            )
            .await)
        }
        AuthoritativeOutcomeSnapshot::Journaled { facts: _, result } => {
            let outcome = match declared_outcome_view(
                service,
                operation,
                &recovered_outcome_catalog,
                result.outcome_id(),
                result.value().clone(),
            ) {
                Ok(outcome) => outcome,
                Err(failure) => {
                    return Err(finish_failure(
                        service,
                        &context,
                        &begun,
                        failure,
                        TerminalKind::KnownCommitMappingFailure,
                    )
                    .await);
                }
            };
            let outcome_locator = match request.selector() {
                ResolveCommandOutcomeSelectorRef::RawKey { .. } => {
                    match OutcomeResourceLocator::mint(
                        facts.owner_principal_id().clone(),
                        facts.lineage().clone(),
                        facts.command_id(),
                        historical_tool_name,
                        facts.locator_digest().clone(),
                    ) {
                        Ok(locator) => locator,
                        Err(_) => {
                            let failure =
                                service.internal_failure(operation, InternalDefect::ProofMismatch);
                            return Err(finish_failure(
                                service,
                                &context,
                                &begun,
                                failure,
                                TerminalKind::KnownCommitMappingFailure,
                            )
                            .await);
                        }
                    }
                }
                ResolveCommandOutcomeSelectorRef::Locator(locator) => locator.clone(),
            };
            let result = match JournaledCommandResult::new(
                JournaledCompletion::Replayed,
                result.commit_sequence(),
                outcome,
                result.provenance_id(),
                result.durability(),
                outcome_locator,
            ) {
                Ok(result) => result,
                Err(_) => {
                    let failure =
                        service.internal_failure(operation, InternalDefect::ProofMismatch);
                    return Err(finish_failure(
                        service,
                        &context,
                        &begun,
                        failure,
                        TerminalKind::KnownCommitMappingFailure,
                    )
                    .await);
                }
            };
            let link = ServiceAuditLinkV1::Command {
                commit_sequence: result.commit_sequence(),
                provenance_id: result.provenance_id(),
            };
            let result = match RecoveredJournaledCommandResult::new(result) {
                Ok(result) => ResolveCommandOutcomeResult::Found(Box::new(result)),
                Err(_) => {
                    let failure =
                        service.internal_failure(operation, InternalDefect::ProofMismatch);
                    return Err(finish_failure(
                        service,
                        &context,
                        &begun,
                        failure,
                        TerminalKind::KnownCommitMappingFailure,
                    )
                    .await);
                }
            };
            let pending = PendingTerminalResponse::new(result, link, ensure_response_budget);
            finish_success(service, &context, &begun, pending.terminal(), true).await?;
            pending.into_response()
        }
        AuthoritativeOutcomeSnapshot::ExecutionFailed {
            code,
            execution_resource,
            ..
        } => {
            let failure = journaled_execution_failure(code, execution_resource);
            Err(finish_failure(
                service,
                &context,
                &begun,
                failure,
                TerminalKind::DurableFailure,
            )
            .await)
        }
    }
}

fn journaled_execution_failure(
    code: riffdb_types::ExecutionFailureCode,
    resource: Option<riffdb_types::ExecutionLimitResource>,
) -> ServiceFailure {
    resource
        .map_or_else(
            || PublicError::command_execution_failed(code),
            PublicError::execution_resource_limit,
        )
        .into()
}

async fn finish_outcome_not_found(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
) -> ServiceResult<ResolveCommandOutcomeResult> {
    let result = ResolveCommandOutcomeResult::NotFound;
    if let Err(failure) = ensure_response_budget(&result) {
        return Err(finish_failure(service, context, begun, failure, TerminalKind::Ordinary).await);
    }
    finish_success(service, context, begun, ServiceAuditLinkV1::None, false).await?;
    Ok(result)
}

pub(crate) async fn load_plan(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    operation: ServiceOperationV1,
    request: CatalogExecutablePlanRequest,
) -> ServiceResult<ResolvedExecutablePlan> {
    load_plan_with_control(service, context.control(), operation, request).await
}

pub(crate) async fn load_plan_with_control(
    service: &RiffDbServiceInner,
    control: &RequestControl,
    operation: ServiceOperationV1,
    request: CatalogExecutablePlanRequest,
) -> ServiceResult<ResolvedExecutablePlan> {
    let expected = request.clone();
    let resolved = wait_with_control(
        control,
        service.providers.deadline_scheduler.as_ref(),
        service.providers.catalog.executable_plan(control, request),
    )
    .await
    .map_err(map_controlled_wait)?
    .map_err(|error| map_catalog_error(service, operation, error))?;
    let actual = resolved.reference();
    if actual.contract_lineage() != expected.lineage()
        || actual.contract_version() != expected.version()
        || actual.contract_bundle_hash() != expected.bundle_hash()
        || actual.command_id() != expected.command_id()
        || actual.command_plan_hash() != expected.plan_hash()
    {
        return Err(service.internal_failure(operation, InternalDefect::ProofMismatch));
    }
    Ok(resolved)
}

enum InputPreparationError {
    Public(PublicError),
    Integrity,
}

fn normalize_command_input(
    selected: &CommandPlan,
    selected_schema: &SchemaIr,
    active: &CommandPlan,
    submitted: &SubmittedRecord,
) -> Result<CanonicalRecord, InputPreparationError> {
    normalize_command_input_with_schema(
        selected,
        selected_schema,
        active,
        selected_schema,
        submitted,
    )
}

fn normalize_command_input_with_schema(
    selected: &CommandPlan,
    selected_schema: &SchemaIr,
    active: &CommandPlan,
    active_schema: &SchemaIr,
    submitted: &SubmittedRecord,
) -> Result<CanonicalRecord, InputPreparationError> {
    if selected.command_id() != active.command_id() {
        return Err(InputPreparationError::Integrity);
    }
    let selected_record = selected.input().record();
    let active_record = active.input().record();
    let field_resolver = SubmittedFieldResolver::new(selected_record, active_record);
    let mut materialized = BTreeMap::new();
    let mut resolved_fields = BTreeSet::new();
    let mut issues = Vec::new();

    for field in submitted.fields() {
        if issues.len() == MAX_VALIDATION_ISSUES {
            break;
        }
        let field_id = match field_resolver.resolve(field.identity()) {
            Ok(field_id) => field_id,
            Err(code) => {
                if let Some(field_id) = field_resolver.known_component(field.identity())
                    && selected_record.field(field_id).is_some()
                {
                    resolved_fields.insert(field_id);
                }
                push_issue(
                    &mut issues,
                    identity_issue(code, field.identity(), &field_resolver),
                );
                continue;
            }
        };
        if !resolved_fields.insert(field_id) {
            push_issue(
                &mut issues,
                field_issue(ValidationCode::DuplicateField, field_id),
            );
            continue;
        }

        let Some(declared) = selected_record.field(field_id) else {
            let compatible_historical_addition = active_record
                .field(field_id)
                .is_some_and(|candidate| candidate.value_type().is_optional())
                && matches!(field.value(), SubmittedValue::Null);
            if !compatible_historical_addition {
                push_issue(
                    &mut issues,
                    field_issue(ValidationCode::UnknownField, field_id),
                );
            }
            continue;
        };

        if selected
            .collection_expansion()
            .is_some_and(|expansion| expansion.input_field() == field_id)
            && let SubmittedValue::List(values) = field.value()
        {
            let expansion = selected
                .collection_expansion()
                .expect("checked collection expansion");
            let count_code = if values.len() < expansion.minimum_elements() {
                Some(ValidationCode::OutOfRange)
            } else if values.len() > expansion.maximum_elements() {
                Some(ValidationCode::TooManyItems)
            } else {
                None
            };
            if let Some(code) = count_code {
                push_issue(&mut issues, field_issue(code, field_id));
                continue;
            }
        }

        let mut path = vec![ValidationPathSegment::Field(field_id)];
        match materialize_value_with_fallback(
            selected_schema,
            Some(active_schema),
            declared.value_type(),
            field.value(),
            &mut path,
        ) {
            Ok(value) => {
                if selected.idempotency_input() == Some(field_id)
                    && matches!(&value, CanonicalValue::String(value) if value.is_empty())
                {
                    push_issue(
                        &mut issues,
                        field_issue(ValidationCode::InvalidValue, field_id),
                    );
                } else {
                    materialized.insert(field_id, value);
                }
            }
            Err(MaterializationError::Public(code, path)) => {
                push_issue(&mut issues, validation_issue(code, path));
            }
            Err(MaterializationError::Integrity) => {
                return Err(InputPreparationError::Integrity);
            }
        }
    }

    let mut normalized = Vec::with_capacity(selected_record.fields().len());
    for declared in selected_record.fields() {
        if let Some(value) = materialized.remove(&declared.id()) {
            normalized.push((declared.id(), value));
        } else if declared.value_type().is_optional() {
            normalized.push((declared.id(), CanonicalValue::Null));
        } else if !resolved_fields.contains(&declared.id()) {
            push_issue(
                &mut issues,
                field_issue(ValidationCode::MissingRequiredValue, declared.id()),
            );
        }
    }

    if !issues.is_empty() {
        let issues = ValidationIssues::new(issues).map_err(|_| InputPreparationError::Integrity)?;
        return Err(InputPreparationError::Public(PublicError::validation(
            issues,
        )));
    }
    let normalized =
        CanonicalRecord::new(normalized).map_err(|_| InputPreparationError::Integrity)?;
    validate_embedding_metadata_inputs(selected, selected_schema, &normalized)?;
    validate_collection_aggregate_bytes(selected, &normalized)?;
    match encode_canonical_command_input(&normalized) {
        Ok(encoded) if encoded.len() <= selected.maximum_request_bytes() => Ok(normalized),
        Ok(_) => Err(InputPreparationError::Public(invalid_root(
            ValidationCode::TooLong,
        ))),
        Err(CanonicalCodecError::DocumentTooLarge { .. }) => Err(InputPreparationError::Public(
            invalid_root(ValidationCode::TooLong),
        )),
        Err(_) => Err(InputPreparationError::Integrity),
    }
}

pub(crate) fn normalize_saga_input(
    saga_plan: &riffdb_contract_ir::SagaPlanV1,
    schema: &SchemaIr,
    default_saga_id: riffdb_types::SagaId,
    submitted: &SubmittedRecord,
) -> Result<(CanonicalRecord, IdempotencyKey), PublicError> {
    let record_schema = RecordSchema::new(
        RecordTypeRef::CommandInput(CommandId::first()),
        saga_plan.inputs().to_vec(),
    )
    .map_err(|_| invalid_root(ValidationCode::InvalidValue))?;
    let field_resolver = SubmittedFieldResolver::new(&record_schema, &record_schema);
    let mut materialized = BTreeMap::new();
    let mut resolved_fields = BTreeSet::new();
    let mut issues = Vec::new();

    for field in submitted.fields() {
        if issues.len() == MAX_VALIDATION_ISSUES {
            break;
        }
        let field_id = match field_resolver.resolve(field.identity()) {
            Ok(field_id) => field_id,
            Err(code) => {
                if let Some(field_id) = field_resolver.known_component(field.identity())
                    && record_schema.field(field_id).is_some()
                {
                    resolved_fields.insert(field_id);
                }
                push_issue(
                    &mut issues,
                    identity_issue(code, field.identity(), &field_resolver),
                );
                continue;
            }
        };
        if !resolved_fields.insert(field_id) {
            push_issue(
                &mut issues,
                field_issue(ValidationCode::DuplicateField, field_id),
            );
            continue;
        }
        let Some(declared) = record_schema.field(field_id) else {
            push_issue(
                &mut issues,
                field_issue(ValidationCode::UnknownField, field_id),
            );
            continue;
        };
        let mut path = vec![ValidationPathSegment::Field(field_id)];
        match materialize_value(schema, declared.value_type(), field.value(), &mut path) {
            Ok(value) => {
                if field_id == saga_plan.saga_id_field()
                    && value != CanonicalValue::Uuid(default_saga_id.into_bytes())
                {
                    push_issue(
                        &mut issues,
                        field_issue(ValidationCode::InvalidValue, field_id),
                    );
                } else {
                    materialized.insert(field_id, value);
                }
            }
            Err(MaterializationError::Public(code, path)) => {
                push_issue(&mut issues, validation_issue(code, path));
            }
            Err(MaterializationError::Integrity) => {
                return Err(invalid_root(ValidationCode::InvalidValue));
            }
        }
    }

    if let std::collections::btree_map::Entry::Vacant(entry) =
        materialized.entry(saga_plan.saga_id_field())
    {
        entry.insert(CanonicalValue::Uuid(default_saga_id.into_bytes()));
        resolved_fields.insert(saga_plan.saga_id_field());
    }

    let mut normalized = Vec::with_capacity(record_schema.fields().len());
    for declared in record_schema.fields() {
        if let Some(value) = materialized.remove(&declared.id()) {
            normalized.push((declared.id(), value));
        } else if declared.value_type().is_optional() {
            normalized.push((declared.id(), CanonicalValue::Null));
        } else if !resolved_fields.contains(&declared.id()) {
            push_issue(
                &mut issues,
                field_issue(ValidationCode::MissingRequiredValue, declared.id()),
            );
        }
    }

    if !issues.is_empty() {
        let issues = ValidationIssues::new(issues)
            .map_err(|_| invalid_root(ValidationCode::InvalidValue))?;
        return Err(PublicError::validation(issues));
    }

    let normalized =
        CanonicalRecord::new(normalized).map_err(|_| invalid_root(ValidationCode::InvalidValue))?;
    struct SagaInputSource<'a>(&'a CanonicalRecord);
    impl riffdb_invariant::ExpressionValueSource for SagaInputSource<'_> {
        fn input_field(&self, field: FieldId) -> Option<CanonicalValue> {
            self.0
                .fields()
                .binary_search_by_key(&field, |(candidate, _)| *candidate)
                .ok()
                .map(|index| self.0.fields()[index].1.clone())
        }
    }
    let idempotency_value = riffdb_invariant::evaluate_expression(
        saga_plan.expressions(),
        saga_plan.idempotency_expression(),
        &SagaInputSource(&normalized),
    )
    .map_err(|_| invalid_root(ValidationCode::InvalidValue))?;
    let key_text = match idempotency_value {
        CanonicalValue::String(value) if !value.is_empty() => value.as_str().to_owned(),
        CanonicalValue::Uuid(value) => canonical_uuid_text(&value),
        _ => return Err(invalid_root(ValidationCode::InvalidValue)),
    };
    let caller_key =
        IdempotencyKey::new(key_text).map_err(|_| invalid_root(ValidationCode::InvalidValue))?;
    Ok((normalized, caller_key))
}

fn validate_collection_aggregate_bytes(
    plan: &CommandPlan,
    normalized: &CanonicalRecord,
) -> Result<(), InputPreparationError> {
    let Some(expansion) = plan.collection_expansion() else {
        return Ok(());
    };
    let Some(maximum) = expansion.maximum_aggregate_element_bytes() else {
        return Ok(());
    };
    let value = normalized
        .fields()
        .iter()
        .find_map(|(field, value)| (*field == expansion.input_field()).then_some(value))
        .ok_or(InputPreparationError::Integrity)?;
    let CanonicalValue::List(elements) = value else {
        return Err(InputPreparationError::Integrity);
    };
    let mut observed = 0usize;
    for element in elements.values() {
        let encoded = encode_canonical_value(element).map_err(|error| match error {
            CanonicalCodecError::DocumentTooLarge { .. }
            | CanonicalCodecError::StringTooLarge { .. }
            | CanonicalCodecError::BytesTooLarge { .. }
            | CanonicalCodecError::TooManyEntries { .. }
            | CanonicalCodecError::NestingTooDeep { .. } => {
                InputPreparationError::Public(PublicError::validation(ValidationIssues::one(
                    field_issue(ValidationCode::TooLong, expansion.input_field()),
                )))
            }
            _ => InputPreparationError::Integrity,
        })?;
        observed = observed
            .checked_add(encoded.len())
            .ok_or(InputPreparationError::Integrity)?;
        if observed > maximum {
            return Err(InputPreparationError::Public(PublicError::validation(
                ValidationIssues::one(field_issue(
                    ValidationCode::TooLong,
                    expansion.input_field(),
                )),
            )));
        }
    }
    Ok(())
}

fn validate_embedding_metadata_inputs(
    plan: &CommandPlan,
    schema: &SchemaIr,
    normalized: &CanonicalRecord,
) -> Result<(), InputPreparationError> {
    let mut issues = Vec::new();
    for instruction in plan.instructions().iter().chain(
        plan.decisions()
            .iter()
            .flat_map(|decision| {
                decision
                    .when_arms()
                    .iter()
                    .map(|arm| arm.action())
                    .chain(std::iter::once(decision.else_action()))
            })
            .flat_map(riffdb_contract_ir::CommandDecisionActionV1::instructions),
    ) {
        let Instruction::SetEmbedding {
            binding,
            field,
            model_identity,
            model_version,
            ..
        } = instruction
        else {
            continue;
        };
        let binding = plan
            .bindings()
            .get(binding.get() as usize)
            .ok_or(InputPreparationError::Integrity)?;
        let production = schema
            .vector_production_spec(binding.entity_type(), *field)
            .ok_or(InputPreparationError::Integrity)?;
        for (expression, expected) in [
            (*model_identity, production.metadata().model_identity()),
            (*model_version, production.metadata().model_version()),
        ] {
            let input_field = match plan.expressions().get(expression).map(|node| node.kind()) {
                Some(ExpressionKind::InputField(field)) => *field,
                _ => return Err(InputPreparationError::Integrity),
            };
            let matches = normalized
                .fields()
                .binary_search_by_key(&input_field, |(field, _)| *field)
                .ok()
                .and_then(|index| normalized.fields().get(index))
                .is_some_and(|(_, value)| {
                    matches!(value, CanonicalValue::String(value) if value.as_str() == expected)
                });
            if !matches {
                push_issue(
                    &mut issues,
                    field_issue(ValidationCode::InvalidValue, input_field),
                );
            }
        }
    }
    if issues.is_empty() {
        Ok(())
    } else {
        let issues = ValidationIssues::new(issues).map_err(|_| InputPreparationError::Integrity)?;
        Err(InputPreparationError::Public(PublicError::validation(
            issues,
        )))
    }
}

enum MaterializationError {
    Public(ValidationCode, Vec<ValidationPathSegment>),
    Integrity,
}

pub(crate) enum SubmittedValueMaterializationError {
    Public(PublicError),
    Integrity,
}

pub(crate) fn materialize_submitted_value(
    schema: &SchemaIr,
    value_type: &ValueType,
    value: &SubmittedValue,
    path: Vec<ValidationPathSegment>,
) -> Result<CanonicalValue, SubmittedValueMaterializationError> {
    let mut path = path;
    match materialize_value(schema, value_type, value, &mut path) {
        Ok(value) => Ok(value),
        Err(MaterializationError::Public(code, path)) => {
            Err(SubmittedValueMaterializationError::Public(
                PublicError::validation(ValidationIssues::one(validation_issue(code, path))),
            ))
        }
        Err(MaterializationError::Integrity) => Err(SubmittedValueMaterializationError::Integrity),
    }
}

fn materialize_value(
    schema: &SchemaIr,
    value_type: &ValueType,
    value: &SubmittedValue,
    path: &mut Vec<ValidationPathSegment>,
) -> Result<CanonicalValue, MaterializationError> {
    materialize_value_with_fallback(schema, None, value_type, value, path)
}

fn materialize_value_with_fallback(
    schema: &SchemaIr,
    fallback_schema: Option<&SchemaIr>,
    value_type: &ValueType,
    value: &SubmittedValue,
    path: &mut Vec<ValidationPathSegment>,
) -> Result<CanonicalValue, MaterializationError> {
    if matches!(value, SubmittedValue::Null) {
        return if value_type.is_optional() {
            Ok(CanonicalValue::Null)
        } else {
            Err(public_materialization(ValidationCode::TypeMismatch, path))
        };
    }
    if let Some(inner) = value_type.optional_inner() {
        return materialize_value_with_fallback(schema, fallback_schema, inner, value, path);
    }
    match (value_type.tag(), value) {
        (ValueTypeTag::Bool, SubmittedValue::Bool(value)) => Ok(CanonicalValue::Bool(*value)),
        (ValueTypeTag::I64, SubmittedValue::I64(value)) => Ok(CanonicalValue::I64(*value)),
        (ValueTypeTag::I64, SubmittedValue::U64(value)) => i64::try_from(*value)
            .map(CanonicalValue::I64)
            .map_err(|_| public_materialization(ValidationCode::OutOfRange, path)),
        (ValueTypeTag::U64, SubmittedValue::U64(value)) => Ok(CanonicalValue::U64(*value)),
        (ValueTypeTag::U64, SubmittedValue::I64(value)) => u64::try_from(*value)
            .map(CanonicalValue::U64)
            .map_err(|_| public_materialization(ValidationCode::OutOfRange, path)),
        (ValueTypeTag::Timestamp, SubmittedValue::Timestamp(value)) => {
            Ok(CanonicalValue::Timestamp(*value))
        }
        (ValueTypeTag::Date, SubmittedValue::Date(value)) => Ok(CanonicalValue::Date(*value)),
        (ValueTypeTag::Uuid, SubmittedValue::Uuid(value)) => Ok(CanonicalValue::Uuid(*value)),
        (ValueTypeTag::Uuid, SubmittedValue::String(value)) => parse_natural_uuid(value.as_str())
            .map(CanonicalValue::Uuid)
            .ok_or_else(|| public_materialization(ValidationCode::InvalidValue, path)),
        (ValueTypeTag::Decimal, SubmittedValue::Decimal(actual)) => {
            let spec = value_type
                .decimal_spec()
                .ok_or(MaterializationError::Integrity)?;
            if actual.scale() != spec.scale()
                || actual
                    .precision()
                    .is_some_and(|precision| precision != spec.precision())
            {
                return Err(public_materialization(ValidationCode::OutOfRange, path));
            }
            Decimal::new(spec, actual.coefficient())
                .map(CanonicalValue::Decimal)
                .map_err(|_| public_materialization(ValidationCode::OutOfRange, path))
        }
        (ValueTypeTag::Decimal, SubmittedValue::String(actual)) => {
            let spec = value_type
                .decimal_spec()
                .ok_or(MaterializationError::Integrity)?;
            let (coefficient, scale) = parse_natural_decimal(actual.as_str())
                .ok_or_else(|| public_materialization(ValidationCode::InvalidValue, path))?;
            if scale != spec.scale() {
                return Err(public_materialization(ValidationCode::OutOfRange, path));
            }
            Decimal::new(spec, coefficient)
                .map(CanonicalValue::Decimal)
                .map_err(|_| public_materialization(ValidationCode::OutOfRange, path))
        }
        (ValueTypeTag::Money, SubmittedValue::Money(actual)) => {
            let currency = value_type
                .currency()
                .ok_or(MaterializationError::Integrity)?;
            if actual.currency() != currency {
                return Err(public_materialization(ValidationCode::InvalidValue, path));
            }
            let spec = DecimalSpec::new(MAX_DECIMAL_PRECISION, 2)
                .map_err(|_| MaterializationError::Integrity)?;
            if actual.amount().scale() != spec.scale()
                || actual
                    .amount()
                    .precision()
                    .is_some_and(|precision| precision != spec.precision())
            {
                return Err(public_materialization(ValidationCode::OutOfRange, path));
            }
            let amount = Decimal::new(spec, actual.amount().coefficient())
                .map_err(|_| public_materialization(ValidationCode::OutOfRange, path))?;
            Ok(CanonicalValue::Money(Money::new(currency, amount)))
        }
        (ValueTypeTag::Money, SubmittedValue::String(actual)) => {
            let currency = value_type
                .currency()
                .ok_or(MaterializationError::Integrity)?;
            let (coefficient, scale) = parse_natural_money(actual.as_str(), currency)
                .ok_or_else(|| public_materialization(ValidationCode::InvalidValue, path))?;
            let spec = DecimalSpec::new(MAX_DECIMAL_PRECISION, 2)
                .map_err(|_| MaterializationError::Integrity)?;
            if scale != spec.scale() {
                return Err(public_materialization(ValidationCode::OutOfRange, path));
            }
            let amount = Decimal::new(spec, coefficient)
                .map_err(|_| public_materialization(ValidationCode::OutOfRange, path))?;
            Ok(CanonicalValue::Money(Money::new(currency, amount)))
        }
        (ValueTypeTag::String, SubmittedValue::String(actual)) => {
            if value_type
                .byte_bound()
                .is_some_and(|maximum| actual.len() > maximum)
            {
                Err(public_materialization(ValidationCode::TooLong, path))
            } else {
                Ok(CanonicalValue::String(actual.clone()))
            }
        }
        (ValueTypeTag::Bytes, SubmittedValue::Bytes(actual)) => {
            if value_type
                .byte_bound()
                .is_some_and(|maximum| actual.len() > maximum)
            {
                Err(public_materialization(ValidationCode::TooLong, path))
            } else {
                Ok(CanonicalValue::Bytes(actual.clone()))
            }
        }
        (ValueTypeTag::Enum, SubmittedValue::Enum(actual)) => {
            let expected_type = value_type
                .enum_type_id()
                .ok_or(MaterializationError::Integrity)?;
            let enumeration = schema
                .enumeration(expected_type)
                .ok_or(MaterializationError::Integrity)?;
            let variant = match (actual.type_id(), actual.variant_id(), actual.name()) {
                (Some(type_id), Some(variant_id), name) => {
                    if type_id != expected_type {
                        return Err(public_materialization(ValidationCode::TypeMismatch, path));
                    }
                    let Some(variant) = enumeration
                        .variants()
                        .iter()
                        .find(|variant| variant.id() == variant_id)
                    else {
                        return Err(public_materialization(ValidationCode::InvalidValue, path));
                    };
                    if let Some(name) = name {
                        let fallback_matches = fallback_schema
                            .and_then(|s| s.enumeration(expected_type))
                            .and_then(|e| e.variants().iter().find(|v| v.id() == variant_id))
                            .is_some_and(|v| v.name() == name.as_str());
                        if name.as_str() != variant.name() && !fallback_matches {
                            return Err(public_materialization(ValidationCode::InvalidValue, path));
                        }
                    }
                    variant
                }
                (None, None, Some(name)) => {
                    let fallback_id = fallback_schema
                        .and_then(|s| s.enumeration(expected_type))
                        .and_then(|e| e.variants().iter().find(|v| v.name() == name.as_str()))
                        .map(|variant| variant.id());
                    let Some(variant) = enumeration.variants().iter().find(|variant| {
                        variant.name() == name.as_str() || Some(variant.id()) == fallback_id
                    }) else {
                        return Err(public_materialization(ValidationCode::InvalidValue, path));
                    };
                    variant
                }
                _ => return Err(MaterializationError::Integrity),
            };
            Ok(CanonicalValue::Enum {
                type_id: expected_type,
                variant_id: variant.id(),
            })
        }
        (ValueTypeTag::Enum, SubmittedValue::String(actual)) => {
            let expected_type = value_type
                .enum_type_id()
                .ok_or(MaterializationError::Integrity)?;
            let enumeration = schema
                .enumeration(expected_type)
                .ok_or(MaterializationError::Integrity)?;
            let fallback_id = fallback_schema
                .and_then(|s| s.enumeration(expected_type))
                .and_then(|e| e.variants().iter().find(|v| v.name() == actual.as_str()))
                .map(|variant| variant.id());
            let variant = enumeration
                .variants()
                .iter()
                .find(|variant| {
                    variant.name() == actual.as_str() || Some(variant.id()) == fallback_id
                })
                .ok_or_else(|| public_materialization(ValidationCode::InvalidValue, path))?;
            Ok(CanonicalValue::Enum {
                type_id: expected_type,
                variant_id: variant.id(),
            })
        }
        (ValueTypeTag::List, SubmittedValue::List(values)) => {
            let Some((element, maximum)) = value_type.list_parts() else {
                return Err(MaterializationError::Integrity);
            };
            if values.len() > maximum {
                return Err(public_materialization(ValidationCode::TooManyItems, path));
            }
            let mut materialized = Vec::with_capacity(values.len());
            for (index, item) in values.values().iter().enumerate() {
                let pushed = path.len() < MAX_VALIDATION_PATH_SEGMENTS;
                if pushed {
                    path.push(ValidationPathSegment::ListIndex(index as u32));
                }
                let result = materialize_value(schema, element, item, path);
                if pushed {
                    path.pop();
                }
                materialized.push(result?);
            }
            CanonicalList::new(materialized)
                .map(CanonicalValue::List)
                .map_err(|_| MaterializationError::Integrity)
        }
        (ValueTypeTag::Record, SubmittedValue::Record(record)) => {
            let record_schema =
                resolve_record_schema(schema, value_type).ok_or(MaterializationError::Integrity)?;
            materialize_exact_record(schema, record_schema, record, path)
                .map(CanonicalValue::Record)
        }
        (ValueTypeTag::Vector, SubmittedValue::Vector(vector)) => {
            let expected = value_type
                .vector_dimension()
                .ok_or(MaterializationError::Integrity)?;
            if vector.dimension() != expected.get() {
                return Err(public_materialization(ValidationCode::TypeMismatch, path));
            }
            Ok(CanonicalValue::Vector(vector.clone()))
        }
        (ValueTypeTag::Patch, SubmittedValue::Record(record)) => {
            let inner = value_type
                .patch_inner()
                .ok_or(MaterializationError::Integrity)?;
            let mut op_value: Option<&SubmittedValue> = None;
            let mut set_value: Option<&SubmittedValue> = None;
            for field in record.fields() {
                match (field.identity().field_id(), field.identity().name()) {
                    (None, Some(name)) if name.as_str() == "op" => {
                        if op_value.replace(field.value()).is_some() {
                            return Err(public_materialization(
                                ValidationCode::DuplicateField,
                                path,
                            ));
                        }
                    }
                    (Some(id), Some(name))
                        if id.get() == riffdb_contract_ir::PATCH_OP_FIELD_ID
                            && name.as_str() == "op" =>
                    {
                        if op_value.replace(field.value()).is_some() {
                            return Err(public_materialization(
                                ValidationCode::DuplicateField,
                                path,
                            ));
                        }
                    }
                    (None, Some(name)) if name.as_str() == "value" => {
                        if set_value.replace(field.value()).is_some() {
                            return Err(public_materialization(
                                ValidationCode::DuplicateField,
                                path,
                            ));
                        }
                    }
                    (Some(id), Some(name))
                        if id.get() == riffdb_contract_ir::PATCH_VALUE_FIELD_ID
                            && name.as_str() == "value" =>
                    {
                        if set_value.replace(field.value()).is_some() {
                            return Err(public_materialization(
                                ValidationCode::DuplicateField,
                                path,
                            ));
                        }
                    }
                    _ => {
                        return Err(public_materialization(ValidationCode::UnknownField, path));
                    }
                }
            }
            let Some(SubmittedValue::String(op)) = op_value else {
                return Err(public_materialization(ValidationCode::InvalidValue, path));
            };
            let op_field_id = FieldId::new(riffdb_contract_ir::PATCH_OP_FIELD_ID)
                .ok_or(MaterializationError::Integrity)?;
            match op.as_str() {
                "keep" => {
                    if set_value.is_some() {
                        return Err(public_materialization(ValidationCode::UnknownField, path));
                    }
                    CanonicalRecord::new(vec![(
                        op_field_id,
                        CanonicalValue::U64(riffdb_contract_ir::PATCH_OP_KEEP),
                    )])
                    .map(CanonicalValue::Record)
                    .map_err(|_| MaterializationError::Integrity)
                }
                "clear" => {
                    if set_value.is_some() {
                        return Err(public_materialization(ValidationCode::UnknownField, path));
                    }
                    CanonicalRecord::new(vec![(
                        op_field_id,
                        CanonicalValue::U64(riffdb_contract_ir::PATCH_OP_CLEAR),
                    )])
                    .map(CanonicalValue::Record)
                    .map_err(|_| MaterializationError::Integrity)
                }
                "set" => {
                    let Some(raw_inner) = set_value else {
                        return Err(public_materialization(
                            ValidationCode::MissingRequiredValue,
                            path,
                        ));
                    };
                    let materialized = materialize_value_with_fallback(
                        schema,
                        fallback_schema,
                        inner,
                        raw_inner,
                        path,
                    )?;
                    let val_field_id = FieldId::new(riffdb_contract_ir::PATCH_VALUE_FIELD_ID)
                        .ok_or(MaterializationError::Integrity)?;
                    CanonicalRecord::new(vec![
                        (
                            op_field_id,
                            CanonicalValue::U64(riffdb_contract_ir::PATCH_OP_SET),
                        ),
                        (val_field_id, materialized),
                    ])
                    .map(CanonicalValue::Record)
                    .map_err(|_| MaterializationError::Integrity)
                }
                _ => Err(public_materialization(ValidationCode::InvalidValue, path)),
            }
        }
        _ => Err(public_materialization(ValidationCode::TypeMismatch, path)),
    }
}

pub(crate) fn parse_natural_uuid(text: &str) -> Option<[u8; 16]> {
    if text.len() != 36
        || text.as_bytes().get(8) != Some(&b'-')
        || text.as_bytes().get(13) != Some(&b'-')
        || text.as_bytes().get(18) != Some(&b'-')
        || text.as_bytes().get(23) != Some(&b'-')
    {
        return None;
    }
    let mut bytes = [0_u8; 16];
    let mut output = 0;
    let mut high = None;
    for byte in text.bytes() {
        if byte == b'-' {
            continue;
        }
        let nibble = match byte {
            b'0'..=b'9' => byte - b'0',
            b'a'..=b'f' => byte - b'a' + 10,
            _ => return None,
        };
        if let Some(high) = high.take() {
            *bytes.get_mut(output)? = high << 4 | nibble;
            output += 1;
        } else {
            high = Some(nibble);
        }
    }
    (output == bytes.len() && high.is_none()).then_some(bytes)
}

pub(crate) fn parse_natural_decimal(text: &str) -> Option<(i128, u8)> {
    if text.is_empty() || text.len() > 48 || text.starts_with('+') {
        return None;
    }
    if let Some((coeff_str, scale_str)) = text.split_once("e-").or_else(|| text.split_once("E-")) {
        let coefficient = coeff_str.parse::<i128>().ok()?;
        let scale = scale_str.parse::<u8>().ok()?;
        if scale > 38 {
            return None;
        }
        return Some((coefficient, scale));
    }
    let (negative, unsigned) = text
        .strip_prefix('-')
        .map_or((false, text), |value| (true, value));
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if whole.is_empty()
        || !whole.bytes().all(|byte| byte.is_ascii_digit())
        || (!fraction.is_empty() && !fraction.bytes().all(|byte| byte.is_ascii_digit()))
        || unsigned.ends_with('.')
        || (whole.len() > 1 && whole.starts_with('0'))
    {
        return None;
    }
    let digit_count = whole.len().saturating_add(fraction.len());
    if digit_count == 0 || digit_count > 38 || fraction.len() > 38 {
        return None;
    }
    let digits = format!("{whole}{fraction}");
    let magnitude = digits.parse::<i128>().ok()?;
    if negative && magnitude == 0 {
        return None;
    }
    let coefficient = if negative {
        magnitude.checked_neg()?
    } else {
        magnitude
    };
    let scale = u8::try_from(fraction.len()).ok()?;
    Some((coefficient, scale))
}

pub(crate) fn parse_natural_money(
    text: &str,
    expected_currency: riffdb_types::CurrencyCode,
) -> Option<(i128, u8)> {
    let code = expected_currency.to_string();
    let amount = if let Some(rest) = text.strip_prefix(code.as_str()) {
        rest.strip_prefix(' ').or_else(|| rest.strip_prefix(':'))?
    } else {
        text
    };
    parse_natural_decimal(amount)
}

fn materialize_exact_record(
    schema: &SchemaIr,
    record_schema: &RecordSchema,
    submitted: &SubmittedRecord,
    path: &mut Vec<ValidationPathSegment>,
) -> Result<CanonicalRecord, MaterializationError> {
    let field_resolver = SubmittedFieldResolver::new(record_schema, record_schema);
    let mut values = BTreeMap::new();
    for field in submitted.fields() {
        let field_id = field_resolver.resolve(field.identity()).map_err(|code| {
            let mut issue_path = path.clone();
            if let Some(field_id) = field.identity().field_id()
                && issue_path.len() < MAX_VALIDATION_PATH_SEGMENTS
            {
                issue_path.push(ValidationPathSegment::Field(field_id));
            }
            MaterializationError::Public(code, issue_path)
        })?;
        if values.contains_key(&field_id) {
            let mut issue_path = path.clone();
            push_path_field(&mut issue_path, field_id);
            return Err(MaterializationError::Public(
                ValidationCode::DuplicateField,
                issue_path,
            ));
        }
        let declared = record_schema
            .field(field_id)
            .ok_or(MaterializationError::Integrity)?;
        let pushed = path.len() < MAX_VALIDATION_PATH_SEGMENTS;
        if pushed {
            path.push(ValidationPathSegment::Field(field_id));
        }
        let result = materialize_value(schema, declared.value_type(), field.value(), path);
        if pushed {
            path.pop();
        }
        values.insert(field_id, result?);
    }

    let mut canonical = Vec::with_capacity(record_schema.fields().len());
    for declared in record_schema.fields() {
        if let Some(value) = values.remove(&declared.id()) {
            canonical.push((declared.id(), value));
        } else if declared.value_type().is_optional() {
            canonical.push((declared.id(), CanonicalValue::Null));
        } else {
            let mut issue_path = path.clone();
            push_path_field(&mut issue_path, declared.id());
            return Err(MaterializationError::Public(
                ValidationCode::MissingRequiredValue,
                issue_path,
            ));
        }
    }
    CanonicalRecord::new(canonical).map_err(|_| MaterializationError::Integrity)
}

fn resolve_record_schema<'a>(
    schema: &'a SchemaIr,
    value_type: &ValueType,
) -> Option<&'a RecordSchema> {
    match value_type.record_ref()? {
        RecordTypeRef::Entity(id) => schema.entity(*id).map(|entity| entity.record()),
        RecordTypeRef::Event(id) => schema.event(*id).map(|event| event.payload()),
        RecordTypeRef::CommandInput(_)
        | RecordTypeRef::CommandOutcome { .. }
        | RecordTypeRef::ProjectionResult(_) => None,
    }
}

struct SubmittedFieldResolver<'a> {
    selected: &'a RecordSchema,
    active: &'a RecordSchema,
    names: BTreeMap<&'a str, FieldId>,
}

impl<'a> SubmittedFieldResolver<'a> {
    fn new(selected: &'a RecordSchema, active: &'a RecordSchema) -> Self {
        let mut names = selected
            .fields()
            .iter()
            .map(|field| (field.name(), field.id()))
            .collect::<BTreeMap<_, _>>();
        for field in active.fields() {
            names.insert(field.name(), field.id());
        }
        Self {
            selected,
            active,
            names,
        }
    }

    fn resolve(&self, identity: &SubmittedFieldIdentity) -> Result<FieldId, ValidationCode> {
        let by_id = identity
            .field_id()
            .filter(|field_id| self.contains_id(*field_id));
        let by_name = identity
            .name()
            .and_then(|name| self.names.get(name.as_str()).copied());

        match (identity.field_id(), identity.name(), by_id, by_name) {
            (Some(_), None, Some(field_id), None) => Ok(field_id),
            (None, Some(_), None, Some(field_id)) => Ok(field_id),
            (Some(_), Some(_), Some(id), Some(named)) if id == named => Ok(id),
            (Some(_), Some(_), None, None)
            | (Some(_), None, None, None)
            | (None, Some(_), None, None) => Err(ValidationCode::UnknownField),
            (Some(_), Some(_), _, _) => Err(ValidationCode::InvalidValue),
            _ => Err(ValidationCode::UnknownField),
        }
    }

    fn known_component(&self, identity: &SubmittedFieldIdentity) -> Option<FieldId> {
        identity
            .field_id()
            .filter(|field_id| self.contains_id(*field_id))
            .or_else(|| {
                identity
                    .name()
                    .and_then(|name| self.names.get(name.as_str()).copied())
            })
    }

    fn contains_id(&self, field_id: FieldId) -> bool {
        self.active.field(field_id).is_some() || self.selected.field(field_id).is_some()
    }
}

fn identity_issue(
    code: ValidationCode,
    identity: &SubmittedFieldIdentity,
    resolver: &SubmittedFieldResolver<'_>,
) -> ValidationIssue {
    let field_id = resolver.known_component(identity).or(identity.field_id());
    field_id.map_or_else(
        || ValidationIssue::new(code, ValidationPath::root()),
        |field_id| field_issue(code, field_id),
    )
}

fn public_materialization(
    code: ValidationCode,
    path: &[ValidationPathSegment],
) -> MaterializationError {
    MaterializationError::Public(code, path.to_vec())
}

fn validation_issue(code: ValidationCode, path: Vec<ValidationPathSegment>) -> ValidationIssue {
    let path = ValidationPath::new(path).unwrap_or_else(|_| ValidationPath::root());
    ValidationIssue::new(code, path)
}

fn push_path_field(path: &mut Vec<ValidationPathSegment>, field_id: FieldId) {
    if path.len() < MAX_VALIDATION_PATH_SEGMENTS {
        path.push(ValidationPathSegment::Field(field_id));
    }
}

fn push_issue(issues: &mut Vec<ValidationIssue>, issue: ValidationIssue) {
    if issues.len() < MAX_VALIDATION_ISSUES {
        issues.push(issue);
    }
}

fn field_issue(code: ValidationCode, field_id: FieldId) -> ValidationIssue {
    let path = ValidationPath::new(vec![ValidationPathSegment::Field(field_id)])
        .unwrap_or_else(|_| ValidationPath::root());
    ValidationIssue::new(code, path)
}

fn invalid_root(code: ValidationCode) -> PublicError {
    PublicError::validation(ValidationIssues::one(ValidationIssue::new(
        code,
        ValidationPath::root(),
    )))
}

fn extract_idempotency_key(
    plan: &CommandPlan,
    normalized: &CanonicalRecord,
) -> Result<IdempotencyKey, ()> {
    let field = plan.idempotency_input().ok_or(())?;
    let value = normalized
        .fields()
        .binary_search_by_key(&field, |(candidate, _)| *candidate)
        .ok()
        .map(|index| &normalized.fields()[index].1)
        .ok_or(())?;
    let value = match value {
        CanonicalValue::String(value) => value.as_str().to_owned(),
        CanonicalValue::Uuid(value) => canonical_uuid_text(value),
        _ => return Err(()),
    };
    IdempotencyKey::new(value).map_err(|_| ())
}

fn extract_submitted_idempotency_key(
    plan: &CommandPlan,
    schema: &SchemaIr,
    submitted: &SubmittedRecord,
) -> Result<IdempotencyKey, InputPreparationError> {
    let target = plan
        .idempotency_input()
        .ok_or(InputPreparationError::Integrity)?;
    let record = plan.input().record();
    let resolver = SubmittedFieldResolver::new(record, record);
    let mut candidate = None;
    for field in submitted.fields() {
        match resolver.resolve(field.identity()) {
            Ok(field_id) if field_id == target && candidate.is_none() => {
                candidate = Some(field.value());
            }
            Ok(field_id) if field_id == target => {
                candidate = None;
                break;
            }
            Ok(_) | Err(_) => {}
        }
    }
    if let Some(value) = candidate {
        let value = match value {
            SubmittedValue::String(value) => Some(value.as_str().to_owned()),
            SubmittedValue::Uuid(value) => Some(canonical_uuid_text(value)),
            _ => None,
        };
        if let Some(value) = value
            && let Ok(key) = IdempotencyKey::new(value)
        {
            return Ok(key);
        }
    }

    let normalized = normalize_command_input(plan, schema, plan, submitted)?;
    extract_idempotency_key(plan, &normalized).map_err(|()| InputPreparationError::Integrity)
}

fn canonical_uuid_text(bytes: &[u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15]
    )
}

fn map_committed_outcome(
    outcome: CommittedOutcome,
    expected_plan: &CatalogExecutablePlanRequest,
    tool_name: Option<&McpCommandToolNameV2>,
    internal_failure: impl Fn(InternalDefect) -> ServiceFailure,
    map_declared_outcome: impl FnOnce(OutcomeId, CanonicalRecord) -> ServiceResult<DeclaredOutcomeView>,
) -> ServiceResult<(JournaledCommandResult, ServiceAuditLinkV1)> {
    let completion = match outcome.disposition() {
        CommittedOutcomeDisposition::FirstCommit => JournaledCompletion::Committed,
        CommittedOutcomeDisposition::Replay => JournaledCompletion::Replayed,
    };
    let durability = map_committed_durability(&outcome, &internal_failure)?;
    let stored = outcome.stored_outcome();
    if stored.plan().contract_lineage() != expected_plan.lineage()
        || stored.plan().contract_version() != expected_plan.version()
        || stored.plan().contract_bundle_hash() != expected_plan.bundle_hash()
        || stored.plan().command_id() != expected_plan.command_id()
        || stored.plan().command_plan_hash() != expected_plan.plan_hash()
    {
        return Err(internal_failure(InternalDefect::ProofMismatch));
    }
    let declared_outcome = map_declared_outcome(
        stored.declared_outcome().outcome_id(),
        stored.declared_outcome().value().clone(),
    )?;
    let tool_name = tool_name.ok_or_else(|| internal_failure(InternalDefect::ProofMismatch))?;
    let digest = stored.identity().caller_key_digest();
    let digest =
        OutcomeLocatorDigestEvidence::new(digest.scheme(), digest.key_id(), *digest.as_bytes())
            .map_err(|_| internal_failure(InternalDefect::ProofMismatch))?;
    let outcome_locator = OutcomeResourceLocator::mint(
        stored.identity().principal_id().clone(),
        stored.plan().contract_lineage().clone(),
        stored.plan().command_id(),
        tool_name,
        digest,
    )
    .map_err(|_| internal_failure(InternalDefect::ProofMismatch))?;
    let result = JournaledCommandResult::new(
        completion,
        stored.commit_sequence(),
        declared_outcome,
        stored.provenance_id(),
        durability,
        outcome_locator,
    )
    .map_err(|_| internal_failure(InternalDefect::ProofMismatch))?;
    let link = ServiceAuditLinkV1::Command {
        commit_sequence: result.commit_sequence(),
        provenance_id: result.provenance_id(),
    };
    Ok((result, link))
}

fn map_committed_durability(
    outcome: &CommittedOutcome,
    internal_failure: impl FnOnce(InternalDefect) -> ServiceFailure,
) -> ServiceResult<CommandDurability> {
    match outcome.durability() {
        Ok(CoordinatorDurability::Sync) => Ok(CommandDurability::Synchronous),
        Ok(CoordinatorDurability::Group) => Ok(CommandDurability::Group),
        Err(_) => Err(internal_failure(InternalDefect::ProofMismatch)),
    }
}

fn declared_outcome_view(
    service: &RiffDbServiceInner,
    operation: ServiceOperationV1,
    outcome_catalog: &CheckedOutcomeCatalog,
    outcome_id: OutcomeId,
    value: CanonicalRecord,
) -> ServiceResult<DeclaredOutcomeView> {
    let integrity_failure = || {
        if matches!(
            operation,
            ServiceOperationV1::ResolveCommandOutcome | ServiceOperationV1::RecoverCommandOutcome
        ) {
            service.providers.health.fail_authoritative_readiness(
                AuthoritativeReadinessFailure::Integrity(
                    crate::StorageCorruption::StoredRecordCorruption,
                ),
            );
            service.internal_failure(operation, InternalDefect::LowerIntegrity)
        } else {
            service.internal_failure(operation, InternalDefect::ProofMismatch)
        }
    };
    let contract = outcome_catalog.bundle.bundle();
    let schema = contract
        .commands()
        .iter()
        .find(|command| command.command_id() == outcome_catalog.command_id)
        .and_then(|command| {
            command
                .outcomes()
                .iter()
                .find(|candidate| candidate.id() == outcome_id)
        })
        .ok_or_else(integrity_failure)?;
    match DeclaredOutcomeView::from_checked_schema(
        outcome_catalog.plan.clone(),
        contract.schema(),
        schema,
        value.clone(),
    ) {
        Ok(view) => Ok(view),
        Err(_) => {
            // If `outcome_catalog.bundle` is an older contract version (`v_old < v_active`)
            // and the stored outcome is valid under `v_active` (for example, carrying an
            // enum variant added in `v_active`), fail closed with `ContractMismatch`
            // without fencing authoritative readiness!
            if outcome_catalog.bundle.contract_version()
                < outcome_catalog.active_bundle.contract_version()
            {
                let active_contract = outcome_catalog.active_bundle.bundle();
                if let Some(active_schema) = active_contract
                    .commands()
                    .iter()
                    .find(|command| command.command_id() == outcome_catalog.command_id)
                    .and_then(|command| {
                        command
                            .outcomes()
                            .iter()
                            .find(|candidate| candidate.id() == outcome_id)
                    })
                    && DeclaredOutcomeView::from_checked_schema(
                        outcome_catalog.plan.clone(),
                        active_contract.schema(),
                        active_schema,
                        value,
                    )
                    .is_ok()
                {
                    return Err(PublicError::contract_mismatch(
                        outcome_catalog.active_bundle.contract_version(),
                    )
                    .into());
                }
            }
            Err(integrity_failure())
        }
    }
}

#[derive(Clone, Copy)]
enum TerminalKind {
    Ordinary,
    DurableFailure,
    OutcomeUncertain,
    KnownCommitMappingFailure,
}

impl TerminalKind {
    const fn phase(self, failure: &ServiceFailure) -> ServiceAuditPhaseV1 {
        match self {
            Self::OutcomeUncertain => ServiceAuditPhaseV1::OutcomeUncertain,
            Self::KnownCommitMappingFailure => ServiceAuditPhaseV1::Failed,
            Self::Ordinary | Self::DurableFailure => match failure {
                ServiceFailure::Cancelled | ServiceFailure::DeadlineExceeded => {
                    ServiceAuditPhaseV1::Cancelled
                }
                ServiceFailure::Public(_)
                | ServiceFailure::ResponseTooLarge
                | ServiceFailure::EmergencyInternal(_) => ServiceAuditPhaseV1::Failed,
            },
        }
    }

    const fn audit_failure_is_outcome_unknown(self) -> bool {
        matches!(
            self,
            Self::DurableFailure | Self::OutcomeUncertain | Self::KnownCommitMappingFailure
        )
    }
}

async fn terminate_mutation(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: Option<&BegunInvocation>,
    targets: &ServiceAuditTargetsV1,
    failure: ServiceFailure,
    terminal: TerminalKind,
) -> ServiceFailure {
    if let Some(begun) = begun {
        return finish_failure(service, context, begun, failure, terminal).await;
    }
    if let Err(error) = service
        .append_prestart_terminal_if_intrinsic(
            context,
            ServiceOperationV1::ExecuteCommand,
            targets.clone(),
            AuditScope::Intrinsic,
            terminal.phase(&failure),
        )
        .await
    {
        // A capacity refusal of the audit keeps the command's own capacity
        // refusal, or reports its own (`ADR-0420` decision 8).
        return match (is_capacity_overload(&failure), is_capacity_overload(&error)) {
            (true, true) => failure,
            (_, true) => error,
            _ => PublicError::storage_unavailable().into(),
        };
    }
    failure
}

async fn finish_success(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    link: ServiceAuditLinkV1,
    known_durable: bool,
) -> ServiceResult<()> {
    if let Err(audit_failure) = begun
        .finish(service, context, ServiceAuditPhaseV1::Succeeded, link)
        .await
    {
        // ADR-0205 Decision 7: preserve the terminal-audit append's exact cause
        // instead of replacing it with an unconditional subsystem cause.
        service.note_audit_failure_with_cause(begun.operation(), audit_failure.cause());
        return Err(if known_durable {
            PublicError::outcome_unknown().into()
        } else {
            PublicError::storage_unavailable().into()
        });
    }
    Ok(())
}

async fn finish_failure(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    failure: ServiceFailure,
    terminal: TerminalKind,
) -> ServiceFailure {
    finish_failure_with_link(
        service,
        context,
        begun,
        failure,
        terminal,
        ServiceAuditLinkV1::None,
    )
    .await
}

async fn finish_failure_with_link(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    failure: ServiceFailure,
    terminal: TerminalKind,
    link: ServiceAuditLinkV1,
) -> ServiceFailure {
    if failure
        .public_error()
        .is_some_and(|error| error.kind() == PublicErrorKind::PrimaryFenced)
    {
        return match begun.finish_primary_fence_denial(service, context).await {
            Ok(()) => failure,
            Err(_) => PublicError::storage_unavailable().into(),
        };
    }
    if let Err(audit_failure) = begun
        .finish(service, context, terminal.phase(&failure), link)
        .await
    {
        // ADR-0205 Decision 7: preserve the terminal-audit append's exact cause
        // instead of replacing it with an unconditional subsystem cause. A
        // terminal audit is noted as a capacity refusal (ADR-0420 decision 8),
        // which never counts toward the readiness stop, only when its own
        // failure carries that cause: the command's refusal is not evidence
        // about why the audit failed.
        service.note_audit_failure_with_cause(begun.operation(), audit_failure.cause());
        // F-108: an already-durable or outcome-uncertain command MUST report
        // `outcome_unknown` if its terminal audit fails; otherwise preserve
        // typed capacity overload and non-retryable internal defects so a
        // coordinator stop is never rewritten into a retryable loop.
        if terminal.audit_failure_is_outcome_unknown() {
            return PublicError::outcome_unknown().into();
        }
        // ADR-0420 decision 8: a terminal audit storage refused for capacity
        // keeps the command's own capacity refusal, or reports its own; it
        // never becomes `StorageUnavailable`.
        if let AuditFailureCause::StorageCapacity(reason) = audit_failure.cause() {
            if is_capacity_overload(&failure) {
                return failure;
            }
            return service.storage_capacity_refusal(reason).into();
        }
        // ADR-0374 decision 4: a reused `request_id` names another request's
        // durable audit lifecycle, so the fused `Started` + terminal pair of a
        // start that never became durable conflicts exactly as the command's
        // own commit did. Nothing was written and no retry under the same
        // request can succeed: keep the command's own typed refusal instead
        // of rewriting it into a retryable `StorageUnavailable`.
        if audit_failure.cause() == AuditFailureCause::RequestConflict
            && begun.is_deferred_start_pending()
        {
            return failure;
        }
        if is_capacity_overload(&failure)
            || failure
                .public_error()
                .is_some_and(|error| error.kind() == PublicErrorKind::InternalDefect)
        {
            return failure;
        }
        return PublicError::storage_unavailable().into();
    }
    failure
}

fn outcome_authorization_matches(
    service: &RiffDbServiceInner,
    authorization: &AuthorizedOperation,
    expected_request: &OperationRequest,
    expected_partition: Option<&ScopedPartitionV1>,
) -> bool {
    let obligations = authorization.obligations();
    let partition_matches = match (expected_partition, obligations.partition_constraint()) {
        (None, None) => true,
        (Some(expected), Some(PartitionConstraint::Exact(actual))) => actual == expected,
        _ => false,
    };
    authorization.database_id() == service.identity.database_id()
        && authorization.environment() == service.identity.environment()
        && authorization.request() == expected_request
        && authorization.operation() == expected_request.operation()
        && matches!(
            authorization.operation(),
            ServiceOperationV1::ResolveCommandOutcome | ServiceOperationV1::RecoverCommandOutcome
        )
        && obligations.effective_tenant_scope() == &TenantScope::Global
        && partition_matches
        && obligations.field_mask().is_none()
        && obligations.row_limit().is_none()
        && obligations.output_classification()
            == OutputClassification::PolicyFilteredApplicationData
}

fn input_error(
    service: &RiffDbServiceInner,
    operation: ServiceOperationV1,
    error: InputPreparationError,
) -> ServiceFailure {
    match error {
        InputPreparationError::Public(error) => error.into(),
        InputPreparationError::Integrity => {
            service.internal_failure(operation, InternalDefect::ProofMismatch)
        }
    }
}

fn evaluation_error(
    service: &RiffDbServiceInner,
    operation: ServiceOperationV1,
    error: EvaluationError,
) -> ServiceFailure {
    match error {
        EvaluationError::Arithmetic => invalid_root(ValidationCode::OutOfRange).into(),
        EvaluationError::InvalidInput => invalid_root(ValidationCode::InvalidValue).into(),
        EvaluationError::Integrity => {
            service.internal_failure(operation, InternalDefect::ProofMismatch)
        }
    }
}

fn map_catalog_error(
    service: &RiffDbServiceInner,
    operation: ServiceOperationV1,
    error: CatalogError,
) -> ServiceFailure {
    match error.kind() {
        CatalogErrorKind::Storage => PublicError::storage_unavailable().into(),
        _ => service.internal_failure(operation, InternalDefect::LowerIntegrity),
    }
}

fn map_controlled_wait(error: ControlledWaitError) -> ServiceFailure {
    match error {
        ControlledWaitError::Cancelled => ServiceFailure::Cancelled,
        ControlledWaitError::DeadlineExceeded => ServiceFailure::DeadlineExceeded,
    }
}

fn map_port_admission(error: PortAdmissionError) -> ServiceFailure {
    match error {
        PortAdmissionError::Cancelled => ServiceFailure::Cancelled,
        PortAdmissionError::DeadlineExceeded => ServiceFailure::DeadlineExceeded,
        PortAdmissionError::Unavailable | PortAdmissionError::Stopped => {
            PublicError::storage_unavailable().into()
        }
    }
}

fn map_authoritative_error(
    service: &RiffDbServiceInner,
    operation: ServiceOperationV1,
    error: AuthoritativeReadError,
) -> ServiceFailure {
    match error {
        AuthoritativeReadError::Unavailable => PublicError::storage_unavailable().into(),
        AuthoritativeReadError::Cancelled => ServiceFailure::Cancelled,
        AuthoritativeReadError::DeadlineExceeded => ServiceFailure::DeadlineExceeded,
        // Retired history is a correct-request client outcome (RDB-HISTORY-0102),
        // never a lower-integrity failure.
        AuthoritativeReadError::HistoryPruned => PublicError::history_pruned().into(),
        AuthoritativeReadError::ContractMismatch {
            active_contract_version,
        } => PublicError::contract_mismatch(active_contract_version).into(),
        AuthoritativeReadError::InvalidInput | AuthoritativeReadError::InvalidContinuation => {
            invalid_root(ValidationCode::InvalidValue).into()
        }
        // A lower request outside the adapter's own bound or a request-scoped
        // defect is a programming defect, never evidence of damaged
        // authoritative state.
        AuthoritativeReadError::RequestDefect | AuthoritativeReadError::Integrity => {
            service.internal_failure(operation, InternalDefect::ProofMismatch)
        }
        AuthoritativeReadError::StorageCorruption(cause) => {
            service.storage_corruption_failure(operation, cause)
        }
    }
}

/// Admits one command's coordinator queue slot and retained-byte budget before
/// re-authorization and preparation construction.
///
/// Queue wait is bounded by `min(request_deadline − MIN_REMAINING, now + MAX_WAIT)`.
/// A deadline that elapses while still unadmitted is a typed overload
/// (`RDB-CAPACITY-0101`), not a details-free deadline. Cancellation during
/// admission remains [`ServiceFailure::Cancelled`]. Post-admission deadline and
/// uncertainty semantics are unchanged.
pub(crate) async fn admit_command_capacity_with_control(
    service: &RiffDbServiceInner,
    control: &RequestControl,
    ingress: riffdb_types::ServiceIngressKindV1,
    normalized: &CanonicalRecord,
) -> Result<CommandExecutionCapacityPermit, ServiceFailure> {
    admit_command_capacity(service, control, ingress, normalized).await
}

async fn admit_command_capacity(
    service: &RiffDbServiceInner,
    control: &RequestControl,
    ingress: riffdb_types::ServiceIngressKindV1,
    normalized: &CanonicalRecord,
) -> Result<CommandExecutionCapacityPermit, ServiceFailure> {
    let units = queued_preparation_units(normalized);
    let operation = ServiceOperationV1::ExecuteCommand;

    match service.executors.writer()?.command.try_reserve_capacity() {
        Ok(permit) => {
            // No queue wait: open the absolute window only if retained bytes wait.
            return attach_retained_bytes(
                service, control, permit, units, operation, ingress, None,
            )
            .await;
        }
        Err(CommandExecutionAdmissionError::Overloaded) => {}
        Err(error) => return Err(map_command_admission(service, error)),
    }

    // Pre-admission queue-delay shed: reject when the writer's EWMA estimate of
    // enqueue→start + service exceeds remaining client budget minus MIN_REMAINING.
    // A stale-zero estimate never sheds (writer has not completed a unit yet).
    // Pre-admission ⇒ zero durable audit (ADR-0071).
    let estimate_micros = service
        .executors
        .writer()?
        .command
        .estimated_queue_delay_micros();
    if estimate_micros > 0 {
        let remaining = control.deadline().saturating_duration_since(Instant::now());
        let remaining_after_floor = remaining.saturating_sub(COMMAND_ADMISSION_MIN_REMAINING);
        if Duration::from_micros(estimate_micros) > remaining_after_floor {
            record_capacity_rejected(
                service,
                operation,
                ingress,
                CapacityRejectionStage::QueueDepth,
            );
            return Err(PublicError::overloaded().into());
        }
    }

    // First wait is queue depth — open the absolute closed admission window here.
    let admission_deadline = match admission_deadline(control) {
        Ok(deadline) => deadline,
        Err(budget) => {
            record_capacity_rejected(
                service,
                operation,
                ingress,
                CapacityRejectionStage::QueueDepth,
            );
            return Err(budget.failure());
        }
    };

    match wait_for_admission_capacity(
        control,
        service.providers.deadline_scheduler.as_ref(),
        admission_deadline,
        service.executors.writer()?.command.reserve_capacity(),
    )
    .await
    {
        Ok(Ok(permit)) => {
            // Share remaining budget with retained-byte stage (not a second +150 ms).
            attach_retained_bytes(
                service,
                control,
                permit,
                units,
                operation,
                ingress,
                Some(admission_deadline),
            )
            .await
        }
        Ok(Err(error)) => Err(map_command_admission(service, error)),
        Err(AdmissionWaitError::Cancelled) => Err(ServiceFailure::Cancelled),
        Err(AdmissionWaitError::AdmissionCapExceeded) => {
            record_capacity_rejected(
                service,
                operation,
                ingress,
                CapacityRejectionStage::QueueDepth,
            );
            Err(PublicError::overloaded().into())
        }
    }
}

/// Closed reason the request budget cannot host an admission wait.
enum AdmissionBudget {
    RejectImmediately,
}

impl AdmissionBudget {
    /// Maps a closed budget rejection to the one public failure it may become.
    ///
    /// The request is shed while still unadmitted and no client deadline has
    /// elapsed, so this is a typed capacity overload (`RDB-CAPACITY-0101`) and
    /// never details-free [`ServiceFailure::DeadlineExceeded`]. Both admission
    /// stages reject a sub-[`COMMAND_ADMISSION_MIN_REMAINING`] budget through
    /// this rule.
    fn failure(self) -> ServiceFailure {
        match self {
            Self::RejectImmediately => PublicError::overloaded().into(),
        }
    }
}

fn admission_deadline(control: &RequestControl) -> Result<Instant, AdmissionBudget> {
    let now = Instant::now();
    let request_deadline = control.deadline();
    let remaining = request_deadline.saturating_duration_since(now);
    if remaining < COMMAND_ADMISSION_MIN_REMAINING {
        return Err(AdmissionBudget::RejectImmediately);
    }
    let floor_deadline = request_deadline
        .checked_sub(COMMAND_ADMISSION_MIN_REMAINING)
        .unwrap_or(now);
    let capped_deadline = now.checked_add(COMMAND_ADMISSION_MAX_WAIT).unwrap_or(now);
    Ok(floor_deadline.min(capped_deadline))
}

/// Attaches retained-byte budget under the shared absolute admission deadline.
///
/// `opened_deadline` is `Some` when queue depth already opened the closed window;
/// retained bytes then use only the remainder. When `None`, this stage is the
/// first wait and opens the window itself (still one absolute 150 ms, not stacked).
async fn attach_retained_bytes(
    service: &RiffDbServiceInner,
    control: &RequestControl,
    permit: CommandExecutionCapacityPermit,
    units: u32,
    operation: ServiceOperationV1,
    ingress: riffdb_types::ServiceIngressKindV1,
    opened_deadline: Option<Instant>,
) -> Result<CommandExecutionCapacityPermit, ServiceFailure> {
    match service
        .executors
        .writer()?
        .command
        .try_acquire_retained_bytes(units)
    {
        Ok(byte_permit) => return Ok(permit.with_retained_bytes(byte_permit, units)),
        Err(CommandExecutionAdmissionError::Overloaded)
        | Err(CommandExecutionAdmissionError::RetainedByteCapacityExceeded) => {}
        Err(error) => {
            drop(permit);
            return Err(map_command_admission(service, error));
        }
    }

    let admission_deadline = match opened_deadline {
        Some(deadline) => {
            // Remainder of the shared window only.
            if Instant::now() >= deadline {
                drop(permit);
                record_capacity_rejected(
                    service,
                    operation,
                    ingress,
                    CapacityRejectionStage::RetainedBytes,
                );
                return Err(PublicError::overloaded().into());
            }
            deadline
        }
        None => match admission_deadline(control) {
            Ok(deadline) => deadline,
            Err(budget) => {
                drop(permit);
                record_capacity_rejected(
                    service,
                    operation,
                    ingress,
                    CapacityRejectionStage::RetainedBytes,
                );
                return Err(budget.failure());
            }
        },
    };

    match wait_for_admission_capacity(
        control,
        service.providers.deadline_scheduler.as_ref(),
        admission_deadline,
        service
            .executors
            .writer()?
            .command
            .acquire_retained_bytes(units),
    )
    .await
    {
        Ok(Ok(byte_permit)) => Ok(permit.with_retained_bytes(byte_permit, units)),
        Ok(Err(error)) => {
            drop(permit);
            Err(map_command_admission(service, error))
        }
        Err(AdmissionWaitError::Cancelled) => {
            drop(permit);
            Err(ServiceFailure::Cancelled)
        }
        Err(AdmissionWaitError::AdmissionCapExceeded) => {
            drop(permit);
            record_capacity_rejected(
                service,
                operation,
                ingress,
                CapacityRejectionStage::RetainedBytes,
            );
            Err(PublicError::overloaded().into())
        }
    }
}

fn record_capacity_rejected(
    service: &RiffDbServiceInner,
    operation: ServiceOperationV1,
    ingress: riffdb_types::ServiceIngressKindV1,
    stage: CapacityRejectionStage,
) {
    service
        .providers
        .telemetry
        .record(ServiceTelemetryEvent::CapacityRejected {
            operation,
            ingress,
            stage,
        });
}

fn map_command_admission(
    service: &RiffDbServiceInner,
    error: CommandExecutionAdmissionError,
) -> ServiceFailure {
    match error {
        CommandExecutionAdmissionError::Overloaded
        | CommandExecutionAdmissionError::RetainedByteCapacityExceeded => {
            PublicError::overloaded().into()
        }
        CommandExecutionAdmissionError::PrimaryFenced => PublicError::primary_fenced().into(),
        CommandExecutionAdmissionError::PermitUnitMismatch => service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::ProofMismatch,
        ),
        CommandExecutionAdmissionError::Draining | CommandExecutionAdmissionError::Stopped => {
            PublicError::storage_unavailable().into()
        }
        // ADR-0420 decision 8: a coordinator fenced by a write that failed
        // for exhausted storage refuses later work for capacity, and
        // readiness stays up.
        CommandExecutionAdmissionError::Fenced
            if let Some(reason) = service.coordinator_capacity_fence() =>
        {
            service.storage_capacity_refusal(reason).into()
        }
        CommandExecutionAdmissionError::Fenced => {
            service.providers.health.fail_authoritative_readiness(
                crate::AuthoritativeReadinessFailure::CoordinatorFenced,
            );
            PublicError::storage_unavailable().into()
        }
    }
}

fn map_idempotency_inspection(
    service: &RiffDbServiceInner,
    kind: CommandIdempotencyInspectionErrorKind,
) -> ServiceFailure {
    match kind {
        CommandIdempotencyInspectionErrorKind::StorageUnavailable
        | CommandIdempotencyInspectionErrorKind::CoordinatorStopped => {
            PublicError::storage_unavailable().into()
        }
        CommandIdempotencyInspectionErrorKind::CoordinatorFenced
            if let Some(reason) = service.coordinator_capacity_fence() =>
        {
            service.storage_capacity_refusal(reason).into()
        }
        CommandIdempotencyInspectionErrorKind::CoordinatorFenced => {
            service.providers.health.fail_authoritative_readiness(
                crate::AuthoritativeReadinessFailure::CoordinatorFenced,
            );
            PublicError::storage_unavailable().into()
        }
        CommandIdempotencyInspectionErrorKind::InternalDefect => service.internal_failure(
            ServiceOperationV1::ExecuteCommand,
            InternalDefect::LowerIntegrity,
        ),
    }
}

fn map_command_execution(
    service: &RiffDbServiceInner,
    execution_class: ExecutionClass,
    kind: CommandExecutionErrorKind,
) -> (ServiceFailure, TerminalKind) {
    match kind {
        CommandExecutionErrorKind::AuthorizationDenied => (
            PublicError::authorization_denied().into(),
            TerminalKind::Ordinary,
        ),
        CommandExecutionErrorKind::Cancelled => (ServiceFailure::Cancelled, TerminalKind::Ordinary),
        CommandExecutionErrorKind::DeadlineExceeded => {
            (ServiceFailure::DeadlineExceeded, TerminalKind::Ordinary)
        }
        CommandExecutionErrorKind::RetryBudgetExhausted => (
            PublicError::concurrency_deadline_exceeded().into(),
            TerminalKind::Ordinary,
        ),
        CommandExecutionErrorKind::CommitCheckRejected
        | CommandExecutionErrorKind::DuplicateTarget
        | CommandExecutionErrorKind::RequestConflict => (
            PublicError::validation(ValidationIssues::one(ValidationIssue::new(
                ValidationCode::InvalidValue,
                ValidationPath::root(),
            )))
            .into(),
            TerminalKind::Ordinary,
        ),
        CommandExecutionErrorKind::HiddenWorkCeiling => (
            PublicError::execution_resource_limit(
                riffdb_errors::ExecutionLimitResource::HiddenWorkCeiling,
            )
            .into(),
            TerminalKind::Ordinary,
        ),
        CommandExecutionErrorKind::ResourceLimit => (
            PublicError::command_execution_failed(
                riffdb_types::ExecutionFailureCode::ResourceLimit,
            )
            .into(),
            TerminalKind::Ordinary,
        ),
        CommandExecutionErrorKind::ContractMismatch {
            active_contract_version,
        } => (
            PublicError::contract_mismatch(active_contract_version).into(),
            TerminalKind::Ordinary,
        ),
        CommandExecutionErrorKind::StorageUnavailable
        | CommandExecutionErrorKind::CoordinatorStopped => (
            PublicError::storage_unavailable().into(),
            TerminalKind::Ordinary,
        ),
        CommandExecutionErrorKind::StorageCapacity(reason) => (
            service.storage_capacity_refusal(reason).into(),
            TerminalKind::Ordinary,
        ),
        CommandExecutionErrorKind::OutcomeUnknown => match execution_class {
            ExecutionClass::ReadOnly => (
                service.internal_failure(
                    ServiceOperationV1::ExecuteCommand,
                    InternalDefect::LowerIntegrity,
                ),
                TerminalKind::Ordinary,
            ),
            ExecutionClass::IdempotentMutation => (
                PublicError::outcome_unknown().into(),
                TerminalKind::OutcomeUncertain,
            ),
        },
        CommandExecutionErrorKind::RequestDefect => (
            service.internal_failure(
                ServiceOperationV1::ExecuteCommand,
                InternalDefect::ProofMismatch,
            ),
            TerminalKind::Ordinary,
        ),
        CommandExecutionErrorKind::StorageCorruption(cause) => (
            service.storage_corruption_failure(ServiceOperationV1::ExecuteCommand, cause),
            TerminalKind::Ordinary,
        ),
        // Only a saga step carries a fence (`ADR-0378`), and the saga executor
        // consumes that result itself: an application command reporting it
        // contradicts the coordinator.
        CommandExecutionErrorKind::InternalDefect
        | CommandExecutionErrorKind::SagaStepSuperseded => (
            service.internal_failure(
                ServiceOperationV1::ExecuteCommand,
                InternalDefect::LowerIntegrity,
            ),
            TerminalKind::Ordinary,
        ),
        CommandExecutionErrorKind::CoordinatorFenced
            if let Some(reason) = service.coordinator_capacity_fence() =>
        {
            (
                service.storage_capacity_refusal(reason).into(),
                TerminalKind::Ordinary,
            )
        }
        CommandExecutionErrorKind::CoordinatorFenced => {
            service.providers.health.fail_authoritative_readiness(
                crate::AuthoritativeReadinessFailure::CoordinatorFenced,
            );
            (
                PublicError::storage_unavailable().into(),
                TerminalKind::Ordinary,
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use riffdb_contract_compiler::{compile_contract_source, compile_contract_successor};
    use riffdb_contract_ir::{
        ContractBundle, EnumSchema, FieldSchema, MAX_DECLARATIONS_PER_KIND, RecordSchema,
        RecordTypeRef, ValueType,
    };
    use riffdb_errors::{
        IncidentIdSource, IncidentIdSourceError, InternalError, PublicErrorDetails, PublicErrorKind,
    };
    use riffdb_storage_api::{
        DeclaredOutcome, DurabilityMode, ExecutablePlanRef, IdempotencyIdentity,
        IdempotencyKeyDigest, StoredAdmittedProvenanceClaimsV1, StoredOutcomeV1,
    };
    use riffdb_types::{
        ActorId, ActorKind, AdmittedActorContext, AggregateTypeId, CanonicalBytes,
        CanonicalInputHash, CanonicalVector, CommandId, CommitSequence, ContractBundleHash,
        ContractLineage, ContractVersion, CurrencyCode, DatabaseId, DigestKeyId, EnumTypeId,
        EnumVariantId, Environment, FieldId, IncidentId, LogicalTime, OutcomeId,
        PartitionKeyBuilder, PlanHash, ProvenanceId, RequestId, TenantId, TenantScope, Timestamp,
        hash_command_input, hash_partition_key,
    };

    use crate::{SourceName, SubmittedDecimal, SubmittedEnum, SubmittedField, SubmittedMoney};

    use super::*;

    fn uuid_bytes(fill: u8) -> [u8; 16] {
        let mut bytes = [fill; 16];
        bytes[6] = 0x70 | (fill & 0x0f);
        bytes[8] = 0x80 | (fill & 0x3f);
        bytes
    }

    fn memory_outcome() -> CommittedOutcome {
        let lineage = ContractLineage::new("memory-boundary").expect("lineage");
        let command_id = riffdb_types::CommandId::first();
        let plan = ExecutablePlanRef::new(
            lineage.clone(),
            ContractVersion::new(1).expect("contract version"),
            ContractBundleHash::from_bytes([0x41; 32]),
            command_id,
            PlanHash::from_bytes([0x42; 32]),
        );
        let tenant_scope = TenantScope::Tenant(TenantId::new("tenant-a").expect("tenant"));
        let principal = ActorId::new("principal-a").expect("principal");
        let actor = AdmittedActorContext::new(
            principal.clone(),
            ActorKind::Human,
            tenant_scope.clone(),
            None,
        );
        let identity = IdempotencyIdentity::new(
            DatabaseId::from_bytes(uuid_bytes(0x11)).expect("database UUIDv7"),
            Environment::new("test").expect("environment"),
            tenant_scope,
            principal,
            lineage,
            command_id,
            IdempotencyKeyDigest::from_hmac_bytes(
                DigestKeyId::new(1).expect("digest key ID"),
                [0x43; 32],
            ),
        );
        let mut partition = PartitionKeyBuilder::new(AggregateTypeId::first());
        partition.push_u64(9).expect("partition component");
        let partition = partition.finish().expect("partition key");
        let stored = StoredOutcomeV1::new(
            identity,
            CommitSequence::first(),
            RequestId::from_bytes(uuid_bytes(0x12)).expect("request UUIDv7"),
            plan,
            CanonicalInputHash::from_bytes([0x44; 32]),
            actor,
            LogicalTime::new(Timestamp::new(-7, 23).expect("timestamp")),
            partition.clone(),
            hash_partition_key(partition.as_bytes()),
            Vec::new(),
            DeclaredOutcome::new(
                OutcomeId::first(),
                CanonicalRecord::new(vec![(FieldId::first(), CanonicalValue::Bool(true))])
                    .expect("canonical outcome"),
            )
            .expect("declared outcome"),
            StoredAdmittedProvenanceClaimsV1::default(),
            ProvenanceId::from_bytes(uuid_bytes(0x13)).expect("provenance UUIDv7"),
            DurabilityMode::Memory,
        )
        .expect("valid test-only memory outcome");
        CommittedOutcome::first_commit(stored)
    }

    struct FixedIncidentId(IncidentId);

    impl IncidentIdSource for FixedIncidentId {
        fn next_incident_id(&self) -> Result<IncidentId, IncidentIdSourceError> {
            Ok(self.0)
        }
    }

    #[derive(Default)]
    struct RecordingTelemetry(Mutex<Vec<crate::ServiceTelemetryEvent>>);

    impl crate::ServiceTelemetry for RecordingTelemetry {
        fn record(&self, event: crate::ServiceTelemetryEvent) {
            self.0.lock().expect("telemetry mutex").push(event);
        }
    }

    #[derive(Default)]
    struct RecordingDiagnostics(AtomicUsize);

    impl crate::ServiceDiagnostics for RecordingDiagnostics {
        fn record_internal(&self, _error: InternalError) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }

    #[derive(Default)]
    struct RecordingHealth(AtomicUsize);

    impl crate::ServiceHealthHooks for RecordingHealth {
        fn fail_authoritative_readiness(&self, _reason: crate::AuthoritativeReadinessFailure) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }

    #[test]
    fn memory_committed_outcome_is_withheld_as_an_incident_backed_internal_defect() {
        let expected_incident = IncidentId::from_bytes(uuid_bytes(0x51)).expect("incident UUIDv7");
        let telemetry = RecordingTelemetry::default();
        let incidents = FixedIncidentId(expected_incident);
        let diagnostics = RecordingDiagnostics::default();
        let health = RecordingHealth::default();
        let outcome = memory_outcome();
        let stored_plan = outcome.stored_outcome().plan();
        let expected_plan = CatalogExecutablePlanRequest::new(
            stored_plan.contract_lineage().clone(),
            stored_plan.contract_version(),
            stored_plan.contract_bundle_hash(),
            stored_plan.command_id(),
            stored_plan.command_plan_hash(),
        );

        let failure = map_committed_outcome(
            outcome,
            &expected_plan,
            None,
            |defect| {
                crate::service::contained_internal_failure(
                    &telemetry,
                    &incidents,
                    &diagnostics,
                    &health,
                    ServiceOperationV1::ExecuteCommand,
                    defect,
                )
            },
            |_, _| panic!("Memory durability must fail before a declared result can be mapped"),
        )
        .expect_err("test-only Memory must never release a JournaledCommandResult");

        let public = failure
            .public_error()
            .expect("the injected incident source produces a caller-safe error");
        assert_eq!(public.kind(), PublicErrorKind::InternalDefect);
        assert_eq!(public.incident_id(), Some(&expected_incident));
        assert_eq!(diagnostics.0.load(Ordering::Acquire), 1);
        assert_eq!(health.0.load(Ordering::Acquire), 0);
        assert_eq!(
            telemetry.0.lock().expect("telemetry mutex").as_slice(),
            &[crate::ServiceTelemetryEvent::InternalIntegrity {
                operation: ServiceOperationV1::ExecuteCommand,
            }]
        );
    }

    fn normalization_source(version: u64, optional_note: bool) -> String {
        let optional_note = if optional_note {
            "    input note: optional<string<8>>\n"
        } else {
            ""
        };
        format!(
            r#"
contract InputNormalization version {version} {{
  enum Mode {{ Alpha, Beta }}
  entity Row {{ key (id: uuid) }}
  aggregate Rows {{ root Row partition_by id conflict_key (id) }}
  command Inspect {{
    input id: uuid
    input mode: Mode
    input values: list<i64, 2>
    input amount: decimal<28,2>
    input price: money<USD>
{optional_note}    read Row(id) as row else Missing {{ id: id }}
    return Found {{ row: row }}
  }}
}}
"#,
        )
    }

    fn mutation_source() -> &'static str {
        r#"
contract MutationInput version 1 {
  entity Row { key (id: uuid) field value: i64 }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  command Change {
    input idempotency_key: string<8>
    input id: uuid
    idempotency_key idempotency_key
    mutate Row(id) as row else Missing { id: id }
    overwrite row.value = 1
    return Changed { row: row }
  }
}
"#
    }

    fn large_decimal_list_source() -> &'static str {
        r#"
contract LargeDecimalInput version 1 {
  entity Row { key (id: uuid) }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  command Inspect {
    input id: uuid
    input values: list<decimal<38,0>, 65535>
    read Row(id) as row else Missing { id: id }
    return Found { row: row }
  }
}
"#
    }

    fn production_embedding_source() -> &'static str {
        r#"
contract EmbeddingInput version 1 {
  entity Document {
    key (org_id: uuid, doc_id: uuid)
    field title: string<256>
    vector_field embedding(4, cosine, (title), staleness_slo 60, model "embed-v1", current_version "2026-08-21", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000)
  }
  aggregate Documents { root Document partition_by org_id conflict_key (org_id, doc_id) }
  command SetDocumentEmbedding {
    input request_id: string<128>
    input org_id: uuid
    input doc_id: uuid
    input embedding: vector<4>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key request_id
    mutate Document(org_id, doc_id) as doc else Missing { doc_id: doc_id }
    embed doc.embedding = embedding from (submitted_model, submitted_version)
    return Embedded { document: doc }
  }
}
"#
    }

    #[test]
    fn command_input_normalization_rejects_wrong_embedding_model_at_exact_fields() {
        let bundle =
            compile_contract_source(production_embedding_source()).expect("contract compiles");
        let plan = command(&bundle);
        let submitted = submitted_input(
            CanonicalRecord::new(vec![
                (
                    field_id(plan, "request_id"),
                    CanonicalValue::string("request-1").expect("request"),
                ),
                (field_id(plan, "org_id"), CanonicalValue::Uuid([0x11; 16])),
                (field_id(plan, "doc_id"), CanonicalValue::Uuid([0x12; 16])),
                (
                    field_id(plan, "embedding"),
                    CanonicalValue::Vector(
                        CanonicalVector::new(vec![0.1, 0.2, 0.3, 0.4]).expect("vector"),
                    ),
                ),
                (
                    field_id(plan, "submitted_model"),
                    CanonicalValue::string("wrong-model").expect("wrong model"),
                ),
                (
                    field_id(plan, "submitted_version"),
                    CanonicalValue::string("wrong-version").expect("wrong version"),
                ),
            ])
            .expect("canonical input"),
        );
        let issues = validation_issues(
            normalize_command_input(plan, bundle.schema(), plan, &submitted)
                .expect_err("wrong model evidence rejects before admission"),
        );
        assert_eq!(issues.len(), 2);
        assert!(
            issues
                .iter()
                .all(|issue| issue.code() == ValidationCode::InvalidValue)
        );
        assert_eq!(
            issues
                .iter()
                .filter_map(|issue| issue.path().segments().first())
                .collect::<Vec<_>>(),
            vec![
                &ValidationPathSegment::Field(field_id(plan, "submitted_model")),
                &ValidationPathSegment::Field(field_id(plan, "submitted_version")),
            ]
        );
    }

    fn compile_normalization_fixture() -> ContractBundle {
        compile_contract_source(&normalization_source(1, true))
            .expect("normalization fixture compiles")
    }

    fn command(bundle: &ContractBundle) -> &CommandPlan {
        bundle.commands().first().expect("fixture command")
    }

    fn field_id(plan: &CommandPlan, name: &str) -> FieldId {
        plan.input()
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == name)
            .map(riffdb_contract_ir::FieldSchema::id)
            .expect("fixture field")
    }

    fn enumeration(bundle: &ContractBundle) -> &EnumSchema {
        bundle
            .schema()
            .enums()
            .iter()
            .find(|enumeration| enumeration.name() == "Mode")
            .expect("fixture enum")
    }

    fn valid_input(bundle: &ContractBundle, note: Option<CanonicalValue>) -> CanonicalRecord {
        let plan = command(bundle);
        let enumeration = enumeration(bundle);
        let alpha = enumeration
            .variants()
            .iter()
            .find(|variant| variant.name() == "Alpha")
            .expect("fixture variant");
        let mut fields = vec![
            (field_id(plan, "id"), CanonicalValue::Uuid([0x11; 16])),
            (
                field_id(plan, "mode"),
                CanonicalValue::Enum {
                    type_id: enumeration.id(),
                    variant_id: alpha.id(),
                },
            ),
            (
                field_id(plan, "values"),
                CanonicalValue::list(vec![CanonicalValue::I64(7)]).expect("bounded list"),
            ),
            (
                field_id(plan, "amount"),
                CanonicalValue::Decimal(
                    Decimal::new(DecimalSpec::new(28, 2).expect("decimal spec"), 1_234)
                        .expect("decimal value"),
                ),
            ),
            (
                field_id(plan, "price"),
                CanonicalValue::Money(Money::new(
                    CurrencyCode::new("USD").expect("currency"),
                    Decimal::new(
                        DecimalSpec::new(MAX_DECIMAL_PRECISION, 2).expect("money spec"),
                        5_678,
                    )
                    .expect("money value"),
                )),
            ),
        ];
        if let Some(note) = note {
            fields.push((field_id(plan, "note"), note));
        }
        CanonicalRecord::new(fields).expect("canonical fixture input")
    }

    fn submitted_input(input: CanonicalRecord) -> SubmittedRecord {
        SubmittedRecord::try_from(input).expect("bounded submitted input")
    }

    fn replace_submitted_value(
        submitted: &SubmittedRecord,
        field_id: FieldId,
        value: SubmittedValue,
    ) -> SubmittedRecord {
        let fields = submitted
            .fields()
            .iter()
            .map(|field| {
                if field.identity().field_id() == Some(field_id) {
                    SubmittedField::new(field.identity().clone(), value.clone())
                } else {
                    field.clone()
                }
            })
            .collect();
        SubmittedRecord::new(fields).expect("bounded replacement input")
    }

    fn validation_issues(error: InputPreparationError) -> Vec<ValidationIssue> {
        let InputPreparationError::Public(error) = error else {
            panic!("expected public input validation failure");
        };
        let PublicErrorDetails::Validation(issues) = error.details() else {
            panic!("expected validation details");
        };
        issues.as_slice().to_vec()
    }

    fn issue(error: InputPreparationError) -> ValidationIssue {
        let issues = validation_issues(error);
        assert_eq!(issues.len(), 1);
        issues[0].clone()
    }

    fn value(record: &CanonicalRecord, field: FieldId) -> Option<&CanonicalValue> {
        record
            .fields()
            .binary_search_by_key(&field, |(candidate, _)| *candidate)
            .ok()
            .map(|index| &record.fields()[index].1)
    }

    #[test]
    fn omitted_optional_input_is_filled_with_canonical_null() {
        let bundle = compile_normalization_fixture();
        let plan = command(&bundle);
        let note = field_id(plan, "note");
        let submitted = submitted_input(valid_input(&bundle, None));

        let normalized = match normalize_command_input(plan, bundle.schema(), plan, &submitted) {
            Ok(normalized) => normalized,
            Err(_) => panic!("omitted optional field must normalize"),
        };

        assert_eq!(normalized.len(), plan.input().record().fields().len());
        assert!(matches!(
            value(&normalized, note),
            Some(CanonicalValue::Null)
        ));
    }

    #[test]
    fn field_id_name_and_redundant_identities_materialize_identically() {
        let bundle = compile_normalization_fixture();
        let plan = command(&bundle);
        let canonical = valid_input(&bundle, None);
        let by_id = submitted_input(canonical.clone());
        let make_named = |redundant: bool| {
            let fields = canonical
                .fields()
                .iter()
                .map(|(field_id, value)| {
                    let declared = plan
                        .input()
                        .record()
                        .field(*field_id)
                        .expect("declared field");
                    let name = SourceName::new(declared.name()).expect("source name");
                    let identity = if redundant {
                        SubmittedFieldIdentity::IdAndName {
                            id: *field_id,
                            name,
                        }
                    } else {
                        SubmittedFieldIdentity::Name(name)
                    };
                    SubmittedField::new(
                        identity,
                        SubmittedValue::try_from(value.clone()).expect("bounded submitted value"),
                    )
                })
                .collect();
            SubmittedRecord::new(fields).expect("bounded named input")
        };

        let expected = normalize_command_input(plan, bundle.schema(), plan, &by_id)
            .unwrap_or_else(|_| panic!("ID input materializes"));
        for submitted in [make_named(false), make_named(true)] {
            assert_eq!(
                normalize_command_input(plan, bundle.schema(), plan, &submitted)
                    .unwrap_or_else(|_| panic!("named input materializes")),
                expected
            );
        }
    }

    #[test]
    fn natural_json_scalars_materialize_from_the_declared_command_schema() {
        let bundle = compile_normalization_fixture();
        let plan = command(&bundle);
        let canonical = valid_input(&bundle, None);
        let fields = canonical
            .fields()
            .iter()
            .map(|(field_id, value)| {
                let declared = plan
                    .input()
                    .record()
                    .field(*field_id)
                    .expect("declared field");
                let value = match declared.name() {
                    "id" => SubmittedValue::string("11111111-1111-1111-1111-111111111111")
                        .expect("bounded UUID string"),
                    "mode" => SubmittedValue::string("Alpha").expect("bounded enum string"),
                    "values" => SubmittedValue::list(vec![SubmittedValue::U64(7)])
                        .expect("bounded natural integer list"),
                    _ => SubmittedValue::try_from(value.clone()).expect("bounded submitted scalar"),
                };
                SubmittedField::new(
                    SubmittedFieldIdentity::Name(
                        SourceName::new(declared.name()).expect("source name"),
                    ),
                    value,
                )
            })
            .collect();
        let submitted = SubmittedRecord::new(fields).expect("bounded natural record");

        let normalized = normalize_command_input(plan, bundle.schema(), plan, &submitted)
            .unwrap_or_else(|_| panic!("schema-directed natural values materialize"));

        assert_eq!(
            value(&normalized, field_id(plan, "id")),
            Some(&CanonicalValue::Uuid([0x11; 16]))
        );
        assert!(matches!(
            value(&normalized, field_id(plan, "mode")),
            Some(CanonicalValue::Enum { .. })
        ));
        assert_eq!(
            value(&normalized, field_id(plan, "values")),
            Some(
                &CanonicalValue::list(vec![CanonicalValue::I64(7)])
                    .expect("bounded canonical list")
            )
        );
    }

    #[test]
    fn natural_integer_coercion_is_exact_and_fails_closed_on_range() {
        let bundle = compile_normalization_fixture();
        let plan = command(&bundle);
        let values = field_id(plan, "values");
        let submitted = submitted_input(valid_input(&bundle, None));
        let out_of_range = replace_submitted_value(
            &submitted,
            values,
            SubmittedValue::list(vec![SubmittedValue::U64(
                u64::try_from(i64::MAX).expect("positive maximum") + 1,
            )])
            .expect("bounded natural integer list"),
        );

        let failure = issue(
            normalize_command_input(plan, bundle.schema(), plan, &out_of_range)
                .expect_err("out-of-range natural integer must fail"),
        );
        assert_eq!(failure.code(), ValidationCode::OutOfRange);
    }

    #[test]
    fn field_id_and_name_representations_produce_the_same_canonical_input_hash() {
        let bundle = compile_contract_source(mutation_source()).expect("mutation fixture compiles");
        let plan = command(&bundle);
        let idempotency = field_id(plan, "idempotency_key");
        let id = field_id(plan, "id");
        let fields = [
            (
                idempotency,
                SubmittedValue::string("key-1").expect("bounded caller key"),
            ),
            (id, SubmittedValue::Uuid([0x22; 16])),
        ];
        let submitted = |by_name: bool| {
            SubmittedRecord::new(
                fields
                    .iter()
                    .map(|(field_id, value)| {
                        let identity = if by_name {
                            let name = plan
                                .input()
                                .record()
                                .field(*field_id)
                                .expect("declared field")
                                .name();
                            SubmittedFieldIdentity::Name(
                                SourceName::new(name).expect("source name"),
                            )
                        } else {
                            SubmittedFieldIdentity::Id(*field_id)
                        };
                        SubmittedField::new(identity, value.clone())
                    })
                    .collect(),
            )
            .expect("bounded submitted input")
        };
        let normalize = |submitted: SubmittedRecord| {
            normalize_command_input(plan, bundle.schema(), plan, &submitted)
                .unwrap_or_else(|_| panic!("input materializes"))
        };
        let by_id = normalize(submitted(false));
        let by_name = normalize(submitted(true));
        let input_hash = |normalized: &CanonicalRecord| {
            let hash_record = CanonicalRecord::new(
                normalized
                    .fields()
                    .iter()
                    .filter(|(field_id, _)| *field_id != idempotency)
                    .cloned()
                    .collect(),
            )
            .expect("canonical hash record");
            hash_command_input(
                &riffdb_types::encode_canonical_record(&hash_record)
                    .expect("encodable canonical input"),
            )
        };

        assert_eq!(input_hash(&by_id), input_hash(&by_name));
    }

    #[test]
    fn disagreeing_and_duplicate_resolved_field_identities_are_rejected() {
        let bundle = compile_normalization_fixture();
        let plan = command(&bundle);
        let id = field_id(plan, "id");
        let mode = field_id(plan, "mode");
        let valid = submitted_input(valid_input(&bundle, None));

        let mut mismatched = valid.fields().to_vec();
        let id_index = mismatched
            .iter()
            .position(|field| field.identity().field_id() == Some(id))
            .expect("ID field");
        mismatched[id_index] = SubmittedField::new(
            SubmittedFieldIdentity::IdAndName {
                id,
                name: SourceName::new("mode").expect("source name"),
            },
            SubmittedValue::Uuid([0x11; 16]),
        );
        let mismatch = SubmittedRecord::new(mismatched).expect("bounded mismatch");
        assert_eq!(
            issue(
                normalize_command_input(plan, bundle.schema(), plan, &mismatch)
                    .expect_err("mismatched redundant identity rejects")
            )
            .code(),
            ValidationCode::InvalidValue
        );

        let mut duplicate = valid.fields().to_vec();
        duplicate.push(SubmittedField::new(
            SubmittedFieldIdentity::Name(SourceName::new("mode").expect("source name")),
            SubmittedValue::Enum(SubmittedEnum::new(
                enumeration(&bundle).id(),
                enumeration(&bundle).variants()[0].id(),
                None,
            )),
        ));
        let duplicate = SubmittedRecord::new(duplicate).expect("bounded duplicate");
        let duplicate_issue = issue(
            normalize_command_input(plan, bundle.schema(), plan, &duplicate)
                .expect_err("duplicate resolved field rejects"),
        );
        assert_eq!(duplicate_issue.code(), ValidationCode::DuplicateField);
        assert_eq!(
            duplicate_issue.path().segments(),
            &[ValidationPathSegment::Field(mode)]
        );
    }

    #[test]
    fn decimal_and_money_materialization_uses_exact_declared_types() {
        let bundle = compile_normalization_fixture();
        let plan = command(&bundle);
        let valid = submitted_input(valid_input(&bundle, None));
        let amount = field_id(plan, "amount");
        let price = field_id(plan, "price");

        for (field, value, expected_code) in [
            (
                amount,
                SubmittedValue::Decimal(SubmittedDecimal::new(1_234, 3).expect("scale")),
                ValidationCode::OutOfRange,
            ),
            (
                amount,
                SubmittedValue::Decimal(
                    SubmittedDecimal::new(i128::MAX, 2).expect("structural decimal"),
                ),
                ValidationCode::OutOfRange,
            ),
            (
                price,
                SubmittedValue::Money(SubmittedMoney::new(
                    CurrencyCode::new("EUR").expect("currency"),
                    SubmittedDecimal::new(5_678, 2).expect("money amount"),
                )),
                ValidationCode::InvalidValue,
            ),
            (
                price,
                SubmittedValue::Money(SubmittedMoney::new(
                    CurrencyCode::new("USD").expect("currency"),
                    SubmittedDecimal::new(5_678, 3).expect("money amount"),
                )),
                ValidationCode::OutOfRange,
            ),
        ] {
            let submitted = replace_submitted_value(&valid, field, value);
            let materialization_issue = issue(
                normalize_command_input(plan, bundle.schema(), plan, &submitted)
                    .expect_err("invalid exact numeric type rejects"),
            );
            assert_eq!(materialization_issue.code(), expected_code);
            assert_eq!(
                materialization_issue.path().segments(),
                &[ValidationPathSegment::Field(field)]
            );
        }

        let natural_decimal = replace_submitted_value(
            &valid,
            amount,
            SubmittedValue::String(
                riffdb_types::CanonicalString::new("12.34").expect("decimal string"),
            ),
        );
        let natural_money = replace_submitted_value(
            &natural_decimal,
            price,
            SubmittedValue::String(
                riffdb_types::CanonicalString::new("56.78").expect("money string"),
            ),
        );
        let expected_canonical = normalize_command_input(plan, bundle.schema(), plan, &valid)
            .unwrap_or_else(|_| panic!("canonical valid input"));
        assert_eq!(
            normalize_command_input(plan, bundle.schema(), plan, &natural_money)
                .unwrap_or_else(|_| panic!("natural decimal and money strings materialize")),
            expected_canonical,
        );

        let prefixed_money = replace_submitted_value(
            &natural_decimal,
            price,
            SubmittedValue::String(
                riffdb_types::CanonicalString::new("USD 56.78").expect("prefixed money string"),
            ),
        );
        assert_eq!(
            normalize_command_input(plan, bundle.schema(), plan, &prefixed_money)
                .unwrap_or_else(|_| panic!("currency-prefixed money string materializes")),
            expected_canonical,
        );

        for (field, bad_string, expected_code) in [
            (amount, "12.345", ValidationCode::OutOfRange),
            (amount, "01.25", ValidationCode::InvalidValue),
            (price, "EUR 56.78", ValidationCode::InvalidValue),
            (price, "56.789", ValidationCode::OutOfRange),
        ] {
            let submitted = replace_submitted_value(
                &valid,
                field,
                SubmittedValue::String(
                    riffdb_types::CanonicalString::new(bad_string).expect("string"),
                ),
            );
            let materialization_issue = issue(
                normalize_command_input(plan, bundle.schema(), plan, &submitted)
                    .expect_err("invalid natural numeric string rejects"),
            );
            assert_eq!(materialization_issue.code(), expected_code);
            assert_eq!(
                materialization_issue.path().segments(),
                &[ValidationPathSegment::Field(field)]
            );
        }
    }

    #[test]
    fn query_component_materializer_reuses_declared_scalar_rules_and_paths() {
        let bundle = compile_normalization_fixture();
        let plan = command(&bundle);
        let amount = plan
            .input()
            .record()
            .field(field_id(plan, "amount"))
            .expect("declared amount field");
        let path = vec![ValidationPathSegment::ListIndex(2)];

        let value = materialize_submitted_value(
            bundle.schema(),
            amount.value_type(),
            &SubmittedValue::Decimal(SubmittedDecimal::new(1_234, 2).expect("submitted decimal")),
            path.clone(),
        )
        .unwrap_or_else(|_| panic!("matching query component materializes"));
        assert!(matches!(value, CanonicalValue::Decimal(_)));

        let failure = materialize_submitted_value(
            bundle.schema(),
            amount.value_type(),
            &SubmittedValue::Decimal(SubmittedDecimal::new(1_234, 3).expect("submitted decimal")),
            path.clone(),
        )
        .expect_err("wrong decimal scale is caller-correctable");
        let SubmittedValueMaterializationError::Public(error) = failure else {
            panic!("wrong query scalar must not become an integrity failure");
        };
        let PublicErrorDetails::Validation(issues) = error.details() else {
            panic!("query materialization uses validation details");
        };
        assert_eq!(issues.as_slice().len(), 1);
        assert_eq!(issues.as_slice()[0].code(), ValidationCode::OutOfRange);
        assert_eq!(issues.as_slice()[0].path().segments(), path);
    }

    #[test]
    fn vector_materialization_enforces_the_exact_declared_dimension() {
        let schema = riffdb_contract_ir::SchemaIr::new(vec![], vec![], vec![], vec![])
            .expect("empty schema");
        let declared =
            ValueType::vector(riffdb_types::VectorDimension::new(3).expect("declared dimension"));
        let path = vec![ValidationPathSegment::ListIndex(1)];
        let matching = SubmittedValue::Vector(
            riffdb_types::CanonicalVector::new(vec![1.0, 2.0, 3.0]).expect("finite vector"),
        );
        assert!(matches!(
            materialize_submitted_value(&schema, &declared, &matching, path.clone()),
            Ok(CanonicalValue::Vector(_))
        ));

        let mismatched = SubmittedValue::Vector(
            riffdb_types::CanonicalVector::new(vec![1.0, 2.0]).expect("finite vector"),
        );
        let failure = materialize_submitted_value(&schema, &declared, &mismatched, path.clone())
            .expect_err("dimension mismatch is caller-correctable");
        let SubmittedValueMaterializationError::Public(error) = failure else {
            panic!("dimension mismatch must not become an integrity failure");
        };
        let PublicErrorDetails::Validation(issues) = error.details() else {
            panic!("vector materialization uses validation details");
        };
        assert_eq!(issues.as_slice().len(), 1);
        assert_eq!(issues.as_slice()[0].code(), ValidationCode::TypeMismatch);
        assert_eq!(issues.as_slice()[0].path().segments(), path);
    }

    #[test]
    fn enum_display_name_must_agree_with_the_selected_variant() {
        let bundle = compile_normalization_fixture();
        let plan = command(&bundle);
        let mode = field_id(plan, "mode");
        let enumeration = enumeration(&bundle);
        let alpha = enumeration
            .variants()
            .iter()
            .find(|variant| variant.name() == "Alpha")
            .expect("Alpha variant");
        let matching = replace_submitted_value(
            &submitted_input(valid_input(&bundle, None)),
            mode,
            SubmittedValue::Enum(SubmittedEnum::new(
                enumeration.id(),
                alpha.id(),
                Some(SourceName::new("Alpha").expect("variant name")),
            )),
        );
        let normalized = normalize_command_input(plan, bundle.schema(), plan, &matching)
            .unwrap_or_else(|_| panic!("matching enum display name materializes"));
        assert!(matches!(
            value(&normalized, mode),
            Some(CanonicalValue::Enum { type_id, variant_id })
                if *type_id == enumeration.id() && *variant_id == alpha.id()
        ));

        let mismatching = replace_submitted_value(
            &matching,
            mode,
            SubmittedValue::Enum(SubmittedEnum::new(
                enumeration.id(),
                alpha.id(),
                Some(SourceName::new("Beta").expect("variant name")),
            )),
        );

        assert_eq!(
            issue(
                normalize_command_input(plan, bundle.schema(), plan, &mismatching)
                    .expect_err("enum display-name mismatch rejects")
            )
            .code(),
            ValidationCode::InvalidValue
        );
    }

    #[test]
    fn unknown_field_is_rejected_at_its_stable_field_path() {
        let bundle = compile_normalization_fixture();
        let plan = command(&bundle);
        let unknown = FieldId::new(u32::MAX).expect("nonzero field ID");
        assert!(plan.input().record().field(unknown).is_none());
        let mut fields = valid_input(&bundle, None).fields().to_vec();
        fields.push((unknown, CanonicalValue::Null));
        let submitted = submitted_input(CanonicalRecord::new(fields).expect("canonical input"));

        let issue = issue(
            normalize_command_input(plan, bundle.schema(), plan, &submitted)
                .expect_err("unknown field rejects"),
        );

        assert_eq!(issue.code(), ValidationCode::UnknownField);
        assert_eq!(
            issue.path().segments(),
            &[ValidationPathSegment::Field(unknown)]
        );
    }

    #[test]
    fn field_name_resolution_is_indexed_at_maximum_schema_and_request_counts() {
        let record = RecordSchema::new(
            RecordTypeRef::CommandInput(CommandId::first()),
            (1..=MAX_DECLARATIONS_PER_KIND)
                .map(|raw| {
                    FieldSchema::new(
                        FieldId::new(raw as u32).expect("nonzero field ID"),
                        format!("known_{raw}"),
                        ValueType::bool(),
                    )
                    .expect("checked field")
                })
                .collect(),
        )
        .expect("maximum-size record schema");
        let resolver = SubmittedFieldResolver::new(&record, &record);

        for raw in 0..riffdb_types::MAX_RECORD_FIELDS {
            let identity = SubmittedFieldIdentity::Name(
                SourceName::new(format!("unknown_{raw}")).expect("source name"),
            );
            assert_eq!(
                resolver.resolve(&identity),
                Err(ValidationCode::UnknownField)
            );
        }
    }

    #[test]
    fn command_input_validation_stops_at_the_diagnostic_limit() {
        let bundle = compile_normalization_fixture();
        let plan = command(&bundle);
        let submitted = SubmittedRecord::new(
            (0..(MAX_VALIDATION_ISSUES * 4))
                .map(|raw| {
                    SubmittedField::new(
                        SubmittedFieldIdentity::Name(
                            SourceName::new(format!("unknown_{raw}")).expect("source name"),
                        ),
                        SubmittedValue::Null,
                    )
                })
                .collect(),
        )
        .expect("bounded unknown-name input");

        let issues = validation_issues(
            normalize_command_input(plan, bundle.schema(), plan, &submitted)
                .expect_err("unknown fields reject"),
        );
        assert_eq!(issues.len(), MAX_VALIDATION_ISSUES);
        assert!(
            issues
                .iter()
                .all(|issue| issue.code() == ValidationCode::UnknownField)
        );
    }

    #[test]
    fn historical_normalization_omits_a_later_optional_null() {
        let historical = compile_contract_source(&normalization_source(1, false))
            .expect("historical fixture compiles");
        let active = compile_contract_successor(&normalization_source(2, true), &historical)
            .expect("optional successor compiles");
        let historical_plan = command(&historical);
        let active_plan = command(&active);
        let note = field_id(active_plan, "note");
        let submitted = submitted_input(valid_input(&active, Some(CanonicalValue::Null)));

        let normalized = match normalize_command_input(
            historical_plan,
            historical.schema(),
            active_plan,
            &submitted,
        ) {
            Ok(normalized) => normalized,
            Err(_) => panic!("later optional null must be omitted for historical hashing"),
        };

        assert_eq!(
            normalized.len(),
            historical_plan.input().record().fields().len()
        );
        assert!(value(&normalized, note).is_none());
    }

    #[test]
    fn historical_normalization_rejects_a_later_optional_non_null_value() {
        let historical = compile_contract_source(&normalization_source(1, false))
            .expect("historical fixture compiles");
        let active = compile_contract_successor(&normalization_source(2, true), &historical)
            .expect("optional successor compiles");
        let historical_plan = command(&historical);
        let active_plan = command(&active);
        let note = field_id(active_plan, "note");
        let submitted = submitted_input(valid_input(
            &active,
            Some(CanonicalValue::string("present").expect("bounded string")),
        ));

        let issue = issue(
            normalize_command_input(
                historical_plan,
                historical.schema(),
                active_plan,
                &submitted,
            )
            .expect_err("non-null later field rejects"),
        );

        assert_eq!(issue.code(), ValidationCode::UnknownField);
        assert_eq!(
            issue.path().segments(),
            &[ValidationPathSegment::Field(note)]
        );
    }

    #[test]
    fn enum_type_and_variant_failures_are_distinct() {
        let bundle = compile_normalization_fixture();
        let plan = command(&bundle);
        let mode = field_id(plan, "mode");
        let enumeration = enumeration(&bundle);
        let wrong_type = EnumTypeId::new(u32::MAX).expect("nonzero enum ID");
        let wrong_variant = EnumVariantId::new(u32::MAX).expect("nonzero variant ID");
        assert_ne!(wrong_type, enumeration.id());
        assert!(!enumeration.contains_variant(wrong_variant));

        for (submitted_value, expected_code) in [
            (
                CanonicalValue::Enum {
                    type_id: wrong_type,
                    variant_id: wrong_variant,
                },
                ValidationCode::TypeMismatch,
            ),
            (
                CanonicalValue::Enum {
                    type_id: enumeration.id(),
                    variant_id: wrong_variant,
                },
                ValidationCode::InvalidValue,
            ),
        ] {
            let mut fields = valid_input(&bundle, None).fields().to_vec();
            let index = fields
                .binary_search_by_key(&mode, |(candidate, _)| *candidate)
                .expect("mode field");
            fields[index].1 = submitted_value;
            let submitted = submitted_input(CanonicalRecord::new(fields).expect("canonical input"));
            let issue = issue(
                normalize_command_input(plan, bundle.schema(), plan, &submitted)
                    .expect_err("invalid enum rejects"),
            );
            assert_eq!(issue.code(), expected_code);
            assert_eq!(
                issue.path().segments(),
                &[ValidationPathSegment::Field(mode)]
            );
        }
    }

    #[test]
    fn list_element_type_failure_retains_the_element_index_path() {
        let bundle = compile_normalization_fixture();
        let plan = command(&bundle);
        let values = field_id(plan, "values");
        let mut fields = valid_input(&bundle, None).fields().to_vec();
        let index = fields
            .binary_search_by_key(&values, |(candidate, _)| *candidate)
            .expect("values field");
        fields[index].1 =
            CanonicalValue::list(vec![CanonicalValue::I64(1), CanonicalValue::Bool(false)])
                .expect("bounded list");
        let submitted = submitted_input(CanonicalRecord::new(fields).expect("canonical input"));

        let issue = issue(
            normalize_command_input(plan, bundle.schema(), plan, &submitted)
                .expect_err("wrong list element type rejects"),
        );

        assert_eq!(issue.code(), ValidationCode::TypeMismatch);
        assert_eq!(
            issue.path().segments(),
            &[
                ValidationPathSegment::Field(values),
                ValidationPathSegment::ListIndex(1),
            ]
        );
    }

    #[test]
    fn list_bound_and_scalar_type_failures_use_the_declared_field_path() {
        let bundle = compile_normalization_fixture();
        let plan = command(&bundle);
        let values = field_id(plan, "values");
        let id = field_id(plan, "id");

        let cases = [
            (
                values,
                CanonicalValue::list(vec![
                    CanonicalValue::I64(1),
                    CanonicalValue::I64(2),
                    CanonicalValue::I64(3),
                ])
                .expect("globally bounded list"),
                ValidationCode::TooManyItems,
            ),
            (id, CanonicalValue::I64(1), ValidationCode::TypeMismatch),
        ];
        for (field, submitted_value, expected_code) in cases {
            let mut fields = valid_input(&bundle, None).fields().to_vec();
            let index = fields
                .binary_search_by_key(&field, |(candidate, _)| *candidate)
                .expect("fixture field");
            fields[index].1 = submitted_value;
            let submitted = submitted_input(CanonicalRecord::new(fields).expect("canonical input"));
            let issue = issue(
                normalize_command_input(plan, bundle.schema(), plan, &submitted)
                    .expect_err("invalid value rejects"),
            );
            assert_eq!(issue.code(), expected_code);
            assert_eq!(
                issue.path().segments(),
                &[ValidationPathSegment::Field(field)]
            );
        }
    }

    #[test]
    // req: AAA-004, AAA-005, BLK-020
    fn aggregate_budget_service_errors_have_exact_paths_and_codes() {
        let bundle = compile_contract_source(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../fixtures/compiler/aggregate-collection-budget/contract.riff"
        )))
        .expect("aggregate collection fixture compiles");
        let plan = command(&bundle);
        let entity = bundle
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "PolicyMutation")
            .expect("policy mutation entity");
        let mutation = |ordinal: u8, context_len: usize| {
            CanonicalValue::Record(
                CanonicalRecord::new(
                    entity
                        .record()
                        .fields()
                        .iter()
                        .map(|field| {
                            let value = match field.name() {
                                "organization_id" => CanonicalValue::Uuid([0x31; 16]),
                                "mutation_id" => CanonicalValue::Uuid([ordinal; 16]),
                                "relation" => CanonicalValue::string("reader").expect("relation"),
                                "context" => CanonicalValue::Bytes(
                                    CanonicalBytes::new(vec![ordinal; context_len])
                                        .expect("bounded context fixture"),
                                ),
                                other => panic!("unexpected mutation field {other}"),
                            };
                            (field.id(), value)
                        })
                        .collect(),
                )
                .expect("mutation record"),
            )
        };
        let mutations = field_id(plan, "mutations");
        let context = entity
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == "context")
            .expect("context field")
            .id();
        let request_id = field_id(plan, "request_id");
        let assert_failure =
            |values: Vec<CanonicalValue>,
             expected_code: ValidationCode,
             expected_path: &[ValidationPathSegment]| {
                let input = CanonicalRecord::new(vec![
                    (request_id, CanonicalValue::Uuid([0x21; 16])),
                    (
                        mutations,
                        CanonicalValue::List(
                            CanonicalList::new(values).expect("bounded mutation list"),
                        ),
                    ),
                ])
                .expect("command input");
                let issue = issue(
                    normalize_command_input(plan, bundle.schema(), plan, &submitted_input(input))
                        .expect_err("budget failure rejects before admission"),
                );
                assert_eq!(issue.code(), expected_code);
                assert_eq!(issue.path().segments(), expected_path);
            };

        assert_failure(
            Vec::new(),
            ValidationCode::OutOfRange,
            &[ValidationPathSegment::Field(mutations)],
        );
        assert_failure(
            (0..101).map(|ordinal| mutation(ordinal, 1)).collect(),
            ValidationCode::TooManyItems,
            &[ValidationPathSegment::Field(mutations)],
        );
        assert_failure(
            vec![mutation(1, 524_289)],
            ValidationCode::TooLong,
            &[
                ValidationPathSegment::Field(mutations),
                ValidationPathSegment::ListIndex(0),
                ValidationPathSegment::Field(context),
            ],
        );
        let input = CanonicalRecord::new(vec![
            (request_id, CanonicalValue::Uuid([0x21; 16])),
            (
                mutations,
                CanonicalValue::List(
                    CanonicalList::new((1..=2).map(|ordinal| mutation(ordinal, 475_000)).collect())
                        .expect("bounded mutation list"),
                ),
            ),
        ])
        .expect("command input");
        let issue = issue(
            normalize_command_input(plan, bundle.schema(), plan, &submitted_input(input))
                .expect_err("aggregate overflow rejects before admission"),
        );

        assert_eq!(issue.code(), ValidationCode::TooLong);
        assert_eq!(
            issue.path().segments(),
            &[ValidationPathSegment::Field(mutations)]
        );
    }

    #[test]
    fn materialized_large_command_input_uses_its_compiler_proved_envelope() {
        const DECIMAL_COUNT: usize = 55_000;

        let bundle = compile_contract_source(large_decimal_list_source())
            .expect("large decimal-list fixture compiles");
        let plan = command(&bundle);
        let values = SubmittedValue::list(vec![
            SubmittedValue::Decimal(
                SubmittedDecimal::new(0, 0).expect("structural decimal"),
            );
            DECIMAL_COUNT
        ])
        .expect("submitted representation remains within one MiB");
        let submitted = SubmittedRecord::new(vec![
            SubmittedField::new(
                SubmittedFieldIdentity::Id(field_id(plan, "id")),
                SubmittedValue::Uuid([0x11; 16]),
            ),
            SubmittedField::new(SubmittedFieldIdentity::Id(field_id(plan, "values")), values),
        ])
        .expect("submitted record remains within one MiB");

        let Ok(normalized) = normalize_command_input(plan, bundle.schema(), plan, &submitted)
        else {
            panic!("compiler-proved large command input");
        };
        let encoded = encode_canonical_command_input(&normalized).expect("large command encoding");
        assert!(encoded.len() > riffdb_types::MAX_CANONICAL_DOCUMENT_BYTES);
        assert!(encoded.len() <= plan.maximum_request_bytes());
        assert!(plan.requires_ir_v22());
    }

    #[test]
    fn empty_direct_idempotency_key_is_public_invalid_value() {
        let bundle = compile_contract_source(mutation_source()).expect("mutation fixture compiles");
        let plan = command(&bundle);
        let idempotency = field_id(plan, "idempotency_key");
        let submitted = submitted_input(
            CanonicalRecord::new(vec![
                (
                    idempotency,
                    CanonicalValue::string("").expect("canonical empty string"),
                ),
                (field_id(plan, "id"), CanonicalValue::Uuid([0x22; 16])),
            ])
            .expect("canonical input"),
        );

        let issue = issue(
            normalize_command_input(plan, bundle.schema(), plan, &submitted)
                .expect_err("empty direct idempotency key rejects"),
        );

        assert_eq!(issue.code(), ValidationCode::InvalidValue);
        assert_eq!(
            issue.path().segments(),
            &[ValidationPathSegment::Field(idempotency)]
        );
    }

    #[test]
    fn terminal_kind_preserves_cancelled_and_known_durable_semantics() {
        let public = ServiceFailure::from(PublicError::storage_unavailable());

        assert_eq!(
            TerminalKind::Ordinary.phase(&ServiceFailure::Cancelled),
            ServiceAuditPhaseV1::Cancelled
        );
        assert_eq!(
            TerminalKind::DurableFailure.phase(&public),
            ServiceAuditPhaseV1::Failed
        );
        assert_eq!(
            TerminalKind::KnownCommitMappingFailure.phase(&public),
            ServiceAuditPhaseV1::Failed
        );
        assert!(!TerminalKind::Ordinary.audit_failure_is_outcome_unknown());
        assert!(TerminalKind::DurableFailure.audit_failure_is_outcome_unknown());
        assert!(TerminalKind::OutcomeUncertain.audit_failure_is_outcome_unknown());
        assert!(TerminalKind::KnownCommitMappingFailure.audit_failure_is_outcome_unknown());
    }

    #[test]
    fn capacity_overload_detector_is_strict() {
        assert!(is_capacity_overload(&PublicError::overloaded().into()));
        assert!(!is_capacity_overload(
            &PublicError::storage_unavailable().into()
        ));
        assert!(!is_capacity_overload(&ServiceFailure::Cancelled));
        assert!(!is_capacity_overload(&ServiceFailure::DeadlineExceeded));
    }

    #[test]
    fn permit_unit_mismatch_admission_maps_to_internal_not_overload() {
        // Pure mapping: undersized permit is an internal defect, never RDB-CAPACITY.
        let error = CommandExecutionAdmissionError::PermitUnitMismatch;
        assert_eq!(
            format!("{error}"),
            "command capacity permit retained-byte units undershoot preparation"
        );
        assert!(!matches!(
            error,
            CommandExecutionAdmissionError::Overloaded
                | CommandExecutionAdmissionError::RetainedByteCapacityExceeded
        ));
    }

    #[test]
    fn admission_budget_rejects_below_min_remaining_and_reserves_it_above() {
        // Deterministic in both directions: elapsed time can only shrink an
        // already sub-floor budget, and can never pull a 30 s budget under the
        // floor. No wall-clock race, unlike a near-expired end-to-end probe.
        let (exhausted, _exhausted_cancellation) = RequestControl::new(Instant::now());
        assert!(
            matches!(
                admission_deadline(&exhausted),
                Err(AdmissionBudget::RejectImmediately)
            ),
            "an exhausted budget must never open an admission wait"
        );

        let (under_floor, _under_floor_cancellation) = RequestControl::new(
            Instant::now() + COMMAND_ADMISSION_MIN_REMAINING - Duration::from_millis(1),
        );
        assert!(
            matches!(
                admission_deadline(&under_floor),
                Err(AdmissionBudget::RejectImmediately)
            ),
            "a budget under MIN_REMAINING must reject immediately, not park on a wait"
        );

        let request_deadline = Instant::now() + Duration::from_secs(30);
        let (affordable, _affordable_cancellation) = RequestControl::new(request_deadline);
        let opened = match admission_deadline(&affordable) {
            Ok(deadline) => deadline,
            Err(AdmissionBudget::RejectImmediately) => {
                panic!("a 30 s budget must host the bounded admission wait")
            }
        };
        assert!(
            opened <= request_deadline - COMMAND_ADMISSION_MIN_REMAINING,
            "the admission window must leave MIN_REMAINING of the client budget"
        );
        assert!(
            opened <= Instant::now() + COMMAND_ADMISSION_MAX_WAIT,
            "the admission window must never exceed the absolute wait cap"
        );
    }

    #[test]
    fn admission_budget_rejection_is_typed_capacity_overload_not_deadline_exceeded() {
        // Sub-MIN_REMAINING rejection happens while still unadmitted, so the
        // caller must learn it was shed (RDB-CAPACITY-0101) and never that its
        // own deadline elapsed. Both admission stages map through this rule.
        let failure = AdmissionBudget::RejectImmediately.failure();

        assert_eq!(
            failure.public_error().map(PublicError::kind),
            Some(PublicErrorKind::Overloaded),
            "got {failure:?}"
        );
        assert_eq!(
            failure.public_error().map(|error| {
                riffdb_errors::ApplicationErrorCode::from_public_kind(error.kind()).as_str()
            }),
            Some("RDB-CAPACITY-0101")
        );
        assert!(is_capacity_overload(&failure));
        assert!(
            !matches!(
                failure,
                ServiceFailure::DeadlineExceeded | ServiceFailure::Cancelled
            ),
            "an unadmitted capacity shed is neither a deadline nor a cancellation"
        );
    }

    #[test]
    fn non_capacity_admission_errors_are_not_overload() {
        for error in [
            CommandExecutionAdmissionError::Draining,
            CommandExecutionAdmissionError::Stopped,
            CommandExecutionAdmissionError::Fenced,
        ] {
            assert!(!matches!(error, CommandExecutionAdmissionError::Overloaded));
        }
    }

    // req: CMP-001, AAA-004, DX-003, HBK-003
    #[test]
    fn commit_check_rejected_maps_to_validation_error_instead_of_deadline_exceeded() {
        let harness = crate::primary_admission_test_support::ServiceHarness::command();
        let service = harness.service.inner.as_ref();

        let (rejected_failure, rejected_terminal) = map_command_execution(
            service,
            ExecutionClass::IdempotentMutation,
            CommandExecutionErrorKind::CommitCheckRejected,
        );
        assert!(matches!(rejected_terminal, TerminalKind::Ordinary));
        let error = rejected_failure
            .public_error()
            .expect("CommitCheckRejected must map to a typed PublicError, not DeadlineExceeded");
        assert_eq!(error.kind(), PublicErrorKind::Validation);
        let app_error = riffdb_errors::ApplicationError::from_public_error(
            error,
            riffdb_errors::ApplicationOperation::ExecuteCommand,
            riffdb_errors::ApplicationErrorContext::default(),
        );
        assert_eq!(
            app_error.code(),
            riffdb_errors::ApplicationErrorCode::InputInvalid
        );
        assert_eq!(app_error.code().as_str(), "RDB-INPUT-0101");
        assert_eq!(
            app_error.recovery_action(),
            riffdb_errors::ApplicationRecoveryAction::CorrectRequest
        );

        let (exhausted_failure, exhausted_terminal) = map_command_execution(
            service,
            ExecutionClass::IdempotentMutation,
            CommandExecutionErrorKind::RetryBudgetExhausted,
        );
        assert!(matches!(exhausted_terminal, TerminalKind::Ordinary));
        let exhausted_error = exhausted_failure
            .public_error()
            .expect("RetryBudgetExhausted maps to ConcurrencyDeadlineExceeded");
        assert_eq!(
            exhausted_error.kind(),
            PublicErrorKind::ConcurrencyDeadlineExceeded
        );
    }
}

#[cfg(test)]
#[path = "primary_admission_service_tests.rs"]
mod primary_admission_tests;
