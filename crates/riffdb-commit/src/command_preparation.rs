//! Exact proof joins before command admission enters the coordinator actor.

use std::{error::Error, fmt, time::Instant};

use riffdb_catalog::ResolvedExecutablePlan;
use riffdb_conflict::CancellationToken;
use riffdb_contract_ir::{BindingMode, ExecutionClass};
use riffdb_idempotency::PreparedIdempotencyRecheckV1;
use riffdb_invariant::InputDerivedCommandFacts;
use riffdb_policy::{
    AuthorizedCommandExecution, CommandExecutionClass, CommandPolicyView, PolicyScopedView,
    resolve_command_row_authorities,
};
use riffdb_types::{
    CanonicalRecord, CanonicalValue, CommandId, DatabaseId, Environment, RequestId,
    ServiceAuditLinkV1, ServiceAuditPhaseV1, ServiceIngressKindV1, ServiceOperationV1,
};

use crate::AdministrationAuditInputView;

pub(crate) struct PreparedCommandCompatibility {
    pub(crate) conflict_keys: Vec<riffdb_types::ConflictKey>,
    pub(crate) binding_accesses: Vec<(BindingMode, riffdb_storage_api::EntityTarget)>,
    pub(crate) root_validation_targets: Vec<riffdb_storage_api::EntityTarget>,
    pub(crate) idempotency_footprint: riffdb_idempotency::IdempotencyPipelineFootprintV1,
}

const QUEUED_PREPARATION_FIXED_BYTES: usize = 4 * 1_024;
const QUEUED_BYTE_UNIT: usize = 1_024;

/// Closed public-safe result when current policy no longer authorizes a
/// speculatively evaluated command.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PostEvaluationAuthorizationError {
    /// Current policy made an explicit deny decision.
    Denied,
    /// Current policy state could not be loaded or evaluated.
    Unavailable,
    /// The returned decision could not bind to the exact command facts.
    Integrity,
}

/// One-use current-policy safe point invoked after deterministic evaluation.
///
/// Implementations may read current authorization state but must not mutate
/// application data. The returned proof is consumed and compared with the
/// command's frozen semantic identity before the authoritative write opens.
pub trait PostEvaluationCommandAuthorizer: Send {
    /// Produces a fresh exact command-execution proof or fails closed.
    fn authorize(&self) -> Result<AuthorizedCommandExecution, PostEvaluationAuthorizationError>;
}

/// Queued retained-byte units charged for one normalized command input.
///
/// Service admission acquires this budget before authorization; submit asserts
/// the preparation does not need more units than were pre-admitted.
#[must_use]
pub fn queued_preparation_units(input: &CanonicalRecord) -> u32 {
    let retained = QUEUED_PREPARATION_FIXED_BYTES
        .saturating_add(canonical_record_retained_bytes(input))
        .div_ceil(QUEUED_BYTE_UNIT)
        .max(1);
    u32::try_from(retained).unwrap_or(u32::MAX)
}

fn canonical_record_retained_bytes(record: &CanonicalRecord) -> usize {
    record.fields().iter().fold(0usize, |total, (_, value)| {
        total.saturating_add(8).saturating_add(match value {
            CanonicalValue::String(value) => value.len(),
            CanonicalValue::Bytes(value) => value.len(),
            CanonicalValue::List(values) => values.values().iter().fold(0usize, |total, value| {
                total.saturating_add(canonical_value_retained_bytes(value))
            }),
            CanonicalValue::Record(record) => canonical_record_retained_bytes(record),
            CanonicalValue::Vector(vector) => vector.byte_size(),
            CanonicalValue::Null
            | CanonicalValue::Bool(_)
            | CanonicalValue::I64(_)
            | CanonicalValue::U64(_)
            | CanonicalValue::Decimal(_)
            | CanonicalValue::Money(_)
            | CanonicalValue::Timestamp(_)
            | CanonicalValue::Date(_)
            | CanonicalValue::Uuid(_)
            | CanonicalValue::Enum { .. } => 32,
        })
    })
}

fn canonical_value_retained_bytes(value: &CanonicalValue) -> usize {
    match value {
        CanonicalValue::String(value) => value.len(),
        CanonicalValue::Bytes(value) => value.len(),
        CanonicalValue::List(values) => values.values().iter().fold(0usize, |total, value| {
            total.saturating_add(canonical_value_retained_bytes(value))
        }),
        CanonicalValue::Record(record) => canonical_record_retained_bytes(record),
        CanonicalValue::Null
        | CanonicalValue::Bool(_)
        | CanonicalValue::I64(_)
        | CanonicalValue::U64(_)
        | CanonicalValue::Decimal(_)
        | CanonicalValue::Money(_)
        | CanonicalValue::Timestamp(_)
        | CanonicalValue::Date(_)
        | CanonicalValue::Uuid(_)
        | CanonicalValue::Enum { .. } => 32,
        CanonicalValue::Vector(vector) => vector.byte_size(),
    }
}

/// Cloneable process-local authority to cancel one command request.
///
/// This commit-owned handle prevents application services and transports from
/// depending on conflict-manager types. It can request cancellation but cannot
/// observe internal waiter or acquisition state.
#[derive(Clone)]
pub struct CommandCancellationHandle {
    cancellation: CancellationToken,
}

impl CommandCancellationHandle {
    /// Requests monotonic cancellation of the associated command.
    pub fn cancel(&self) {
        self.cancellation.cancel();
    }
}

impl fmt::Debug for CommandCancellationHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CommandCancellationHandle([REDACTED])")
    }
}

/// Process-local controls carried unchanged to command acquisition.
///
/// Construction records caller-supplied process state only. A past deadline or
/// already-cancelled token remains a valid control; the later acquisition
/// boundary decides whether work may proceed. The value is move-only so the
/// coordinator receives one exact control together with one preparation.
///
/// ```compile_fail
/// use riffdb_commit::CommandRequestControl;
///
/// fn cannot_duplicate(value: &CommandRequestControl) {
///     let _: CommandRequestControl = <CommandRequestControl as Clone>::clone(value);
/// }
/// ```
pub struct CommandRequestControl {
    deadline: Instant,
    cancellation: CancellationToken,
}

impl CommandRequestControl {
    /// Creates an exact control and its only service-facing cancellation type.
    ///
    /// The returned handle may be cloned across process tasks. The control
    /// itself remains move-only and retains the conflict-manager signal
    /// privately for later acquisition.
    #[must_use]
    pub fn new(deadline: Instant) -> (Self, CommandCancellationHandle) {
        let cancellation = CancellationToken::new();
        let handle = CommandCancellationHandle {
            cancellation: cancellation.clone(),
        };
        (
            Self {
                deadline,
                cancellation,
            },
            handle,
        )
    }

    pub(crate) fn into_parts(self) -> (Instant, CancellationToken) {
        (self.deadline, self.cancellation)
    }

    /// How long the command may wait, off the sole writer, for checkpoint
    /// headroom: until its own request deadline, or its own cancellation
    /// (`ADR-0420` decision 8).
    pub(crate) fn write_admission_wait(&self) -> riffdb_storage_api::WriteAdmissionWait {
        riffdb_storage_api::WriteAdmissionWait::until(self.deadline).cancelled_by(
            std::sync::Arc::new(crate::command_attempt::RequestCancellation(
                self.cancellation.clone(),
            )),
        )
    }
}

impl fmt::Debug for CommandRequestControl {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CommandRequestControl([REDACTED])")
    }
}

/// Opaque safe failure when independently produced command proofs do not join.
///
/// The private field prevents fabrication and the diagnostic deliberately does
/// not reveal which identity, scope, input, class, or partition comparison
/// failed.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct CommandExecutionPreparationError {
    _private: (),
}

impl CommandExecutionPreparationError {
    const fn proof_mismatch() -> Self {
        Self { _private: () }
    }
}

impl fmt::Debug for CommandExecutionPreparationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CommandExecutionPreparationError([REDACTED])")
    }
}

impl fmt::Display for CommandExecutionPreparationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("command execution proofs are inconsistent")
    }
}

impl Error for CommandExecutionPreparationError {}

/// One move-only, exact command preparation ready for coordinator admission.
///
/// The constructor is the sole public join between catalog resolution,
/// idempotency inspection, pure input-derived facts, and a fresh policy allow.
/// Retained values have no public accessors or serialization surface and can be
/// consumed only by commit-owned orchestration.
///
/// ```compile_fail
/// use riffdb_commit::CommandExecutionPreparation;
///
/// fn cannot_duplicate(value: &CommandExecutionPreparation) {
///     let _: CommandExecutionPreparation =
///         <CommandExecutionPreparation as Clone>::clone(value);
/// }
/// ```
#[must_use = "a checked command preparation must be submitted or explicitly discarded"]
pub struct CommandExecutionPreparation {
    resolved_plan: ResolvedExecutablePlan,
    normalized_input: CanonicalRecord,
    idempotency: PreparedIdempotencyRecheckV1,
    input_facts: InputDerivedCommandFacts,
    authorization: AuthorizedCommandExecution,
    row_policy: CommandPolicyView,
    request_id: RequestId,
    ingress: ServiceIngressKindV1,
    control: CommandRequestControl,
    audited_lifecycle: Option<AuditedCommandLifecycle>,
    post_evaluation_authorizer: Option<Box<dyn PostEvaluationCommandAuthorizer>>,
    causation: Option<riffdb_storage_api::StoredCommandCausationV1>,
    cause_policy: Option<ProtectedCausePolicy>,
    replay_only: bool,
    queued_byte_units_override: Option<u32>,
}

pub(crate) struct AuditedCommandLifecycle {
    pub(crate) started: Box<dyn AdministrationAuditInputView>,
    pub(crate) release: CompleteOutcomeReleaseProof,
}

/// Private compiler-and-policy-owned proof that a successful command response
/// needs no post-commit policy or size decision.
pub(crate) struct CompleteOutcomeReleaseProof {
    _private: (),
}

impl CommandExecutionPreparation {
    pub(crate) fn deferred_pipeline_compatibility(&self) -> Option<PreparedCommandCompatibility> {
        // This command must not make a terminal cause decision against an
        // already submitted but not yet durable predecessor.
        if self.cause_policy.is_some() {
            return None;
        }
        self.audited_lifecycle.as_ref()?;
        let plan = self.resolved_plan.plan();
        if plan.indexed_selection().is_some_and(|(_, selection)| {
            selection.mode() != riffdb_contract_ir::IndexedSelectionModeV1::Any
        }) {
            return None;
        }
        if self.input_facts.binding_plan_indices().len()
            != self.input_facts.binding_entity_keys().len()
            || self.input_facts.root_validation_plan_indices().len()
                != self.input_facts.root_validation_entity_keys().len()
        {
            return None;
        }
        let binding_accesses = self
            .input_facts
            .binding_plan_indices()
            .iter()
            .zip(self.input_facts.binding_entity_keys())
            .map(|(index, key)| {
                let binding = plan.bindings().get(*index as usize)?;
                riffdb_storage_api::EntityTarget::new(binding.entity_type(), key.clone())
                    .map(|target| (binding.mode(), target))
                    .ok()
            })
            .collect::<Option<Vec<_>>>()?;
        let root_validation_targets = self
            .input_facts
            .root_validation_plan_indices()
            .iter()
            .zip(self.input_facts.root_validation_entity_keys())
            .map(|(index, key)| {
                let read = plan.root_validation_reads().get(*index as usize)?;
                riffdb_storage_api::EntityTarget::new(read.entity_type(), key.clone()).ok()
            })
            .collect::<Option<Vec<_>>>()?;
        Some(PreparedCommandCompatibility {
            conflict_keys: self.input_facts.declared_conflict_keys().to_vec(),
            binding_accesses,
            root_validation_targets,
            idempotency_footprint: self.idempotency.pipeline_footprint(),
        })
    }

    /// Consumes and joins every proof required before mutation admission.
    ///
    /// `database_id` and `environment` must come from trusted database process
    /// configuration. Tenant and principal scope are taken only from the exact
    /// authorization proof; no independently supplied actor identity is
    /// accepted. This function performs no clock read, cancellation check,
    /// storage access, actor submission, or durable mutation.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        database_id: DatabaseId,
        environment: &Environment,
        resolved_plan: ResolvedExecutablePlan,
        normalized_input: CanonicalRecord,
        idempotency: PreparedIdempotencyRecheckV1,
        input_facts: InputDerivedCommandFacts,
        authorization: AuthorizedCommandExecution,
        request_id: RequestId,
        ingress: ServiceIngressKindV1,
        control: CommandRequestControl,
    ) -> Result<Self, CommandExecutionPreparationError> {
        let reference = resolved_plan.reference();
        let plan = resolved_plan.plan();
        let Some(idempotency_field) = plan.idempotency_input() else {
            return Err(CommandExecutionPreparationError::proof_mismatch());
        };

        if !idempotency.matches_preparation(reference, &normalized_input, idempotency_field) {
            return Err(CommandExecutionPreparationError::proof_mismatch());
        }
        if !input_facts.matches_command(plan, &normalized_input) {
            return Err(CommandExecutionPreparationError::proof_mismatch());
        }
        if authorization.lineage() != reference.contract_lineage()
            || authorization.version() != reference.contract_version()
            || authorization.command_id() != reference.command_id()
            || authorization.database_id() != database_id
            || authorization.environment() != environment
        {
            return Err(CommandExecutionPreparationError::proof_mismatch());
        }
        if plan.execution_class() != ExecutionClass::IdempotentMutation
            || authorization.class() != CommandExecutionClass::Mutation
        {
            return Err(CommandExecutionPreparationError::proof_mismatch());
        }
        if authorization.partition().lineage() != reference.contract_lineage()
            || authorization.partition().partition_key() != input_facts.partition_key()
        {
            return Err(CommandExecutionPreparationError::proof_mismatch());
        }
        if !idempotency.matches_scope(
            database_id,
            environment,
            authorization.actor().tenant_scope(),
            authorization.actor().principal_id(),
            reference.contract_lineage(),
            reference.command_id(),
        ) {
            return Err(CommandExecutionPreparationError::proof_mismatch());
        }
        let (authorities, token) =
            resolve_command_row_authorities(&authorization, resolved_plan.bundle().bundle())
                .map_err(|_| CommandExecutionPreparationError::proof_mismatch())?;
        let row_policy = CommandPolicyView::new(authorities, token);
        #[cfg(feature = "test-fixtures")]
        if riffdb_policy::defect_fixture::fire_request_defect_for_command(&row_policy) {
            return Err(CommandExecutionPreparationError::proof_mismatch());
        }

        Ok(Self {
            resolved_plan,
            normalized_input,
            idempotency,
            input_facts,
            authorization,
            row_policy,
            request_id,
            ingress,
            control,
            audited_lifecycle: None,
            post_evaluation_authorizer: None,
            causation: None,
            cause_policy: None,
            replay_only: false,
            queued_byte_units_override: None,
        })
    }

    /// Joins one operator-only reimport plan with server-derived idempotency and V7 authority.
    ///
    /// The ordinary constructor intentionally rejects this shape. This entry
    /// point accepts only compiler-marked reimport plans and authorization
    /// proofs consumed from the dedicated application-reimport page safe point.
    #[allow(clippy::too_many_arguments)]
    pub fn new_reimport(
        database_id: DatabaseId,
        environment: &Environment,
        resolved_plan: ResolvedExecutablePlan,
        normalized_input: CanonicalRecord,
        idempotency: PreparedIdempotencyRecheckV1,
        input_facts: InputDerivedCommandFacts,
        authorization: AuthorizedCommandExecution,
        request_id: RequestId,
        ingress: ServiceIngressKindV1,
        control: CommandRequestControl,
    ) -> Result<Self, CommandExecutionPreparationError> {
        let reference = resolved_plan.reference();
        let plan = resolved_plan.plan();
        if !plan.is_reimport()
            || plan.idempotency_input().is_some()
            || !idempotency.matches_server_derived_preparation(reference, &normalized_input)
            || !input_facts.matches_command(plan, &normalized_input)
            || !authorization.internal_is_reimport()
            || authorization.lineage() != reference.contract_lineage()
            || authorization.version() != reference.contract_version()
            || authorization.command_id() != reference.command_id()
            || authorization.database_id() != database_id
            || authorization.environment() != environment
            || plan.execution_class() != ExecutionClass::IdempotentMutation
            || authorization.class() != CommandExecutionClass::Mutation
            || authorization.partition().lineage() != reference.contract_lineage()
            || authorization.partition().partition_key() != input_facts.partition_key()
            || !idempotency.matches_scope(
                database_id,
                environment,
                authorization.actor().tenant_scope(),
                authorization.actor().principal_id(),
                reference.contract_lineage(),
                reference.command_id(),
            )
        {
            return Err(CommandExecutionPreparationError::proof_mismatch());
        }
        let (authorities, token) =
            resolve_command_row_authorities(&authorization, resolved_plan.bundle().bundle())
                .map_err(|_| CommandExecutionPreparationError::proof_mismatch())?;
        let row_policy = CommandPolicyView::new(authorities, token);
        if !row_policy.is_protected() {
            return Err(CommandExecutionPreparationError::proof_mismatch());
        }

        Ok(Self {
            resolved_plan,
            normalized_input,
            idempotency,
            input_facts,
            authorization,
            row_policy,
            request_id,
            ingress,
            control,
            audited_lifecycle: None,
            post_evaluation_authorizer: None,
            causation: None,
            cause_policy: None,
            replay_only: false,
            queued_byte_units_override: None,
        })
    }

    /// Attaches the exact service start record after the final policy allow.
    ///
    /// The record is never durable yet: every command start is deferred, so
    /// the coordinator writes it in the same transaction as the command's
    /// terminal audit record, success or execution failure, whether the
    /// admission was fresh or resumed a stored Pending (ADR-0382 decision 9).
    /// The complete-outcome proof is minted only from the same resolved plan
    /// and authorization already sealed into this preparation.
    pub fn with_audited_lifecycle(
        mut self,
        started: Box<dyn AdministrationAuditInputView>,
    ) -> Result<Self, CommandExecutionPreparationError> {
        if self.audited_lifecycle.is_some()
            || started.request_id() != &self.request_id
            || started.operation() != &ServiceOperationV1::ExecuteCommand
            || started.phase() != &ServiceAuditPhaseV1::Started
            || started.link() != &ServiceAuditLinkV1::None
            || started.principal_id() != self.authorization.actor().principal_id()
            || *started.actor_kind() != self.authorization.actor().actor_kind()
            || started.approval_id() != self.authorization.provenance().approval_id()
            || self.resolved_plan.plan().outcomes().is_empty()
        {
            return Err(CommandExecutionPreparationError::proof_mismatch());
        }
        self.audited_lifecycle = Some(AuditedCommandLifecycle {
            started,
            release: CompleteOutcomeReleaseProof { _private: () },
        });
        Ok(self)
    }

    /// Attaches the mandatory post-evaluation current-policy safe point for the
    /// audited application mutation path.
    pub fn with_post_evaluation_authorizer(
        mut self,
        authorizer: Box<dyn PostEvaluationCommandAuthorizer>,
    ) -> Result<Self, CommandExecutionPreparationError> {
        if self.post_evaluation_authorizer.is_some() || self.audited_lifecycle.is_none() {
            return Err(CommandExecutionPreparationError::proof_mismatch());
        }
        self.post_evaluation_authorizer = Some(authorizer);
        Ok(self)
    }

    /// Attaches server-validated contextual causation before coordinator admission.
    pub fn with_causation(
        self,
        causing_event_id: riffdb_types::EventId,
        root_request_id: RequestId,
    ) -> Result<Self, CommandExecutionPreparationError> {
        self.with_causation_rank(causing_event_id, root_request_id, None)
    }

    /// Attaches the durable cause and the rank proven under current event authority.
    pub fn with_causation_rank(
        mut self,
        causing_event_id: riffdb_types::EventId,
        root_request_id: RequestId,
        released_rank: Option<u32>,
    ) -> Result<Self, CommandExecutionPreparationError> {
        if self.causation.is_some() {
            return Err(CommandExecutionPreparationError::proof_mismatch());
        }
        let cause =
            riffdb_storage_api::StoredCommandCausationV1::new(causing_event_id, root_request_id);
        self.causation = Some(match released_rank {
            Some(rank) => cause
                .with_released_event_rank(rank)
                .map_err(|_| CommandExecutionPreparationError::proof_mismatch())?,
            None => cause,
        });
        Ok(self)
    }

    /// Attaches server-resolved policy for a protected contextual trigger. The
    /// pending cause reserves a rank slot but its value is not an outcome fact.
    #[doc(hidden)]
    pub fn with_protected_cause(
        self,
        causing_event_id: riffdb_types::EventId,
        root_request_id: RequestId,
        partition: riffdb_types::PartitionKeyHash,
        observed_at: riffdb_types::Timestamp,
        policy: std::sync::Arc<PolicyScopedView>,
        trigger_bundle: &riffdb_catalog::ValidatedContractBundle,
    ) -> Result<Self, CommandExecutionPreparationError> {
        let mut preparation =
            self.with_causation_rank(causing_event_id, root_request_id, Some(0))?;
        preparation.cause_policy = Some(ProtectedCausePolicy {
            partition,
            observed_at,
            trigger_bundle: riffdb_storage_api::DurableKeySchemaBindingV1::new(
                trigger_bundle.lineage().clone(),
                trigger_bundle.contract_version(),
                trigger_bundle.bundle_hash(),
            ),
            policy,
        });
        Ok(preparation)
    }

    /// Restricts admission to replaying what is already stored under this
    /// command's idempotency identity. A stored outcome or execution failure
    /// is replayed; a pending admission is never resumed and reports the
    /// outcome unknown; a vacant identity admits nothing. A contextual
    /// reaction whose lease is no longer live is admitted this way
    /// (ADR-0382, CTX-005).
    pub const fn replay_only(mut self) -> Self {
        self.replay_only = true;
        self
    }

    pub(crate) fn telemetry_identity(&self) -> (CommandId, ServiceIngressKindV1) {
        (self.resolved_plan.reference().command_id(), self.ingress)
    }

    /// See [`CommandRequestControl::write_admission_wait`].
    pub(crate) fn write_admission_wait(&self) -> riffdb_storage_api::WriteAdmissionWait {
        self.control.write_admission_wait()
    }

    pub(crate) fn queued_byte_units(&self) -> u32 {
        if let Some(units) = self.queued_byte_units_override {
            return units;
        }
        queued_preparation_units(&self.normalized_input)
    }

    pub(crate) fn into_parts(self) -> CommandExecutionPreparationParts {
        let (deadline, cancellation) = self.control.into_parts();
        CommandExecutionPreparationParts {
            resolved_plan: self.resolved_plan,
            normalized_input: self.normalized_input,
            idempotency: self.idempotency,
            input_facts: self.input_facts,
            authorization: self.authorization,
            row_policy: self.row_policy,
            request_id: self.request_id,
            deadline,
            cancellation,
            audited_lifecycle: self.audited_lifecycle,
            post_evaluation_authorizer: self.post_evaluation_authorizer,
            causation: self.causation,
            cause_policy: self.cause_policy,
            replay_only: self.replay_only,
        }
    }
}

impl fmt::Debug for CommandExecutionPreparation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CommandExecutionPreparation([REDACTED])")
    }
}

pub(crate) struct ProtectedCausePolicy {
    pub(crate) partition: riffdb_types::PartitionKeyHash,
    pub(crate) observed_at: riffdb_types::Timestamp,
    pub(crate) trigger_bundle: riffdb_storage_api::DurableKeySchemaBindingV1,
    pub(crate) policy: std::sync::Arc<PolicyScopedView>,
}

pub(crate) struct CommandExecutionPreparationParts {
    pub(crate) resolved_plan: ResolvedExecutablePlan,
    pub(crate) normalized_input: CanonicalRecord,
    pub(crate) idempotency: PreparedIdempotencyRecheckV1,
    pub(crate) input_facts: InputDerivedCommandFacts,
    pub(crate) authorization: AuthorizedCommandExecution,
    pub(crate) row_policy: CommandPolicyView,
    pub(crate) request_id: RequestId,
    pub(crate) deadline: Instant,
    pub(crate) cancellation: CancellationToken,
    pub(crate) audited_lifecycle: Option<AuditedCommandLifecycle>,
    pub(crate) post_evaluation_authorizer: Option<Box<dyn PostEvaluationCommandAuthorizer>>,
    pub(crate) causation: Option<riffdb_storage_api::StoredCommandCausationV1>,
    pub(crate) cause_policy: Option<ProtectedCausePolicy>,
    pub(crate) replay_only: bool,
}

#[cfg(test)]
impl CommandExecutionPreparation {
    pub(crate) fn deferred_group_compatibility(&self) -> Option<PreparedCommandCompatibility> {
        if self.resolved_plan.plan().indexed_selection().is_some() {
            return None;
        }
        self.deferred_pipeline_compatibility()
    }

    pub(crate) fn with_queued_byte_units_for_test(mut self, units: u32) -> Self {
        self.queued_byte_units_override = Some(units);
        self
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use riffdb_types::FieldId;

    use super::*;

    #[test]
    fn cloned_public_handle_cancels_the_private_control_token() {
        let deadline = Instant::now()
            .checked_sub(Duration::from_secs(1))
            .expect("representable past deadline");
        let (control, handle) = CommandRequestControl::new(deadline);
        let cloned = handle.clone();

        cloned.cancel();

        let (retained_deadline, private_token) = control.into_parts();
        assert_eq!(retained_deadline, deadline);
        assert!(private_token.is_cancelled());
        assert_eq!(
            format!("{handle:?}"),
            "CommandCancellationHandle([REDACTED])"
        );
    }

    #[test]
    fn queued_preparation_charge_is_independent_of_item_capacity_and_rounds_up() {
        let empty = CanonicalRecord::new(Vec::new()).expect("empty canonical record");
        assert_eq!(queued_preparation_units(&empty), 4);

        let with_string = CanonicalRecord::new(vec![(
            FieldId::new(1).expect("field ID"),
            CanonicalValue::string("x".repeat(2 * 1_024)).expect("bounded string"),
        )])
        .expect("canonical record");
        assert_eq!(
            queued_preparation_units(&with_string),
            7,
            "four fixed KiB plus the field identity and payload round up independently"
        );
    }
}
