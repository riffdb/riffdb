//! Synchronous idempotency admission inside the sole-writer coordinator actor.

use std::{error::Error, fmt, time::Instant};

use riffdb_catalog::ResolvedExecutablePlan;
use riffdb_conflict::CancellationToken;
use riffdb_idempotency::{
    IdempotencyRecheckError, IdempotencyRecheckExecutor, IdempotencyRecheckResultV1,
    RecheckedPendingAdmissionV1, VacantIdempotencyAdmissionV1,
};
use riffdb_invariant::InputDerivedCommandFacts;
use riffdb_policy::AuthorizedCommandExecution;
use riffdb_policy::AuthorizedCommandRowPolicyContextV1;
use riffdb_storage_api::{
    AdmissionLookupResultV1, AdmissionRepository, AdmissionRequestV1, AuditedAdmissionRepository,
    EntityTarget, IdempotencyLookupCandidatesV1, PreEvaluationCommitContext, SnapshotRequest,
    StorageError, StorageErrorKind, StoredAdmissionStateV1, StoredAdmittedProvenanceClaimsV1,
    StoredExecutionFailedV1, StoredOutcomeV1, StoredPendingAdmissionV1,
};
use riffdb_types::{
    CanonicalRecord, CanonicalValue, ConflictKey, ConflictKeyHash, EntityKey, EntityTypeId,
    LogicalTime, MAX_COMMAND_CONFLICT_KEYS_V1, MAX_COMMAND_DECLARED_CONFLICT_KEYS_V1, RequestId,
    hash_conflict_key, hash_partition_key,
};

use crate::{
    AdmissionClock, AdmissionClockError, CommandExecutionPreparation, ServiceUuidV7Source,
    ServiceUuidV7SourceError,
    command_preparation::{AuditedCommandLifecycle, PostEvaluationCommandAuthorizer},
};

/// Closed result of the transaction-adjacent command admission reducer.
pub(crate) enum CommandAdmissionResult {
    /// One exact admitted or resumed command may proceed to capability acquisition.
    Execute(Box<CommandExecutionCandidate>),
    /// A committed equal-input outcome must be replayed unchanged.
    Outcome(StoredOutcomeV1),
    /// A terminal deterministic execution failure must be replayed unchanged.
    ExecutionFailed(StoredExecutionFailedV1),
    /// Durable state selected another immutable historical plan.
    PreparationChanged,
    /// The same plan and idempotency identity retained another canonical input.
    InputMismatch,
    /// Another capability lineage of the same principal holds this key (`ADR-0429`).
    KeyHeldByAnotherCapability,
    /// Replay-only admission found a pending admission it must not resume.
    ReplayOnlyPending,
    /// Replay-only admission found no stored admission and admits nothing.
    ReplayOnlyVacant,
}

/// Move-only evidence retained when pending-admission durability is uncertain.
pub(crate) struct UncertainCommandAdmission {
    cause: StorageError,
    lookup_candidates: IdempotencyLookupCandidatesV1,
    proposed_pending: StoredPendingAdmissionV1,
    candidate: Box<CommandExecutionCandidate>,
}

impl UncertainCommandAdmission {
    pub(super) const fn cause(&self) -> &StorageError {
        &self.cause
    }
}

impl fmt::Debug for UncertainCommandAdmission {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("UncertainCommandAdmission([REDACTED])")
    }
}

/// Closed disposition of one consuming same-key admission recovery lookup.
pub(crate) enum UncertainCommandAdmissionResolution {
    /// The exact proposed pending state committed, but the fenced actor must not execute it.
    ProvenPending(Box<CommandExecutionCandidate>),
    /// The exact admission already reached a declared terminal outcome.
    Outcome(StoredOutcomeV1),
    /// The exact admission already reached a deterministic terminal failure.
    ExecutionFailed(StoredExecutionFailedV1),
    /// Durable state contradicts the retained admission evidence.
    Integrity,
    /// The read cannot yet distinguish an absent write from an unavailable result.
    OutcomeUnknown(UncertainCommandAdmissionReadFailure),
}

/// Private storage evidence retained when admission recovery remains inconclusive.
pub(crate) struct UncertainCommandAdmissionReadFailure {
    admission_error: StorageError,
    lookup_error: Option<StorageError>,
}

impl UncertainCommandAdmissionReadFailure {
    /// Borrows the original uncertain admission-write failure for trusted telemetry.
    pub(crate) const fn admission_error(&self) -> &StorageError {
        &self.admission_error
    }

    /// Borrows the optional failed recovery read for trusted telemetry.
    pub(crate) const fn lookup_error(&self) -> Option<&StorageError> {
        self.lookup_error.as_ref()
    }
}

impl fmt::Debug for UncertainCommandAdmissionReadFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("UncertainCommandAdmissionReadFailure([REDACTED])")
    }
}

impl fmt::Debug for UncertainCommandAdmissionResolution {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::ProvenPending(_) => "ProvenPending([REDACTED])",
            Self::Outcome(_) => "Outcome([REDACTED])",
            Self::ExecutionFailed(_) => "ExecutionFailed([REDACTED])",
            Self::Integrity => "Integrity",
            Self::OutcomeUnknown(_) => "OutcomeUnknown([REDACTED])",
        })
    }
}

impl fmt::Debug for CommandAdmissionResult {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Execute(_) => "Execute([REDACTED])",
            Self::Outcome(_) => "Outcome([REDACTED])",
            Self::ExecutionFailed(_) => "ExecutionFailed([REDACTED])",
            Self::PreparationChanged => "PreparationChanged",
            Self::InputMismatch => "InputMismatch",
            Self::KeyHeldByAnotherCapability => "KeyHeldByAnotherCapability",
            Self::ReplayOnlyPending => "ReplayOnlyPending",
            Self::ReplayOnlyVacant => "ReplayOnlyVacant",
        })
    }
}

/// Failure before an execution candidate can enter capability acquisition.
pub(crate) enum CommandAdmissionError {
    /// The read-only transaction-adjacent idempotency recheck failed.
    Recheck(IdempotencyRecheckError),
    /// The one permitted clock sample for a new admission failed.
    Clock(AdmissionClockError),
    /// A compiler-required service UUID could not be observed or was malformed.
    ServiceUuid(ServiceUuidV7SourceError),
    /// Independently checked state could not be lowered consistently.
    Integrity,
    /// The one mutating pending-admission transition failed.
    AdmissionWrite(StorageError),
    /// The pending-admission transition may have committed and must be resolved by same-key read.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "pre-WP-372 uncertain-admission variant retained for exhaustive fenced resolution"
        )
    )]
    AdmissionStatusUnknown(Box<UncertainCommandAdmission>),
}

impl fmt::Debug for CommandAdmissionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CommandAdmissionError([REDACTED])")
    }
}

impl fmt::Display for CommandAdmissionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("command admission could not be completed")
    }
}

impl Error for CommandAdmissionError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Recheck(error) => Some(error),
            Self::Clock(error) => Some(error),
            Self::ServiceUuid(error) => Some(error),
            Self::AdmissionWrite(error) => Some(error),
            Self::AdmissionStatusUnknown(uncertain) => Some(uncertain.cause()),
            Self::Integrity => None,
        }
    }
}

/// Private proof that snapshot targets came from one exact plan/facts join.
struct CommandSnapshotRequestProof {
    request: SnapshotRequest,
}

impl fmt::Debug for CommandSnapshotRequestProof {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CommandSnapshotRequestProof([REDACTED])")
    }
}

/// Move-only command state ready for later conflict acquisition and evaluation.
pub(crate) struct CommandExecutionCandidate {
    resolved_plan: ResolvedExecutablePlan,
    normalized_input: CanonicalRecord,
    /// The one proof derived at preparation, carried instead of re-derived.
    input_facts: InputDerivedCommandFacts,
    commit_context: PreEvaluationCommitContext,
    raw_conflict_keys: Vec<ConflictKey>,
    snapshot: CommandSnapshotRequestProof,
    invocation_request_id: RequestId,
    deadline: Instant,
    cancellation: CancellationToken,
    audited_lifecycle: Option<AuditedCommandLifecycle>,
    terminal_admission: bool,
    lookup_candidates: IdempotencyLookupCandidatesV1,
    post_evaluation_authorizer: Option<Box<dyn PostEvaluationCommandAuthorizer>>,
    row_policy: Option<AuthorizedCommandRowPolicyContextV1>,
    cause_policy: Option<crate::command_preparation::ProtectedCausePolicy>,
}

pub(crate) struct CommandExecutionCandidateParts {
    pub(crate) resolved_plan: ResolvedExecutablePlan,
    pub(crate) normalized_input: CanonicalRecord,
    pub(crate) input_facts: InputDerivedCommandFacts,
    pub(crate) commit_context: PreEvaluationCommitContext,
    pub(crate) raw_conflict_keys: Vec<ConflictKey>,
    pub(crate) snapshot_request: SnapshotRequest,
    pub(crate) invocation_request_id: RequestId,
    pub(crate) deadline: Instant,
    pub(crate) cancellation: CancellationToken,
    pub(crate) audited_lifecycle: Option<AuditedCommandLifecycle>,
    pub(crate) terminal_admission: bool,
    pub(crate) lookup_candidates: IdempotencyLookupCandidatesV1,
    pub(crate) post_evaluation_authorizer: Option<Box<dyn PostEvaluationCommandAuthorizer>>,
    pub(crate) row_policy: Option<AuthorizedCommandRowPolicyContextV1>,
    pub(crate) cause_policy: Option<crate::command_preparation::ProtectedCausePolicy>,
}

impl CommandExecutionCandidate {
    pub(crate) const fn commit_context(&self) -> &PreEvaluationCommitContext {
        &self.commit_context
    }

    pub(crate) fn into_acquisition_parts(self) -> CommandExecutionCandidateParts {
        CommandExecutionCandidateParts {
            resolved_plan: self.resolved_plan,
            normalized_input: self.normalized_input,
            input_facts: self.input_facts,
            commit_context: self.commit_context,
            raw_conflict_keys: self.raw_conflict_keys,
            snapshot_request: self.snapshot.request,
            invocation_request_id: self.invocation_request_id,
            deadline: self.deadline,
            cancellation: self.cancellation,
            audited_lifecycle: self.audited_lifecycle,
            terminal_admission: self.terminal_admission,
            lookup_candidates: self.lookup_candidates,
            post_evaluation_authorizer: self.post_evaluation_authorizer,
            row_policy: self.row_policy,
            cause_policy: self.cause_policy,
        }
    }

    pub(crate) fn lookup_candidates_for_resolution(
        &self,
    ) -> Result<IdempotencyLookupCandidatesV1, CommandAdmissionError> {
        Ok(self.lookup_candidates.clone())
    }
}

impl fmt::Debug for CommandExecutionCandidate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CommandExecutionCandidate([REDACTED])")
    }
}

struct LoweredPreparation {
    resolved_plan: ResolvedExecutablePlan,
    normalized_input: CanonicalRecord,
    input_facts: InputDerivedCommandFacts,
    raw_conflict_keys: Vec<ConflictKey>,
    conflict_hashes: Vec<ConflictKeyHash>,
    snapshot: CommandSnapshotRequestProof,
    invocation_request_id: RequestId,
    deadline: Instant,
    cancellation: CancellationToken,
    audited_lifecycle: Option<AuditedCommandLifecycle>,
    post_evaluation_authorizer: Option<Box<dyn PostEvaluationCommandAuthorizer>>,
    row_policy: Option<AuthorizedCommandRowPolicyContextV1>,
    cause_policy: Option<crate::command_preparation::ProtectedCausePolicy>,
    causation: Option<riffdb_storage_api::StoredCommandCausationV1>,
}

struct AdmissionPreparationParts {
    resolved_plan: ResolvedExecutablePlan,
    normalized_input: CanonicalRecord,
    input_facts: InputDerivedCommandFacts,
    authorization: AuthorizedCommandExecution,
    request_id: RequestId,
    deadline: Instant,
    cancellation: CancellationToken,
    audited_lifecycle: Option<AuditedCommandLifecycle>,
    post_evaluation_authorizer: Option<Box<dyn PostEvaluationCommandAuthorizer>>,
    row_policy: Option<AuthorizedCommandRowPolicyContextV1>,
    cause_policy: Option<crate::command_preparation::ProtectedCausePolicy>,
    causation: Option<riffdb_storage_api::StoredCommandCausationV1>,
}

/// Reduces one exact command preparation to replay, retry, or execution state.
///
/// The idempotency recheck is always the first external call. A stable vacant
/// observation samples the clock but remains non-durable until terminal commit.
pub(crate) fn reduce_command_admission(
    repository: &dyn AdmissionRepository,
    clock: &dyn AdmissionClock,
    service_uuids: &dyn ServiceUuidV7Source,
    preparation: CommandExecutionPreparation,
) -> Result<CommandAdmissionResult, CommandAdmissionError> {
    reduce_command_admission_with_hash(
        repository,
        clock,
        service_uuids,
        preparation,
        &hash_conflict_key,
    )
}

/// Reduces a bounded FIFO group while retaining each audited vacant start for
/// the later fused terminal transaction.
pub(crate) fn reduce_audited_command_admission_group<P>(
    repository: &P,
    admission_clock: &dyn AdmissionClock,
    service_uuids: &dyn ServiceUuidV7Source,
    _administration_clock: &dyn crate::AdministrationClock,
    preparations: Vec<CommandExecutionPreparation>,
) -> Vec<Result<CommandAdmissionResult, CommandAdmissionError>>
where
    P: AdmissionRepository + AuditedAdmissionRepository,
{
    if preparations.is_empty()
        || preparations.len() > riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS
    {
        return preparations
            .into_iter()
            .map(|_| {
                Err(CommandAdmissionError::AdmissionWrite(StorageError::new(
                    StorageErrorKind::LimitExceeded,
                    None,
                )))
            })
            .collect();
    }
    let count = preparations.len();
    let mut outputs = (0..count).map(|_| None).collect::<Vec<_>>();
    for (index, preparation) in preparations.into_iter().enumerate() {
        match prepare_command_admission_with_hash(
            preparation,
            repository,
            admission_clock,
            service_uuids,
            &hash_conflict_key,
        ) {
            Ok(PreparedCommandAdmission::Complete(prepared)) => {
                let PreparedCompleteAdmission {
                    result,
                    audited_lifecycle,
                    audit_recheck,
                } = *prepared;
                drop(audited_lifecycle);
                drop(audit_recheck);
                outputs[index] = Some(Ok(result));
            }
            Ok(PreparedCommandAdmission::Vacant(prepared)) => {
                outputs[index] = Some(Ok(CommandAdmissionResult::Execute(
                    prepared.execution_candidate,
                )));
            }
            Err(error) => outputs[index] = Some(Err(error)),
        }
    }
    outputs
        .into_iter()
        .map(|output| output.unwrap_or(Err(CommandAdmissionError::Integrity)))
        .collect()
}

/// Resolves an uncertain pending-admission write using only its original identity evidence.
pub(crate) fn resolve_uncertain_command_admission(
    repository: &dyn AdmissionRepository,
    uncertain: UncertainCommandAdmission,
) -> UncertainCommandAdmissionResolution {
    let UncertainCommandAdmission {
        cause,
        lookup_candidates,
        proposed_pending,
        candidate,
    } = uncertain;
    let observation = match repository.lookup_admission(lookup_candidates) {
        Ok(observation) => observation,
        Err(lookup_error) => {
            return UncertainCommandAdmissionResolution::OutcomeUnknown(
                UncertainCommandAdmissionReadFailure {
                    admission_error: cause,
                    lookup_error: Some(lookup_error),
                },
            );
        }
    };

    match observation {
        AdmissionLookupResultV1::NotFound => UncertainCommandAdmissionResolution::OutcomeUnknown(
            UncertainCommandAdmissionReadFailure {
                admission_error: cause,
                lookup_error: None,
            },
        ),
        AdmissionLookupResultV1::MultipleMatches => UncertainCommandAdmissionResolution::Integrity,
        AdmissionLookupResultV1::Found(state) => match *state {
            StoredAdmissionStateV1::Pending(pending) if pending == proposed_pending => {
                UncertainCommandAdmissionResolution::ProvenPending(candidate)
            }
            StoredAdmissionStateV1::StoredOutcome(outcome)
                if outcome_matches_context(&outcome, candidate.commit_context()) =>
            {
                UncertainCommandAdmissionResolution::Outcome(outcome)
            }
            StoredAdmissionStateV1::ExecutionFailed(failure)
                if failure.pending() == &proposed_pending =>
            {
                UncertainCommandAdmissionResolution::ExecutionFailed(failure)
            }
            StoredAdmissionStateV1::Pending(_)
            | StoredAdmissionStateV1::StoredOutcome(_)
            | StoredAdmissionStateV1::ExecutionFailed(_) => {
                UncertainCommandAdmissionResolution::Integrity
            }
        },
    }
}

fn reduce_command_admission_with_hash(
    repository: &dyn AdmissionRepository,
    clock: &dyn AdmissionClock,
    service_uuids: &dyn ServiceUuidV7Source,
    preparation: CommandExecutionPreparation,
    conflict_hasher: &dyn Fn(&[u8]) -> ConflictKeyHash,
) -> Result<CommandAdmissionResult, CommandAdmissionError> {
    match prepare_command_admission_with_hash(
        preparation,
        repository,
        clock,
        service_uuids,
        conflict_hasher,
    )? {
        PreparedCommandAdmission::Complete(prepared) => Ok(prepared.result),
        PreparedCommandAdmission::Vacant(prepared) => Ok(CommandAdmissionResult::Execute(
            prepared.execution_candidate,
        )),
    }
}

enum PreparedCommandAdmission {
    Complete(Box<PreparedCompleteAdmission>),
    Vacant(Box<PreparedVacantAdmission>),
}

struct PreparedCompleteAdmission {
    result: CommandAdmissionResult,
    audited_lifecycle: Option<AuditedCommandLifecycle>,
    audit_recheck: Option<AdmissionRequestV1>,
}

struct PreparedVacantAdmission {
    execution_candidate: Box<CommandExecutionCandidate>,
}

fn prepare_command_admission_with_hash(
    preparation: CommandExecutionPreparation,
    repository: &dyn AdmissionRepository,
    clock: &dyn AdmissionClock,
    service_uuids: &dyn ServiceUuidV7Source,
    conflict_hasher: &dyn Fn(&[u8]) -> ConflictKeyHash,
) -> Result<PreparedCommandAdmission, CommandAdmissionError> {
    let crate::command_preparation::CommandExecutionPreparationParts {
        resolved_plan,
        normalized_input,
        idempotency,
        input_facts,
        authorization,
        row_policy,
        cause_policy,
        request_id,
        deadline,
        cancellation,
        audited_lifecycle,
        post_evaluation_authorizer,
        causation,
        replay_only,
    } = preparation.into_parts();
    let parts = AdmissionPreparationParts {
        resolved_plan,
        normalized_input,
        input_facts,
        authorization,
        row_policy,
        cause_policy,
        request_id,
        deadline,
        cancellation,
        audited_lifecycle,
        post_evaluation_authorizer,
        causation,
    };
    let rechecked = IdempotencyRecheckExecutor::new(repository)
        .recheck(idempotency)
        .map_err(CommandAdmissionError::Recheck)?;

    let durable_binding = match &rechecked {
        IdempotencyRecheckResultV1::Pending(pending) => Some((
            pending.pending().partition_key(),
            pending.pending().causation(),
        )),
        IdempotencyRecheckResultV1::Outcome(outcome) => {
            Some((outcome.partition_key(), outcome.causation()))
        }
        IdempotencyRecheckResultV1::ExecutionFailed(failure) => Some((
            failure.pending().partition_key(),
            failure.pending().causation(),
        )),
        _ => None,
    };
    if let Some((partition, causation)) = durable_binding {
        if partition != parts.input_facts.partition_key() {
            return Err(CommandAdmissionError::Integrity);
        }
        let durable_identity = riffdb_storage_api::StoredCommandCausationV1::durable_identity;
        if causation.map(durable_identity) != parts.causation.map(durable_identity) {
            return Ok(PreparedCommandAdmission::Complete(Box::new(
                PreparedCompleteAdmission {
                    result: CommandAdmissionResult::InputMismatch,
                    audited_lifecycle: parts.audited_lifecycle,
                    audit_recheck: None,
                },
            )));
        }
    }

    // Replay-only admission never resumes or starts an execution: a pending
    // admission is in flight elsewhere, so its outcome is unknown here.
    if replay_only {
        let result = match &rechecked {
            IdempotencyRecheckResultV1::Pending(_) => {
                Some(CommandAdmissionResult::ReplayOnlyPending)
            }
            IdempotencyRecheckResultV1::Vacant(_) => Some(CommandAdmissionResult::ReplayOnlyVacant),
            _ => None,
        };
        if let Some(result) = result {
            return Ok(PreparedCommandAdmission::Complete(Box::new(
                PreparedCompleteAdmission {
                    result,
                    audited_lifecycle: parts.audited_lifecycle,
                    audit_recheck: None,
                },
            )));
        }
    }

    match rechecked {
        IdempotencyRecheckResultV1::Vacant(vacant) => {
            prepare_vacant(clock, service_uuids, parts, vacant, conflict_hasher)
                .map(Box::new)
                .map(PreparedCommandAdmission::Vacant)
        }
        IdempotencyRecheckResultV1::Pending(pending) => {
            resume_pending(parts, pending, conflict_hasher)
                .map(|result| {
                    Box::new(PreparedCompleteAdmission {
                        result,
                        audited_lifecycle: None,
                        audit_recheck: None,
                    })
                })
                .map(PreparedCommandAdmission::Complete)
        }
        IdempotencyRecheckResultV1::Outcome(outcome) => {
            let audit_recheck = admission_request_from_outcome(&outcome)?;
            Ok(PreparedCommandAdmission::Complete(Box::new(
                PreparedCompleteAdmission {
                    result: CommandAdmissionResult::Outcome(outcome),
                    audited_lifecycle: parts.audited_lifecycle,
                    audit_recheck: Some(audit_recheck),
                },
            )))
        }
        IdempotencyRecheckResultV1::ExecutionFailed(failure) => {
            let audit_recheck = admission_request_from_pending(failure.pending().clone())?;
            Ok(PreparedCommandAdmission::Complete(Box::new(
                PreparedCompleteAdmission {
                    result: CommandAdmissionResult::ExecutionFailed(failure),
                    audited_lifecycle: parts.audited_lifecycle,
                    audit_recheck: Some(audit_recheck),
                },
            )))
        }
        IdempotencyRecheckResultV1::PreparationChanged => Ok(PreparedCommandAdmission::Complete(
            Box::new(PreparedCompleteAdmission {
                result: CommandAdmissionResult::PreparationChanged,
                audited_lifecycle: parts.audited_lifecycle,
                audit_recheck: None,
            }),
        )),
        IdempotencyRecheckResultV1::InputMismatch => Ok(PreparedCommandAdmission::Complete(
            Box::new(PreparedCompleteAdmission {
                result: CommandAdmissionResult::InputMismatch,
                audited_lifecycle: parts.audited_lifecycle,
                audit_recheck: None,
            }),
        )),
        IdempotencyRecheckResultV1::KeyHeldByAnotherCapability => Ok(
            PreparedCommandAdmission::Complete(Box::new(PreparedCompleteAdmission {
                result: CommandAdmissionResult::KeyHeldByAnotherCapability,
                audited_lifecycle: parts.audited_lifecycle,
                audit_recheck: None,
            })),
        ),
    }
}

fn prepare_vacant(
    clock: &dyn AdmissionClock,
    service_uuids: &dyn ServiceUuidV7Source,
    parts: AdmissionPreparationParts,
    vacant: VacantIdempotencyAdmissionV1,
    conflict_hasher: &dyn Fn(&[u8]) -> ConflictKeyHash,
) -> Result<PreparedVacantAdmission, CommandAdmissionError> {
    let (selected_plan, normalized_input, prepared_idempotency) = vacant.into_parts();
    if &selected_plan != parts.resolved_plan.reference()
        || normalized_input != parts.normalized_input
    {
        return Err(CommandAdmissionError::Integrity);
    }

    let actor = parts.authorization.actor().clone();
    let saga_step_fence = parts.authorization.saga_step_fence();
    let provenance_claims = lower_provenance_claims(&parts.authorization)?;
    let partition_key = parts.input_facts.partition_key().clone();
    let mut lowered = lower_preparation(parts, normalized_input, conflict_hasher)?;
    let canonical_input_hash = prepared_idempotency.canonical_input_hash();
    let caller_lineage_id = prepared_idempotency.caller_lineage_id();
    let lookup_candidates = prepared_idempotency.lookup_candidates().clone();
    let identity = prepared_idempotency.current_identity().clone();

    let logical_time = LogicalTime::new(clock.now().map_err(CommandAdmissionError::Clock)?);
    let service_values =
        observe_service_values(lowered.resolved_plan.plan(), logical_time, service_uuids)?;
    let pending = StoredPendingAdmissionV1::new_with_causation(
        identity,
        canonical_input_hash,
        lowered.invocation_request_id,
        selected_plan,
        logical_time,
        actor,
        partition_key,
        provenance_claims,
        lowered.causation,
    )
    .and_then(|pending| pending.with_service_values(service_values))
    .map(|pending| pending.with_lineage_id(caller_lineage_id))
    .map_err(|_| CommandAdmissionError::Integrity)?;
    let context = PreEvaluationCommitContext::new(
        pending.clone(),
        hash_partition_key(pending.partition_key().as_bytes()),
        std::mem::take(&mut lowered.conflict_hashes),
    )
    .and_then(|context| bind_saga_step_fence(context, saga_step_fence))
    .map_err(|_| CommandAdmissionError::Integrity)?;
    let _ = AdmissionRequestV1::new(lookup_candidates.clone(), &context)
        .map_err(|_| CommandAdmissionError::Integrity)?;
    let execution_candidate = Box::new(candidate(lowered, context, true, lookup_candidates));
    Ok(PreparedVacantAdmission {
        execution_candidate,
    })
}

fn observe_service_values(
    plan: &riffdb_contract_ir::CommandPlan,
    logical_time: LogicalTime,
    source: &dyn ServiceUuidV7Source,
) -> Result<CanonicalRecord, CommandAdmissionError> {
    let mut values = Vec::with_capacity(plan.service_values().len());
    for schema in plan.service_values() {
        let value = match schema.kind() {
            riffdb_contract_ir::ServiceValueKind::TransactionTime => {
                CanonicalValue::Timestamp(logical_time.timestamp())
            }
            riffdb_contract_ir::ServiceValueKind::UuidV7 => {
                let bytes = source
                    .next_uuid_v7()
                    .map_err(CommandAdmissionError::ServiceUuid)?;
                RequestId::from_bytes(bytes).map_err(|_| CommandAdmissionError::Integrity)?;
                CanonicalValue::Uuid(bytes)
            }
        };
        values.push((schema.field().id(), value));
    }
    CanonicalRecord::new(values).map_err(|_| CommandAdmissionError::Integrity)
}

/// Copies the saga executor attempt of the authorizing proof into the commit
/// context (`ADR-0378`). A saga step authorization always carries one, so a
/// saga step cannot be prepared without it; storage refuses a fence on any
/// identity that is not a delegated saga actor's.
fn bind_saga_step_fence(
    context: PreEvaluationCommitContext,
    saga_step_fence: Option<riffdb_types::SagaStepFence>,
) -> Result<PreEvaluationCommitContext, riffdb_storage_api::StorageValueError> {
    match saga_step_fence {
        Some(fence) => context.with_saga_step_fence(fence),
        None => Ok(context),
    }
}

fn admission_request_from_outcome(
    outcome: &StoredOutcomeV1,
) -> Result<AdmissionRequestV1, CommandAdmissionError> {
    let pending = StoredPendingAdmissionV1::new_with_causation(
        outcome.identity().clone(),
        outcome.canonical_input_hash(),
        outcome.admission_request_id(),
        outcome.plan().clone(),
        outcome.logical_time(),
        outcome.actor().clone(),
        outcome.partition_key().clone(),
        outcome.admitted_claims().clone(),
        outcome.causation(),
    )
    .and_then(|pending| pending.with_service_values(outcome.service_values().clone()))
    .map(|pending| pending.with_lineage_id(outcome.lineage_id()))
    .map_err(|_| CommandAdmissionError::Integrity)?;
    let context = PreEvaluationCommitContext::new(
        pending,
        outcome.partition_hash(),
        outcome.conflict_hashes().to_vec(),
    )
    .map_err(|_| CommandAdmissionError::Integrity)?;
    let candidates = IdempotencyLookupCandidatesV1::new(vec![outcome.identity().clone()])
        .map_err(|_| CommandAdmissionError::Integrity)?;
    AdmissionRequestV1::new(candidates, &context).map_err(|_| CommandAdmissionError::Integrity)
}

fn admission_request_from_pending(
    pending: StoredPendingAdmissionV1,
) -> Result<AdmissionRequestV1, CommandAdmissionError> {
    let candidates = IdempotencyLookupCandidatesV1::new(vec![pending.identity().clone()])
        .map_err(|_| CommandAdmissionError::Integrity)?;
    let context = PreEvaluationCommitContext::new(
        pending.clone(),
        hash_partition_key(pending.partition_key().as_bytes()),
        Vec::new(),
    )
    .map_err(|_| CommandAdmissionError::Integrity)?;
    AdmissionRequestV1::new(candidates, &context).map_err(|_| CommandAdmissionError::Integrity)
}

fn resume_pending(
    parts: AdmissionPreparationParts,
    rechecked: RecheckedPendingAdmissionV1,
    conflict_hasher: &dyn Fn(&[u8]) -> ConflictKeyHash,
) -> Result<CommandAdmissionResult, CommandAdmissionError> {
    let (pending, normalized_input) = rechecked.into_parts();
    if normalized_input != parts.normalized_input
        || pending.plan() != parts.resolved_plan.reference()
    {
        return Err(CommandAdmissionError::Integrity);
    }
    let saga_step_fence = parts.authorization.saga_step_fence();
    let mut lowered = lower_preparation(parts, normalized_input, conflict_hasher)?;
    let context = PreEvaluationCommitContext::new(
        pending.clone(),
        hash_partition_key(pending.partition_key().as_bytes()),
        std::mem::take(&mut lowered.conflict_hashes),
    )
    .and_then(|context| bind_saga_step_fence(context, saga_step_fence))
    .map_err(|_| CommandAdmissionError::Integrity)?;
    let lookup_candidates = IdempotencyLookupCandidatesV1::new(vec![pending.identity().clone()])
        .map_err(|_| CommandAdmissionError::Integrity)?;
    Ok(CommandAdmissionResult::Execute(Box::new(candidate(
        lowered,
        context,
        false,
        lookup_candidates,
    ))))
}

fn lower_preparation(
    parts: AdmissionPreparationParts,
    normalized_input: CanonicalRecord,
    conflict_hasher: &dyn Fn(&[u8]) -> ConflictKeyHash,
) -> Result<LoweredPreparation, CommandAdmissionError> {
    let (raw_conflict_keys, conflict_hashes) =
        lower_conflict_keys(parts.input_facts.declared_conflict_keys(), conflict_hasher)?;
    let snapshot = lower_snapshot(&parts.resolved_plan, &parts.input_facts)?;
    Ok(LoweredPreparation {
        resolved_plan: parts.resolved_plan,
        normalized_input,
        input_facts: parts.input_facts,
        raw_conflict_keys,
        conflict_hashes,
        snapshot,
        invocation_request_id: parts.request_id,
        deadline: parts.deadline,
        cancellation: parts.cancellation,
        audited_lifecycle: parts.audited_lifecycle,
        post_evaluation_authorizer: parts.post_evaluation_authorizer,
        row_policy: parts.row_policy,
        cause_policy: parts.cause_policy,
        causation: parts.causation,
    })
}

fn candidate(
    lowered: LoweredPreparation,
    commit_context: PreEvaluationCommitContext,
    terminal_admission: bool,
    lookup_candidates: IdempotencyLookupCandidatesV1,
) -> CommandExecutionCandidate {
    CommandExecutionCandidate {
        resolved_plan: lowered.resolved_plan,
        normalized_input: lowered.normalized_input,
        input_facts: lowered.input_facts,
        commit_context,
        raw_conflict_keys: lowered.raw_conflict_keys,
        snapshot: lowered.snapshot,
        invocation_request_id: lowered.invocation_request_id,
        deadline: lowered.deadline,
        cancellation: lowered.cancellation,
        audited_lifecycle: lowered.audited_lifecycle,
        terminal_admission,
        lookup_candidates,
        post_evaluation_authorizer: lowered.post_evaluation_authorizer,
        row_policy: lowered.row_policy,
        cause_policy: lowered.cause_policy,
    }
}

fn outcome_matches_context(
    outcome: &StoredOutcomeV1,
    context: &PreEvaluationCommitContext,
) -> bool {
    let pending = context.pending();
    outcome.identity() == pending.identity()
        && outcome.admission_request_id() == pending.admission_request_id()
        && outcome.plan() == pending.plan()
        && outcome.canonical_input_hash() == pending.canonical_input_hash()
        && outcome.actor() == pending.actor()
        && outcome.logical_time() == pending.logical_time()
        && outcome.partition_key() == pending.partition_key()
        && outcome.partition_hash() == context.partition_hash()
        && outcome.conflict_hashes() == context.conflict_hashes()
        && outcome.admitted_claims() == pending.provenance_claims()
        && outcome
            .causation()
            .map(riffdb_storage_api::StoredCommandCausationV1::durable_identity)
            == pending
                .causation()
                .map(riffdb_storage_api::StoredCommandCausationV1::durable_identity)
        && outcome.service_values() == pending.service_values()
        && outcome.lineage_id() == pending.lineage_id()
}

fn lower_provenance_claims(
    authorization: &AuthorizedCommandExecution,
) -> Result<StoredAdmittedProvenanceClaimsV1, CommandAdmissionError> {
    let claims = authorization.provenance();
    StoredAdmittedProvenanceClaimsV1::new(
        claims.source_repository().cloned(),
        claims.source_commit().cloned(),
        claims.reason().cloned(),
        claims.approval_id().cloned(),
    )
    .map_err(|_| CommandAdmissionError::Integrity)
}

fn lower_conflict_keys(
    declared: &[ConflictKey],
    hash: &dyn Fn(&[u8]) -> ConflictKeyHash,
) -> Result<(Vec<ConflictKey>, Vec<ConflictKeyHash>), CommandAdmissionError> {
    // The plan proves one declared key per derivation instance within
    // MAX_COMMAND_DECLARED_CONFLICT_KEYS_V1; the 256-key ceiling counts the
    // keys after canonical deduplication (ADR-0177 decision 2).
    if declared.len() > MAX_COMMAND_DECLARED_CONFLICT_KEYS_V1 {
        return Err(CommandAdmissionError::Integrity);
    }
    let mut raw = declared.to_vec();
    raw.sort_unstable();
    raw.dedup();
    if raw.is_empty() || raw.len() > MAX_COMMAND_CONFLICT_KEYS_V1 {
        return Err(CommandAdmissionError::Integrity);
    }

    let mut hashes = raw
        .iter()
        .map(|key| hash(key.as_bytes()))
        .collect::<Vec<_>>();
    hashes.sort_unstable();
    if hashes.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(CommandAdmissionError::Integrity);
    }
    Ok((raw, hashes))
}

fn lower_snapshot(
    resolved_plan: &ResolvedExecutablePlan,
    facts: &InputDerivedCommandFacts,
) -> Result<CommandSnapshotRequestProof, CommandAdmissionError> {
    let plan = resolved_plan.plan();
    if facts.binding_plan_indices().len() != facts.binding_entity_keys().len()
        || facts.binding_element_ordinals().len() != facts.binding_entity_keys().len()
        || facts.root_validation_plan_indices().len() != facts.root_validation_entity_keys().len()
        || facts.root_validation_element_ordinals().len()
            != facts.root_validation_entity_keys().len()
    {
        return Err(CommandAdmissionError::Integrity);
    }
    let binding_types = facts
        .binding_plan_indices()
        .iter()
        .map(|index| {
            plan.bindings()
                .get(*index as usize)
                .map(|binding| binding.entity_type())
                .ok_or(CommandAdmissionError::Integrity)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let root_types = facts
        .root_validation_plan_indices()
        .iter()
        .map(|index| {
            plan.root_validation_reads()
                .get(*index as usize)
                .map(|read| read.entity_type())
                .ok_or(CommandAdmissionError::Integrity)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let bounded_ranges = crate::command_index::derive_delete_ranges(resolved_plan, facts)
        .map_err(|_| CommandAdmissionError::Integrity)?;
    let discovery_ranges =
        crate::command_index::derive_cascade_discovery_ranges(resolved_plan, facts)
            .map_err(|_| CommandAdmissionError::Integrity)?;
    let mut proof = lower_snapshot_parts(
        resolved_plan.reference(),
        &binding_types,
        facts.binding_entity_keys(),
        &root_types,
        facts.root_validation_entity_keys(),
        bounded_ranges,
    )?;
    // Cascade discovery is charged outside the read-state bound (ADR-0424
    // Amendment 5).
    proof.request = proof
        .request
        .with_cascade_discovery_ranges(&discovery_ranges)
        .map_err(|_| CommandAdmissionError::Integrity)?;
    if plan.indexed_selection().is_some() {
        let selection = riffdb_storage_api::IndexedSelectionRequest::from_plan(
            plan,
            resolved_plan.bundle().bundle().schema(),
            facts.partition_key().clone(),
            facts
                .selection_prefix_values()
                .ok_or(CommandAdmissionError::Integrity)?,
        )
        .map_err(|_| CommandAdmissionError::Integrity)?;
        proof.request = proof
            .request
            .with_indexed_selection(selection)
            .map_err(|_| CommandAdmissionError::Integrity)?;
    }
    Ok(proof)
}

fn lower_snapshot_parts(
    plan: &riffdb_storage_api::ExecutablePlanRef,
    binding_types: &[EntityTypeId],
    binding_keys: &[EntityKey],
    root_types: &[EntityTypeId],
    root_keys: &[EntityKey],
    bounded_ranges: Vec<(riffdb_storage_api::IndexRangeTarget, u16)>,
) -> Result<CommandSnapshotRequestProof, CommandAdmissionError> {
    if binding_types.len() != binding_keys.len() || root_types.len() != root_keys.len() {
        return Err(CommandAdmissionError::Integrity);
    }
    let binding_targets = binding_types
        .iter()
        .copied()
        .zip(binding_keys.iter().cloned())
        .map(|(entity_type, key)| EntityTarget::new(entity_type, key))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| CommandAdmissionError::Integrity)?;
    let root_validation_targets = root_types
        .iter()
        .copied()
        .zip(root_keys.iter().cloned())
        .map(|(entity_type, key)| EntityTarget::new(entity_type, key))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| CommandAdmissionError::Integrity)?;
    let request = SnapshotRequest::new_with_cascade(
        plan.clone(),
        binding_targets,
        root_validation_targets,
        Vec::new(),
        bounded_ranges,
    )
    .map_err(|_| CommandAdmissionError::Integrity)?;
    Ok(CommandSnapshotRequestProof { request })
}

#[cfg(test)]
impl UncertainCommandAdmission {
    fn new(
        cause: StorageError,
        lookup_candidates: IdempotencyLookupCandidatesV1,
        proposed_pending: StoredPendingAdmissionV1,
        candidate: Box<CommandExecutionCandidate>,
    ) -> Result<Self, CommandAdmissionError> {
        if cause.kind() != StorageErrorKind::CommitStatusUnknown
            || lookup_candidates.as_slice().first() != Some(proposed_pending.identity())
            || candidate.commit_context().pending() != &proposed_pending
        {
            return Err(CommandAdmissionError::Integrity);
        }
        Ok(Self {
            cause,
            lookup_candidates,
            proposed_pending,
            candidate,
        })
    }
}

#[cfg(test)]
impl CommandSnapshotRequestProof {
    fn request_for_attempt(&self) -> SnapshotRequest {
        self.request.clone()
    }
}

/// The admission-derived snapshot request for `facts`, for attempt tests.
#[cfg(test)]
pub(crate) fn snapshot_request_for_test(
    resolved_plan: &ResolvedExecutablePlan,
    facts: &InputDerivedCommandFacts,
) -> SnapshotRequest {
    lower_snapshot(resolved_plan, facts)
        .expect("admission snapshot request")
        .request
}

#[cfg(test)]
impl CommandExecutionCandidate {
    pub(crate) const fn resolved_plan(&self) -> &ResolvedExecutablePlan {
        &self.resolved_plan
    }

    pub(crate) const fn normalized_input(&self) -> &CanonicalRecord {
        &self.normalized_input
    }

    pub(crate) fn raw_conflict_keys(&self) -> &[ConflictKey] {
        &self.raw_conflict_keys
    }

    pub(crate) fn snapshot_request_for_attempt(&self) -> SnapshotRequest {
        self.snapshot.request_for_attempt()
    }

    pub(crate) const fn invocation_request_id(&self) -> RequestId {
        self.invocation_request_id
    }
}

#[cfg(test)]
fn vacant_admission_write_error(
    prepared: PreparedVacantAdmission,
    error: StorageError,
) -> CommandAdmissionError {
    if error.kind() == StorageErrorKind::CommitStatusUnknown {
        let recovery_candidates = prepared.execution_candidate.lookup_candidates.clone();
        let pending = prepared
            .execution_candidate
            .commit_context()
            .pending()
            .clone();
        return UncertainCommandAdmission::new(
            error,
            recovery_candidates,
            pending,
            prepared.execution_candidate,
        )
        .map(Box::new)
        .map_or_else(
            |_| CommandAdmissionError::Integrity,
            CommandAdmissionError::AdmissionStatusUnknown,
        );
    }
    CommandAdmissionError::AdmissionWrite(error)
}

#[cfg(test)]
mod tests {
    use std::{
        cell::{Cell, RefCell},
        collections::BTreeMap,
        num::NonZeroU16,
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    use riffdb_catalog::ValidatedContractBundle;
    use riffdb_contract_ir::{CommandPlan, RecordSchema};
    use riffdb_idempotency::{
        CommandIdempotencyScopeV1, IdempotencyDigestCandidatesV1, IdempotencyDigestError,
        IdempotencyDigestProvider, IdempotencyInspectionExecutor, prepare_command_idempotency,
        prepare_idempotency_lookup,
    };
    use riffdb_invariant::derive_input_command_facts;
    use riffdb_policy::{
        AgentSessionAdmissionPolicy, AuthorizationClock, AuthorizationClockError,
        CommandExecutionClass, CurrentAuthorizer, Decision, NoopAuthorizationTelemetry,
        OperationRequest, UntrustedInvocationClaims,
    };
    use riffdb_storage_api::{
        AdmissionLookupResultV1, AdmissionResultV1, DeclaredOutcome, DurabilityMode,
        ExecutablePlanRef, IdempotencyIdentity, IdempotencyKeyDigest, StoredAdmissionStateV1,
    };
    use riffdb_testkit::authorization::{
        AuthorizationFixture, AuthorizationFixtureConfig, AuthorizationFixtureTimes,
    };
    use riffdb_types::{
        ActorId, ActorKind, AggregateTypeId, Audience, CanonicalInputHash, CanonicalRecord,
        CanonicalValue, CapabilityGrantV1, CapabilityPermissionV1, CapabilityPermissionsV1,
        CommitSequence, DatabaseId, Decimal, DecimalSpec, DigestKeyId, Environment,
        ExecutionFailureCode, IdempotencyKey, OutcomeId, PartitionScopeV1, ProvenanceId, RequestId,
        SourceCommit, SourceRepository, TenantScope, Timestamp,
    };

    use super::*;
    use crate::CommandRequestControl;

    const CALLER_KEY: &str = "admission-caller-secret-canary";
    const PRINCIPAL: &str = "admission-principal-secret-canary";

    struct CommandFixture {
        resolved: ResolvedExecutablePlan,
        reference: ExecutablePlanRef,
        normalized_input: CanonicalRecord,
        partition: riffdb_types::PartitionKey,
    }

    struct FixedAuthorizationClock(Timestamp);

    impl AuthorizationClock for FixedAuthorizationClock {
        fn now(&self) -> Result<Timestamp, AuthorizationClockError> {
            Ok(self.0)
        }
    }

    struct FixedDigestProvider;

    impl IdempotencyDigestProvider for FixedDigestProvider {
        fn digest_candidates(
            &self,
            _: &IdempotencyKey,
        ) -> Result<IdempotencyDigestCandidatesV1, IdempotencyDigestError> {
            IdempotencyDigestCandidatesV1::new(vec![IdempotencyKeyDigest::from_hmac_bytes(
                DigestKeyId::new(1).expect("digest key ID"),
                [0x51; 32],
            )])
        }
    }

    struct ObservationRepository(AdmissionLookupResultV1);

    impl AdmissionRepository for ObservationRepository {
        fn admit_or_resolve(
            &self,
            _: AdmissionRequestV1,
        ) -> Result<AdmissionResultV1, StorageError> {
            panic!("inspection must not mutate admission state")
        }

        fn lookup_admission(
            &self,
            _: IdempotencyLookupCandidatesV1,
        ) -> Result<AdmissionLookupResultV1, StorageError> {
            Ok(self.0.clone())
        }
    }

    #[derive(Clone, Copy)]
    enum AdmitBehavior {
        EchoCreated,
        DifferentCreated,
        EchoResumed,
        EchoOutcome,
        EchoExecutionFailed,
        InputMismatch,
        MultipleMatches,
        Error(riffdb_storage_api::StorageErrorKind),
    }

    struct ScriptedRepository {
        lookup: Result<AdmissionLookupResultV1, StorageError>,
        behavior: AdmitBehavior,
        lookup_calls: Cell<usize>,
        lookup_requests: RefCell<Vec<IdempotencyLookupCandidatesV1>>,
        admission_calls: Cell<usize>,
        admitted_request: RefCell<Option<AdmissionRequestV1>>,
    }

    impl ScriptedRepository {
        fn new(lookup: AdmissionLookupResultV1, behavior: AdmitBehavior) -> Self {
            Self {
                lookup: Ok(lookup),
                behavior,
                lookup_calls: Cell::new(0),
                lookup_requests: RefCell::new(Vec::new()),
                admission_calls: Cell::new(0),
                admitted_request: RefCell::new(None),
            }
        }

        fn read_error(kind: riffdb_storage_api::StorageErrorKind) -> Self {
            Self {
                lookup: Err(StorageError::new(kind, None)),
                behavior: AdmitBehavior::EchoCreated,
                lookup_calls: Cell::new(0),
                lookup_requests: RefCell::new(Vec::new()),
                admission_calls: Cell::new(0),
                admitted_request: RefCell::new(None),
            }
        }
    }

    impl AdmissionRepository for ScriptedRepository {
        fn admit_or_resolve(
            &self,
            request: AdmissionRequestV1,
        ) -> Result<AdmissionResultV1, StorageError> {
            self.admission_calls.set(self.admission_calls.get() + 1);
            self.admitted_request.replace(Some(request.clone()));
            let proposed = request.proposed_pending();
            match self.behavior {
                AdmitBehavior::EchoCreated => Ok(AdmissionResultV1::Created(proposed.clone())),
                AdmitBehavior::DifferentCreated => Ok(AdmissionResultV1::Created(
                    pending_with_request(proposed, request_id(99)),
                )),
                AdmitBehavior::EchoResumed => Ok(AdmissionResultV1::Resumed(proposed.clone())),
                AdmitBehavior::EchoOutcome => {
                    Ok(AdmissionResultV1::StoredOutcome(outcome_from(proposed)))
                }
                AdmitBehavior::EchoExecutionFailed => Ok(AdmissionResultV1::ExecutionFailed(
                    StoredExecutionFailedV1::new(
                        proposed.clone(),
                        ExecutionFailureCode::ResourceLimit,
                    ),
                )),
                AdmitBehavior::InputMismatch => Ok(AdmissionResultV1::InputMismatch),
                AdmitBehavior::MultipleMatches => Ok(AdmissionResultV1::MultipleMatches),
                AdmitBehavior::Error(kind) => Err(StorageError::new(kind, None)),
            }
        }

        fn lookup_admission(
            &self,
            candidates: IdempotencyLookupCandidatesV1,
        ) -> Result<AdmissionLookupResultV1, StorageError> {
            self.lookup_calls.set(self.lookup_calls.get() + 1);
            self.lookup_requests.borrow_mut().push(candidates);
            self.lookup.clone()
        }
    }

    struct ScriptedClock {
        result: Result<Timestamp, AdmissionClockError>,
        calls: AtomicUsize,
    }

    impl ScriptedClock {
        fn fixed(value: Timestamp) -> Self {
            Self {
                result: Ok(value),
                calls: AtomicUsize::new(0),
            }
        }

        fn failing() -> Self {
            Self {
                result: Err(AdmissionClockError),
                calls: AtomicUsize::new(0),
            }
        }
    }

    impl AdmissionClock for ScriptedClock {
        fn now(&self) -> Result<Timestamp, AdmissionClockError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.result
        }
    }

    struct FixedServiceUuids;

    struct CountingServiceUuids {
        calls: AtomicUsize,
    }

    impl crate::ServiceUuidV7Source for FixedServiceUuids {
        fn next_uuid_v7(&self) -> Result<[u8; 16], crate::ServiceUuidV7SourceError> {
            Ok(request_id(0x7a).into_bytes())
        }
    }

    impl crate::ServiceUuidV7Source for CountingServiceUuids {
        fn next_uuid_v7(&self) -> Result<[u8; 16], crate::ServiceUuidV7SourceError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(request_id(0x7a).into_bytes())
        }
    }

    #[test]
    fn service_values_are_observed_once_in_compiler_field_order_before_runtime() {
        let bundle = riffdb_contract_compiler::compile_contract_source(
            r#"
contract ServiceValues version 1 {
  entity Item { key (tenant: uuid, item_id: uuid) field touched_at: timestamp }
  aggregate Items { root Item partition_by tenant conflict_key (tenant, item_id) }
  command Touch {
    input request_key: string<64>
    input tenant: uuid
    input item_id: uuid
    service observed_at: transaction_time
    service execution_id: uuid_v7
    idempotency_key request_key
    mutate Item(tenant, item_id) as item else Missing {}
    overwrite item.touched_at = observed_at
    return Touched { execution_id: execution_id }
  }
}
"#,
        )
        .expect("service-value contract compiles");
        let plan = bundle
            .commands()
            .iter()
            .find(|plan| plan.name() == "Touch")
            .expect("Touch command");
        let logical_time = LogicalTime::new(timestamp(77));
        let source = CountingServiceUuids {
            calls: AtomicUsize::new(0),
        };

        let values = observe_service_values(plan, logical_time, &source)
            .expect("service values are observed");

        assert_eq!(values.len(), 2);
        assert_eq!(source.calls.load(Ordering::SeqCst), 1);
        for schema in plan.service_values() {
            let value = values
                .fields()
                .iter()
                .find_map(|(field, value)| (field == &schema.field().id()).then_some(value))
                .expect("declared service value");
            match schema.kind() {
                riffdb_contract_ir::ServiceValueKind::TransactionTime => {
                    assert_eq!(value, &CanonicalValue::Timestamp(logical_time.timestamp()))
                }
                riffdb_contract_ir::ServiceValueKind::UuidV7 => {
                    let CanonicalValue::Uuid(bytes) = value else {
                        panic!("UUID service value has the wrong canonical type")
                    };
                    assert!(RequestId::from_bytes(*bytes).is_ok());
                }
            }
        }
    }

    fn timestamp(seconds: i64) -> Timestamp {
        Timestamp::new(seconds, 17).expect("canonical timestamp")
    }

    fn database(seed: u8) -> DatabaseId {
        DatabaseId::from_unix_milliseconds_and_random(u64::from(seed) + 1, [seed; 10])
            .expect("UUIDv7 database ID")
    }

    fn request_id(seed: u8) -> RequestId {
        RequestId::from_unix_milliseconds_and_random(u64::from(seed) + 1, [seed; 10])
            .expect("UUIDv7 request ID")
    }

    fn provenance_id(seed: u8) -> ProvenanceId {
        ProvenanceId::from_unix_milliseconds_and_random(u64::from(seed) + 1, [seed; 10])
            .expect("UUIDv7 provenance ID")
    }

    fn environment() -> Environment {
        Environment::new("development").expect("bounded environment")
    }

    fn decimal(coefficient: i128) -> CanonicalValue {
        CanonicalValue::Decimal(
            Decimal::new(DecimalSpec::new(28, 2).expect("decimal spec"), coefficient)
                .expect("bounded decimal"),
        )
    }

    fn input_record<const N: usize>(
        schema: &RecordSchema,
        fields: [(&str, CanonicalValue); N],
    ) -> CanonicalRecord {
        let by_name = fields.into_iter().collect::<BTreeMap<_, _>>();
        CanonicalRecord::new(
            schema
                .fields()
                .iter()
                .map(|field| {
                    (
                        field.id(),
                        by_name
                            .get(field.name())
                            .unwrap_or_else(|| panic!("missing field {}", field.name()))
                            .clone(),
                    )
                })
                .collect(),
        )
        .expect("canonical input")
    }

    fn fixture() -> CommandFixture {
        let bundle = ValidatedContractBundle::decode(include_bytes!(
            "../../../fixtures/compiler/bundle.bin"
        ))
        .expect("checked compiler fixture");
        let plan = bundle
            .bundle()
            .commands()
            .iter()
            .find(|plan| plan.name() == "CreateBudget")
            .expect("CreateBudget plan");
        let reference = ExecutablePlanRef::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
            plan.command_id(),
            plan.plan_hash(),
        );
        let normalized_input = normalized_input(plan);
        let facts = derive_input_command_facts(plan, normalized_input.clone())
            .expect("input-derived command facts");
        let partition = facts.partition_key().clone();
        let resolved = crate::test_support::resolve_genesis_plan(&bundle, &reference)
            .expect("exact checked plan resolves");
        CommandFixture {
            resolved,
            reference,
            normalized_input,
            partition,
        }
    }

    fn normalized_input(plan: &CommandPlan) -> CanonicalRecord {
        input_record(
            plan.input().record(),
            [
                (
                    "idempotency_key",
                    CanonicalValue::string(CALLER_KEY).expect("bounded caller key"),
                ),
                ("organization_id", CanonicalValue::Uuid([0x31; 16])),
                ("fiscal_year", CanonicalValue::I64(2026)),
                ("approved_amount", decimal(12_500)),
            ],
        )
    }

    fn scope(command: &CommandFixture) -> CommandIdempotencyScopeV1 {
        CommandIdempotencyScopeV1::new(
            database(1),
            environment(),
            TenantScope::Global,
            ActorId::new(PRINCIPAL).expect("bounded principal"),
            command.reference.contract_lineage().clone(),
            command.reference.command_id(),
        )
    }

    fn identity(command: &CommandFixture) -> IdempotencyIdentity {
        IdempotencyIdentity::new(
            database(1),
            environment(),
            TenantScope::Global,
            ActorId::new(PRINCIPAL).expect("bounded principal"),
            command.reference.contract_lineage().clone(),
            command.reference.command_id(),
            IdempotencyKeyDigest::from_hmac_bytes(
                DigestKeyId::new(1).expect("digest key ID"),
                [0x51; 32],
            ),
        )
    }

    fn input_hash(command: &CommandFixture) -> CanonicalInputHash {
        prepare_command_idempotency(
            &scope(command),
            &command.normalized_input,
            command
                .resolved
                .plan()
                .idempotency_input()
                .expect("mutation idempotency field"),
            &IdempotencyKey::new(CALLER_KEY).expect("bounded caller key"),
            &FixedDigestProvider,
        )
        .expect("idempotency preparation")
        .canonical_input_hash()
    }

    fn actor(kind: ActorKind) -> riffdb_types::AdmittedActorContext {
        riffdb_types::AdmittedActorContext::new(
            ActorId::new(PRINCIPAL).expect("bounded principal"),
            kind,
            TenantScope::Global,
            None,
        )
    }

    fn pending(
        command: &CommandFixture,
        plan: ExecutablePlanRef,
        canonical_input_hash: CanonicalInputHash,
        admission_request_id: RequestId,
        logical_time: LogicalTime,
        admitted_actor: riffdb_types::AdmittedActorContext,
        claims: StoredAdmittedProvenanceClaimsV1,
    ) -> StoredPendingAdmissionV1 {
        StoredPendingAdmissionV1::new(
            identity(command),
            canonical_input_hash,
            admission_request_id,
            plan,
            logical_time,
            admitted_actor,
            command.partition.clone(),
            claims,
        )
        .expect("valid pending admission")
    }

    fn pending_with_request(
        pending: &StoredPendingAdmissionV1,
        request: RequestId,
    ) -> StoredPendingAdmissionV1 {
        StoredPendingAdmissionV1::new(
            pending.identity().clone(),
            pending.canonical_input_hash(),
            request,
            pending.plan().clone(),
            pending.logical_time(),
            pending.actor().clone(),
            pending.partition_key().clone(),
            pending.provenance_claims().clone(),
        )
        .expect("changed pending request")
    }

    fn outcome_from(pending: &StoredPendingAdmissionV1) -> StoredOutcomeV1 {
        outcome_from_parts(
            pending,
            hash_partition_key(pending.partition_key().as_bytes()),
            Vec::new(),
        )
    }

    fn outcome_from_context(context: &PreEvaluationCommitContext) -> StoredOutcomeV1 {
        outcome_from_parts(
            context.pending(),
            context.partition_hash(),
            context.conflict_hashes().to_vec(),
        )
    }

    fn outcome_from_parts(
        pending: &StoredPendingAdmissionV1,
        partition_hash: riffdb_types::PartitionKeyHash,
        conflict_hashes: Vec<ConflictKeyHash>,
    ) -> StoredOutcomeV1 {
        StoredOutcomeV1::new(
            pending.identity().clone(),
            CommitSequence::new(3).expect("commit sequence"),
            pending.admission_request_id(),
            pending.plan().clone(),
            pending.canonical_input_hash(),
            pending.actor().clone(),
            pending.logical_time(),
            pending.partition_key().clone(),
            partition_hash,
            conflict_hashes,
            DeclaredOutcome::new(
                OutcomeId::first(),
                CanonicalRecord::new(Vec::new()).expect("empty outcome record"),
            )
            .expect("declared outcome"),
            pending.provenance_claims().clone(),
            provenance_id(4),
            DurabilityMode::Memory,
        )
        .expect("stored outcome")
    }

    fn legacy_uncertain_admission(
        command: &CommandFixture,
        invocation: RequestId,
    ) -> (
        UncertainCommandAdmission,
        StoredPendingAdmissionV1,
        IdempotencyLookupCandidatesV1,
        ScriptedRepository,
        ScriptedClock,
    ) {
        let repository = ScriptedRepository::new(
            AdmissionLookupResultV1::NotFound,
            AdmitBehavior::Error(StorageErrorKind::CommitStatusUnknown),
        );
        let clock = ScriptedClock::fixed(timestamp(52));
        let prepared = match prepare_command_admission_with_hash(
            preparation(command, AdmissionLookupResultV1::NotFound, invocation),
            &repository,
            &clock,
            &FixedServiceUuids,
            &riffdb_types::hash_conflict_key,
        )
        .expect("vacant preparation")
        {
            PreparedCommandAdmission::Vacant(prepared) => *prepared,
            PreparedCommandAdmission::Complete(_) => {
                panic!("vacant lookup must produce PreparedVacantAdmission")
            }
        };
        let request = AdmissionRequestV1::new(
            prepared.execution_candidate.lookup_candidates.clone(),
            prepared.execution_candidate.commit_context(),
        )
        .expect("vacant admission request");
        let write_error = repository
            .admit_or_resolve(request)
            .expect_err("simulated CommitStatusUnknown write failure");
        let error = vacant_admission_write_error(prepared, write_error);
        let uncertain = match error {
            CommandAdmissionError::AdmissionStatusUnknown(uncertain) => *uncertain,
            other => panic!("unexpected admission error: {other:?}"),
        };
        let (proposed_pending, lookup_candidates) = {
            let request = repository.admitted_request.borrow();
            let request = request.as_ref().expect("captured admission request");
            (
                request.proposed_pending().clone(),
                request.lookup_candidates().clone(),
            )
        };
        assert_eq!(repository.lookup_calls.get(), 1);
        assert_eq!(repository.admission_calls.get(), 1);
        assert_eq!(clock.calls.load(Ordering::Relaxed), 1);
        assert_eq!(uncertain.proposed_pending, proposed_pending);
        assert_eq!(uncertain.lookup_candidates, lookup_candidates);
        assert_eq!(
            uncertain.candidate.commit_context().pending(),
            &proposed_pending
        );
        (
            uncertain,
            proposed_pending,
            lookup_candidates,
            repository,
            clock,
        )
    }

    fn authorized(command: &CommandFixture) -> AuthorizedCommandExecution {
        let grant = CapabilityGrantV1::new(
            TenantScope::Global,
            PartitionScopeV1::All,
            CapabilityPermissionsV1::new(vec![CapabilityPermissionV1::InvokeCommand(
                command.reference.contract_lineage().clone(),
                command.reference.command_id(),
            )])
            .expect("permissions"),
            Vec::new(),
            NonZeroU16::new(10).expect("row bound"),
            Vec::new(),
        )
        .expect("grant");
        let fixture = AuthorizationFixture::new(AuthorizationFixtureConfig::new(
            database(1),
            environment(),
            ActorId::new(PRINCIPAL).expect("bounded principal"),
            ActorKind::Agent,
            Audience::new("riffdb-command-admission").expect("bounded audience"),
            AuthorizationFixtureTimes::new(timestamp(100), timestamp(300), timestamp(150)),
            grant,
        ))
        .expect("authorization fixture");
        let resolver = fixture.current_capability_resolver();
        let clock = FixedAuthorizationClock(timestamp(200));
        let decision = CurrentAuthorizer::new(
            &resolver,
            &clock,
            &NoopAuthorizationTelemetry,
            database(1),
            environment(),
        )
        .authorize(
            fixture.authenticated_principal(),
            OperationRequest::execute_command(
                command.reference.contract_lineage().clone(),
                command.reference.contract_version(),
                command.reference.command_id(),
                CommandExecutionClass::Mutation,
                command.partition.clone(),
            ),
        )
        .expect("policy decision");
        let Decision::Allow(proof) = decision else {
            panic!("fixture command must be allowed");
        };
        proof
            .into_command_execution(
                UntrustedInvocationClaims::new(None, None, None, None, None),
                AgentSessionAdmissionPolicy::Discard,
            )
            .expect("command authorization")
    }

    fn preparation(
        command: &CommandFixture,
        original: AdmissionLookupResultV1,
        invocation_request_id: RequestId,
    ) -> CommandExecutionPreparation {
        let caller_key = IdempotencyKey::new(CALLER_KEY).expect("bounded caller key");
        let lookup = prepare_idempotency_lookup(&scope(command), &caller_key, &FixedDigestProvider)
            .expect("idempotency lookup preparation");
        let inspection = IdempotencyInspectionExecutor::new(&ObservationRepository(original))
            .inspect(lookup)
            .expect("idempotency inspection");
        let idempotency = inspection
            .confirm_input(
                &command.normalized_input,
                command
                    .resolved
                    .plan()
                    .idempotency_input()
                    .expect("mutation idempotency field"),
                &caller_key,
            )
            .expect("input confirmation")
            .bind_selected_plan(command.reference.clone())
            .expect("selected plan binding");
        let facts =
            derive_input_command_facts(command.resolved.plan(), command.normalized_input.clone())
                .expect("input-derived facts");
        let (control, _) = CommandRequestControl::new(
            Instant::now()
                .checked_add(Duration::from_secs(30))
                .expect("future deadline"),
        );
        CommandExecutionPreparation::new(
            database(1),
            &environment(),
            command.resolved.clone(),
            command.normalized_input.clone(),
            idempotency,
            facts,
            authorized(command),
            invocation_request_id,
            riffdb_types::ServiceIngressKindV1::Grpc,
            control,
        )
        .expect("exact command preparation")
    }

    // A durable pending admission (a crash between the pending write and the
    // commit) under replay-only admission, as a contextual reaction whose
    // lease is no longer live is admitted, is never resumed: the outcome is
    // unknown, nothing is written, and no execution candidate exists. The
    // same pending admission under ordinary admission, as a redelivered event
    // with a live lease submits it under the attempt-independent reaction
    // key, resumes and executes it once. A vacant identity under replay-only
    // admission admits nothing (ADR-0382 decision 6, CTX-005).
    // req: CTX-005, CTX-007
    #[test]
    fn replay_only_admission_never_resumes_a_pending_admission_or_admits_a_vacant_one() {
        let command = fixture();
        let stored = pending(
            &command,
            command.reference.clone(),
            input_hash(&command),
            request_id(8),
            LogicalTime::new(timestamp(888)),
            actor(ActorKind::Service),
            StoredAdmittedProvenanceClaimsV1::new(None, None, None, None).expect("claims"),
        );
        let state = StoredAdmissionStateV1::Pending(stored.clone());
        let found = || AdmissionLookupResultV1::Found(Box::new(state.clone()));

        let stale = ScriptedRepository::new(found(), AdmitBehavior::EchoCreated);
        let clock = ScriptedClock::fixed(timestamp(999));
        let result = reduce_command_admission(
            &stale,
            &clock,
            &FixedServiceUuids,
            preparation(&command, found(), request_id(9)).replay_only(),
        )
        .expect("replay-only admission answers");
        assert!(
            matches!(result, CommandAdmissionResult::ReplayOnlyPending),
            "a stale reaction must never resume the pending admission: {result:?}"
        );
        assert_eq!(stale.admission_calls.get(), 0);
        assert_eq!(clock.calls.load(Ordering::Relaxed), 0);

        let live = ScriptedRepository::new(found(), AdmitBehavior::EchoCreated);
        let resumed = reduce_command_admission(
            &live,
            &ScriptedClock::fixed(timestamp(999)),
            &FixedServiceUuids,
            preparation(&command, found(), request_id(10)),
        )
        .expect("live admission resumes");
        let CommandAdmissionResult::Execute(candidate) = resumed else {
            panic!("a live redelivery resumes the pending admission once");
        };
        assert_eq!(candidate.commit_context().pending(), &stored);
        assert_eq!(live.admission_calls.get(), 0);

        let vacant = ScriptedRepository::new(
            AdmissionLookupResultV1::NotFound,
            AdmitBehavior::EchoCreated,
        );
        let vacant_clock = ScriptedClock::fixed(timestamp(999));
        let result = reduce_command_admission(
            &vacant,
            &vacant_clock,
            &FixedServiceUuids,
            preparation(&command, AdmissionLookupResultV1::NotFound, request_id(11)).replay_only(),
        )
        .expect("replay-only admission answers");
        assert!(matches!(result, CommandAdmissionResult::ReplayOnlyVacant));
        assert_eq!(vacant_clock.calls.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn vacant_freezes_exact_pending_once_and_builds_bound_candidate() {
        let command = fixture();
        let invocation = request_id(7);
        let admitted_at = timestamp(777);
        let repository = ScriptedRepository::new(
            AdmissionLookupResultV1::NotFound,
            AdmitBehavior::EchoCreated,
        );
        let clock = ScriptedClock::fixed(admitted_at);

        let result = reduce_command_admission(
            &repository,
            &clock,
            &FixedServiceUuids,
            preparation(&command, AdmissionLookupResultV1::NotFound, invocation),
        )
        .expect("new admission");
        let CommandAdmissionResult::Execute(candidate) = result else {
            panic!("vacant identity must produce an execution candidate");
        };

        assert_eq!(repository.lookup_calls.get(), 1);
        assert_eq!(repository.admission_calls.get(), 0);
        assert_eq!(clock.calls.load(Ordering::Relaxed), 1);
        let proposed = candidate.commit_context().pending();
        assert_eq!(proposed.admission_request_id(), invocation);
        assert_eq!(proposed.plan(), &command.reference);
        assert_eq!(proposed.logical_time(), LogicalTime::new(admitted_at));
        assert_eq!(proposed.actor(), &actor(ActorKind::Agent));
        assert_eq!(proposed.partition_key(), &command.partition);
        assert_eq!(proposed.provenance_claims(), &Default::default());
        assert_eq!(proposed.canonical_input_hash(), input_hash(&command));
        assert_eq!(candidate.invocation_request_id(), invocation);
        assert_eq!(candidate.resolved_plan().reference(), &command.reference);
        assert_eq!(candidate.normalized_input(), &command.normalized_input);
        assert_eq!(
            candidate
                .lookup_candidates_for_resolution()
                .expect("singleton resolution lookup")
                .as_slice(),
            &[proposed.identity().clone()]
        );

        let facts =
            derive_input_command_facts(command.resolved.plan(), command.normalized_input.clone())
                .expect("facts");
        let mut expected_raw = facts.declared_conflict_keys().to_vec();
        expected_raw.sort_unstable();
        expected_raw.dedup();
        assert_eq!(candidate.raw_conflict_keys(), expected_raw);
        let snapshot = candidate.snapshot_request_for_attempt();
        assert_eq!(snapshot.plan(), &command.reference);
        assert!(snapshot.range_targets().is_empty());
        assert_eq!(
            snapshot.binding_targets().len(),
            command.resolved.plan().bindings().len()
        );
        assert_eq!(
            snapshot.binding_targets()[0].key(),
            &facts.binding_entity_keys()[0]
        );
    }

    #[test]
    fn pending_resume_reuses_every_stored_admission_fact_without_clock_or_write() {
        let command = fixture();
        let claims = StoredAdmittedProvenanceClaimsV1::new(
            Some(SourceRepository::new("secret/repository").expect("repository")),
            Some(SourceCommit::new("abc123").expect("commit")),
            None,
            None,
        )
        .expect("stored claims");
        let stored = pending(
            &command,
            command.reference.clone(),
            input_hash(&command),
            request_id(8),
            LogicalTime::new(timestamp(888)),
            actor(ActorKind::Service),
            claims,
        )
        .with_service_values(
            CanonicalRecord::new(vec![(
                riffdb_types::FieldId::new(99).expect("service field"),
                CanonicalValue::Uuid(request_id(0x70).into_bytes()),
            )])
            .expect("service values"),
        )
        .expect("service values attach");
        let state = StoredAdmissionStateV1::Pending(stored.clone());
        let repository = ScriptedRepository::new(
            AdmissionLookupResultV1::Found(Box::new(state.clone())),
            AdmitBehavior::EchoCreated,
        );
        let clock = ScriptedClock::fixed(timestamp(999));
        let current_invocation = request_id(9);

        let service_uuids = CountingServiceUuids {
            calls: AtomicUsize::new(0),
        };
        let result = reduce_command_admission(
            &repository,
            &clock,
            &service_uuids,
            preparation(
                &command,
                AdmissionLookupResultV1::Found(Box::new(state)),
                current_invocation,
            ),
        )
        .expect("pending resume");
        let CommandAdmissionResult::Execute(candidate) = result else {
            panic!("pending state must resume execution");
        };

        assert_eq!(repository.lookup_calls.get(), 1);
        assert_eq!(repository.admission_calls.get(), 0);
        assert_eq!(clock.calls.load(Ordering::Relaxed), 0);
        assert_eq!(service_uuids.calls.load(Ordering::SeqCst), 0);
        assert_eq!(candidate.commit_context().pending(), &stored);
        assert_eq!(
            candidate.commit_context().pending().admission_request_id(),
            request_id(8)
        );
        assert_eq!(candidate.invocation_request_id(), current_invocation);
        assert_eq!(
            candidate.commit_context().pending().actor(),
            &actor(ActorKind::Service)
        );
        assert_eq!(
            candidate.commit_context().pending().logical_time(),
            LogicalTime::new(timestamp(888))
        );
        assert_eq!(
            candidate.commit_context().pending().provenance_claims(),
            stored.provenance_claims()
        );
        assert_eq!(
            candidate
                .lookup_candidates_for_resolution()
                .expect("singleton resolution lookup")
                .as_slice(),
            &[stored.identity().clone()]
        );
    }

    #[test]
    fn terminal_and_mismatch_dispositions_never_sample_clock_or_write() {
        let command = fixture();
        let base = pending(
            &command,
            command.reference.clone(),
            input_hash(&command),
            request_id(10),
            LogicalTime::new(timestamp(10)),
            actor(ActorKind::Agent),
            StoredAdmittedProvenanceClaimsV1::default(),
        );
        let outcome = outcome_from(&base);
        let failure =
            StoredExecutionFailedV1::new(base.clone(), ExecutionFailureCode::ArithmeticFault);

        let cases = [
            StoredAdmissionStateV1::StoredOutcome(outcome.clone()),
            StoredAdmissionStateV1::ExecutionFailed(failure.clone()),
        ];
        for (index, state) in cases.into_iter().enumerate() {
            let repository = ScriptedRepository::new(
                AdmissionLookupResultV1::Found(Box::new(state)),
                AdmitBehavior::EchoCreated,
            );
            let clock = ScriptedClock::fixed(timestamp(20));
            let result = reduce_command_admission(
                &repository,
                &clock,
                &FixedServiceUuids,
                preparation(
                    &command,
                    AdmissionLookupResultV1::NotFound,
                    request_id(20 + u8::try_from(index).expect("small index")),
                ),
            )
            .expect("terminal replay");
            match (index, result) {
                (0, CommandAdmissionResult::Outcome(actual)) => assert_eq!(actual, outcome),
                (1, CommandAdmissionResult::ExecutionFailed(actual)) => {
                    assert_eq!(actual, failure)
                }
                _ => panic!("wrong terminal disposition"),
            }
            assert_eq!(repository.lookup_calls.get(), 1);
            assert_eq!(repository.admission_calls.get(), 0);
            assert_eq!(clock.calls.load(Ordering::Relaxed), 0);
        }

        let changed_plan = ExecutablePlanRef::new(
            command.reference.contract_lineage().clone(),
            command.reference.contract_version(),
            command.reference.contract_bundle_hash(),
            command.reference.command_id(),
            riffdb_types::PlanHash::from_bytes([0xa1; 32]),
        );
        let changed = pending(
            &command,
            changed_plan,
            input_hash(&command),
            request_id(30),
            LogicalTime::new(timestamp(30)),
            actor(ActorKind::Agent),
            StoredAdmittedProvenanceClaimsV1::default(),
        );
        let mismatched = pending(
            &command,
            command.reference.clone(),
            CanonicalInputHash::from_bytes([0xb2; 32]),
            request_id(31),
            LogicalTime::new(timestamp(31)),
            actor(ActorKind::Agent),
            StoredAdmittedProvenanceClaimsV1::default(),
        );
        for (state, expect_changed) in [(changed, true), (mismatched, false)] {
            let repository = ScriptedRepository::new(
                AdmissionLookupResultV1::Found(Box::new(StoredAdmissionStateV1::Pending(state))),
                AdmitBehavior::EchoCreated,
            );
            let clock = ScriptedClock::fixed(timestamp(40));
            let result = reduce_command_admission(
                &repository,
                &clock,
                &FixedServiceUuids,
                preparation(&command, AdmissionLookupResultV1::NotFound, request_id(40)),
            )
            .expect("closed retry disposition");
            assert!(matches!(
                (expect_changed, result),
                (true, CommandAdmissionResult::PreparationChanged)
                    | (false, CommandAdmissionResult::InputMismatch)
            ));
            assert_eq!(repository.admission_calls.get(), 0);
            assert_eq!(clock.calls.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn terminal_replay_requires_the_exact_currently_authorized_partition() {
        let command = fixture();
        let mut wrong_partition = riffdb_types::PartitionKeyBuilder::new(AggregateTypeId::first());
        wrong_partition
            .push_u64(999)
            .expect("bounded partition component");
        let wrong_partition = wrong_partition.finish().expect("canonical partition");
        assert_ne!(wrong_partition, command.partition);
        let wrong_pending = StoredPendingAdmissionV1::new(
            identity(&command),
            input_hash(&command),
            request_id(41),
            command.reference.clone(),
            LogicalTime::new(timestamp(41)),
            actor(ActorKind::Agent),
            wrong_partition,
            StoredAdmittedProvenanceClaimsV1::default(),
        )
        .expect("structurally valid but plan-inconsistent partition");
        let cases = [
            StoredAdmissionStateV1::StoredOutcome(outcome_from(&wrong_pending)),
            StoredAdmissionStateV1::ExecutionFailed(StoredExecutionFailedV1::new(
                wrong_pending,
                ExecutionFailureCode::ArithmeticFault,
            )),
        ];

        for (index, state) in cases.into_iter().enumerate() {
            let repository = ScriptedRepository::new(
                AdmissionLookupResultV1::Found(Box::new(state)),
                AdmitBehavior::EchoCreated,
            );
            let clock = ScriptedClock::fixed(timestamp(42));
            let error = reduce_command_admission(
                &repository,
                &clock,
                &FixedServiceUuids,
                preparation(
                    &command,
                    AdmissionLookupResultV1::NotFound,
                    request_id(42 + u8::try_from(index).expect("small index")),
                ),
            )
            .expect_err("terminal replay for another partition must fail closed");

            assert!(matches!(error, CommandAdmissionError::Integrity));
            assert_eq!(repository.lookup_calls.get(), 1);
            assert_eq!(repository.admission_calls.get(), 0);
            assert_eq!(clock.calls.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn recheck_clock_and_admission_write_failures_remain_distinct() {
        let command = fixture();
        let read_repository = ScriptedRepository::read_error(
            riffdb_storage_api::StorageErrorKind::CommitStatusUnknown,
        );
        let read_clock = ScriptedClock::fixed(timestamp(50));
        let read_error = reduce_command_admission(
            &read_repository,
            &read_clock,
            &FixedServiceUuids,
            preparation(&command, AdmissionLookupResultV1::NotFound, request_id(50)),
        )
        .expect_err("recheck read must fail");
        assert!(matches!(read_error, CommandAdmissionError::Recheck(_)));
        assert_eq!(read_repository.admission_calls.get(), 0);
        assert_eq!(read_clock.calls.load(Ordering::Relaxed), 0);

        let clock_repository = ScriptedRepository::new(
            AdmissionLookupResultV1::NotFound,
            AdmitBehavior::EchoCreated,
        );
        let failed_clock = ScriptedClock::failing();
        let clock_error = reduce_command_admission(
            &clock_repository,
            &failed_clock,
            &FixedServiceUuids,
            preparation(&command, AdmissionLookupResultV1::NotFound, request_id(51)),
        )
        .expect_err("clock failure must prevent admission");
        assert!(matches!(clock_error, CommandAdmissionError::Clock(_)));
        assert_eq!(failed_clock.calls.load(Ordering::Relaxed), 1);
        assert_eq!(clock_repository.admission_calls.get(), 0);

        let write_repository = ScriptedRepository::new(
            AdmissionLookupResultV1::NotFound,
            AdmitBehavior::Error(riffdb_storage_api::StorageErrorKind::CommitStatusUnknown),
        );
        let write_clock = ScriptedClock::fixed(timestamp(52));
        let write_result = reduce_command_admission(
            &write_repository,
            &write_clock,
            &FixedServiceUuids,
            preparation(&command, AdmissionLookupResultV1::NotFound, request_id(52)),
        )
        .expect("fresh commands do not perform a pending-admission write");
        assert!(matches!(write_result, CommandAdmissionResult::Execute(_)));
        assert_eq!(write_repository.lookup_calls.get(), 1);
        assert_eq!(write_repository.admission_calls.get(), 0);
        assert_eq!(write_clock.calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn legacy_uncertain_admission_exact_pending_retains_but_does_not_execute_the_candidate() {
        let command = fixture();
        let (uncertain, proposed_pending, lookup_candidates, original, clock) =
            legacy_uncertain_admission(&command, request_id(53));
        let recovery = ScriptedRepository::new(
            AdmissionLookupResultV1::Found(Box::new(StoredAdmissionStateV1::Pending(
                proposed_pending.clone(),
            ))),
            AdmitBehavior::EchoCreated,
        );

        let resolution = resolve_uncertain_command_admission(&recovery, uncertain);
        let UncertainCommandAdmissionResolution::ProvenPending(candidate) = resolution else {
            panic!("exact pending admission must retain its original candidate");
        };

        assert_eq!(candidate.commit_context().pending(), &proposed_pending);
        assert_eq!(candidate.invocation_request_id(), request_id(53));
        assert_eq!(recovery.lookup_calls.get(), 1);
        assert_eq!(
            recovery.lookup_requests.borrow().as_slice(),
            &[lookup_candidates]
        );
        assert_eq!(recovery.admission_calls.get(), 0);
        assert_eq!(original.admission_calls.get(), 1);
        assert_eq!(clock.calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn legacy_uncertain_admission_exact_terminal_states_replay_without_execution() {
        let command = fixture();

        let (uncertain, _, lookup_candidates, original, clock) =
            legacy_uncertain_admission(&command, request_id(54));
        let outcome = outcome_from_context(uncertain.candidate.commit_context());
        let recovery = ScriptedRepository::new(
            AdmissionLookupResultV1::Found(Box::new(StoredAdmissionStateV1::StoredOutcome(
                outcome.clone(),
            ))),
            AdmitBehavior::EchoCreated,
        );
        let result = resolve_uncertain_command_admission(&recovery, uncertain);
        let UncertainCommandAdmissionResolution::Outcome(actual) = result else {
            panic!("exact terminal outcome must replay");
        };
        assert_eq!(actual, outcome);
        assert_eq!(recovery.lookup_calls.get(), 1);
        assert_eq!(
            recovery.lookup_requests.borrow().as_slice(),
            &[lookup_candidates]
        );
        assert_eq!(recovery.admission_calls.get(), 0);
        assert_eq!(original.admission_calls.get(), 1);
        assert_eq!(clock.calls.load(Ordering::Relaxed), 1);

        let (uncertain, proposed_pending, lookup_candidates, original, clock) =
            legacy_uncertain_admission(&command, request_id(55));
        let failure =
            StoredExecutionFailedV1::new(proposed_pending, ExecutionFailureCode::ResourceLimit);
        let recovery = ScriptedRepository::new(
            AdmissionLookupResultV1::Found(Box::new(StoredAdmissionStateV1::ExecutionFailed(
                failure.clone(),
            ))),
            AdmitBehavior::EchoCreated,
        );
        let result = resolve_uncertain_command_admission(&recovery, uncertain);
        let UncertainCommandAdmissionResolution::ExecutionFailed(actual) = result else {
            panic!("exact terminal execution failure must replay");
        };
        assert_eq!(actual, failure);
        assert_eq!(recovery.lookup_calls.get(), 1);
        assert_eq!(
            recovery.lookup_requests.borrow().as_slice(),
            &[lookup_candidates]
        );
        assert_eq!(recovery.admission_calls.get(), 0);
        assert_eq!(original.admission_calls.get(), 1);
        assert_eq!(clock.calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn legacy_uncertain_admission_mismatch_and_multiple_matches_are_integrity() {
        let command = fixture();
        for case in 0_u8..3 {
            let (uncertain, proposed_pending, _, original, clock) =
                legacy_uncertain_admission(&command, request_id(56 + case));
            let changed = pending_with_request(&proposed_pending, request_id(90 + case));
            let state = match case {
                0 => StoredAdmissionStateV1::Pending(changed),
                1 => StoredAdmissionStateV1::StoredOutcome(outcome_from(&changed)),
                2 => StoredAdmissionStateV1::ExecutionFailed(StoredExecutionFailedV1::new(
                    changed,
                    ExecutionFailureCode::ArithmeticFault,
                )),
                _ => unreachable!("bounded cases"),
            };
            let recovery = ScriptedRepository::new(
                AdmissionLookupResultV1::Found(Box::new(state)),
                AdmitBehavior::EchoCreated,
            );

            assert!(matches!(
                resolve_uncertain_command_admission(&recovery, uncertain),
                UncertainCommandAdmissionResolution::Integrity
            ));
            assert_eq!(recovery.lookup_calls.get(), 1);
            assert_eq!(recovery.admission_calls.get(), 0);
            assert_eq!(original.admission_calls.get(), 1);
            assert_eq!(clock.calls.load(Ordering::Relaxed), 1);
        }

        let (uncertain, _, _, original, clock) =
            legacy_uncertain_admission(&command, request_id(59));
        let recovery = ScriptedRepository::new(
            AdmissionLookupResultV1::MultipleMatches,
            AdmitBehavior::EchoCreated,
        );
        assert!(matches!(
            resolve_uncertain_command_admission(&recovery, uncertain),
            UncertainCommandAdmissionResolution::Integrity
        ));
        assert_eq!(recovery.lookup_calls.get(), 1);
        assert_eq!(recovery.admission_calls.get(), 0);
        assert_eq!(original.admission_calls.get(), 1);
        assert_eq!(clock.calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn legacy_uncertain_admission_missing_or_lookup_failure_remains_outcome_unknown() {
        let command = fixture();
        for read_fails in [false, true] {
            let seed = if read_fails { 61 } else { 60 };
            let (uncertain, _, _, original, clock) =
                legacy_uncertain_admission(&command, request_id(seed));
            let recovery = if read_fails {
                ScriptedRepository::read_error(StorageErrorKind::Unavailable)
            } else {
                ScriptedRepository::new(
                    AdmissionLookupResultV1::NotFound,
                    AdmitBehavior::EchoCreated,
                )
            };

            let UncertainCommandAdmissionResolution::OutcomeUnknown(failure) =
                resolve_uncertain_command_admission(&recovery, uncertain)
            else {
                panic!("missing or unreadable admission must remain uncertain");
            };
            assert_eq!(
                failure.admission_error().kind(),
                StorageErrorKind::CommitStatusUnknown
            );
            assert_eq!(
                failure.lookup_error().map(StorageError::kind),
                read_fails.then_some(StorageErrorKind::Unavailable)
            );
            assert_eq!(recovery.lookup_calls.get(), 1);
            assert_eq!(recovery.admission_calls.get(), 0);
            assert_eq!(original.admission_calls.get(), 1);
            assert_eq!(clock.calls.load(Ordering::Relaxed), 1);
        }
    }

    #[test]
    fn fresh_vacancy_never_invokes_the_legacy_admission_repository() {
        let command = fixture();
        let behaviors = [
            AdmitBehavior::DifferentCreated,
            AdmitBehavior::EchoResumed,
            AdmitBehavior::EchoOutcome,
            AdmitBehavior::EchoExecutionFailed,
            AdmitBehavior::InputMismatch,
            AdmitBehavior::MultipleMatches,
        ];
        for (index, behavior) in behaviors.into_iter().enumerate() {
            let repository = ScriptedRepository::new(AdmissionLookupResultV1::NotFound, behavior);
            let clock = ScriptedClock::fixed(timestamp(60));
            let result = reduce_command_admission(
                &repository,
                &clock,
                &FixedServiceUuids,
                preparation(
                    &command,
                    AdmissionLookupResultV1::NotFound,
                    request_id(60 + u8::try_from(index).expect("small index")),
                ),
            )
            .expect("vacancy remains speculative until the terminal transaction");
            assert!(matches!(result, CommandAdmissionResult::Execute(_)));
            assert_eq!(repository.lookup_calls.get(), 1);
            assert_eq!(repository.admission_calls.get(), 0);
            assert_eq!(clock.calls.load(Ordering::Relaxed), 1);
        }
    }

    #[test]
    fn cross_aggregate_conflict_acquisition_is_globally_ordered_and_deadlock_free() {
        // ADR-0170 lets one command own conflict keys in several aggregates.
        // Two commands acquiring an overlapping set in opposite orders would
        // deadlock, so the safety property is that *every* command acquires in
        // ascending order of one global total order. `ConflictKeyBuilder`
        // prefixes each key with its aggregate, so sorting the raw keys is that
        // order -- across aggregates as well as within one.
        fn key(aggregate: u32, value: u64) -> ConflictKey {
            let mut builder = riffdb_types::ConflictKeyBuilder::new(
                AggregateTypeId::new(aggregate).expect("nonzero"),
            );
            builder.push_u64(value).expect("bounded component");
            builder.finish().expect("conflict key")
        }

        // Orders is aggregate 1, Inventory is aggregate 2. Each command
        // declares its bindings in the order the contract author wrote them,
        // which is the order that would deadlock.
        let first_declared = vec![key(2, 5), key(1, 7), key(1, 3)];
        let second_declared = vec![key(1, 3), key(2, 5)];

        // The declared orders disagree about the shared pair, so an
        // acquisition that honoured declaration order could cycle. This
        // assertion is what makes the test fail if the sort is removed.
        let shared = (key(1, 3), key(2, 5));
        let declared_position = |declared: &[ConflictKey], probe: &ConflictKey| {
            declared.iter().position(|entry| entry == probe)
        };
        assert!(
            (declared_position(&first_declared, &shared.0)
                > declared_position(&first_declared, &shared.1))
                != (declared_position(&second_declared, &shared.0)
                    > declared_position(&second_declared, &shared.1)),
            "the fixture must declare the shared keys in opposing orders"
        );

        let (first, _) =
            lower_conflict_keys(&first_declared, &hash_conflict_key).expect("first lowering");
        let (second, _) =
            lower_conflict_keys(&second_declared, &hash_conflict_key).expect("second lowering");

        // Every command acquires ascending, which is the standard
        // resource-ordering proof that no acquisition cycle can form.
        assert!(first.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(second.windows(2).all(|pair| pair[0] < pair[1]));

        // And the order spans aggregates: aggregate 1's keys precede
        // aggregate 2's, in both commands, whatever the author declared.
        assert_eq!(first, vec![key(1, 3), key(1, 7), key(2, 5)]);
        assert_eq!(second, vec![key(1, 3), key(2, 5)]);
    }

    #[test]
    fn raw_conflicts_are_bounded_sorted_deduplicated_and_collision_checked() {
        fn conflict(value: u64) -> ConflictKey {
            let mut builder = riffdb_types::ConflictKeyBuilder::new(AggregateTypeId::first());
            builder.push_u64(value).expect("bounded component");
            builder.finish().expect("conflict key")
        }

        let declared = vec![conflict(3), conflict(1), conflict(3), conflict(2)];
        let (raw, hashes) = lower_conflict_keys(&declared, &hash_conflict_key).expect("lowering");
        assert_eq!(raw, vec![conflict(1), conflict(2), conflict(3)]);
        assert!(hashes.windows(2).all(|pair| pair[0] < pair[1]));

        let collision = lower_conflict_keys(&[conflict(1), conflict(2)], &|_| {
            ConflictKeyHash::from_bytes([0x44; 32])
        })
        .expect_err("distinct raw keys with one hash must fail closed");
        assert!(matches!(collision, CommandAdmissionError::Integrity));
        assert!(matches!(
            lower_conflict_keys(&[], &hash_conflict_key),
            Err(CommandAdmissionError::Integrity)
        ));

        let over_limit = (0..=MAX_COMMAND_CONFLICT_KEYS_V1)
            .map(|value| conflict(u64::try_from(value).expect("usize fits u64")))
            .collect::<Vec<_>>();
        let hash_calls = Cell::new(0);
        let error = lower_conflict_keys(&over_limit, &|bytes| {
            hash_calls.set(hash_calls.get() + 1);
            hash_conflict_key(bytes)
        })
        .expect_err("conflict count must be checked before hashing");
        assert!(matches!(error, CommandAdmissionError::Integrity));
        assert_eq!(hash_calls.get(), 0);

        // Declared duplicates count once (ADR-0177 decision 2); the declared
        // vector itself stays bounded.
        let duplicates = vec![conflict(9); MAX_COMMAND_DECLARED_CONFLICT_KEYS_V1];
        let (keys, hashes) = lower_conflict_keys(&duplicates, &hash_conflict_key)
            .expect("declared duplicates deduplicate to one key");
        assert_eq!(keys, vec![conflict(9)]);
        assert_eq!(hashes.len(), 1);
        assert!(matches!(
            lower_conflict_keys(
                &vec![conflict(9); MAX_COMMAND_DECLARED_CONFLICT_KEYS_V1 + 1],
                &hash_conflict_key
            ),
            Err(CommandAdmissionError::Integrity)
        ));
    }

    #[test]
    fn snapshot_lowering_preserves_binding_and_root_orders_with_empty_ranges() {
        fn entity_key(entity_type: EntityTypeId, value: u64) -> EntityKey {
            let mut builder = riffdb_types::EntityKeyBuilder::new(entity_type);
            builder.push_u64(value).expect("bounded component");
            builder.finish().expect("entity key")
        }

        let command = fixture();
        let first = EntityTypeId::first();
        let second = EntityTypeId::new(2).expect("entity type");
        let third = EntityTypeId::new(3).expect("entity type");
        let binding_keys = vec![entity_key(second, 20), entity_key(first, 10)];
        let root_keys = vec![entity_key(third, 30), entity_key(second, 21)];
        let proof = lower_snapshot_parts(
            &command.reference,
            &[second, first],
            &binding_keys,
            &[third, second],
            &root_keys,
            Vec::new(),
        )
        .expect("snapshot lowering");
        let request = proof.request_for_attempt();
        assert_eq!(
            request
                .binding_targets()
                .iter()
                .map(EntityTarget::entity_type_id)
                .collect::<Vec<_>>(),
            vec![second, first]
        );
        assert_eq!(
            request
                .root_validation_targets()
                .iter()
                .map(EntityTarget::entity_type_id)
                .collect::<Vec<_>>(),
            vec![third, second]
        );
        assert_eq!(request.binding_targets()[0].key(), &binding_keys[0]);
        assert_eq!(request.root_validation_targets()[1].key(), &root_keys[1]);
        assert!(request.range_targets().is_empty());
        assert!(matches!(
            lower_snapshot_parts(
                &command.reference,
                &[first],
                &binding_keys,
                &[third, second],
                &root_keys,
                Vec::new(),
            ),
            Err(CommandAdmissionError::Integrity)
        ));
    }

    #[test]
    fn admission_diagnostics_and_private_proofs_are_redacted() {
        let errors = [
            CommandAdmissionError::Integrity,
            CommandAdmissionError::Clock(AdmissionClockError),
            CommandAdmissionError::AdmissionWrite(StorageError::new(
                riffdb_storage_api::StorageErrorKind::Unavailable,
                None,
            )),
        ];
        for error in errors {
            assert_eq!(format!("{error:?}"), "CommandAdmissionError([REDACTED])");
            assert_eq!(
                error.to_string(),
                "command admission could not be completed"
            );
        }

        let command = fixture();
        let unknown = UncertainCommandAdmissionResolution::OutcomeUnknown(
            UncertainCommandAdmissionReadFailure {
                admission_error: StorageError::new(StorageErrorKind::CommitStatusUnknown, None),
                lookup_error: Some(StorageError::new(StorageErrorKind::Unavailable, None)),
            },
        );
        assert_eq!(format!("{unknown:?}"), "OutcomeUnknown([REDACTED])");

        let repository = ScriptedRepository::new(
            AdmissionLookupResultV1::NotFound,
            AdmitBehavior::EchoCreated,
        );
        let result = reduce_command_admission(
            &repository,
            &ScriptedClock::fixed(timestamp(70)),
            &FixedServiceUuids,
            preparation(&command, AdmissionLookupResultV1::NotFound, request_id(70)),
        )
        .expect("candidate");
        assert_eq!(format!("{result:?}"), "Execute([REDACTED])");
        let CommandAdmissionResult::Execute(candidate) = result else {
            unreachable!("checked above")
        };
        assert_eq!(
            format!("{candidate:?}"),
            "CommandExecutionCandidate([REDACTED])"
        );
        assert!(!format!("{candidate:?}").contains(CALLER_KEY));
        assert!(!format!("{candidate:?}").contains(PRINCIPAL));
    }
}
