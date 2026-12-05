#![forbid(unsafe_code)]

//! Synchronous deterministic execution of checked command plans.
//!
//! Execution starts from an already-owned [`ReadSnapshot`]. This crate does not
//! perform pre-snapshot admission or capability acquisition and owns no I/O,
//! clock, entropy, provenance, or durable commit authority.

mod indexed_selection;

use std::collections::BTreeSet;
use std::error::Error;
use std::fmt;

use riffdb_contract_ir::{
    BindingId, BindingMode, BindingPlan, CommandDecisionActionV1, CommandDecisionPlanV1,
    CommandPlan, ContractBundle, DeleteCheckModeV1, ExecutionClass, Instruction,
    ObjectConstruction, RecordSchema, RootValidationReadId, SchemaIr, ValueType,
    WorkflowLeaseOperation,
};
use riffdb_invariant::{
    BorrowedInputCommandFacts, EvaluationBatch, EvaluationError, ExpressionEvaluator,
    ExpressionValueSource, derive_input_command_facts_ref,
};
use riffdb_storage_api::{
    DeclaredOutcome, DurableKeySchemaBindingV1, EmbeddingWriteIntentV1, EntityMutation,
    EntityObservation, EntityPostImage, EntityTarget, EvaluatedCommand, EvaluatedCommandBuilder,
    EvaluationBudget, EventIntent, ExecutablePlanRef, ReadSnapshot, StorageValueError,
    StoredEventPolicyAnchorV1,
};
use riffdb_types::{
    AdmittedActorContext, CanonicalCodecError, CanonicalRecord, CanonicalValue, EmbeddingMetadata,
    EntityKey, FieldId, LogicalTime, MAX_CANONICAL_DOCUMENT_BYTES, PartitionKey, RequestId,
    RowPolicyName, Timestamp, ValueError, canonical_record_encoded_len,
    canonical_value_encoded_len,
};

/// Immutable values admitted for one deterministic command evaluation.
#[derive(Clone, Eq, PartialEq)]
pub struct TransactionContext {
    request_id: RequestId,
    actor: AdmittedActorContext,
    plan: ExecutablePlanRef,
    tx_time: LogicalTime,
    partition_key: PartitionKey,
    service_values: CanonicalRecord,
}

impl TransactionContext {
    /// Constructs a context from coordinator- and policy-checked values.
    #[must_use]
    pub fn new(
        request_id: RequestId,
        actor: AdmittedActorContext,
        plan: ExecutablePlanRef,
        tx_time: LogicalTime,
        partition_key: PartitionKey,
    ) -> Self {
        Self {
            request_id,
            actor,
            plan,
            tx_time,
            partition_key,
            service_values: CanonicalRecord::new(Vec::new())
                .expect("the empty canonical service-value record is valid"),
        }
    }

    /// Constructs a context containing service-observed values sealed before evaluation.
    #[must_use]
    pub fn new_with_service_values(
        request_id: RequestId,
        actor: AdmittedActorContext,
        plan: ExecutablePlanRef,
        tx_time: LogicalTime,
        partition_key: PartitionKey,
        service_values: CanonicalRecord,
    ) -> Self {
        Self {
            request_id,
            actor,
            plan,
            tx_time,
            partition_key,
            service_values,
        }
    }

    /// Returns the original admitted request identity.
    #[must_use]
    pub const fn request_id(&self) -> RequestId {
        self.request_id
    }

    /// Borrows the immutable admitted actor context.
    #[must_use]
    pub const fn actor(&self) -> &AdmittedActorContext {
        &self.actor
    }

    /// Borrows the exact historical executable-plan identity.
    #[must_use]
    pub const fn plan(&self) -> &ExecutablePlanRef {
        &self.plan
    }

    /// Returns the fixed coordinator-supplied logical time.
    #[must_use]
    pub const fn tx_time(&self) -> LogicalTime {
        self.tx_time
    }

    /// Borrows the validated one-aggregate partition identity.
    #[must_use]
    pub const fn partition_key(&self) -> &PartitionKey {
        &self.partition_key
    }

    /// Borrows compiler-keyed service values without exposing an observation source.
    #[must_use]
    pub const fn service_values(&self) -> &CanonicalRecord {
        &self.service_values
    }
}

impl fmt::Debug for TransactionContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("TransactionContext([REDACTED])")
    }
}

/// The direct unjournaled representation of one declared read-only outcome.
pub type EncodedOutcome = DeclaredOutcome;

/// Closed deterministic result of one command evaluation.
///
/// The commit-required value stays inline to preserve the accepted semantic
/// boundary; allocation strategy remains an orchestration concern.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Eq, PartialEq)]
pub enum ExecutionResult {
    /// Direct result of an unjournaled read-only command.
    ReadOnly(EncodedOutcome),
    /// Bounded candidate that only the commit coordinator may enrich and commit.
    CommitRequired(EvaluatedCommand),
}

impl fmt::Debug for ExecutionResult {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReadOnly(_) => formatter.write_str("ExecutionResult::ReadOnly([REDACTED])"),
            Self::CommitRequired(_) => {
                formatter.write_str("ExecutionResult::CommitRequired([REDACTED])")
            }
        }
    }
}

/// Closed deterministic failure produced by checked command evaluation.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ExecutionFault {
    /// Checked arithmetic overflow, underflow, or invalid division.
    Arithmetic,
    /// A fixed accepted runtime or semantic-output budget was exceeded.
    ResourceLimit,
    /// Two mutable write bindings or collection elements targeted the same entity row.
    DuplicateTarget,
    /// The checked bundle, context, snapshot, or produced value is inconsistent.
    Integrity,
}

impl fmt::Display for ExecutionFault {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Arithmetic => "command arithmetic failed",
            Self::ResourceLimit => "command evaluation exceeded a fixed limit",
            Self::DuplicateTarget => {
                "command attempts to mutate the same entity target more than once"
            }
            Self::Integrity => "command evaluation detected inconsistent checked state",
        })
    }
}

impl Error for ExecutionFault {}

/// Executes one exact checked command plan against a complete owned snapshot.
///
/// The caller must perform admission, authorization, capability acquisition, and
/// snapshot materialization before this synchronous call. A returned
/// [`EvaluatedCommand`] still requires transaction-current dependency and
/// commit-check validation by the commit coordinator.
pub fn execute_command(
    bundle: &ContractBundle,
    input: &CanonicalRecord,
    snapshot: &ReadSnapshot,
    context: &TransactionContext,
    budget: EvaluationBudget,
) -> Result<ExecutionResult, ExecutionFault> {
    let plan = validate_execution_identity(bundle, snapshot, context)?;
    validate_record_exact(bundle.schema(), plan.input().record(), input)?;
    if plan.indexed_selection().is_some() {
        let mut evaluator = ExpressionEvaluator::new(plan.expressions());
        validate_snapshot_targets(
            bundle.schema(),
            plan,
            input,
            snapshot,
            context,
            &mut evaluator,
        )?;
        if let Some(result) = indexed_selection::empty_outcome(
            bundle,
            plan,
            input,
            snapshot,
            context,
            budget,
            &mut evaluator,
        )? {
            return Ok(result);
        }
    }
    if plan.requires_ir_v18() {
        return execute_decision_command(bundle, plan, input, snapshot, context, budget);
    }
    if plan.collection_expansion().is_some() {
        return execute_collection_command(bundle, plan, input, snapshot, context, budget);
    }
    let mut evaluator = ExpressionEvaluator::new(plan.expressions());
    validate_snapshot_targets(
        bundle.schema(),
        plan,
        input,
        snapshot,
        context,
        &mut evaluator,
    )?;

    let mut records = Vec::with_capacity(plan.bindings().len());
    for (binding, observation) in plan.bindings().iter().zip(snapshot.bindings()) {
        match (
            binding.mode(),
            observation,
            create_occupied(snapshot, binding, observation),
        ) {
            (
                BindingMode::Read | BindingMode::Mutate | BindingMode::Delete,
                EntityObservation::Absent(_),
                _,
            )
            | (BindingMode::Create, EntityObservation::Present(_), _)
            | (BindingMode::Create, _, true) => {
                let values = RuntimeValues {
                    schema: bundle.schema(),
                    plan,
                    input,
                    records: &records,
                    roots: &[],
                    tx_time: context.tx_time(),
                    service_values: context.service_values(),
                };
                let mut evaluation = evaluator.batch(&values);
                let outcome = construct_outcome(
                    binding.failure().ok_or(ExecutionFault::Integrity)?,
                    &mut evaluation,
                )?;
                return finish_declared(plan, snapshot, budget, outcome, vec![], vec![], vec![]);
            }
            (
                BindingMode::Read
                | BindingMode::Mutate
                | BindingMode::InitOrMutate
                | BindingMode::Delete,
                EntityObservation::Present(record),
                _,
            ) => {
                let entity = bundle
                    .schema()
                    .entity(binding.entity_type())
                    .ok_or(ExecutionFault::Integrity)?;
                records.push(Some(materialize_entity_record(
                    bundle.schema(),
                    entity.record(),
                    entity.primary_key_fields(),
                    binding.key_schema(),
                    record.target(),
                    record.fields(),
                )?));
            }
            (BindingMode::Create, EntityObservation::Absent(target), false) => {
                let entity = bundle
                    .schema()
                    .entity(binding.entity_type())
                    .ok_or(ExecutionFault::Integrity)?;
                records.push(Some(initialize_create_record(
                    entity.record(),
                    entity.primary_key_fields(),
                    binding.key_schema(),
                    target,
                )?));
            }
            (BindingMode::InitOrMutate, EntityObservation::Absent(target), _) => {
                let entity = bundle
                    .schema()
                    .entity(binding.entity_type())
                    .ok_or(ExecutionFault::Integrity)?;
                records.push(Some(initialize_create_record(
                    entity.record(),
                    entity.primary_key_fields(),
                    binding.key_schema(),
                    target,
                )?));
                for initialized in binding.initializer() {
                    let value = {
                        let values = RuntimeValues {
                            schema: bundle.schema(),
                            plan,
                            input,
                            records: &records,
                            roots: &[],
                            tx_time: context.tx_time(),
                            service_values: context.service_values(),
                        };
                        evaluator
                            .batch(&values)
                            .evaluate(initialized.expression())?
                    };
                    set_working_field(
                        bundle.schema(),
                        plan,
                        &mut records,
                        binding.id(),
                        initialized.field_id(),
                        value,
                    )?;
                }
            }
            (BindingMode::ObserveOrInitialize, _, _) => return Err(ExecutionFault::Integrity),
        }
    }

    let mut roots = Vec::with_capacity(plan.root_validation_reads().len());
    for (read, observation) in plan
        .root_validation_reads()
        .iter()
        .zip(snapshot.root_validations())
    {
        let EntityObservation::Present(record) = observation else {
            return Err(ExecutionFault::Integrity);
        };
        let entity = bundle
            .schema()
            .entity(read.entity_type())
            .ok_or(ExecutionFault::Integrity)?;
        roots.push(Some(materialize_entity_record(
            bundle.schema(),
            entity.record(),
            entity.primary_key_fields(),
            read.key_schema(),
            record.target(),
            record.fields(),
        )?));
    }

    let mut evaluated_builder = None;
    let mut embedding_writes = Vec::new();
    for instruction in plan.instructions() {
        match instruction {
            Instruction::Require {
                predicate, reject, ..
            } => {
                let rejected = {
                    let values = RuntimeValues {
                        schema: bundle.schema(),
                        plan,
                        input,
                        records: &records,
                        roots: &roots,
                        tx_time: context.tx_time(),
                        service_values: context.service_values(),
                    };
                    let mut evaluation = evaluator.batch(&values);
                    if evaluation.evaluate_predicate(*predicate)? {
                        None
                    } else {
                        Some(construct_outcome(reject, &mut evaluation)?)
                    }
                };
                if let Some(outcome) = rejected {
                    return finish_declared(
                        plan,
                        snapshot,
                        budget,
                        outcome,
                        vec![],
                        vec![],
                        vec![],
                    );
                }
            }
            Instruction::SetField {
                binding,
                field,
                value,
                guard: _,
            } => {
                let value = {
                    let values = RuntimeValues {
                        schema: bundle.schema(),
                        plan,
                        input,
                        records: &records,
                        roots: &roots,
                        tx_time: context.tx_time(),
                        service_values: context.service_values(),
                    };
                    evaluator.batch(&values).evaluate(*value)?
                };
                set_working_field(bundle.schema(), plan, &mut records, *binding, *field, value)?;
            }
            Instruction::SetEmbedding {
                binding,
                field,
                value,
                model_identity,
                model_version,
            } => {
                let (value, model_identity, model_version) = {
                    let values = RuntimeValues {
                        schema: bundle.schema(),
                        plan,
                        input,
                        records: &records,
                        roots: &roots,
                        tx_time: context.tx_time(),
                        service_values: context.service_values(),
                    };
                    let mut evaluation = evaluator.batch(&values);
                    (
                        evaluation.evaluate(*value)?,
                        evaluation.evaluate(*model_identity)?,
                        evaluation.evaluate(*model_version)?,
                    )
                };
                let target = snapshot
                    .bindings()
                    .get(binding.get() as usize)
                    .map(EntityObservation::target)
                    .ok_or(ExecutionFault::Integrity)?;
                embedding_writes.push(embedding_write_intent(
                    bundle.schema(),
                    plan,
                    target,
                    *binding,
                    *field,
                    model_identity,
                    model_version,
                )?);
                set_working_field(bundle.schema(), plan, &mut records, *binding, *field, value)?;
            }
            Instruction::EmitEvent(event) => {
                let payload = {
                    let values = RuntimeValues {
                        schema: bundle.schema(),
                        plan,
                        input,
                        records: &records,
                        roots: &roots,
                        tx_time: context.tx_time(),
                        service_values: context.service_values(),
                    };
                    let mut evaluation = evaluator.batch(&values);
                    construct_record(event.payload(), &mut evaluation)?
                };
                if plan.execution_class() != ExecutionClass::IdempotentMutation {
                    return Err(ExecutionFault::Integrity);
                }
                let event = event_intent(bundle, context, event.event_type(), payload)?;
                let builder = match evaluated_builder.as_mut() {
                    Some(builder) => builder,
                    None => evaluated_builder.insert(
                        EvaluatedCommandBuilder::new(snapshot, budget)
                            .map_err(map_storage_value_error)?,
                    ),
                };
                builder.push_event(event).map_err(map_storage_value_error)?;
            }
            Instruction::WorkflowTransition { binding, .. }
            | Instruction::WorkflowLease { binding, .. } => {
                let binding_index = binding.get() as usize;
                let observation = snapshot
                    .bindings()
                    .get(binding_index)
                    .ok_or(ExecutionFault::Integrity)?;
                if let Some(outcome) = execute_workflow_instruction(
                    bundle,
                    plan,
                    input,
                    observation,
                    context,
                    &mut evaluator,
                    &mut records,
                    &roots,
                    None,
                    instruction,
                )? {
                    return finish_declared(
                        plan,
                        snapshot,
                        budget,
                        outcome,
                        vec![],
                        vec![],
                        vec![],
                    );
                }
            }
            Instruction::Return(outcome) => {
                let outcome = {
                    let values = RuntimeValues {
                        schema: bundle.schema(),
                        plan,
                        input,
                        records: &records,
                        roots: &roots,
                        tx_time: context.tx_time(),
                        service_values: context.service_values(),
                    };
                    let mut evaluation = evaluator.batch(&values);
                    construct_outcome(outcome, &mut evaluation)?
                };
                return finish_success(
                    bundle.schema(),
                    plan,
                    snapshot,
                    budget,
                    SuccessfulEvaluation {
                        outcome,
                        records: &records,
                        embedding_writes,
                        builder: evaluated_builder,
                    },
                );
            }
        }
    }
    Err(ExecutionFault::Integrity)
}

fn execute_decision_command(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    input: &CanonicalRecord,
    snapshot: &ReadSnapshot,
    context: &TransactionContext,
    budget: EvaluationBudget,
) -> Result<ExecutionResult, ExecutionFault> {
    if plan.collection_expansion().is_some() {
        return execute_collection_decision_command(bundle, plan, input, snapshot, context, budget);
    }

    let mut evaluator = ExpressionEvaluator::new(plan.expressions());
    validate_snapshot_targets(
        bundle.schema(),
        plan,
        input,
        snapshot,
        context,
        &mut evaluator,
    )?;
    let branch_bindings = decision_branch_bindings(plan);
    let mut records = vec![None; plan.bindings().len()];

    for (index, (binding, observation)) in
        plan.bindings().iter().zip(snapshot.bindings()).enumerate()
    {
        if branch_bindings.contains(&binding.id()) {
            continue;
        }
        if !materialize_ordinary_decision_binding(
            bundle,
            plan,
            input,
            context,
            &mut evaluator,
            &mut records,
            index,
            binding,
            observation,
            create_occupied(snapshot, binding, observation),
        )? {
            let values = RuntimeValues {
                schema: bundle.schema(),
                plan,
                input,
                records: &records,
                roots: &[],
                tx_time: context.tx_time(),
                service_values: context.service_values(),
            };
            let mut evaluation = evaluator.batch(&values);
            let outcome = construct_outcome(
                binding.failure().ok_or(ExecutionFault::Integrity)?,
                &mut evaluation,
            )?;
            return finish_declared(plan, snapshot, budget, outcome, vec![], vec![], vec![]);
        }
    }

    let mut roots = Vec::with_capacity(plan.root_validation_reads().len());
    for (read, observation) in plan
        .root_validation_reads()
        .iter()
        .zip(snapshot.root_validations())
    {
        let EntityObservation::Present(record) = observation else {
            return Err(ExecutionFault::Integrity);
        };
        let entity = bundle
            .schema()
            .entity(read.entity_type())
            .ok_or(ExecutionFault::Integrity)?;
        roots.push(Some(materialize_entity_record(
            bundle.schema(),
            entity.record(),
            entity.primary_key_fields(),
            read.key_schema(),
            record.target(),
            record.fields(),
        )?));
    }

    let mut selected_mutable = BTreeSet::new();
    let mut events = Vec::new();
    let mut embedding_writes = Vec::new();
    for decision in plan.decisions() {
        if decision.collection_local() {
            return Err(ExecutionFault::Integrity);
        }
        let action = select_ordinary_decision_action(
            bundle,
            plan,
            input,
            context,
            &records,
            &roots,
            &mut evaluator,
            decision,
        )?;
        match action {
            CommandDecisionActionV1::NoEffect => {}
            CommandDecisionActionV1::Reject(reject) => {
                let values = RuntimeValues {
                    schema: bundle.schema(),
                    plan,
                    input,
                    records: &records,
                    roots: &roots,
                    tx_time: context.tx_time(),
                    service_values: context.service_values(),
                };
                let mut evaluation = evaluator.batch(&values);
                let outcome = construct_outcome(reject, &mut evaluation)?;
                return finish_declared(plan, snapshot, budget, outcome, vec![], vec![], vec![]);
            }
            CommandDecisionActionV1::Apply {
                bindings,
                instructions,
            } => {
                selected_mutable.insert(decision.binding());
                for binding_id in bindings {
                    let index = binding_id.get() as usize;
                    let binding = plan
                        .bindings()
                        .get(index)
                        .ok_or(ExecutionFault::Integrity)?;
                    let observation = snapshot
                        .bindings()
                        .get(index)
                        .ok_or(ExecutionFault::Integrity)?;
                    if !materialize_ordinary_decision_binding(
                        bundle,
                        plan,
                        input,
                        context,
                        &mut evaluator,
                        &mut records,
                        index,
                        binding,
                        observation,
                        create_occupied(snapshot, binding, observation),
                    )? {
                        let values = RuntimeValues {
                            schema: bundle.schema(),
                            plan,
                            input,
                            records: &records,
                            roots: &roots,
                            tx_time: context.tx_time(),
                            service_values: context.service_values(),
                        };
                        let mut evaluation = evaluator.batch(&values);
                        let outcome = construct_outcome(
                            binding.failure().ok_or(ExecutionFault::Integrity)?,
                            &mut evaluation,
                        )?;
                        return finish_declared(
                            plan,
                            snapshot,
                            budget,
                            outcome,
                            vec![],
                            vec![],
                            vec![],
                        );
                    }
                    if binding.mode() != BindingMode::Read {
                        selected_mutable.insert(*binding_id);
                    }
                }
                if let Some(outcome) = execute_ordinary_decision_effects(
                    bundle,
                    plan,
                    input,
                    snapshot,
                    context,
                    &mut evaluator,
                    &mut records,
                    &roots,
                    instructions,
                    &mut events,
                    &mut embedding_writes,
                )? {
                    return finish_declared(
                        plan,
                        snapshot,
                        budget,
                        outcome,
                        vec![],
                        vec![],
                        vec![],
                    );
                }
            }
        }
    }

    let outcome = match evaluate_decision_common_suffix(
        bundle,
        plan,
        input,
        snapshot,
        context,
        budget,
        &records,
        &roots,
        &mut evaluator,
    )? {
        DecisionCommonSuffix::Success(outcome) => outcome,
        DecisionCommonSuffix::Rejected(result) => return Ok(*result),
    };
    let mut mutations = selected_mutable
        .into_iter()
        .map(|binding_id| {
            let index = binding_id.get() as usize;
            collection_binding_mutation(
                bundle,
                plan,
                plan.bindings()
                    .get(index)
                    .ok_or(ExecutionFault::Integrity)?,
                snapshot
                    .bindings()
                    .get(index)
                    .ok_or(ExecutionFault::Integrity)?,
                records
                    .get(index)
                    .and_then(Option::as_ref)
                    .ok_or(ExecutionFault::Integrity)?,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    mutations.sort_unstable_by_key(|mutation| mutation_order_key(mutation.target()));
    let mut mutation_targets = BTreeSet::new();
    if mutations
        .iter()
        .any(|mutation| !mutation_targets.insert(mutation.target()))
    {
        return Err(ExecutionFault::DuplicateTarget);
    }
    finish_declared(
        plan,
        snapshot,
        budget,
        outcome,
        mutations,
        events,
        embedding_writes,
    )
}

fn decision_branch_bindings(plan: &CommandPlan) -> BTreeSet<BindingId> {
    plan.decisions()
        .iter()
        .flat_map(|decision| {
            decision
                .when_arms()
                .iter()
                .map(|arm| arm.action())
                .chain(std::iter::once(decision.else_action()))
        })
        .flat_map(CommandDecisionActionV1::bindings)
        .copied()
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn materialize_ordinary_decision_binding(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    input: &CanonicalRecord,
    context: &TransactionContext,
    evaluator: &mut ExpressionEvaluator<'_>,
    records: &mut [Option<CanonicalRecord>],
    index: usize,
    binding: &BindingPlan,
    observation: &EntityObservation,
    occupied: bool,
) -> Result<bool, ExecutionFault> {
    match (binding.mode(), observation, occupied) {
        (
            BindingMode::Read | BindingMode::Mutate | BindingMode::Delete,
            EntityObservation::Absent(_),
            _,
        )
        | (BindingMode::Create, EntityObservation::Present(_), _)
        | (BindingMode::Create, _, true) => return Ok(false),
        (
            BindingMode::Read
            | BindingMode::Mutate
            | BindingMode::InitOrMutate
            | BindingMode::ObserveOrInitialize
            | BindingMode::Delete,
            EntityObservation::Present(record),
            _,
        ) => {
            let entity = bundle
                .schema()
                .entity(binding.entity_type())
                .ok_or(ExecutionFault::Integrity)?;
            records[index] = Some(materialize_entity_record(
                bundle.schema(),
                entity.record(),
                entity.primary_key_fields(),
                binding.key_schema(),
                record.target(),
                record.fields(),
            )?);
        }
        (
            BindingMode::Create | BindingMode::InitOrMutate | BindingMode::ObserveOrInitialize,
            EntityObservation::Absent(target),
            _,
        ) => {
            let entity = bundle
                .schema()
                .entity(binding.entity_type())
                .ok_or(ExecutionFault::Integrity)?;
            records[index] = Some(initialize_create_record(
                entity.record(),
                entity.primary_key_fields(),
                binding.key_schema(),
                target,
            )?);
            for initialized in binding.initializer() {
                let value = {
                    let values = RuntimeValues {
                        schema: bundle.schema(),
                        plan,
                        input,
                        records,
                        roots: &[],
                        tx_time: context.tx_time(),
                        service_values: context.service_values(),
                    };
                    evaluator
                        .batch(&values)
                        .evaluate(initialized.expression())?
                };
                set_working_field(
                    bundle.schema(),
                    plan,
                    records,
                    binding.id(),
                    initialized.field_id(),
                    value,
                )?;
            }
        }
    }
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
fn select_ordinary_decision_action<'decision>(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    input: &CanonicalRecord,
    context: &TransactionContext,
    records: &[Option<CanonicalRecord>],
    roots: &[Option<CanonicalRecord>],
    evaluator: &mut ExpressionEvaluator<'_>,
    decision: &'decision CommandDecisionPlanV1,
) -> Result<&'decision CommandDecisionActionV1, ExecutionFault> {
    for arm in decision.when_arms() {
        let values = RuntimeValues {
            schema: bundle.schema(),
            plan,
            input,
            records,
            roots,
            tx_time: context.tx_time(),
            service_values: context.service_values(),
        };
        if evaluator
            .batch(&values)
            .evaluate_predicate(arm.predicate())?
        {
            return Ok(arm.action());
        }
    }
    Ok(decision.else_action())
}

#[allow(clippy::too_many_arguments)]
fn execute_ordinary_decision_effects(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    input: &CanonicalRecord,
    snapshot: &ReadSnapshot,
    context: &TransactionContext,
    evaluator: &mut ExpressionEvaluator<'_>,
    records: &mut [Option<CanonicalRecord>],
    roots: &[Option<CanonicalRecord>],
    instructions: &[Instruction],
    events: &mut Vec<EventIntent>,
    embedding_writes: &mut Vec<EmbeddingWriteIntentV1>,
) -> Result<Option<DeclaredOutcome>, ExecutionFault> {
    for instruction in instructions {
        match instruction {
            Instruction::SetField {
                binding,
                field,
                value,
                guard: _,
            } => {
                let value = {
                    let values = RuntimeValues {
                        schema: bundle.schema(),
                        plan,
                        input,
                        records,
                        roots,
                        tx_time: context.tx_time(),
                        service_values: context.service_values(),
                    };
                    evaluator.batch(&values).evaluate(*value)?
                };
                set_working_field(bundle.schema(), plan, records, *binding, *field, value)?;
            }
            Instruction::SetEmbedding {
                binding,
                field,
                value,
                model_identity,
                model_version,
            } => {
                let (value, model_identity, model_version) = {
                    let values = RuntimeValues {
                        schema: bundle.schema(),
                        plan,
                        input,
                        records,
                        roots,
                        tx_time: context.tx_time(),
                        service_values: context.service_values(),
                    };
                    let mut evaluation = evaluator.batch(&values);
                    (
                        evaluation.evaluate(*value)?,
                        evaluation.evaluate(*model_identity)?,
                        evaluation.evaluate(*model_version)?,
                    )
                };
                let target = snapshot
                    .bindings()
                    .get(binding.get() as usize)
                    .map(EntityObservation::target)
                    .ok_or(ExecutionFault::Integrity)?;
                embedding_writes.push(embedding_write_intent(
                    bundle.schema(),
                    plan,
                    target,
                    *binding,
                    *field,
                    model_identity,
                    model_version,
                )?);
                set_working_field(bundle.schema(), plan, records, *binding, *field, value)?;
            }
            Instruction::EmitEvent(event) => {
                let payload = {
                    let values = RuntimeValues {
                        schema: bundle.schema(),
                        plan,
                        input,
                        records,
                        roots,
                        tx_time: context.tx_time(),
                        service_values: context.service_values(),
                    };
                    let mut evaluation = evaluator.batch(&values);
                    construct_record(event.payload(), &mut evaluation)?
                };
                events.push(event_intent(bundle, context, event.event_type(), payload)?);
            }
            Instruction::WorkflowTransition { binding, .. }
            | Instruction::WorkflowLease { binding, .. } => {
                let observation = snapshot
                    .bindings()
                    .get(binding.get() as usize)
                    .ok_or(ExecutionFault::Integrity)?;
                if let Some(outcome) = execute_workflow_instruction(
                    bundle,
                    plan,
                    input,
                    observation,
                    context,
                    evaluator,
                    records,
                    roots,
                    None,
                    instruction,
                )? {
                    return Ok(Some(outcome));
                }
            }
            Instruction::Require { .. } | Instruction::Return(_) => {
                return Err(ExecutionFault::Integrity);
            }
        }
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
enum DecisionCommonSuffix {
    Success(DeclaredOutcome),
    Rejected(Box<ExecutionResult>),
}

#[allow(clippy::too_many_arguments)]
fn evaluate_decision_common_suffix(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    input: &CanonicalRecord,
    snapshot: &ReadSnapshot,
    context: &TransactionContext,
    budget: EvaluationBudget,
    records: &[Option<CanonicalRecord>],
    roots: &[Option<CanonicalRecord>],
    evaluator: &mut ExpressionEvaluator<'_>,
) -> Result<DecisionCommonSuffix, ExecutionFault> {
    for instruction in plan.instructions() {
        let values = RuntimeValues {
            schema: bundle.schema(),
            plan,
            input,
            records,
            roots,
            tx_time: context.tx_time(),
            service_values: context.service_values(),
        };
        let mut evaluation = evaluator.batch(&values);
        match instruction {
            Instruction::Require {
                predicate, reject, ..
            } => {
                if !evaluation.evaluate_predicate(*predicate)? {
                    let outcome = construct_outcome(reject, &mut evaluation)?;
                    let result =
                        finish_declared(plan, snapshot, budget, outcome, vec![], vec![], vec![])?;
                    return Ok(DecisionCommonSuffix::Rejected(Box::new(result)));
                }
            }
            Instruction::Return(outcome) => {
                return construct_outcome(outcome, &mut evaluation)
                    .map(DecisionCommonSuffix::Success);
            }
            Instruction::SetField { .. }
            | Instruction::SetEmbedding { .. }
            | Instruction::EmitEvent(_)
            | Instruction::WorkflowTransition { .. }
            | Instruction::WorkflowLease { .. } => return Err(ExecutionFault::Integrity),
        }
    }
    Err(ExecutionFault::Integrity)
}

fn execute_collection_decision_command(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    input: &CanonicalRecord,
    snapshot: &ReadSnapshot,
    context: &TransactionContext,
    budget: EvaluationBudget,
) -> Result<ExecutionResult, ExecutionFault> {
    let expansion = plan
        .collection_expansion()
        .ok_or(ExecutionFault::Integrity)?;
    let CanonicalValue::List(elements) =
        record_field(input, expansion.input_field()).ok_or(ExecutionFault::Integrity)?
    else {
        return Err(ExecutionFault::Integrity);
    };
    if let Some(maximum) = expansion.maximum_aggregate_element_bytes() {
        let observed = elements
            .values()
            .iter()
            .try_fold(0usize, |total, element| {
                total
                    .checked_add(
                        canonical_value_encoded_len(element).map_err(map_canonical_codec_error)?,
                    )
                    .ok_or(ExecutionFault::ResourceLimit)
            })?;
        if observed > maximum {
            return Err(ExecutionFault::ResourceLimit);
        }
    }
    let facts =
        derive_input_command_facts_ref(plan, input).map_err(map_prepared_evaluation_error)?;
    validate_collection_decision_snapshot(plan, snapshot, context, &facts)?;
    let slot_index = CollectionSlotIndex::build(&facts, elements.values().len())?;
    let delete_evidence = validate_collection_delete_evidence(
        bundle,
        plan,
        &facts,
        snapshot,
        context.partition_key(),
    )?;

    let first_binding = expansion.first_binding().get() as usize;
    let binding_end = first_binding
        .checked_add(expansion.binding_count())
        .ok_or(ExecutionFault::ResourceLimit)?;
    if binding_end != plan.bindings().len() {
        return Err(ExecutionFault::Integrity);
    }

    let branch_bindings = decision_branch_bindings(plan);
    let mut evaluator = ExpressionEvaluator::new(plan.expressions());
    let mut records = vec![None; plan.bindings().len()];
    let mut roots = vec![None; plan.root_validation_reads().len()];
    for &slot in slot_index.binding_slots(None)? {
        let observation = snapshot
            .bindings()
            .get(slot)
            .ok_or(ExecutionFault::Integrity)?;
        let index = facts.binding_plan_indices()[slot] as usize;
        let binding = plan
            .bindings()
            .get(index)
            .ok_or(ExecutionFault::Integrity)?;
        if branch_bindings.contains(&binding.id()) {
            continue;
        }
        if !materialize_ordinary_decision_binding(
            bundle,
            plan,
            input,
            context,
            &mut evaluator,
            &mut records,
            index,
            binding,
            observation,
            create_occupied(snapshot, binding, observation),
        )? {
            let values = RuntimeValues {
                schema: bundle.schema(),
                plan,
                input,
                records: &records,
                roots: &roots,
                tx_time: context.tx_time(),
                service_values: context.service_values(),
            };
            let mut evaluation = evaluator.batch(&values);
            let outcome = construct_outcome(
                binding.failure().ok_or(ExecutionFault::Integrity)?,
                &mut evaluation,
            )?;
            return finish_declared(plan, snapshot, budget, outcome, vec![], vec![], vec![]);
        }
    }
    materialize_collection_roots(
        bundle,
        plan,
        snapshot,
        &facts,
        &slot_index,
        None,
        &mut roots,
    )?;

    let mut mutations = Vec::new();
    let mut cascaded = false;
    let mut events = Vec::new();
    let mut embedding_writes = Vec::new();
    let mut selected_shared = BTreeSet::new();
    for decision in plan
        .decisions()
        .iter()
        .filter(|decision| !decision.collection_local())
    {
        let action = select_ordinary_decision_action(
            bundle,
            plan,
            input,
            context,
            &records,
            &roots,
            &mut evaluator,
            decision,
        )?;
        let instructions = match handle_collection_decision_action(
            bundle,
            plan,
            input,
            snapshot,
            context,
            budget,
            &facts,
            &slot_index,
            &delete_evidence,
            &mut evaluator,
            &mut records,
            &roots,
            None,
            decision,
            action,
            &mut selected_shared,
        )? {
            DecisionActionExecution::Effects(instructions) => instructions,
            DecisionActionExecution::Terminal(result) => return Ok(*result),
        };
        if let Some(outcome) = execute_collection_decision_effects(
            bundle,
            plan,
            input,
            snapshot,
            context,
            &facts,
            &slot_index,
            &mut evaluator,
            &mut records,
            &roots,
            None,
            instructions,
            &mut events,
            &mut embedding_writes,
        )? {
            return finish_declared(plan, snapshot, budget, outcome, vec![], vec![], vec![]);
        }
    }

    for (element_index, element) in elements.values().iter().enumerate() {
        let ordinal = u16::try_from(element_index).map_err(|_| ExecutionFault::ResourceLimit)?;
        records[first_binding..binding_end].fill(None);
        for &slot in slot_index.binding_slots(Some(ordinal))? {
            let observation = snapshot
                .bindings()
                .get(slot)
                .ok_or(ExecutionFault::Integrity)?;
            let index = facts.binding_plan_indices()[slot] as usize;
            let binding = plan
                .bindings()
                .get(index)
                .ok_or(ExecutionFault::Integrity)?;
            if branch_bindings.contains(&binding.id()) {
                continue;
            }
            if !materialize_collection_decision_binding(
                bundle,
                plan,
                input,
                context,
                element,
                &mut evaluator,
                &mut records,
                index,
                binding,
                observation,
                create_occupied(snapshot, binding, observation),
            )? {
                let values = CollectionRuntimeValues::new(
                    bundle.schema(),
                    plan,
                    input,
                    &records,
                    &roots,
                    context,
                    element,
                );
                let mut evaluation = evaluator.batch(&values);
                let outcome = construct_outcome(
                    binding.failure().ok_or(ExecutionFault::Integrity)?,
                    &mut evaluation,
                )?;
                return finish_declared(plan, snapshot, budget, outcome, vec![], vec![], vec![]);
            }
        }
        materialize_collection_roots(
            bundle,
            plan,
            snapshot,
            &facts,
            &slot_index,
            Some(ordinal),
            &mut roots,
        )?;

        let mut selected_local = BTreeSet::new();
        for decision in plan
            .decisions()
            .iter()
            .filter(|decision| decision.collection_local())
        {
            let action = select_collection_decision_action(
                bundle,
                plan,
                input,
                context,
                element,
                &records,
                &roots,
                &mut evaluator,
                decision,
            )?;
            let instructions = match handle_collection_decision_action(
                bundle,
                plan,
                input,
                snapshot,
                context,
                budget,
                &facts,
                &slot_index,
                &delete_evidence,
                &mut evaluator,
                &mut records,
                &roots,
                Some((ordinal, element)),
                decision,
                action,
                &mut selected_local,
            )? {
                DecisionActionExecution::Effects(instructions) => instructions,
                DecisionActionExecution::Terminal(result) => return Ok(*result),
            };
            if let Some(outcome) = execute_collection_decision_effects(
                bundle,
                plan,
                input,
                snapshot,
                context,
                &facts,
                &slot_index,
                &mut evaluator,
                &mut records,
                &roots,
                Some((ordinal, element)),
                instructions,
                &mut events,
                &mut embedding_writes,
            )? {
                return finish_declared(plan, snapshot, budget, outcome, vec![], vec![], vec![]);
            }
        }
        for binding_id in selected_local {
            let slot = slot_index.binding_slot(&facts, binding_id, Some(ordinal))?;
            let index = binding_id.get() as usize;
            cascaded |= append_collection_delete_children(
                bundle,
                plan,
                snapshot,
                &delete_evidence,
                slot,
                &mut mutations,
            )?;
            mutations.push(collection_binding_mutation(
                bundle,
                plan,
                plan.bindings()
                    .get(index)
                    .ok_or(ExecutionFault::Integrity)?,
                snapshot
                    .bindings()
                    .get(slot)
                    .ok_or(ExecutionFault::Integrity)?,
                records
                    .get(index)
                    .and_then(Option::as_ref)
                    .ok_or(ExecutionFault::Integrity)?,
            )?);
        }
    }

    records[first_binding..binding_end].fill(None);
    for binding_id in selected_shared {
        let slot = slot_index.binding_slot(&facts, binding_id, None)?;
        let index = binding_id.get() as usize;
        cascaded |= append_collection_delete_children(
            bundle,
            plan,
            snapshot,
            &delete_evidence,
            slot,
            &mut mutations,
        )?;
        mutations.push(collection_binding_mutation(
            bundle,
            plan,
            plan.bindings()
                .get(index)
                .ok_or(ExecutionFault::Integrity)?,
            snapshot
                .bindings()
                .get(slot)
                .ok_or(ExecutionFault::Integrity)?,
            records
                .get(index)
                .and_then(Option::as_ref)
                .ok_or(ExecutionFault::Integrity)?,
        )?);
    }
    // A cascade that discovered no child has no children-before-parent
    // graph: its mutations take the canonical order like any other command
    // (DEL-010).
    if !cascaded || snapshot.cascade_predecessors().is_empty() {
        mutations.sort_unstable_by_key(|mutation| mutation_order_key(mutation.target()));
    }
    let mut mutation_targets = BTreeSet::new();
    if mutations
        .iter()
        .any(|mutation| !mutation_targets.insert(mutation.target()))
    {
        return Err(ExecutionFault::DuplicateTarget);
    }
    let outcome = match evaluate_decision_common_suffix(
        bundle,
        plan,
        input,
        snapshot,
        context,
        budget,
        &records,
        &roots,
        &mut evaluator,
    )? {
        DecisionCommonSuffix::Success(outcome) => outcome,
        DecisionCommonSuffix::Rejected(result) => return Ok(*result),
    };
    // The entity-mutation bound counts cascade children at the declared
    // reserve, so its refusal depends only on visible mutations and never
    // takes the hidden-child cascade refusal below (ADR-0424 Amendment 6).
    if !riffdb_storage_api::mutations_within_budget(snapshot, &mutations, budget) {
        return Err(ExecutionFault::ResourceLimit);
    }
    let hidden_cascade =
        hidden_cascade_binding_index(snapshot, &facts, &delete_evidence, &mutations)?;
    match (
        finish_declared(
            plan,
            snapshot,
            budget,
            outcome,
            mutations,
            events,
            embedding_writes,
        ),
        hidden_cascade,
    ) {
        (Err(ExecutionFault::ResourceLimit), Some(binding_index)) => cascade_binding_refusal(
            bundle,
            plan,
            input,
            snapshot,
            context,
            budget,
            &mut evaluator,
            binding_index,
        ),
        (result, _) => result,
    }
}

fn validate_collection_decision_snapshot(
    plan: &CommandPlan,
    snapshot: &ReadSnapshot,
    context: &TransactionContext,
    facts: &BorrowedInputCommandFacts<'_>,
) -> Result<(), ExecutionFault> {
    if facts.partition_key() != context.partition_key()
        || facts.binding_entity_keys().len() != snapshot.bindings().len()
        || facts.root_validation_entity_keys().len() != snapshot.root_validations().len()
        || snapshot.ranges().len() != delete_range_count(plan, facts)?
    {
        return Err(ExecutionFault::Integrity);
    }
    for ((index, key), observation) in facts
        .binding_plan_indices()
        .iter()
        .zip(facts.binding_entity_keys())
        .zip(snapshot.bindings())
    {
        let binding = plan
            .bindings()
            .get(*index as usize)
            .ok_or(ExecutionFault::Integrity)?;
        if observation.target().entity_type_id() != binding.entity_type()
            || observation.target().key() != key
        {
            return Err(ExecutionFault::Integrity);
        }
    }
    for ((index, key), observation) in facts
        .root_validation_plan_indices()
        .iter()
        .zip(facts.root_validation_entity_keys())
        .zip(snapshot.root_validations())
    {
        let read = plan
            .root_validation_reads()
            .get(*index as usize)
            .ok_or(ExecutionFault::Integrity)?;
        if observation.target().entity_type_id() != read.entity_type()
            || observation.target().key() != key
        {
            return Err(ExecutionFault::Integrity);
        }
    }
    Ok(())
}

struct CollectionSlotIndex {
    shared_binding_slots: Vec<usize>,
    element_binding_slots: Vec<Vec<usize>>,
    shared_root_slots: Vec<usize>,
    element_root_slots: Vec<Vec<usize>>,
}

impl CollectionSlotIndex {
    fn build(
        facts: &BorrowedInputCommandFacts<'_>,
        element_count: usize,
    ) -> Result<Self, ExecutionFault> {
        let mut shared_binding_slots = Vec::new();
        let mut element_binding_slots = vec![Vec::new(); element_count];
        for (slot, ordinal) in facts.binding_element_ordinals().iter().enumerate() {
            match *ordinal {
                None => shared_binding_slots.push(slot),
                Some(ordinal) => {
                    element_binding_slots
                        .get_mut(ordinal as usize)
                        .ok_or(ExecutionFault::Integrity)?
                        .push(slot);
                }
            }
        }
        let mut shared_root_slots = Vec::new();
        let mut element_root_slots = vec![Vec::new(); element_count];
        for (slot, ordinal) in facts.root_validation_element_ordinals().iter().enumerate() {
            match *ordinal {
                None => shared_root_slots.push(slot),
                Some(ordinal) => {
                    element_root_slots
                        .get_mut(ordinal as usize)
                        .ok_or(ExecutionFault::Integrity)?
                        .push(slot);
                }
            }
        }
        Ok(Self {
            shared_binding_slots,
            element_binding_slots,
            shared_root_slots,
            element_root_slots,
        })
    }

    fn binding_slots(&self, ordinal: Option<u16>) -> Result<&[usize], ExecutionFault> {
        match ordinal {
            None => Ok(&self.shared_binding_slots),
            Some(ordinal) => self
                .element_binding_slots
                .get(ordinal as usize)
                .map(Vec::as_slice)
                .ok_or(ExecutionFault::Integrity),
        }
    }

    fn root_slots(&self, ordinal: Option<u16>) -> Result<&[usize], ExecutionFault> {
        match ordinal {
            None => Ok(&self.shared_root_slots),
            Some(ordinal) => self
                .element_root_slots
                .get(ordinal as usize)
                .map(Vec::as_slice)
                .ok_or(ExecutionFault::Integrity),
        }
    }

    fn binding_slot(
        &self,
        facts: &BorrowedInputCommandFacts<'_>,
        binding: BindingId,
        ordinal: Option<u16>,
    ) -> Result<usize, ExecutionFault> {
        let target_index = binding.get();
        self.binding_slots(ordinal)?
            .iter()
            .copied()
            .find(|&slot| facts.binding_plan_indices().get(slot) == Some(&target_index))
            .ok_or(ExecutionFault::Integrity)
    }
}

fn materialize_collection_roots(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    snapshot: &ReadSnapshot,
    facts: &BorrowedInputCommandFacts<'_>,
    slot_index: &CollectionSlotIndex,
    ordinal: Option<u16>,
    roots: &mut [Option<CanonicalRecord>],
) -> Result<(), ExecutionFault> {
    for &slot in slot_index.root_slots(ordinal)? {
        let observation = snapshot
            .root_validations()
            .get(slot)
            .ok_or(ExecutionFault::Integrity)?;
        let index = facts.root_validation_plan_indices()[slot] as usize;
        let read = plan
            .root_validation_reads()
            .get(index)
            .ok_or(ExecutionFault::Integrity)?;
        let EntityObservation::Present(record) = observation else {
            return Err(ExecutionFault::Integrity);
        };
        let entity = bundle
            .schema()
            .entity(read.entity_type())
            .ok_or(ExecutionFault::Integrity)?;
        roots[index] = Some(materialize_entity_record(
            bundle.schema(),
            entity.record(),
            entity.primary_key_fields(),
            read.key_schema(),
            record.target(),
            record.fields(),
        )?);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn materialize_collection_decision_binding(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    input: &CanonicalRecord,
    context: &TransactionContext,
    element: &CanonicalValue,
    evaluator: &mut ExpressionEvaluator<'_>,
    records: &mut [Option<CanonicalRecord>],
    index: usize,
    binding: &BindingPlan,
    observation: &EntityObservation,
    occupied: bool,
) -> Result<bool, ExecutionFault> {
    match (binding.mode(), observation, occupied) {
        (
            BindingMode::Read | BindingMode::Mutate | BindingMode::Delete,
            EntityObservation::Absent(_),
            _,
        )
        | (BindingMode::Create, EntityObservation::Present(_), _)
        | (BindingMode::Create, _, true) => return Ok(false),
        (
            BindingMode::Read
            | BindingMode::Mutate
            | BindingMode::InitOrMutate
            | BindingMode::ObserveOrInitialize
            | BindingMode::Delete,
            EntityObservation::Present(record),
            _,
        ) => {
            let entity = bundle
                .schema()
                .entity(binding.entity_type())
                .ok_or(ExecutionFault::Integrity)?;
            records[index] = Some(materialize_entity_record(
                bundle.schema(),
                entity.record(),
                entity.primary_key_fields(),
                binding.key_schema(),
                record.target(),
                record.fields(),
            )?);
        }
        (
            BindingMode::Create | BindingMode::InitOrMutate | BindingMode::ObserveOrInitialize,
            EntityObservation::Absent(target),
            _,
        ) => {
            let entity = bundle
                .schema()
                .entity(binding.entity_type())
                .ok_or(ExecutionFault::Integrity)?;
            records[index] = Some(initialize_create_record(
                entity.record(),
                entity.primary_key_fields(),
                binding.key_schema(),
                target,
            )?);
            for initialized in binding.initializer() {
                let value = {
                    let values = CollectionRuntimeValues::new(
                        bundle.schema(),
                        plan,
                        input,
                        records,
                        &[],
                        context,
                        element,
                    );
                    evaluator
                        .batch(&values)
                        .evaluate(initialized.expression())?
                };
                set_working_field(
                    bundle.schema(),
                    plan,
                    records,
                    binding.id(),
                    initialized.field_id(),
                    value,
                )?;
            }
        }
    }
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
fn select_collection_decision_action<'decision>(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    input: &CanonicalRecord,
    context: &TransactionContext,
    element: &CanonicalValue,
    records: &[Option<CanonicalRecord>],
    roots: &[Option<CanonicalRecord>],
    evaluator: &mut ExpressionEvaluator<'_>,
    decision: &'decision CommandDecisionPlanV1,
) -> Result<&'decision CommandDecisionActionV1, ExecutionFault> {
    for arm in decision.when_arms() {
        let values = CollectionRuntimeValues::new(
            bundle.schema(),
            plan,
            input,
            records,
            roots,
            context,
            element,
        );
        if evaluator
            .batch(&values)
            .evaluate_predicate(arm.predicate())?
        {
            return Ok(arm.action());
        }
    }
    Ok(decision.else_action())
}

enum DecisionActionExecution<'action> {
    Effects(&'action [Instruction]),
    Terminal(Box<ExecutionResult>),
}

#[allow(clippy::too_many_arguments)]
fn handle_collection_decision_action<'action>(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    input: &CanonicalRecord,
    snapshot: &ReadSnapshot,
    context: &TransactionContext,
    budget: EvaluationBudget,
    facts: &BorrowedInputCommandFacts<'_>,
    slot_index: &CollectionSlotIndex,
    delete_evidence: &CollectionDeleteEvidence,
    evaluator: &mut ExpressionEvaluator<'_>,
    records: &mut [Option<CanonicalRecord>],
    roots: &[Option<CanonicalRecord>],
    element: Option<(u16, &CanonicalValue)>,
    decision: &CommandDecisionPlanV1,
    action: &'action CommandDecisionActionV1,
    selected: &mut BTreeSet<BindingId>,
) -> Result<DecisionActionExecution<'action>, ExecutionFault> {
    match action {
        CommandDecisionActionV1::NoEffect => Ok(DecisionActionExecution::Effects(&[])),
        CommandDecisionActionV1::Reject(reject) => {
            let outcome = match element {
                Some((_, element)) => {
                    let values = CollectionRuntimeValues::new(
                        bundle.schema(),
                        plan,
                        input,
                        records,
                        roots,
                        context,
                        element,
                    );
                    construct_outcome(reject, &mut evaluator.batch(&values))?
                }
                None => {
                    let values = RuntimeValues {
                        schema: bundle.schema(),
                        plan,
                        input,
                        records,
                        roots,
                        tx_time: context.tx_time(),
                        service_values: context.service_values(),
                    };
                    construct_outcome(reject, &mut evaluator.batch(&values))?
                }
            };
            finish_declared(plan, snapshot, budget, outcome, vec![], vec![], vec![])
                .map(Box::new)
                .map(DecisionActionExecution::Terminal)
        }
        CommandDecisionActionV1::Apply {
            bindings,
            instructions,
        } => {
            selected.insert(decision.binding());
            for binding_id in bindings {
                let index = binding_id.get() as usize;
                let binding = plan
                    .bindings()
                    .get(index)
                    .ok_or(ExecutionFault::Integrity)?;
                let ordinal = element.map(|(ordinal, _)| ordinal);
                let slot = slot_index.binding_slot(facts, *binding_id, ordinal)?;
                let observation = snapshot
                    .bindings()
                    .get(slot)
                    .ok_or(ExecutionFault::Integrity)?;
                let materialized = match element {
                    Some((_, element)) => materialize_collection_decision_binding(
                        bundle,
                        plan,
                        input,
                        context,
                        element,
                        evaluator,
                        records,
                        index,
                        binding,
                        observation,
                        create_occupied(snapshot, binding, observation),
                    )?,
                    None => materialize_ordinary_decision_binding(
                        bundle,
                        plan,
                        input,
                        context,
                        evaluator,
                        records,
                        index,
                        binding,
                        observation,
                        create_occupied(snapshot, binding, observation),
                    )?,
                };
                if !materialized {
                    let failure = binding.failure().ok_or(ExecutionFault::Integrity)?;
                    return reject_collection_decision_binding(
                        bundle, plan, input, snapshot, context, budget, evaluator, records, roots,
                        element, failure,
                    );
                }
                if binding.mode() != BindingMode::Read {
                    selected.insert(*binding_id);
                }
            }
            for binding_id in bindings {
                let slot = slot_index.binding_slot(
                    facts,
                    *binding_id,
                    element.map(|(ordinal, _)| ordinal),
                )?;
                if delete_evidence.failed_bindings[slot] {
                    let binding = plan
                        .bindings()
                        .get(binding_id.get() as usize)
                        .ok_or(ExecutionFault::Integrity)?;
                    let failure = binding
                        .restriction_failure()
                        .or_else(|| binding.cascade_failure())
                        .ok_or(ExecutionFault::Integrity)?;
                    return reject_collection_decision_binding(
                        bundle, plan, input, snapshot, context, budget, evaluator, records, roots,
                        element, failure,
                    );
                }
            }
            Ok(DecisionActionExecution::Effects(instructions))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn reject_collection_decision_binding<'action>(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    input: &CanonicalRecord,
    snapshot: &ReadSnapshot,
    context: &TransactionContext,
    budget: EvaluationBudget,
    evaluator: &mut ExpressionEvaluator<'_>,
    records: &[Option<CanonicalRecord>],
    roots: &[Option<CanonicalRecord>],
    element: Option<(u16, &CanonicalValue)>,
    failure: &riffdb_contract_ir::OutcomeConstruction,
) -> Result<DecisionActionExecution<'action>, ExecutionFault> {
    let outcome = match element {
        Some((_, element)) => {
            let values = CollectionRuntimeValues::new(
                bundle.schema(),
                plan,
                input,
                records,
                roots,
                context,
                element,
            );
            construct_outcome(failure, &mut evaluator.batch(&values))?
        }
        None => {
            let values = RuntimeValues {
                schema: bundle.schema(),
                plan,
                input,
                records,
                roots,
                tx_time: context.tx_time(),
                service_values: context.service_values(),
            };
            construct_outcome(failure, &mut evaluator.batch(&values))?
        }
    };
    finish_declared(plan, snapshot, budget, outcome, vec![], vec![], vec![])
        .map(Box::new)
        .map(DecisionActionExecution::Terminal)
}

#[allow(clippy::too_many_arguments)]
fn execute_collection_decision_effects(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    input: &CanonicalRecord,
    snapshot: &ReadSnapshot,
    context: &TransactionContext,
    facts: &BorrowedInputCommandFacts<'_>,
    slot_index: &CollectionSlotIndex,
    evaluator: &mut ExpressionEvaluator<'_>,
    records: &mut [Option<CanonicalRecord>],
    roots: &[Option<CanonicalRecord>],
    element: Option<(u16, &CanonicalValue)>,
    instructions: &[Instruction],
    events: &mut Vec<EventIntent>,
    embedding_writes: &mut Vec<EmbeddingWriteIntentV1>,
) -> Result<Option<DeclaredOutcome>, ExecutionFault> {
    for instruction in instructions {
        match instruction {
            Instruction::SetField {
                binding,
                field,
                value,
                guard: _,
            } => {
                let value = match element {
                    Some((_, element)) => {
                        let values = CollectionRuntimeValues::new(
                            bundle.schema(),
                            plan,
                            input,
                            records,
                            roots,
                            context,
                            element,
                        );
                        evaluator.batch(&values).evaluate(*value)?
                    }
                    None => {
                        let values = RuntimeValues {
                            schema: bundle.schema(),
                            plan,
                            input,
                            records,
                            roots,
                            tx_time: context.tx_time(),
                            service_values: context.service_values(),
                        };
                        evaluator.batch(&values).evaluate(*value)?
                    }
                };
                set_working_field(bundle.schema(), plan, records, *binding, *field, value)?;
            }
            Instruction::SetEmbedding {
                binding,
                field,
                value,
                model_identity,
                model_version,
            } => {
                let evaluated = match element {
                    Some((_, element)) => {
                        let values = CollectionRuntimeValues::new(
                            bundle.schema(),
                            plan,
                            input,
                            records,
                            roots,
                            context,
                            element,
                        );
                        let mut evaluation = evaluator.batch(&values);
                        (
                            evaluation.evaluate(*value)?,
                            evaluation.evaluate(*model_identity)?,
                            evaluation.evaluate(*model_version)?,
                        )
                    }
                    None => {
                        let values = RuntimeValues {
                            schema: bundle.schema(),
                            plan,
                            input,
                            records,
                            roots,
                            tx_time: context.tx_time(),
                            service_values: context.service_values(),
                        };
                        let mut evaluation = evaluator.batch(&values);
                        (
                            evaluation.evaluate(*value)?,
                            evaluation.evaluate(*model_identity)?,
                            evaluation.evaluate(*model_version)?,
                        )
                    }
                };
                let ordinal = element.map(|(ordinal, _)| ordinal);
                let slot = slot_index.binding_slot(facts, *binding, ordinal)?;
                let target = snapshot
                    .bindings()
                    .get(slot)
                    .map(EntityObservation::target)
                    .ok_or(ExecutionFault::Integrity)?;
                embedding_writes.push(embedding_write_intent(
                    bundle.schema(),
                    plan,
                    target,
                    *binding,
                    *field,
                    evaluated.1,
                    evaluated.2,
                )?);
                set_working_field(
                    bundle.schema(),
                    plan,
                    records,
                    *binding,
                    *field,
                    evaluated.0,
                )?;
            }
            Instruction::EmitEvent(event) => {
                let payload = match element {
                    Some((_, element)) => {
                        let values = CollectionRuntimeValues::new(
                            bundle.schema(),
                            plan,
                            input,
                            records,
                            roots,
                            context,
                            element,
                        );
                        construct_record(event.payload(), &mut evaluator.batch(&values))?
                    }
                    None => {
                        let values = RuntimeValues {
                            schema: bundle.schema(),
                            plan,
                            input,
                            records,
                            roots,
                            tx_time: context.tx_time(),
                            service_values: context.service_values(),
                        };
                        construct_record(event.payload(), &mut evaluator.batch(&values))?
                    }
                };
                events.push(event_intent(bundle, context, event.event_type(), payload)?);
            }
            Instruction::WorkflowTransition { binding, .. }
            | Instruction::WorkflowLease { binding, .. } => {
                let ordinal = element.map(|(ordinal, _)| ordinal);
                let slot = slot_index.binding_slot(facts, *binding, ordinal)?;
                let observation = snapshot
                    .bindings()
                    .get(slot)
                    .ok_or(ExecutionFault::Integrity)?;
                if let Some(outcome) = execute_workflow_instruction(
                    bundle,
                    plan,
                    input,
                    observation,
                    context,
                    evaluator,
                    records,
                    roots,
                    element.map(|(_, element)| element),
                    instruction,
                )? {
                    return Ok(Some(outcome));
                }
            }
            Instruction::Require { .. } | Instruction::Return(_) => {
                return Err(ExecutionFault::Integrity);
            }
        }
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
fn execute_workflow_instruction(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    input: &CanonicalRecord,
    observation: &EntityObservation,
    context: &TransactionContext,
    evaluator: &mut ExpressionEvaluator<'_>,
    records: &mut [Option<CanonicalRecord>],
    roots: &[Option<CanonicalRecord>],
    element: Option<&CanonicalValue>,
    instruction: &Instruction,
) -> Result<Option<DeclaredOutcome>, ExecutionFault> {
    let evaluate_expr = |evaluator: &mut ExpressionEvaluator<'_>,
                         records: &[Option<CanonicalRecord>],
                         expression|
     -> Result<CanonicalValue, ExecutionFault> {
        match element {
            Some(element) => {
                let values = CollectionRuntimeValues::new(
                    bundle.schema(),
                    plan,
                    input,
                    records,
                    roots,
                    context,
                    element,
                );
                Ok(evaluator.batch(&values).evaluate(expression)?)
            }
            None => {
                let values = RuntimeValues {
                    schema: bundle.schema(),
                    plan,
                    input,
                    records,
                    roots,
                    tx_time: context.tx_time(),
                    service_values: context.service_values(),
                };
                Ok(evaluator.batch(&values).evaluate(expression)?)
            }
        }
    };
    let evaluate_outcome = |evaluator: &mut ExpressionEvaluator<'_>,
                            records: &[Option<CanonicalRecord>],
                            outcome|
     -> Result<DeclaredOutcome, ExecutionFault> {
        match element {
            Some(element) => {
                let values = CollectionRuntimeValues::new(
                    bundle.schema(),
                    plan,
                    input,
                    records,
                    roots,
                    context,
                    element,
                );
                let mut evaluation = evaluator.batch(&values);
                construct_outcome(outcome, &mut evaluation)
            }
            None => {
                let values = RuntimeValues {
                    schema: bundle.schema(),
                    plan,
                    input,
                    records,
                    roots,
                    tx_time: context.tx_time(),
                    service_values: context.service_values(),
                };
                let mut evaluation = evaluator.batch(&values);
                construct_outcome(outcome, &mut evaluation)
            }
        }
    };

    match instruction {
        Instruction::WorkflowTransition {
            binding,
            state_field,
            source_states,
            destination,
            expected_revision,
            stale,
            illegal,
        } => {
            let binding_index = binding.get() as usize;
            let transition_binding = plan
                .bindings()
                .get(binding_index)
                .filter(|candidate| {
                    candidate.id() == *binding
                        && matches!(
                            candidate.mode(),
                            BindingMode::Mutate
                                | BindingMode::InitOrMutate
                                | BindingMode::ObserveOrInitialize
                        )
                })
                .ok_or(ExecutionFault::Integrity)?;
            if observation.target().entity_type_id() != transition_binding.entity_type() {
                return Err(ExecutionFault::Integrity);
            }
            let observed_revision = match (transition_binding.mode(), observation) {
                (
                    BindingMode::Mutate
                    | BindingMode::InitOrMutate
                    | BindingMode::ObserveOrInitialize,
                    EntityObservation::Present(stored),
                ) => stored.entity_version().get(),
                (
                    BindingMode::InitOrMutate | BindingMode::ObserveOrInitialize,
                    EntityObservation::Absent(_),
                ) => 0,
                _ => return Err(ExecutionFault::Integrity),
            };
            let state_enum = bundle
                .schema()
                .entity(transition_binding.entity_type())
                .and_then(|entity| entity.record().field(*state_field))
                .and_then(|field| field.value_type().enum_type_id())
                .ok_or(ExecutionFault::Integrity)?;
            if bundle
                .schema()
                .enumeration(state_enum)
                .is_none_or(|enumeration| !enumeration.contains_variant(*destination))
            {
                return Err(ExecutionFault::Integrity);
            }
            let expected_revision = evaluate_expr(evaluator, records, *expected_revision)?;
            let CanonicalValue::U64(expected_revision) = expected_revision else {
                return Err(ExecutionFault::Integrity);
            };
            if observed_revision != expected_revision {
                let outcome = evaluate_outcome(evaluator, records, stale)?;
                return Ok(Some(outcome));
            }
            let state = records
                .get(binding_index)
                .and_then(Option::as_ref)
                .and_then(|record| record_field(record, *state_field))
                .ok_or(ExecutionFault::Integrity)?;
            let CanonicalValue::Enum {
                type_id,
                variant_id,
            } = state
            else {
                return Err(ExecutionFault::Integrity);
            };
            if *type_id != state_enum {
                return Err(ExecutionFault::Integrity);
            }
            if source_states.binary_search(variant_id).is_err() {
                let outcome = evaluate_outcome(evaluator, records, illegal)?;
                return Ok(Some(outcome));
            }
            let destination = CanonicalValue::Enum {
                type_id: *type_id,
                variant_id: *destination,
            };
            set_working_field(
                bundle.schema(),
                plan,
                records,
                *binding,
                *state_field,
                destination,
            )?;
            Ok(None)
        }
        Instruction::WorkflowLease {
            binding,
            fields,
            operation,
        } => {
            let binding_index = binding.get() as usize;
            let lease_binding = plan
                .bindings()
                .get(binding_index)
                .filter(|candidate| {
                    candidate.id() == *binding
                        && matches!(
                            candidate.mode(),
                            BindingMode::Mutate
                                | BindingMode::InitOrMutate
                                | BindingMode::ObserveOrInitialize
                        )
                })
                .ok_or(ExecutionFault::Integrity)?;
            if observation.target().entity_type_id() != lease_binding.entity_type() {
                return Err(ExecutionFault::Integrity);
            }
            let observed_revision = match (lease_binding.mode(), observation) {
                (
                    BindingMode::Mutate
                    | BindingMode::InitOrMutate
                    | BindingMode::ObserveOrInitialize,
                    EntityObservation::Present(stored),
                ) => stored.entity_version().get(),
                (
                    BindingMode::InitOrMutate | BindingMode::ObserveOrInitialize,
                    EntityObservation::Absent(_),
                ) => 0,
                _ => return Err(ExecutionFault::Integrity),
            };
            let record = records
                .get(binding_index)
                .and_then(Option::as_ref)
                .ok_or(ExecutionFault::Integrity)?;
            let current_owner = record_field(record, fields.owner_field)
                .ok_or(ExecutionFault::Integrity)?
                .clone();
            let current_expiry = record_field(record, fields.expiry_field)
                .ok_or(ExecutionFault::Integrity)?
                .clone();
            let current_fence = match record_field(record, fields.fencing_token_field) {
                Some(CanonicalValue::U64(value)) => *value,
                _ => return Err(ExecutionFault::Integrity),
            };
            let current_attempt = match fields.attempt_field {
                Some(field) => match record_field(record, field) {
                    Some(CanonicalValue::U64(value)) => Some(*value),
                    _ => return Err(ExecutionFault::Integrity),
                },
                None => None,
            };
            macro_rules! evaluate {
                ($expression:expr) => {{ evaluate_expr(evaluator, records, $expression)? }};
            }
            macro_rules! reject {
                ($outcome:expr) => {{
                    return Ok(Some(evaluate_outcome(evaluator, records, $outcome)?));
                }};
            }
            let require_revision = |value: CanonicalValue| -> Result<bool, ExecutionFault> {
                match value {
                    CanonicalValue::U64(expected) => Ok(observed_revision == expected),
                    _ => Err(ExecutionFault::Integrity),
                }
            };
            let tx_time = context.tx_time().timestamp();
            let expiration = |duration: u64| -> Option<Timestamp> {
                let duration = i64::try_from(duration).ok()?;
                Timestamp::new(
                    tx_time.seconds().checked_add(duration)?,
                    tx_time.nanoseconds(),
                )
                .ok()
            };
            match operation {
                WorkflowLeaseOperation::Claim {
                    owner,
                    duration_seconds,
                    expected_revision,
                    stale,
                    unavailable,
                    invalid,
                    exhausted,
                } => {
                    if !require_revision(evaluate!(*expected_revision))? {
                        reject!(stale);
                    }
                    let CanonicalValue::Uuid(owner) = evaluate!(*owner) else {
                        return Err(ExecutionFault::Integrity);
                    };
                    let CanonicalValue::U64(duration) = evaluate!(*duration_seconds) else {
                        return Err(ExecutionFault::Integrity);
                    };
                    if duration < fields.minimum_duration_seconds
                        || duration > fields.maximum_duration_seconds
                    {
                        reject!(invalid);
                    }
                    match (&current_owner, &current_expiry) {
                        (CanonicalValue::Null, CanonicalValue::Null) => {}
                        (CanonicalValue::Uuid(_), CanonicalValue::Timestamp(expiry))
                            if *expiry <= tx_time => {}
                        (CanonicalValue::Uuid(_), CanonicalValue::Timestamp(_)) => {
                            reject!(unavailable)
                        }
                        _ => return Err(ExecutionFault::Integrity),
                    }
                    let Some(next_fence) = current_fence.checked_add(1).filter(|value| *value != 0)
                    else {
                        reject!(exhausted);
                    };
                    let next_attempt = match current_attempt {
                        Some(value) => match value.checked_add(1) {
                            Some(next) => Some(next),
                            None => reject!(exhausted),
                        },
                        None => None,
                    };
                    let Some(expiry) = expiration(duration) else {
                        reject!(exhausted);
                    };
                    set_working_field(
                        bundle.schema(),
                        plan,
                        records,
                        *binding,
                        fields.owner_field,
                        CanonicalValue::Uuid(owner),
                    )?;
                    set_working_field(
                        bundle.schema(),
                        plan,
                        records,
                        *binding,
                        fields.expiry_field,
                        CanonicalValue::Timestamp(expiry),
                    )?;
                    set_working_field(
                        bundle.schema(),
                        plan,
                        records,
                        *binding,
                        fields.fencing_token_field,
                        CanonicalValue::U64(next_fence),
                    )?;
                    if let (Some(field), Some(value)) = (fields.attempt_field, next_attempt) {
                        set_working_field(
                            bundle.schema(),
                            plan,
                            records,
                            *binding,
                            field,
                            CanonicalValue::U64(value),
                        )?;
                    }
                }
                WorkflowLeaseOperation::Renew {
                    owner,
                    fencing_token,
                    duration_seconds,
                    expected_revision,
                    stale,
                    invalid,
                    expired,
                    exhausted,
                } => {
                    if !require_revision(evaluate!(*expected_revision))? {
                        reject!(stale);
                    }
                    let owner = evaluate!(*owner);
                    let fence = evaluate!(*fencing_token);
                    let CanonicalValue::U64(duration) = evaluate!(*duration_seconds) else {
                        return Err(ExecutionFault::Integrity);
                    };
                    if duration < fields.minimum_duration_seconds
                        || duration > fields.maximum_duration_seconds
                    {
                        reject!(invalid);
                    }
                    if owner != current_owner || fence != CanonicalValue::U64(current_fence) {
                        reject!(invalid);
                    }
                    let CanonicalValue::Timestamp(current_expiry) = current_expiry else {
                        reject!(invalid);
                    };
                    if current_expiry <= tx_time {
                        reject!(expired);
                    }
                    let Some(expiry) = expiration(duration) else {
                        reject!(exhausted);
                    };
                    set_working_field(
                        bundle.schema(),
                        plan,
                        records,
                        *binding,
                        fields.expiry_field,
                        CanonicalValue::Timestamp(expiry),
                    )?;
                }
                WorkflowLeaseOperation::Release {
                    owner,
                    fencing_token,
                    expected_revision,
                    stale,
                    invalid,
                } => {
                    if !require_revision(evaluate!(*expected_revision))? {
                        reject!(stale);
                    }
                    if evaluate!(*owner) != current_owner
                        || evaluate!(*fencing_token) != CanonicalValue::U64(current_fence)
                    {
                        reject!(invalid);
                    }
                    if !matches!(current_expiry, CanonicalValue::Timestamp(_)) {
                        reject!(invalid);
                    }
                    set_working_field(
                        bundle.schema(),
                        plan,
                        records,
                        *binding,
                        fields.owner_field,
                        CanonicalValue::Null,
                    )?;
                    set_working_field(
                        bundle.schema(),
                        plan,
                        records,
                        *binding,
                        fields.expiry_field,
                        CanonicalValue::Null,
                    )?;
                }
                WorkflowLeaseOperation::Expire {
                    expected_revision,
                    stale,
                    active,
                } => {
                    if !require_revision(evaluate!(*expected_revision))? {
                        reject!(stale);
                    }
                    match (&current_owner, &current_expiry) {
                        (CanonicalValue::Uuid(_), CanonicalValue::Timestamp(expiry))
                            if *expiry <= tx_time => {}
                        (CanonicalValue::Null, CanonicalValue::Null)
                        | (CanonicalValue::Uuid(_), CanonicalValue::Timestamp(_)) => {
                            reject!(active)
                        }
                        _ => return Err(ExecutionFault::Integrity),
                    }
                    set_working_field(
                        bundle.schema(),
                        plan,
                        records,
                        *binding,
                        fields.owner_field,
                        CanonicalValue::Null,
                    )?;
                    set_working_field(
                        bundle.schema(),
                        plan,
                        records,
                        *binding,
                        fields.expiry_field,
                        CanonicalValue::Null,
                    )?;
                }
                WorkflowLeaseOperation::Fence {
                    owner,
                    fencing_token,
                    expected_revision,
                    stale,
                    invalid,
                    expired,
                } => {
                    if !require_revision(evaluate!(*expected_revision))? {
                        reject!(stale);
                    }
                    if evaluate!(*owner) != current_owner
                        || evaluate!(*fencing_token) != CanonicalValue::U64(current_fence)
                    {
                        reject!(invalid);
                    }
                    let CanonicalValue::Timestamp(expiry) = current_expiry else {
                        reject!(invalid);
                    };
                    if expiry <= tx_time {
                        reject!(expired);
                    }
                }
            }
            Ok(None)
        }
        _ => Err(ExecutionFault::Integrity),
    }
}

fn execute_collection_command(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    input: &CanonicalRecord,
    snapshot: &ReadSnapshot,
    context: &TransactionContext,
    budget: EvaluationBudget,
) -> Result<ExecutionResult, ExecutionFault> {
    let expansion = plan
        .collection_expansion()
        .ok_or(ExecutionFault::Integrity)?;
    let CanonicalValue::List(elements) =
        record_field(input, expansion.input_field()).ok_or(ExecutionFault::Integrity)?
    else {
        return Err(ExecutionFault::Integrity);
    };
    if let Some(maximum) = expansion.maximum_aggregate_element_bytes() {
        let mut observed = 0usize;
        for element in elements.values() {
            observed = observed
                .checked_add(
                    canonical_value_encoded_len(element).map_err(map_canonical_codec_error)?,
                )
                .ok_or(ExecutionFault::ResourceLimit)?;
            if observed > maximum {
                return Err(ExecutionFault::ResourceLimit);
            }
        }
    }
    let facts =
        derive_input_command_facts_ref(plan, input).map_err(map_prepared_evaluation_error)?;
    let slot_index = CollectionSlotIndex::build(&facts, elements.values().len())?;
    if facts.partition_key() != context.partition_key()
        || facts.binding_entity_keys().len() != snapshot.bindings().len()
        || facts.root_validation_entity_keys().len() != snapshot.root_validations().len()
        || snapshot.ranges().len() != delete_range_count(plan, &facts)?
    {
        return Err(ExecutionFault::Integrity);
    }
    for ((index, key), observation) in facts
        .binding_plan_indices()
        .iter()
        .zip(facts.binding_entity_keys())
        .zip(snapshot.bindings())
    {
        let binding = plan
            .bindings()
            .get(*index as usize)
            .ok_or(ExecutionFault::Integrity)?;
        if observation.target().entity_type_id() != binding.entity_type()
            || observation.target().key() != key
        {
            return Err(ExecutionFault::Integrity);
        }
    }
    for ((index, key), observation) in facts
        .root_validation_plan_indices()
        .iter()
        .zip(facts.root_validation_entity_keys())
        .zip(snapshot.root_validations())
    {
        let read = plan
            .root_validation_reads()
            .get(*index as usize)
            .ok_or(ExecutionFault::Integrity)?;
        if observation.target().entity_type_id() != read.entity_type()
            || observation.target().key() != key
        {
            return Err(ExecutionFault::Integrity);
        }
    }

    let first_instruction = expansion.first_instruction() as usize;
    let instruction_end = first_instruction
        .checked_add(expansion.instruction_count())
        .ok_or(ExecutionFault::ResourceLimit)?;
    let first_binding = expansion.first_binding().get() as usize;
    let binding_end = first_binding
        .checked_add(expansion.binding_count())
        .ok_or(ExecutionFault::ResourceLimit)?;
    if binding_end != plan.bindings().len()
        || first_instruction != 0
        || instruction_end >= plan.instructions().len()
    {
        return Err(ExecutionFault::Integrity);
    }

    let delete_evidence = validate_collection_delete_evidence(
        bundle,
        plan,
        &facts,
        snapshot,
        context.partition_key(),
    )?;
    let mut evaluator = ExpressionEvaluator::new(plan.expressions());
    let mut mutations = Vec::new();
    let mut events = Vec::new();
    let mut embedding_writes = Vec::new();
    let mut records = vec![None; plan.bindings().len()];
    for (slot, observation) in snapshot.bindings().iter().enumerate() {
        let ordinal = facts
            .binding_element_ordinals()
            .get(slot)
            .ok_or(ExecutionFault::Integrity)?;
        if ordinal.is_some() {
            continue;
        }
        let binding_index = *facts
            .binding_plan_indices()
            .get(slot)
            .ok_or(ExecutionFault::Integrity)? as usize;
        if binding_index >= first_binding {
            return Err(ExecutionFault::Integrity);
        }
        let binding = plan
            .bindings()
            .get(binding_index)
            .ok_or(ExecutionFault::Integrity)?;
        match (
            binding.mode(),
            observation,
            create_occupied(snapshot, binding, observation),
        ) {
            (
                BindingMode::Read | BindingMode::Mutate | BindingMode::Delete,
                EntityObservation::Absent(_),
                _,
            )
            | (BindingMode::Create, EntityObservation::Present(_), _)
            | (BindingMode::Create, _, true) => {
                let values = RuntimeValues {
                    schema: bundle.schema(),
                    plan,
                    input,
                    records: &records,
                    roots: &[],
                    tx_time: context.tx_time(),
                    service_values: context.service_values(),
                };
                let mut evaluation = evaluator.batch(&values);
                let outcome = construct_outcome(
                    binding.failure().ok_or(ExecutionFault::Integrity)?,
                    &mut evaluation,
                )?;
                return finish_declared(plan, snapshot, budget, outcome, vec![], vec![], vec![]);
            }
            (
                BindingMode::Read
                | BindingMode::Mutate
                | BindingMode::InitOrMutate
                | BindingMode::Delete,
                EntityObservation::Present(record),
                _,
            ) => {
                let entity = bundle
                    .schema()
                    .entity(binding.entity_type())
                    .ok_or(ExecutionFault::Integrity)?;
                records[binding_index] = Some(materialize_entity_record(
                    bundle.schema(),
                    entity.record(),
                    entity.primary_key_fields(),
                    binding.key_schema(),
                    record.target(),
                    record.fields(),
                )?);
            }
            (BindingMode::Create, EntityObservation::Absent(target), false) => {
                let entity = bundle
                    .schema()
                    .entity(binding.entity_type())
                    .ok_or(ExecutionFault::Integrity)?;
                records[binding_index] = Some(initialize_create_record(
                    entity.record(),
                    entity.primary_key_fields(),
                    binding.key_schema(),
                    target,
                )?);
            }
            (BindingMode::InitOrMutate, EntityObservation::Absent(target), _) => {
                let entity = bundle
                    .schema()
                    .entity(binding.entity_type())
                    .ok_or(ExecutionFault::Integrity)?;
                records[binding_index] = Some(initialize_create_record(
                    entity.record(),
                    entity.primary_key_fields(),
                    binding.key_schema(),
                    target,
                )?);
                for initialized in binding.initializer() {
                    let value = {
                        let values = RuntimeValues {
                            schema: bundle.schema(),
                            plan,
                            input,
                            records: &records,
                            roots: &[],
                            tx_time: context.tx_time(),
                            service_values: context.service_values(),
                        };
                        evaluator
                            .batch(&values)
                            .evaluate(initialized.expression())?
                    };
                    set_working_field(
                        bundle.schema(),
                        plan,
                        &mut records,
                        binding.id(),
                        initialized.field_id(),
                        value,
                    )?;
                }
            }
            (BindingMode::ObserveOrInitialize, _, _) => return Err(ExecutionFault::Integrity),
        }
    }
    if records[..first_binding].iter().any(Option::is_none) {
        return Err(ExecutionFault::Integrity);
    }

    let mut shared_roots = vec![None; plan.root_validation_reads().len()];
    for (slot, observation) in snapshot.root_validations().iter().enumerate() {
        let ordinal = facts
            .root_validation_element_ordinals()
            .get(slot)
            .ok_or(ExecutionFault::Integrity)?;
        if ordinal.is_some() {
            continue;
        }
        let read_index = *facts
            .root_validation_plan_indices()
            .get(slot)
            .ok_or(ExecutionFault::Integrity)? as usize;
        let read = plan
            .root_validation_reads()
            .get(read_index)
            .ok_or(ExecutionFault::Integrity)?;
        let EntityObservation::Present(record) = observation else {
            return Err(ExecutionFault::Integrity);
        };
        let entity = bundle
            .schema()
            .entity(read.entity_type())
            .ok_or(ExecutionFault::Integrity)?;
        shared_roots[read_index] = Some(materialize_entity_record(
            bundle.schema(),
            entity.record(),
            entity.primary_key_fields(),
            read.key_schema(),
            record.target(),
            record.fields(),
        )?);
    }
    if let Some(binding_slot) = delete_evidence
        .failed_bindings
        .iter()
        .position(|failed| *failed)
    {
        let binding_index = *facts
            .binding_plan_indices()
            .get(binding_slot)
            .ok_or(ExecutionFault::Integrity)? as usize;
        let binding = plan
            .bindings()
            .get(binding_index)
            .ok_or(ExecutionFault::Integrity)?;
        let failure = binding
            .restriction_failure()
            .or_else(|| binding.cascade_failure())
            .ok_or(ExecutionFault::Integrity)?;
        let empty_records = vec![None; plan.bindings().len()];
        let values = RuntimeValues {
            schema: bundle.schema(),
            plan,
            input,
            records: &empty_records,
            roots: &[],
            tx_time: context.tx_time(),
            service_values: context.service_values(),
        };
        let mut evaluation = evaluator.batch(&values);
        let outcome = construct_outcome(failure, &mut evaluation)?;
        return finish_declared(
            plan,
            snapshot,
            budget,
            outcome,
            mutations,
            events,
            embedding_writes,
        );
    }
    let mut roots = shared_roots;
    for (element_ordinal, element) in elements.values().iter().enumerate() {
        let ordinal = u16::try_from(element_ordinal).map_err(|_| ExecutionFault::ResourceLimit)?;
        records[first_binding..binding_end].fill(None);

        for &slot in slot_index.binding_slots(Some(ordinal))? {
            let observation = snapshot
                .bindings()
                .get(slot)
                .ok_or(ExecutionFault::Integrity)?;
            let binding_index = *facts
                .binding_plan_indices()
                .get(slot)
                .ok_or(ExecutionFault::Integrity)? as usize;
            let binding = plan
                .bindings()
                .get(binding_index)
                .ok_or(ExecutionFault::Integrity)?;
            match (
                binding.mode(),
                observation,
                create_occupied(snapshot, binding, observation),
            ) {
                (
                    BindingMode::Read | BindingMode::Mutate | BindingMode::Delete,
                    EntityObservation::Absent(_),
                    _,
                )
                | (BindingMode::Create, EntityObservation::Present(_), _)
                | (BindingMode::Create, _, true) => {
                    let values = CollectionRuntimeValues::new(
                        bundle.schema(),
                        plan,
                        input,
                        &records,
                        &[],
                        context,
                        element,
                    );
                    let mut evaluation = evaluator.batch(&values);
                    let outcome = construct_outcome(
                        binding.failure().ok_or(ExecutionFault::Integrity)?,
                        &mut evaluation,
                    )?;
                    return finish_declared(
                        plan,
                        snapshot,
                        budget,
                        outcome,
                        vec![],
                        vec![],
                        vec![],
                    );
                }
                (
                    BindingMode::Read
                    | BindingMode::Mutate
                    | BindingMode::InitOrMutate
                    | BindingMode::Delete,
                    EntityObservation::Present(record),
                    _,
                ) => {
                    let entity = bundle
                        .schema()
                        .entity(binding.entity_type())
                        .ok_or(ExecutionFault::Integrity)?;
                    records[binding_index] = Some(materialize_entity_record(
                        bundle.schema(),
                        entity.record(),
                        entity.primary_key_fields(),
                        binding.key_schema(),
                        record.target(),
                        record.fields(),
                    )?);
                }
                (BindingMode::Create, EntityObservation::Absent(target), false) => {
                    let entity = bundle
                        .schema()
                        .entity(binding.entity_type())
                        .ok_or(ExecutionFault::Integrity)?;
                    records[binding_index] = Some(initialize_create_record(
                        entity.record(),
                        entity.primary_key_fields(),
                        binding.key_schema(),
                        target,
                    )?);
                }
                (BindingMode::InitOrMutate, EntityObservation::Absent(target), _) => {
                    let entity = bundle
                        .schema()
                        .entity(binding.entity_type())
                        .ok_or(ExecutionFault::Integrity)?;
                    records[binding_index] = Some(initialize_create_record(
                        entity.record(),
                        entity.primary_key_fields(),
                        binding.key_schema(),
                        target,
                    )?);
                    for initialized in binding.initializer() {
                        let value = {
                            let values = CollectionRuntimeValues::new(
                                bundle.schema(),
                                plan,
                                input,
                                &records,
                                &[],
                                context,
                                element,
                            );
                            evaluator
                                .batch(&values)
                                .evaluate(initialized.expression())?
                        };
                        set_working_field(
                            bundle.schema(),
                            plan,
                            &mut records,
                            binding.id(),
                            initialized.field_id(),
                            value,
                        )?;
                    }
                }
                (BindingMode::ObserveOrInitialize, _, _) => {
                    return Err(ExecutionFault::Integrity);
                }
            }
        }
        for &slot in slot_index.root_slots(Some(ordinal))? {
            let observation = snapshot
                .root_validations()
                .get(slot)
                .ok_or(ExecutionFault::Integrity)?;
            let read_index = *facts
                .root_validation_plan_indices()
                .get(slot)
                .ok_or(ExecutionFault::Integrity)? as usize;
            let read = plan
                .root_validation_reads()
                .get(read_index)
                .ok_or(ExecutionFault::Integrity)?;
            let EntityObservation::Present(record) = observation else {
                return Err(ExecutionFault::Integrity);
            };
            let entity = bundle
                .schema()
                .entity(read.entity_type())
                .ok_or(ExecutionFault::Integrity)?;
            roots[read_index] = Some(materialize_entity_record(
                bundle.schema(),
                entity.record(),
                entity.primary_key_fields(),
                read.key_schema(),
                record.target(),
                record.fields(),
            )?);
        }
        if roots.iter().any(Option::is_none) {
            return Err(ExecutionFault::Integrity);
        }

        for instruction in &plan.instructions()[first_instruction..instruction_end] {
            match instruction {
                Instruction::Require {
                    predicate, reject, ..
                } => {
                    let values = CollectionRuntimeValues::new(
                        bundle.schema(),
                        plan,
                        input,
                        &records,
                        &roots,
                        context,
                        element,
                    );
                    let mut evaluation = evaluator.batch(&values);
                    if !evaluation.evaluate_predicate(*predicate)? {
                        let outcome = construct_outcome(reject, &mut evaluation)?;
                        return finish_declared(
                            plan,
                            snapshot,
                            budget,
                            outcome,
                            vec![],
                            vec![],
                            vec![],
                        );
                    }
                }
                Instruction::SetField {
                    binding,
                    field,
                    value,
                    guard: _,
                } => {
                    let value = {
                        let values = CollectionRuntimeValues::new(
                            bundle.schema(),
                            plan,
                            input,
                            &records,
                            &roots,
                            context,
                            element,
                        );
                        evaluator.batch(&values).evaluate(*value)?
                    };
                    set_working_field(
                        bundle.schema(),
                        plan,
                        &mut records,
                        *binding,
                        *field,
                        value,
                    )?;
                }
                Instruction::SetEmbedding {
                    binding,
                    field,
                    value,
                    model_identity,
                    model_version,
                } => {
                    let (value, model_identity, model_version) = {
                        let values = CollectionRuntimeValues::new(
                            bundle.schema(),
                            plan,
                            input,
                            &records,
                            &roots,
                            context,
                            element,
                        );
                        let mut evaluation = evaluator.batch(&values);
                        (
                            evaluation.evaluate(*value)?,
                            evaluation.evaluate(*model_identity)?,
                            evaluation.evaluate(*model_version)?,
                        )
                    };
                    let slot = slot_index.binding_slot(&facts, *binding, Some(ordinal))?;
                    let target = snapshot
                        .bindings()
                        .get(slot)
                        .map(EntityObservation::target)
                        .ok_or(ExecutionFault::Integrity)?;
                    embedding_writes.push(embedding_write_intent(
                        bundle.schema(),
                        plan,
                        target,
                        *binding,
                        *field,
                        model_identity,
                        model_version,
                    )?);
                    set_working_field(
                        bundle.schema(),
                        plan,
                        &mut records,
                        *binding,
                        *field,
                        value,
                    )?;
                }
                Instruction::EmitEvent(event) => {
                    let payload = {
                        let values = CollectionRuntimeValues::new(
                            bundle.schema(),
                            plan,
                            input,
                            &records,
                            &roots,
                            context,
                            element,
                        );
                        let mut evaluation = evaluator.batch(&values);
                        construct_record(event.payload(), &mut evaluation)?
                    };
                    events.push(event_intent(bundle, context, event.event_type(), payload)?);
                }
                Instruction::WorkflowTransition { .. }
                | Instruction::WorkflowLease { .. }
                | Instruction::Return(_) => return Err(ExecutionFault::Integrity),
            }
        }

        for &slot in slot_index.binding_slots(Some(ordinal))? {
            let observation = snapshot
                .bindings()
                .get(slot)
                .ok_or(ExecutionFault::Integrity)?;
            let binding_index = facts.binding_plan_indices()[slot] as usize;
            let binding = &plan.bindings()[binding_index];
            if binding.mode() == BindingMode::Read {
                continue;
            }
            append_collection_delete_children(
                bundle,
                plan,
                snapshot,
                &delete_evidence,
                slot,
                &mut mutations,
            )?;
            mutations.push(collection_binding_mutation(
                bundle,
                plan,
                binding,
                observation,
                records[binding_index]
                    .as_ref()
                    .ok_or(ExecutionFault::Integrity)?,
            )?);
        }
    }

    records[first_binding..binding_end].fill(None);
    let return_index = plan
        .instructions()
        .len()
        .checked_sub(1)
        .ok_or(ExecutionFault::Integrity)?;
    if instruction_end > return_index {
        return Err(ExecutionFault::Integrity);
    }
    for instruction in &plan.instructions()[instruction_end..return_index] {
        match instruction {
            Instruction::Require {
                predicate, reject, ..
            } => {
                let values = RuntimeValues {
                    schema: bundle.schema(),
                    plan,
                    input,
                    records: &records,
                    roots: &roots,
                    tx_time: context.tx_time(),
                    service_values: context.service_values(),
                };
                let mut evaluation = evaluator.batch(&values);
                if !evaluation.evaluate_predicate(*predicate)? {
                    let outcome = construct_outcome(reject, &mut evaluation)?;
                    return finish_declared(
                        plan,
                        snapshot,
                        budget,
                        outcome,
                        vec![],
                        vec![],
                        vec![],
                    );
                }
            }
            Instruction::SetField {
                binding,
                field,
                value,
                guard: _,
            } => {
                if binding.get() as usize >= first_binding {
                    return Err(ExecutionFault::Integrity);
                }
                let value = {
                    let values = RuntimeValues {
                        schema: bundle.schema(),
                        plan,
                        input,
                        records: &records,
                        roots: &roots,
                        tx_time: context.tx_time(),
                        service_values: context.service_values(),
                    };
                    evaluator.batch(&values).evaluate(*value)?
                };
                set_working_field(bundle.schema(), plan, &mut records, *binding, *field, value)?;
            }
            Instruction::SetEmbedding {
                binding,
                field,
                value,
                model_identity,
                model_version,
            } => {
                if binding.get() as usize >= first_binding {
                    return Err(ExecutionFault::Integrity);
                }
                let (value, model_identity, model_version) = {
                    let values = RuntimeValues {
                        schema: bundle.schema(),
                        plan,
                        input,
                        records: &records,
                        roots: &roots,
                        tx_time: context.tx_time(),
                        service_values: context.service_values(),
                    };
                    let mut evaluation = evaluator.batch(&values);
                    (
                        evaluation.evaluate(*value)?,
                        evaluation.evaluate(*model_identity)?,
                        evaluation.evaluate(*model_version)?,
                    )
                };
                let slot = facts
                    .binding_plan_indices()
                    .iter()
                    .zip(facts.binding_element_ordinals())
                    .position(|(plan_index, element_ordinal)| {
                        *plan_index as usize == binding.get() as usize && element_ordinal.is_none()
                    })
                    .ok_or(ExecutionFault::Integrity)?;
                let target = snapshot
                    .bindings()
                    .get(slot)
                    .map(EntityObservation::target)
                    .ok_or(ExecutionFault::Integrity)?;
                embedding_writes.push(embedding_write_intent(
                    bundle.schema(),
                    plan,
                    target,
                    *binding,
                    *field,
                    model_identity,
                    model_version,
                )?);
                set_working_field(bundle.schema(), plan, &mut records, *binding, *field, value)?;
            }
            Instruction::EmitEvent(event) => {
                let payload = {
                    let values = RuntimeValues {
                        schema: bundle.schema(),
                        plan,
                        input,
                        records: &records,
                        roots: &roots,
                        tx_time: context.tx_time(),
                        service_values: context.service_values(),
                    };
                    let mut evaluation = evaluator.batch(&values);
                    construct_record(event.payload(), &mut evaluation)?
                };
                events.push(event_intent(bundle, context, event.event_type(), payload)?);
            }
            Instruction::WorkflowTransition { .. }
            | Instruction::WorkflowLease { .. }
            | Instruction::Return(_) => return Err(ExecutionFault::Integrity),
        }
    }

    for (slot, observation) in snapshot.bindings().iter().enumerate() {
        if facts.binding_element_ordinals().get(slot) != Some(&None) {
            continue;
        }
        let binding_index = facts.binding_plan_indices()[slot] as usize;
        let binding = plan
            .bindings()
            .get(binding_index)
            .ok_or(ExecutionFault::Integrity)?;
        if binding.mode() == BindingMode::Read {
            continue;
        }
        mutations.push(collection_binding_mutation(
            bundle,
            plan,
            binding,
            observation,
            records[binding_index]
                .as_ref()
                .ok_or(ExecutionFault::Integrity)?,
        )?);
    }

    // A cascade that discovered no child has no children-before-parent
    // graph: its mutations take the canonical order like any other command
    // (DEL-010).
    if !delete_evidence.has_cascade || snapshot.cascade_predecessors().is_empty() {
        mutations.sort_unstable_by_key(|mutation| mutation_order_key(mutation.target()));
    }
    let mut mutation_targets = BTreeSet::new();
    if mutations
        .iter()
        .any(|mutation| !mutation_targets.insert(mutation.target()))
    {
        return Err(ExecutionFault::DuplicateTarget);
    }
    let return_instruction = plan
        .instructions()
        .get(return_index)
        .filter(|instruction| matches!(instruction, Instruction::Return(_)))
        .ok_or(ExecutionFault::Integrity)?;
    let Instruction::Return(outcome) = return_instruction else {
        return Err(ExecutionFault::Integrity);
    };
    let values = RuntimeValues {
        schema: bundle.schema(),
        plan,
        input,
        records: &records,
        roots: &roots,
        tx_time: context.tx_time(),
        service_values: context.service_values(),
    };
    let outcome = construct_outcome(outcome, &mut evaluator.batch(&values))?;
    // The entity-mutation bound counts cascade children at the declared
    // reserve, so its refusal depends only on visible mutations and never
    // takes the hidden-child cascade refusal below (ADR-0424 Amendment 6).
    if !riffdb_storage_api::mutations_within_budget(snapshot, &mutations, budget) {
        return Err(ExecutionFault::ResourceLimit);
    }
    let hidden_cascade =
        hidden_cascade_binding_index(snapshot, &facts, &delete_evidence, &mutations)?;
    match (
        finish_declared(
            plan,
            snapshot,
            budget,
            outcome,
            mutations,
            events,
            embedding_writes,
        ),
        hidden_cascade,
    ) {
        (Err(ExecutionFault::ResourceLimit), Some(binding_index)) => cascade_binding_refusal(
            bundle,
            plan,
            input,
            snapshot,
            context,
            budget,
            &mut evaluator,
            binding_index,
        ),
        (result, _) => result,
    }
}

/// The plan index of the first delete binding, in binding order, whose
/// deleted children include a predecessor the caller's policy hides
/// (ADR-0424 Amendment 2 item 4). A write set past the staged write bound
/// that holds one answers that binding's cascade refusal, never
/// `ResourceLimit`, so no answer depends on a hidden row's size.
fn hidden_cascade_binding_index(
    snapshot: &ReadSnapshot,
    facts: &BorrowedInputCommandFacts<'_>,
    evidence: &CollectionDeleteEvidence,
    mutations: &[EntityMutation],
) -> Result<Option<usize>, ExecutionFault> {
    let held = snapshot.held_cascade_positions();
    if held.is_empty() {
        return Ok(None);
    }
    let deleted = mutations
        .iter()
        .filter(|mutation| mutation.is_delete())
        .map(EntityMutation::target)
        .collect::<BTreeSet<_>>();
    let Some(slot) = evidence
        .child_positions_by_binding
        .iter()
        .position(|positions| {
            positions.iter().any(|position| {
                held.binary_search(position).is_ok()
                    && snapshot
                        .cascade_predecessors()
                        .get(*position)
                        .is_some_and(|child| deleted.contains(child.target()))
            })
        })
    else {
        return Ok(None);
    };
    facts
        .binding_plan_indices()
        .get(slot)
        .map(|index| Some(*index as usize))
        .ok_or(ExecutionFault::Integrity)
}

/// The declared cascade refusal of the delete binding at `binding_index`,
/// built from the input alone and with no mutation, exactly as an
/// over-maximum cascade answers.
#[allow(clippy::too_many_arguments)]
fn cascade_binding_refusal(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    input: &CanonicalRecord,
    snapshot: &ReadSnapshot,
    context: &TransactionContext,
    budget: EvaluationBudget,
    evaluator: &mut ExpressionEvaluator<'_>,
    binding_index: usize,
) -> Result<ExecutionResult, ExecutionFault> {
    let binding = plan
        .bindings()
        .get(binding_index)
        .ok_or(ExecutionFault::Integrity)?;
    let failure = binding.cascade_failure().ok_or(ExecutionFault::Integrity)?;
    let empty_records = vec![None; plan.bindings().len()];
    let values = RuntimeValues {
        schema: bundle.schema(),
        plan,
        input,
        records: &empty_records,
        roots: &[],
        tx_time: context.tx_time(),
        service_values: context.service_values(),
    };
    let outcome = construct_outcome(failure, &mut evaluator.batch(&values))?;
    finish_declared(plan, snapshot, budget, outcome, vec![], vec![], vec![])
}

/// Whether a create binding's key is occupied. An occupied row enters the
/// snapshot as occupancy only, absent with its version retained, so the
/// binding answers its duplicate outcome without its fields (ADR-0424
/// Amendment 2 item 2).
fn create_occupied(
    snapshot: &ReadSnapshot,
    binding: &BindingPlan,
    observation: &EntityObservation,
) -> bool {
    binding.mode() == BindingMode::Create
        && match observation {
            EntityObservation::Present(_) => true,
            EntityObservation::Absent(target) => matches!(
                snapshot.read_dependencies().entity_expectation(target),
                Some(riffdb_storage_api::ExpectedEntityState::Present(_))
            ),
        }
}

fn collection_binding_mutation(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    binding: &riffdb_contract_ir::BindingPlan,
    observation: &EntityObservation,
    record: &CanonicalRecord,
) -> Result<EntityMutation, ExecutionFault> {
    let entity = bundle
        .schema()
        .entity(binding.entity_type())
        .ok_or(ExecutionFault::Integrity)?;
    validate_entity_post_image(bundle.schema(), entity.record(), record)?;
    let image = EntityPostImage::new(
        observation.target().clone(),
        plan.contract_version(),
        record.clone(),
    )
    .map_err(map_storage_value_error)?;
    match (binding.mode(), observation) {
        (BindingMode::Create, EntityObservation::Absent(_))
        | (
            BindingMode::InitOrMutate | BindingMode::ObserveOrInitialize,
            EntityObservation::Absent(_),
        ) => Ok(EntityMutation::Create(image)),
        (
            BindingMode::Mutate | BindingMode::InitOrMutate | BindingMode::ObserveOrInitialize,
            EntityObservation::Present(record),
        ) => Ok(EntityMutation::Replace {
            expected_version: record.entity_version(),
            post_image: image,
        }),
        (BindingMode::Delete, EntityObservation::Present(record)) => Ok(EntityMutation::Delete {
            expected_version: record.entity_version(),
            prior_image: image,
        }),
        (BindingMode::Read, _)
        | (BindingMode::Create | BindingMode::Mutate | BindingMode::Delete, _) => {
            Err(ExecutionFault::Integrity)
        }
    }
}

fn event_intent(
    bundle: &ContractBundle,
    context: &TransactionContext,
    event_type: riffdb_types::EventTypeId,
    payload: CanonicalRecord,
) -> Result<EventIntent, ExecutionFault> {
    let schema = bundle
        .schema()
        .event(event_type)
        .ok_or(ExecutionFault::Integrity)?;
    let Some(anchor) = schema.policy_anchor() else {
        return EventIntent::new(event_type, payload).map_err(map_storage_value_error);
    };
    let source = bundle
        .schema()
        .entity(anchor.source_entity())
        .ok_or(ExecutionFault::Integrity)?;
    let values = anchor
        .key_fields()
        .iter()
        .map(|mapping| {
            payload
                .fields()
                .binary_search_by_key(&mapping.payload_field(), |(field, _)| *field)
                .ok()
                .map(|index| payload.fields()[index].1.clone())
                .ok_or(ExecutionFault::Integrity)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let key: EntityKey = source
        .primary_key()
        .encode_entity(&values)
        .map_err(|_| ExecutionFault::Integrity)?;
    let partition_width = schema
        .partition()
        .ok_or(ExecutionFault::Integrity)?
        .fields()
        .len();
    let partition = schema
        .partition()
        .ok_or(ExecutionFault::Integrity)?
        .key_schema()
        .encode_partition(
            values
                .get(..partition_width)
                .ok_or(ExecutionFault::Integrity)?,
        )
        .map_err(|_| ExecutionFault::Integrity)?;
    if &partition != context.partition_key() {
        return Err(ExecutionFault::Integrity);
    }
    let policy_anchor = StoredEventPolicyAnchorV1::new(
        DurableKeySchemaBindingV1::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
        ),
        event_type,
        EntityTarget::new(anchor.source_entity(), key).map_err(map_storage_value_error)?,
        RowPolicyName::new(anchor.read_policy().to_owned())
            .map_err(|_| ExecutionFault::Integrity)?,
    );
    EventIntent::new_anchored(event_type, payload, policy_anchor).map_err(map_storage_value_error)
}

fn validate_execution_identity<'a>(
    bundle: &'a ContractBundle,
    snapshot: &ReadSnapshot,
    context: &TransactionContext,
) -> Result<&'a CommandPlan, ExecutionFault> {
    let plan = bundle
        .command(context.plan().command_id())
        .ok_or(ExecutionFault::Integrity)?;
    let expected = ExecutablePlanRef::new(
        bundle.lineage().clone(),
        bundle.contract_version(),
        bundle.bundle_hash(),
        plan.command_id(),
        plan.plan_hash(),
    );
    if context.plan() != &expected || snapshot.plan() != &expected {
        return Err(ExecutionFault::Integrity);
    }
    Ok(plan)
}

fn validate_snapshot_targets(
    schema: &SchemaIr,
    plan: &CommandPlan,
    input: &CanonicalRecord,
    snapshot: &ReadSnapshot,
    context: &TransactionContext,
    evaluator: &mut ExpressionEvaluator<'_>,
) -> Result<(), ExecutionFault> {
    let facts =
        derive_input_command_facts_ref(plan, input).map_err(map_prepared_evaluation_error)?;
    if plan.indexed_selection().is_some() {
        return indexed_selection::validate_snapshot(schema, plan, &facts, snapshot, context);
    }
    if snapshot.bindings().len() != plan.bindings().len()
        || snapshot.root_validations().len() != plan.root_validation_reads().len()
        || snapshot.ranges().len() != delete_range_count(plan, &facts)?
        || !snapshot.cascade_predecessors().is_empty()
    {
        return Err(ExecutionFault::Integrity);
    }

    if context.partition_key() != facts.partition_key() {
        return Err(ExecutionFault::Integrity);
    }

    if facts.binding_entity_keys().len() == plan.bindings().len()
        && facts.root_validation_entity_keys().len() == plan.root_validation_reads().len()
    {
        for ((binding, key), observation) in plan
            .bindings()
            .iter()
            .zip(facts.binding_entity_keys())
            .zip(snapshot.bindings())
        {
            if observation.target().entity_type_id() != binding.entity_type()
                || observation.target().key() != key
            {
                return Err(ExecutionFault::Integrity);
            }
        }
        for ((read, key), observation) in plan
            .root_validation_reads()
            .iter()
            .zip(facts.root_validation_entity_keys())
            .zip(snapshot.root_validations())
        {
            if observation.target().entity_type_id() != read.entity_type()
                || observation.target().key() != key
            {
                return Err(ExecutionFault::Integrity);
            }
        }
        return Ok(());
    }

    let input_values = InputValues { input };
    let mut evaluation = evaluator.batch(&input_values);
    for (binding, observation) in plan.bindings().iter().zip(snapshot.bindings()) {
        let target = derive_target(
            binding.entity_type(),
            binding.key_schema(),
            binding.key_expressions(),
            &mut evaluation,
        )?;
        if observation.target() != &target {
            return Err(ExecutionFault::Integrity);
        }
    }
    for (read, observation) in plan
        .root_validation_reads()
        .iter()
        .zip(snapshot.root_validations())
    {
        let target = derive_target(
            read.entity_type(),
            read.key_schema(),
            read.key_expressions(),
            &mut evaluation,
        )?;
        if observation.target() != &target {
            return Err(ExecutionFault::Integrity);
        }
    }
    Ok(())
}

fn append_collection_delete_children(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    snapshot: &ReadSnapshot,
    evidence: &CollectionDeleteEvidence,
    slot: usize,
    mutations: &mut Vec<EntityMutation>,
) -> Result<bool, ExecutionFault> {
    let positions = evidence
        .child_positions_by_binding
        .get(slot)
        .ok_or(ExecutionFault::Integrity)?;
    for child_position in positions {
        let EntityObservation::Present(child) = snapshot
            .cascade_predecessors()
            .get(*child_position)
            .ok_or(ExecutionFault::Integrity)?
        else {
            return Err(ExecutionFault::Integrity);
        };
        let child_entity = bundle
            .schema()
            .entity(child.target().entity_type_id())
            .ok_or(ExecutionFault::Integrity)?;
        validate_entity_post_image(bundle.schema(), child_entity.record(), child.fields())?;
        let prior_image = EntityPostImage::new(
            child.target().clone(),
            plan.contract_version(),
            child.fields().clone(),
        )
        .map_err(map_storage_value_error)?;
        mutations.push(EntityMutation::Delete {
            expected_version: child.entity_version(),
            prior_image,
        });
    }
    Ok(!positions.is_empty())
}

struct CollectionDeleteEvidence {
    child_positions_by_binding: Vec<Vec<usize>>,
    failed_bindings: Vec<bool>,
    has_cascade: bool,
}

fn validate_collection_delete_evidence(
    bundle: &ContractBundle,
    plan: &CommandPlan,
    facts: &BorrowedInputCommandFacts<'_>,
    snapshot: &ReadSnapshot,
    partition_key: &PartitionKey,
) -> Result<CollectionDeleteEvidence, ExecutionFault> {
    let mut child_positions_by_binding = vec![Vec::new(); snapshot.bindings().len()];
    let mut expected_children = Vec::new();
    let mut used_ranges = BTreeSet::new();
    let mut failed_bindings = vec![false; snapshot.bindings().len()];
    let mut has_cascade = false;

    for (binding_slot, ((plan_index, key), _observation)) in facts
        .binding_plan_indices()
        .iter()
        .zip(facts.binding_entity_keys())
        .zip(snapshot.bindings())
        .enumerate()
    {
        let binding = plan
            .bindings()
            .get(*plan_index as usize)
            .ok_or(ExecutionFault::Integrity)?;
        if binding.mode() != BindingMode::Delete {
            continue;
        }
        let check = plan
            .delete_checks()
            .iter()
            .find(|check| check.binding() == binding.id())
            .ok_or(ExecutionFault::Integrity)?;
        let key_values = binding
            .key_schema()
            .decode_entity(key)
            .map_err(|_| ExecutionFault::Integrity)?;
        match check.mode() {
            DeleteCheckModeV1::NoInbound => {}
            DeleteCheckModeV1::Restrict {
                source_entity,
                index_id,
            } => {
                let range_position = exact_delete_range_position(
                    bundle.schema(),
                    snapshot,
                    partition_key,
                    source_entity,
                    index_id,
                    &key_values,
                )?;
                if !used_ranges.insert(range_position) {
                    return Err(ExecutionFault::Integrity);
                }
                failed_bindings[binding_slot] =
                    !snapshot.ranges()[range_position].entries().is_empty();
            }
            DeleteCheckModeV1::Cascade { relationships } => {
                has_cascade = true;
                for relationship in relationships {
                    let range_position = exact_delete_range_position(
                        bundle.schema(),
                        snapshot,
                        partition_key,
                        relationship.source_entity(),
                        relationship.index_id(),
                        &key_values,
                    )?;
                    if !used_ranges.insert(range_position) {
                        return Err(ExecutionFault::Integrity);
                    }
                    let range = &snapshot.ranges()[range_position];
                    failed_bindings[binding_slot] |=
                        range.entries().len() > usize::from(relationship.maximum());
                    let source = bundle
                        .schema()
                        .entity(relationship.source_entity())
                        .ok_or(ExecutionFault::Integrity)?;
                    let index = source
                        .indexes()
                        .iter()
                        .find(|index| index.id() == relationship.index_id())
                        .ok_or(ExecutionFault::Integrity)?;
                    for entry in range.entries() {
                        let decoded = index
                            .key_schema()
                            .decode_index(entry.key())
                            .map_err(|_| ExecutionFault::Integrity)?;
                        let target = EntityTarget::new(
                            relationship.source_entity(),
                            decoded.entity_key().clone(),
                        )
                        .map_err(map_storage_value_error)?;
                        child_positions_by_binding[binding_slot].push(expected_children.len());
                        expected_children.push(target);
                    }
                }
            }
        }
    }
    if used_ranges.len() != snapshot.ranges().len() {
        return Err(ExecutionFault::Integrity);
    }
    // A cascade the read view cut off at the staged write bound answers its
    // declared refusal (ADR-0424 Amendment 2 item 4); its predecessors are
    // withheld, so they carry no delete record.
    let mut withheld = BTreeSet::new();
    for slot in snapshot.cascade_cut_off_bindings() {
        let failed = failed_bindings
            .get_mut(*slot)
            .ok_or(ExecutionFault::Integrity)?;
        *failed = true;
        withheld.extend(
            child_positions_by_binding
                .get(*slot)
                .ok_or(ExecutionFault::Integrity)?
                .iter()
                .copied(),
        );
    }
    if expected_children.len() != snapshot.cascade_predecessors().len()
        || expected_children
            .iter()
            .zip(snapshot.cascade_predecessors())
            .any(|(target, observation)| target != observation.target())
        || snapshot
            .cascade_predecessors()
            .iter()
            .enumerate()
            .any(|(position, observation)| {
                !withheld.contains(&position)
                    && !matches!(observation, EntityObservation::Present(_))
            })
    {
        return Err(ExecutionFault::Integrity);
    }

    Ok(CollectionDeleteEvidence {
        child_positions_by_binding,
        failed_bindings,
        has_cascade,
    })
}

fn exact_delete_range_position(
    schema: &SchemaIr,
    snapshot: &ReadSnapshot,
    partition_key: &PartitionKey,
    source_entity: riffdb_types::EntityTypeId,
    index_id: riffdb_types::IndexId,
    target_key_values: &[CanonicalValue],
) -> Result<usize, ExecutionFault> {
    let source = schema
        .entity(source_entity)
        .ok_or(ExecutionFault::Integrity)?;
    let index = source
        .indexes()
        .iter()
        .find(|index| index.id() == index_id)
        .ok_or(ExecutionFault::Integrity)?;
    if target_key_values.is_empty()
        || target_key_values.len() > index.key_schema().components().len()
    {
        return Err(ExecutionFault::Integrity);
    }
    let expected = index
        .key_schema()
        .encode_index_prefix(target_key_values)
        .map_err(|_| ExecutionFault::Integrity)?;
    let owner = schema
        .aggregate_for_entity(source_entity)
        .ok_or(ExecutionFault::Integrity)?;
    let source_partition = schema
        .rebind_partition_key(partition_key, owner.id())
        .ok_or(ExecutionFault::Integrity)?;
    let mut matches = snapshot.ranges().iter().enumerate().filter(|(_, range)| {
        range.target().prefix().index_id() == index_id
            && range.target().prefix().as_bytes() == expected.as_bytes()
            && range.target().generation_target().partition_key() == &source_partition
    });
    let (position, _) = matches.next().ok_or(ExecutionFault::Integrity)?;
    if matches.next().is_some() {
        return Err(ExecutionFault::Integrity);
    }
    Ok(position)
}

fn delete_range_count(
    plan: &CommandPlan,
    facts: &BorrowedInputCommandFacts<'_>,
) -> Result<usize, ExecutionFault> {
    let mut count = 0usize;
    for plan_index in facts.binding_plan_indices() {
        let binding = plan
            .bindings()
            .get(*plan_index as usize)
            .ok_or(ExecutionFault::Integrity)?;
        if binding.mode() != BindingMode::Delete {
            continue;
        }
        let check = plan
            .delete_checks()
            .iter()
            .find(|check| check.binding() == binding.id())
            .ok_or(ExecutionFault::Integrity)?;
        let additional = match check.mode() {
            DeleteCheckModeV1::NoInbound => 0,
            DeleteCheckModeV1::Restrict { .. } => 1,
            DeleteCheckModeV1::Cascade { relationships } => relationships.len(),
        };
        count = count
            .checked_add(additional)
            .ok_or(ExecutionFault::ResourceLimit)?;
    }
    Ok(count)
}

fn derive_target<Values: ExpressionValueSource + ?Sized>(
    entity_type: riffdb_types::EntityTypeId,
    schema: &riffdb_contract_ir::KeySchema,
    expressions: &[riffdb_contract_ir::ExprId],
    evaluation: &mut EvaluationBatch<'_, '_, '_, Values>,
) -> Result<EntityTarget, ExecutionFault> {
    let components = expressions
        .iter()
        .map(|expression| {
            evaluation
                .evaluate(*expression)
                .map_err(map_prepared_evaluation_error)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let key = schema
        .encode_entity(&components)
        .map_err(|_| ExecutionFault::Integrity)?;
    EntityTarget::new(entity_type, key).map_err(map_storage_value_error)
}

fn validate_record_exact(
    schema: &SchemaIr,
    declared: &RecordSchema,
    actual: &CanonicalRecord,
) -> Result<(), ExecutionFault> {
    if declared.fields().len() != actual.fields().len() {
        return Err(ExecutionFault::Integrity);
    }
    for (field, (actual_id, value)) in declared.fields().iter().zip(actual.fields()) {
        if field.id() != *actual_id {
            return Err(ExecutionFault::Integrity);
        }
        validate_value(schema, field.value_type(), value)?;
    }
    Ok(())
}

fn validate_value(
    schema: &SchemaIr,
    value_type: &ValueType,
    value: &CanonicalValue,
) -> Result<(), ExecutionFault> {
    value_type
        .validate_value(value)
        .map_err(|_| ExecutionFault::Integrity)?;
    if matches!(value, CanonicalValue::Null) {
        return Ok(());
    }
    if let Some(inner) = value_type.optional_inner() {
        return validate_value(schema, inner, value);
    }
    if let Some(enum_id) = value_type.enum_type_id() {
        let CanonicalValue::Enum {
            type_id,
            variant_id,
        } = value
        else {
            return Err(ExecutionFault::Integrity);
        };
        if *type_id != enum_id
            || schema
                .enumeration(enum_id)
                .is_none_or(|enumeration| !enumeration.contains_variant(*variant_id))
        {
            return Err(ExecutionFault::Integrity);
        }
    }
    if let Some((element, _)) = value_type.list_parts() {
        let CanonicalValue::List(values) = value else {
            return Err(ExecutionFault::Integrity);
        };
        for value in values.values() {
            validate_value(schema, element, value)?;
        }
    }
    Ok(())
}

fn materialize_entity_record(
    schema: &SchemaIr,
    declared: &RecordSchema,
    key_fields: &[FieldId],
    key_schema: &riffdb_contract_ir::KeySchema,
    target: &EntityTarget,
    stored: &CanonicalRecord,
) -> Result<CanonicalRecord, ExecutionFault> {
    let key_values = key_schema
        .decode_entity(target.key())
        .map_err(|_| ExecutionFault::Integrity)?;
    if key_values.len() != key_fields.len() {
        return Err(ExecutionFault::Integrity);
    }
    let fields = stored.fields().to_vec();
    for declared_field in declared.fields() {
        match record_field(stored, declared_field.id()) {
            Some(value) => validate_value(schema, declared_field.value_type(), value)?,
            None => return Err(ExecutionFault::Integrity),
        }
    }
    for (field, expected) in key_fields.iter().zip(key_values) {
        if record_field(stored, *field) != Some(&expected) {
            return Err(ExecutionFault::Integrity);
        }
    }
    CanonicalRecord::new(fields).map_err(map_value_error)
}

fn initialize_create_record(
    declared: &RecordSchema,
    key_fields: &[FieldId],
    key_schema: &riffdb_contract_ir::KeySchema,
    target: &EntityTarget,
) -> Result<CanonicalRecord, ExecutionFault> {
    let key_values = key_schema
        .decode_entity(target.key())
        .map_err(|_| ExecutionFault::Integrity)?;
    if key_values.len() != key_fields.len() {
        return Err(ExecutionFault::Integrity);
    }
    let mut fields = Vec::with_capacity(declared.fields().len());
    for field in declared.fields() {
        if let Some(index) = key_fields.iter().position(|key| *key == field.id()) {
            fields.push((field.id(), key_values[index].clone()));
        } else if field.value_type().is_optional() {
            fields.push((field.id(), CanonicalValue::Null));
        }
    }
    CanonicalRecord::new(fields).map_err(map_value_error)
}

fn set_working_field(
    schema: &SchemaIr,
    plan: &CommandPlan,
    records: &mut [Option<CanonicalRecord>],
    binding_id: BindingId,
    field_id: FieldId,
    value: CanonicalValue,
) -> Result<(), ExecutionFault> {
    let binding = plan
        .bindings()
        .get(binding_id.get() as usize)
        .filter(|binding| binding.id() == binding_id)
        .ok_or(ExecutionFault::Integrity)?;
    if !matches!(
        binding.mode(),
        BindingMode::Mutate
            | BindingMode::Create
            | BindingMode::InitOrMutate
            | BindingMode::ObserveOrInitialize
    ) {
        return Err(ExecutionFault::Integrity);
    }
    let field = schema
        .entity(binding.entity_type())
        .and_then(|entity| entity.record().field(field_id))
        .ok_or(ExecutionFault::Integrity)?;
    validate_value(schema, field.value_type(), &value)?;
    let record = records
        .get_mut(binding_id.get() as usize)
        .and_then(Option::as_mut)
        .ok_or(ExecutionFault::Integrity)?;
    record.set_field(field_id, value).map_err(map_value_error)?;
    Ok(())
}

fn construct_outcome<Values: ExpressionValueSource + ?Sized>(
    construction: &riffdb_contract_ir::OutcomeConstruction,
    evaluation: &mut EvaluationBatch<'_, '_, '_, Values>,
) -> Result<DeclaredOutcome, ExecutionFault> {
    let value = construct_record(construction.payload(), evaluation)?;
    DeclaredOutcome::new(construction.outcome_id(), value).map_err(map_storage_value_error)
}

fn construct_record<Values: ExpressionValueSource + ?Sized>(
    construction: &ObjectConstruction,
    evaluation: &mut EvaluationBatch<'_, '_, '_, Values>,
) -> Result<CanonicalRecord, ExecutionFault> {
    static EMPTY_RECORD_ENCODED_LEN: std::sync::LazyLock<Option<usize>> =
        std::sync::LazyLock::new(|| {
            let empty = CanonicalRecord::new(Vec::new()).ok()?;
            canonical_record_encoded_len(&empty).ok()
        });
    let mut fields = Vec::with_capacity(construction.fields().len());
    let mut encoded_bytes = (*EMPTY_RECORD_ENCODED_LEN).ok_or(ExecutionFault::Integrity)?;
    for mapping in construction.fields() {
        let value = evaluation.evaluate(mapping.expression())?;
        let value_bytes = canonical_value_encoded_len(&value).map_err(map_canonical_codec_error)?;
        let next = encoded_bytes
            .checked_add(mapping.field_id().get().to_be_bytes().len())
            .and_then(|total| total.checked_add(value_bytes))
            .ok_or(ExecutionFault::ResourceLimit)?;
        if next > MAX_CANONICAL_DOCUMENT_BYTES {
            return Err(ExecutionFault::ResourceLimit);
        }
        fields.push((mapping.field_id(), value));
        encoded_bytes = next;
    }
    CanonicalRecord::new(fields).map_err(map_value_error)
}

fn push_mutations(
    schema: &SchemaIr,
    plan: &CommandPlan,
    snapshot: &ReadSnapshot,
    records: &[Option<CanonicalRecord>],
    builder: &mut EvaluatedCommandBuilder<'_>,
) -> Result<(), ExecutionFault> {
    let mut mutable_bindings = plan
        .bindings()
        .iter()
        .enumerate()
        .filter(|(_, binding)| binding.mode() != BindingMode::Read)
        .map(|(index, _)| {
            (
                mutation_order_key(snapshot.bindings()[index].target()),
                index,
            )
        })
        .collect::<Vec<_>>();
    mutable_bindings.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    if mutable_bindings
        .windows(2)
        .any(|pair| pair[0].0 == pair[1].0)
    {
        return Err(ExecutionFault::DuplicateTarget);
    }

    for (_, index) in mutable_bindings {
        let binding = &plan.bindings()[index];
        let observation = &snapshot.bindings()[index];
        let record = &records[index];
        let record = record.as_ref().ok_or(ExecutionFault::Integrity)?;
        let entity = schema
            .entity(binding.entity_type())
            .ok_or(ExecutionFault::Integrity)?;
        validate_entity_post_image(schema, entity.record(), record)?;
        let image = EntityPostImage::new(
            observation.target().clone(),
            plan.contract_version(),
            record.clone(),
        )
        .map_err(map_storage_value_error)?;
        let mutation = match (binding.mode(), observation) {
            (BindingMode::Create, EntityObservation::Absent(_)) => EntityMutation::Create(image),
            (BindingMode::Mutate, EntityObservation::Present(record)) => EntityMutation::Replace {
                expected_version: record.entity_version(),
                post_image: image,
            },
            (BindingMode::InitOrMutate, EntityObservation::Absent(_)) => {
                EntityMutation::Create(image)
            }
            (BindingMode::InitOrMutate, EntityObservation::Present(record)) => {
                EntityMutation::Replace {
                    expected_version: record.entity_version(),
                    post_image: image,
                }
            }
            (BindingMode::ObserveOrInitialize, _) => return Err(ExecutionFault::Integrity),
            (BindingMode::Delete, EntityObservation::Present(record)) => {
                let check = plan
                    .delete_checks()
                    .iter()
                    .find(|check| check.binding() == binding.id())
                    .ok_or(ExecutionFault::Integrity)?;
                if !matches!(check.mode(), DeleteCheckModeV1::NoInbound) {
                    return Err(ExecutionFault::Integrity);
                }
                EntityMutation::Delete {
                    expected_version: record.entity_version(),
                    prior_image: image,
                }
            }
            _ => return Err(ExecutionFault::Integrity),
        };
        builder
            .push_mutation(mutation)
            .map_err(map_storage_value_error)?;
    }
    Ok(())
}

fn validate_entity_post_image(
    schema: &SchemaIr,
    declared: &RecordSchema,
    record: &CanonicalRecord,
) -> Result<(), ExecutionFault> {
    for field in declared.fields() {
        let value = record_field(record, field.id()).ok_or(ExecutionFault::Integrity)?;
        validate_value(schema, field.value_type(), value)?;
    }
    Ok(())
}

fn mutation_order_key(target: &EntityTarget) -> Vec<u8> {
    let mut output = Vec::with_capacity(1 + 4 + 4 + target.key().as_bytes().len());
    output.push(0x01);
    output.extend_from_slice(&target.entity_type_id().to_be_bytes());
    output.extend_from_slice(&(target.key().as_bytes().len() as u32).to_be_bytes());
    output.extend_from_slice(target.key().as_bytes());
    output
}

fn embedding_write_intent(
    schema: &SchemaIr,
    plan: &CommandPlan,
    target: &EntityTarget,
    binding: BindingId,
    field: FieldId,
    model_identity: CanonicalValue,
    model_version: CanonicalValue,
) -> Result<EmbeddingWriteIntentV1, ExecutionFault> {
    let binding = plan
        .bindings()
        .get(binding.get() as usize)
        .ok_or(ExecutionFault::Integrity)?;
    if target.entity_type_id() != binding.entity_type() {
        return Err(ExecutionFault::Integrity);
    }
    let production = schema
        .vector_production_spec(binding.entity_type(), field)
        .ok_or(ExecutionFault::Integrity)?;
    let (CanonicalValue::String(model_identity), CanonicalValue::String(model_version)) =
        (model_identity, model_version)
    else {
        return Err(ExecutionFault::Integrity);
    };
    let metadata = EmbeddingMetadata::new(
        model_identity.as_str().to_owned(),
        model_version.as_str().to_owned(),
    )
    .ok_or(ExecutionFault::Integrity)?;
    if &metadata != production.metadata() {
        return Err(ExecutionFault::Integrity);
    }
    Ok(EmbeddingWriteIntentV1::new(target.clone(), field, metadata))
}

fn finish_declared(
    plan: &CommandPlan,
    snapshot: &ReadSnapshot,
    budget: EvaluationBudget,
    outcome: DeclaredOutcome,
    mutations: Vec<EntityMutation>,
    events: Vec<EventIntent>,
    mut embedding_writes: Vec<EmbeddingWriteIntentV1>,
) -> Result<ExecutionResult, ExecutionFault> {
    match plan.execution_class() {
        ExecutionClass::ReadOnly => {
            if !mutations.is_empty() || !events.is_empty() || !embedding_writes.is_empty() {
                return Err(ExecutionFault::Integrity);
            }
            Ok(ExecutionResult::ReadOnly(outcome))
        }
        ExecutionClass::IdempotentMutation => {
            let mut builder =
                EvaluatedCommandBuilder::new(snapshot, budget).map_err(map_storage_value_error)?;
            for mutation in mutations {
                builder
                    .push_mutation(mutation)
                    .map_err(map_storage_value_error)?;
            }
            embedding_writes.sort_unstable_by(|left, right| {
                (left.target(), left.vector_field()).cmp(&(right.target(), right.vector_field()))
            });
            for write in embedding_writes {
                builder
                    .push_embedding_write(write)
                    .map_err(map_storage_value_error)?;
            }
            for event in events {
                builder.push_event(event).map_err(map_storage_value_error)?;
            }
            builder
                .set_outcome(outcome)
                .map_err(map_storage_value_error)?;
            builder
                .finish()
                .map(ExecutionResult::CommitRequired)
                .map_err(map_storage_value_error)
        }
    }
}

struct SuccessfulEvaluation<'records, 'snapshot> {
    outcome: DeclaredOutcome,
    records: &'records [Option<CanonicalRecord>],
    embedding_writes: Vec<EmbeddingWriteIntentV1>,
    builder: Option<EvaluatedCommandBuilder<'snapshot>>,
}

fn finish_success<'snapshot>(
    schema: &SchemaIr,
    plan: &CommandPlan,
    snapshot: &'snapshot ReadSnapshot,
    budget: EvaluationBudget,
    mut success: SuccessfulEvaluation<'_, 'snapshot>,
) -> Result<ExecutionResult, ExecutionFault> {
    match plan.execution_class() {
        ExecutionClass::ReadOnly => Ok(ExecutionResult::ReadOnly(success.outcome)),
        ExecutionClass::IdempotentMutation => {
            let mut builder = match success.builder {
                Some(builder) => builder,
                None => EvaluatedCommandBuilder::new(snapshot, budget)
                    .map_err(map_storage_value_error)?,
            };
            push_mutations(schema, plan, snapshot, success.records, &mut builder)?;
            success.embedding_writes.sort_unstable_by(|left, right| {
                (left.target(), left.vector_field()).cmp(&(right.target(), right.vector_field()))
            });
            for write in success.embedding_writes {
                builder
                    .push_embedding_write(write)
                    .map_err(map_storage_value_error)?;
            }
            builder
                .set_outcome(success.outcome)
                .map_err(map_storage_value_error)?;
            builder
                .finish()
                .map(ExecutionResult::CommitRequired)
                .map_err(map_storage_value_error)
        }
    }
}

fn record_field(record: &CanonicalRecord, field: FieldId) -> Option<&CanonicalValue> {
    record
        .fields()
        .binary_search_by_key(&field, |(field, _)| *field)
        .ok()
        .map(|index| &record.fields()[index].1)
}

fn map_storage_value_error(error: StorageValueError) -> ExecutionFault {
    match error {
        StorageValueError::LimitExceeded => ExecutionFault::ResourceLimit,
        StorageValueError::Empty
        | StorageValueError::NonCanonicalOrder
        | StorageValueError::Duplicate
        | StorageValueError::IdentityMismatch
        | StorageValueError::InvalidShape
        | StorageValueError::SizeOverflow => ExecutionFault::Integrity,
    }
}

fn map_value_error(error: ValueError) -> ExecutionFault {
    match error {
        ValueError::StringTooLong { .. }
        | ValueError::BytesTooLong { .. }
        | ValueError::TooManyListEntries { .. }
        | ValueError::TooManyRecordFields { .. }
        | ValueError::NestingTooDeep { .. } => ExecutionFault::ResourceLimit,
        ValueError::DuplicateRecordField { .. } => ExecutionFault::Integrity,
    }
}

fn map_canonical_codec_error(error: CanonicalCodecError) -> ExecutionFault {
    match error {
        CanonicalCodecError::DocumentTooLarge { .. }
        | CanonicalCodecError::StringTooLarge { .. }
        | CanonicalCodecError::BytesTooLarge { .. }
        | CanonicalCodecError::TooManyEntries { .. }
        | CanonicalCodecError::NestingTooDeep { .. } => ExecutionFault::ResourceLimit,
        CanonicalCodecError::UnsupportedVersion { .. }
        | CanonicalCodecError::UnknownTag { .. }
        | CanonicalCodecError::InvalidBoolean { .. }
        | CanonicalCodecError::InvalidDecimal
        | CanonicalCodecError::InvalidCurrency
        | CanonicalCodecError::InvalidTimestamp
        | CanonicalCodecError::InvalidUtf8
        | CanonicalCodecError::NonCanonicalRecordOrder
        | CanonicalCodecError::ZeroEnumTypeId
        | CanonicalCodecError::ZeroEnumVariantId
        | CanonicalCodecError::ZeroFieldId
        | CanonicalCodecError::UnexpectedEnd
        | CanonicalCodecError::TrailingBytes { .. }
        | CanonicalCodecError::VectorDimensionOutOfRange { .. }
        | CanonicalCodecError::NonCanonicalVectorComponent { .. } => ExecutionFault::Integrity,
    }
}

fn map_prepared_evaluation_error(_error: EvaluationError) -> ExecutionFault {
    // Service preparation has already evaluated every locality/key expression
    // before admission. Any failure while repeating that derivation means the
    // admitted plan/input pair is inconsistent, not that business execution
    // discovered a dependency-terminalizable arithmetic fault.
    ExecutionFault::Integrity
}

struct InputValues<'a> {
    input: &'a CanonicalRecord,
}

impl ExpressionValueSource for InputValues<'_> {
    fn input_field(&self, field: FieldId) -> Option<CanonicalValue> {
        self.input_field_ref(field).cloned()
    }

    fn input_field_ref(&self, field: FieldId) -> Option<&CanonicalValue> {
        record_field(self.input, field)
    }

    fn values_prevalidated(&self) -> bool {
        true
    }
}

struct RuntimeValues<'a> {
    schema: &'a SchemaIr,
    plan: &'a CommandPlan,
    input: &'a CanonicalRecord,
    records: &'a [Option<CanonicalRecord>],
    roots: &'a [Option<CanonicalRecord>],
    tx_time: LogicalTime,
    service_values: &'a CanonicalRecord,
}

struct CollectionRuntimeValues<'a> {
    base: RuntimeValues<'a>,
    element: &'a CanonicalValue,
}

impl<'a> CollectionRuntimeValues<'a> {
    fn new(
        schema: &'a SchemaIr,
        plan: &'a CommandPlan,
        input: &'a CanonicalRecord,
        records: &'a [Option<CanonicalRecord>],
        roots: &'a [Option<CanonicalRecord>],
        context: &'a TransactionContext,
        element: &'a CanonicalValue,
    ) -> Self {
        Self {
            base: RuntimeValues {
                schema,
                plan,
                input,
                records,
                roots,
                tx_time: context.tx_time(),
                service_values: context.service_values(),
            },
            element,
        }
    }
}

impl ExpressionValueSource for CollectionRuntimeValues<'_> {
    fn input_field(&self, field: FieldId) -> Option<CanonicalValue> {
        self.base.input_field(field)
    }

    fn input_field_ref(&self, field: FieldId) -> Option<&CanonicalValue> {
        self.base.input_field_ref(field)
    }

    fn service_value(&self, field: FieldId) -> Option<CanonicalValue> {
        self.base.service_value(field)
    }

    fn service_value_ref(&self, field: FieldId) -> Option<&CanonicalValue> {
        self.base.service_value_ref(field)
    }

    fn collection_element(&self) -> Option<CanonicalValue> {
        Some(self.element.clone())
    }

    fn collection_element_ref(&self) -> Option<&CanonicalValue> {
        Some(self.element)
    }

    fn collection_element_field(&self, field: FieldId) -> Option<CanonicalValue> {
        self.collection_element_field_ref(field).cloned()
    }

    fn collection_element_field_ref(&self, field: FieldId) -> Option<&CanonicalValue> {
        let CanonicalValue::Record(record) = self.element else {
            return None;
        };
        record_field(record, field)
    }

    fn complete_binding(&self, binding: BindingId) -> Option<CanonicalValue> {
        self.base.complete_binding(binding)
    }

    fn bound_field(&self, binding: BindingId, field: FieldId) -> Option<CanonicalValue> {
        self.base.bound_field(binding, field)
    }

    fn bound_field_ref(&self, binding: BindingId, field: FieldId) -> Option<&CanonicalValue> {
        self.base.bound_field_ref(binding, field)
    }

    fn root_validation_field(
        &self,
        read: RootValidationReadId,
        field: FieldId,
    ) -> Option<CanonicalValue> {
        self.base.root_validation_field(read, field)
    }

    fn root_validation_field_ref(
        &self,
        read: RootValidationReadId,
        field: FieldId,
    ) -> Option<&CanonicalValue> {
        self.base.root_validation_field_ref(read, field)
    }

    fn transaction_time(&self) -> Option<LogicalTime> {
        self.base.transaction_time()
    }

    fn values_prevalidated(&self) -> bool {
        true
    }
}

impl ExpressionValueSource for RuntimeValues<'_> {
    fn input_field(&self, field: FieldId) -> Option<CanonicalValue> {
        self.input_field_ref(field).cloned()
    }

    fn input_field_ref(&self, field: FieldId) -> Option<&CanonicalValue> {
        record_field(self.input, field)
    }

    fn service_value(&self, field: FieldId) -> Option<CanonicalValue> {
        self.service_value_ref(field).cloned()
    }

    fn service_value_ref(&self, field: FieldId) -> Option<&CanonicalValue> {
        let value = self
            .plan
            .service_values()
            .binary_search_by_key(&field, |value| value.field().id())
            .ok()
            .map(|index| &self.plan.service_values()[index])?;
        let sealed = record_field(self.service_values, field)?;
        match (value.kind(), sealed) {
            (
                riffdb_contract_ir::ServiceValueKind::TransactionTime,
                CanonicalValue::Timestamp(_),
            )
            | (riffdb_contract_ir::ServiceValueKind::UuidV7, CanonicalValue::Uuid(_)) => {
                Some(sealed)
            }
            _ => None,
        }
    }

    fn complete_binding(&self, binding: BindingId) -> Option<CanonicalValue> {
        let record = self
            .records
            .get(binding.get() as usize)
            .and_then(Option::as_ref)?;
        let binding = self
            .plan
            .bindings()
            .get(binding.get() as usize)
            .filter(|candidate| candidate.id() == binding)?;
        let declared = self.schema.entity(binding.entity_type())?.record();
        project_declared_record(declared, record).map(CanonicalValue::Record)
    }

    fn bound_field(&self, binding: BindingId, field: FieldId) -> Option<CanonicalValue> {
        self.bound_field_ref(binding, field).cloned()
    }

    fn bound_field_ref(&self, binding: BindingId, field: FieldId) -> Option<&CanonicalValue> {
        self.records
            .get(binding.get() as usize)
            .and_then(Option::as_ref)
            .and_then(|record| record_field(record, field))
    }

    fn root_validation_field(
        &self,
        read: RootValidationReadId,
        field: FieldId,
    ) -> Option<CanonicalValue> {
        self.root_validation_field_ref(read, field).cloned()
    }

    fn root_validation_field_ref(
        &self,
        read: RootValidationReadId,
        field: FieldId,
    ) -> Option<&CanonicalValue> {
        self.roots
            .get(read.get() as usize)
            .and_then(Option::as_ref)
            .and_then(|record| record_field(record, field))
    }

    fn transaction_time(&self) -> Option<LogicalTime> {
        Some(self.tx_time)
    }

    fn values_prevalidated(&self) -> bool {
        true
    }
}

fn project_declared_record(
    declared: &RecordSchema,
    complete: &CanonicalRecord,
) -> Option<CanonicalRecord> {
    let fields = declared
        .fields()
        .iter()
        .map(|field| {
            record_field(complete, field.id())
                .cloned()
                .map(|value| (field.id(), value))
        })
        .collect::<Option<Vec<_>>>()?;
    CanonicalRecord::new(fields).ok()
}

impl From<EvaluationError> for ExecutionFault {
    fn from(error: EvaluationError) -> Self {
        match error {
            EvaluationError::Arithmetic => Self::Arithmetic,
            EvaluationError::InvalidInput | EvaluationError::Integrity => Self::Integrity,
        }
    }
}
