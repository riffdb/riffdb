//! The one derivation of a saga step's command invocation from the saga's
//! compiled plan, start input and ledger.
//!
//! The executor uses it to prepare every step, and the compensation
//! authorizer uses it to derive the compensation the pinned plan declares
//! (`ADR-0381` decision 3). Neither ever reads the invocation it checks.

use std::collections::BTreeMap;

use riffdb_contract_ir::{
    BindingId, ContractBundle, ExprId, SagaCommandCallPlanV1, SagaPlanV1, ValueTypeTag,
    saga_step_outcome_field_id,
};
use riffdb_invariant::{ExpressionValueSource, evaluate_expression};
use riffdb_types::{
    CanonicalRecord, CanonicalString, CanonicalValue, CommittedSagaStepRecordV1, FieldId,
    PendingStepInvocationV1, SagaStepDirectionV1, StoredSagaInstanceV2, decode_canonical_value,
    derive_saga_step_idempotency_key, derive_saga_step_idempotency_uuid,
    encode_canonical_command_input,
};

/// The compiled plan, start input or ledger does not yield a step
/// invocation. Its cause is never exposed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SagaStepDerivationError;

/// Decodes a saga's canonical start input record.
pub fn decode_saga_input_record(
    saga: &StoredSagaInstanceV2,
) -> Result<CanonicalRecord, SagaStepDerivationError> {
    match decode_canonical_value(saga.saga_input_bytes()) {
        Ok(CanonicalValue::Record(record)) => Ok(record),
        _ => Err(SagaStepDerivationError),
    }
}

/// Derives the invocation of `call_plan` for one step of `saga` from the
/// saga's compiled plan, its start input and `step_ledger`.
#[allow(clippy::too_many_arguments)]
pub fn derive_saga_step_invocation(
    bundle: &ContractBundle,
    saga_plan: &SagaPlanV1,
    saga: &StoredSagaInstanceV2,
    saga_input_record: &CanonicalRecord,
    step_ledger: &[CommittedSagaStepRecordV1],
    step_index: u16,
    direction: SagaStepDirectionV1,
    call_plan: &SagaCommandCallPlanV1,
) -> Result<PendingStepInvocationV1, SagaStepDerivationError> {
    let command_plan = bundle
        .commands()
        .iter()
        .find(|command| command.command_id() == call_plan.command_id())
        .ok_or(SagaStepDerivationError)?;
    let idempotency_field = command_plan
        .idempotency_input()
        .ok_or(SagaStepDerivationError)?;
    let step_idempotency_key =
        derive_saga_step_idempotency_key(saga.saga_id(), step_index, direction)
            .map_err(|_| SagaStepDerivationError)?;
    let step_idempotency_uuid =
        derive_saga_step_idempotency_uuid(saga.saga_id(), step_index, direction);

    let mut fields = BTreeMap::new();
    for argument in call_plan.arguments() {
        let value = evaluate_saga_expression(
            bundle,
            saga_plan,
            saga_input_record,
            step_ledger,
            argument.expression(),
        )?;
        fields.insert(argument.field_id(), value);
    }
    let declared_idempotency = command_plan
        .input()
        .record()
        .field(idempotency_field)
        .ok_or(SagaStepDerivationError)?;
    let idempotency_value = if declared_idempotency.value_type().tag() == ValueTypeTag::Uuid {
        CanonicalValue::Uuid(step_idempotency_uuid)
    } else {
        CanonicalValue::String(
            CanonicalString::new(step_idempotency_key.expose_secret())
                .map_err(|_| SagaStepDerivationError)?,
        )
    };
    fields.insert(idempotency_field, idempotency_value);

    let mut ordered = Vec::with_capacity(command_plan.input().record().fields().len());
    for declared in command_plan.input().record().fields() {
        if let Some(value) = fields.remove(&declared.id()) {
            ordered.push((declared.id(), value));
        } else if declared.value_type().is_optional() {
            ordered.push((declared.id(), CanonicalValue::Null));
        } else {
            return Err(SagaStepDerivationError);
        }
    }
    let record = CanonicalRecord::new(ordered).map_err(|_| SagaStepDerivationError)?;
    let input_bytes =
        encode_canonical_command_input(&record).map_err(|_| SagaStepDerivationError)?;
    PendingStepInvocationV1::new(
        step_index,
        direction,
        call_plan.command_id(),
        saga.contract_lineage().clone(),
        saga.contract_version(),
        saga.contract_bundle_hash(),
        command_plan.plan_hash(),
        input_bytes,
        saga.tenant_scope().clone(),
        saga.delegated_actor_id().clone(),
        step_idempotency_key,
    )
    .map_err(|_| SagaStepDerivationError)
}

/// Evaluates one saga plan expression over the start input and the outcomes
/// of committed forward steps in `step_ledger`.
pub fn evaluate_saga_expression(
    bundle: &ContractBundle,
    saga_plan: &SagaPlanV1,
    saga_input_record: &CanonicalRecord,
    step_ledger: &[CommittedSagaStepRecordV1],
    expression: ExprId,
) -> Result<CanonicalValue, SagaStepDerivationError> {
    struct Source<'a> {
        bundle: &'a ContractBundle,
        saga_plan: &'a SagaPlanV1,
        saga_input_record: &'a CanonicalRecord,
        step_ledger: &'a [CommittedSagaStepRecordV1],
    }

    impl ExpressionValueSource for Source<'_> {
        fn input_field(&self, field: FieldId) -> Option<CanonicalValue> {
            record_field(self.saga_input_record, field)
        }

        fn bound_field(&self, binding: BindingId, field: FieldId) -> Option<CanonicalValue> {
            let step_index = u16::try_from(binding.get().checked_sub(1)?).ok()?;
            let step_plan = self.saga_plan.step(step_index)?;
            let entry = self.step_ledger.iter().rev().find(|record| {
                record.step_index() == step_index
                    && record.direction() == SagaStepDirectionV1::Forward
            })?;
            let command_plan =
                self.bundle.commands().iter().find(|command| {
                    command.command_id() == step_plan.forward_command().command_id()
                })?;
            let outcome_schema = command_plan
                .outcomes()
                .iter()
                .find(|outcome| outcome.id() == entry.outcome_id())?;
            let CanonicalValue::Record(outcome_record) =
                decode_canonical_value(entry.outcome_payload_bytes()).ok()?
            else {
                return None;
            };
            for field_schema in outcome_schema.payload().fields() {
                if saga_step_outcome_field_id(command_plan, field_schema.name()) == Some(field) {
                    return record_field(&outcome_record, field_schema.id());
                }
            }
            None
        }
    }

    evaluate_expression(
        saga_plan.expressions(),
        expression,
        &Source {
            bundle,
            saga_plan,
            saga_input_record,
            step_ledger,
        },
    )
    .map_err(|_| SagaStepDerivationError)
}

fn record_field(record: &CanonicalRecord, field_id: FieldId) -> Option<CanonicalValue> {
    record
        .fields()
        .binary_search_by_key(&field_id, |(candidate, _)| *candidate)
        .ok()
        .map(|index| record.fields()[index].1.clone())
}

/// The compensation the pinned plan of `saga` declares for the step its
/// pending invocation undoes, with its input derived from the start input
/// and ledger (`ADR-0381` decision 3). `None` when the saga has no pending
/// compensation or the plan declares none for that step.
pub(crate) fn declared_compensation(
    bundle: &ContractBundle,
    saga: &StoredSagaInstanceV2,
) -> Result<Option<PendingStepInvocationV1>, SagaStepDerivationError> {
    let Some(pending) = saga.pending_invocation() else {
        return Ok(None);
    };
    if pending.direction() != SagaStepDirectionV1::Compensate {
        return Ok(None);
    }
    let saga_plan = bundle
        .saga(saga.saga_name())
        .ok_or(SagaStepDerivationError)?;
    let Some(compensation) = saga_plan
        .step(pending.step_index())
        .and_then(|step| step.compensation())
    else {
        return Ok(None);
    };
    let input = decode_saga_input_record(saga)?;
    derive_saga_step_invocation(
        bundle,
        saga_plan,
        saga,
        &input,
        saga.step_ledger(),
        pending.step_index(),
        SagaStepDirectionV1::Compensate,
        compensation,
    )
    .map(Some)
}
