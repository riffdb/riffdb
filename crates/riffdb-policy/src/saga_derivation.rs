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

#[cfg(test)]
pub(crate) mod tests {
    use std::num::NonZeroU64;

    use riffdb_contract_ir::ContractBundle;
    use riffdb_types::{
        ActorId, ActorKind, Audience, CanonicalRecord, CanonicalString, CanonicalValue,
        CapabilityId, CommittedSagaStepRecordV1, DatabaseId, Environment, IdempotencyKey,
        PendingStepInvocationV1, SagaFencingToken, SagaId, SagaLifecycleStatusV1,
        SagaRetainedAuthorityV1, SagaRevision, SagaRowFormatV1, SagaStepDirectionV1,
        SagaStepEffectDispositionV1, StepAuthorityPinV1, StoredSagaInstanceV2, TenantScope,
        Timestamp, encode_canonical_record, format_saga_delegated_actor_id,
    };

    use super::{SagaStepDerivationError, declared_compensation, derive_saga_step_invocation};

    const CONTRACT: &str = r#"
contract PolicySagaProbe version 1 {
    entity Account {
        key (org_id: uuid, account_id: uuid)
        field balance: i64
    }

    aggregate Accounts {
        root Account
        partition_by org_id
        conflict_key (org_id, account_id)
    }

    command Credit {
        input req_key: string<128>
        input org_id: uuid
        input account_id: uuid
        input delta: i64
        idempotency_key req_key
        mutate Account(org_id, account_id) as account else Missing {}
        set account.balance = account.balance + delta
        return Credited { balance: account.balance }
    }

    role Orchestrator {
        commands (
            Credit
        )
    }

    saga Probe {
        partition_by org_a
        input request_id: string<128>
        input saga_id: uuid
        input org_a: uuid
        input account_a: uuid
        input req_a: string<128>
        input delta_a: i64
        input account_c: uuid
        input req_c: string<128>
        idempotency_key request_id
        execution_role Orchestrator

        step credit_a {
            command Credit(req_a, org_a, account_a, delta_a)
            compensate Credit(req_c, org_a, account_c, delta_a)
            on Credited (effectful) => complete Done { balance: credit_a.balance }
            on Missing (no_effect) => abort MissingA {}
        }
    }
}
"#;

    fn uuid(seed: u8) -> [u8; 16] {
        let mut bytes = [seed; 16];
        bytes[6] = 0x70 | (seed & 0x0f);
        bytes[8] = 0x80 | (seed & 0x3f);
        bytes
    }

    pub(crate) fn bundle() -> ContractBundle {
        riffdb_contract_compiler::compile_contract_source(CONTRACT).expect("probe contract")
    }

    /// The probe contract with `from` replaced by `to`: a bundle whose hash,
    /// version or lineage differs from the one the saga pinned.
    pub(crate) fn variant_bundle(from: &str, to: &str) -> ContractBundle {
        assert!(CONTRACT.contains(from));
        riffdb_contract_compiler::compile_contract_source(&CONTRACT.replacen(from, to, 1))
            .expect("variant probe contract")
    }

    /// The saga's start input, `delta_a` given.
    fn input(bundle: &ContractBundle, delta_a: i64) -> CanonicalRecord {
        let plan = bundle.saga("Probe").expect("saga plan");
        let mut fields = plan
            .inputs()
            .iter()
            .map(|field| {
                let value = match field.name() {
                    "request_id" => CanonicalValue::String(CanonicalString::new("probe").unwrap()),
                    "saga_id" => CanonicalValue::Uuid(uuid(0x41)),
                    "org_a" => CanonicalValue::Uuid(uuid(0x42)),
                    "account_a" => CanonicalValue::Uuid(uuid(0x43)),
                    "account_c" => CanonicalValue::Uuid(uuid(0x44)),
                    "req_a" => CanonicalValue::String(CanonicalString::new("probe-a").unwrap()),
                    "req_c" => CanonicalValue::String(CanonicalString::new("probe-c").unwrap()),
                    "delta_a" => CanonicalValue::I64(delta_a),
                    other => panic!("unexpected saga input {other}"),
                };
                (field.id(), value)
            })
            .collect::<Vec<_>>();
        fields.sort_by_key(|(id, _)| *id);
        CanonicalRecord::new(fields).expect("input record")
    }

    /// The committed forward entry of step 1, pinned on a V2 row.
    fn forward_entry(bundle: &ContractBundle) -> CommittedSagaStepRecordV1 {
        let command = bundle
            .commands()
            .iter()
            .find(|command| command.name() == "Credit")
            .expect("command");
        let outcome = command
            .outcomes()
            .iter()
            .find(|outcome| outcome.name() == "Credited")
            .expect("outcome");
        let payload = CanonicalRecord::new(vec![(
            outcome.payload().fields()[0].id(),
            CanonicalValue::I64(107),
        )])
        .expect("payload");
        CommittedSagaStepRecordV1::new(
            0,
            SagaStepDirectionV1::Forward,
            outcome.id(),
            SagaStepEffectDispositionV1::Effectful,
            encode_canonical_record(&payload).expect("payload bytes"),
        )
        .expect("ledger entry")
        .with_authority_pin(StepAuthorityPinV1::Pinned {
            capability_id: CapabilityId::from_bytes(uuid(0x21)).unwrap(),
            capability_revision: NonZeroU64::MIN,
        })
    }

    /// A V2 saga of `bundle` compensating step 1 with no pending invocation.
    fn compensating(bundle: &ContractBundle, delta_a: i64) -> StoredSagaInstanceV2 {
        let plan = bundle.saga("Probe").expect("saga plan");
        let now = Timestamp::new(1_700_000_000, 0).unwrap();
        let delegated =
            format_saga_delegated_actor_id(bundle.lineage(), "Probe", "Orchestrator").unwrap();
        let row = StoredSagaInstanceV2::new(
            SagaId::from_bytes(uuid(0x41)).unwrap(),
            DatabaseId::from_bytes(uuid(1)).unwrap(),
            Environment::new("prod").unwrap(),
            TenantScope::Global,
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
            plan.plan_hash(),
            "Probe",
            "Orchestrator",
            delegated,
            7,
            IdempotencyKey::new("probe").unwrap(),
            SagaRetainedAuthorityV1::new(
                CapabilityId::from_bytes(uuid(0x21)).unwrap(),
                NonZeroU64::MIN,
                ActorId::new("owner").unwrap(),
                ActorKind::Service,
                Audience::new("riffdb:PolicySagaProbe").unwrap(),
                TenantScope::Global,
                now,
            ),
            SagaRevision::first(),
            SagaFencingToken::first(),
            SagaLifecycleStatusV1::RunningForward,
            0,
            false,
            0,
            now,
            None,
            encode_canonical_record(&input(bundle, delta_a)).unwrap(),
            None,
            Vec::new(),
            None,
            None,
            now,
            now,
        )
        .expect("saga row");
        let mut parts = row.to_parts();
        parts.row_format = SagaRowFormatV1::V2;
        parts.lifecycle_status = SagaLifecycleStatusV1::Compensating;
        parts.cancel_requested = true;
        parts.step_ledger = vec![forward_entry(bundle)];
        parts.build().expect("compensating V2 row")
    }

    /// The compensation `bundle` declares for step 1 of `saga`.
    fn derived(bundle: &ContractBundle, saga: &StoredSagaInstanceV2) -> PendingStepInvocationV1 {
        let plan = bundle.saga("Probe").unwrap();
        derive_saga_step_invocation(
            bundle,
            plan,
            saga,
            &super::decode_saga_input_record(saga).unwrap(),
            saga.step_ledger(),
            0,
            SagaStepDirectionV1::Compensate,
            plan.step(0).unwrap().compensation().unwrap(),
        )
        .expect("declared compensation")
    }

    fn with_pending(
        saga: &StoredSagaInstanceV2,
        pending: PendingStepInvocationV1,
    ) -> StoredSagaInstanceV2 {
        let mut parts = saga.to_parts();
        parts.pending_invocation = Some(pending);
        parts.build().expect("row with pending invocation")
    }

    /// A V2 saga whose pending compensation is exactly the declared one.
    pub(crate) fn declared_saga(bundle: &ContractBundle) -> StoredSagaInstanceV2 {
        let saga = compensating(bundle, 7);
        with_pending(&saga, derived(bundle, &saga))
    }

    /// A saga pinned to `pinned` whose pending compensation is the one
    /// `deriving` declares for it: only the pinned identities tell them apart.
    pub(crate) fn saga_declared_by(
        pinned: &ContractBundle,
        deriving: &ContractBundle,
    ) -> StoredSagaInstanceV2 {
        let saga = compensating(pinned, 7);
        with_pending(&saga, derived(deriving, &saga))
    }

    /// The same saga with a pending compensation derived from a different
    /// start input: the plan's compensation, but not with this saga's input.
    pub(crate) fn mismatched_input_saga(bundle: &ContractBundle) -> StoredSagaInstanceV2 {
        let other = compensating(bundle, 8);
        with_pending(&compensating(bundle, 7), derived(bundle, &other))
    }

    /// The same saga with its step's forward invocation carried as the
    /// pending one: an invocation the plan never declares as compensation.
    pub(crate) fn forward_pending_saga(bundle: &ContractBundle) -> StoredSagaInstanceV2 {
        let saga = compensating(bundle, 7);
        let plan = bundle.saga("Probe").unwrap();
        let forward = derive_saga_step_invocation(
            bundle,
            plan,
            &saga,
            &super::decode_saga_input_record(&saga).unwrap(),
            saga.step_ledger(),
            0,
            SagaStepDirectionV1::Forward,
            plan.step(0).unwrap().forward_command(),
        )
        .expect("forward invocation");
        with_pending(&saga, forward)
    }

    /// The compensating saga with no pending invocation.
    pub(crate) fn no_pending_saga(bundle: &ContractBundle) -> StoredSagaInstanceV2 {
        compensating(bundle, 7)
    }

    /// `saga` with one of its pinned contract identities replaced.
    pub(crate) fn with_identity(
        saga: &StoredSagaInstanceV2,
        edit: impl FnOnce(&mut riffdb_types::StoredSagaInstancePartsV2),
    ) -> StoredSagaInstanceV2 {
        let mut parts = saga.to_parts();
        edit(&mut parts);
        parts.build().expect("edited row")
    }

    // req: SGC-004
    #[test]
    fn the_compensation_input_is_derived_from_the_start_input_and_ledger() {
        let bundle = bundle();
        let saga = compensating(&bundle, 7);
        let compensation = derived(&bundle, &saga);
        assert_eq!(compensation.step_index(), 0);
        assert_eq!(compensation.direction(), SagaStepDirectionV1::Compensate);
        assert_eq!(compensation.contract_bundle_hash(), bundle.bundle_hash());
        // `Credit(req_c, org_a, account_c, delta_a)`, its idempotency field
        // replaced by the derived step key.
        let command = &bundle.commands()[0];
        let decoded = riffdb_types::decode_canonical_value(compensation.input_bytes()).unwrap();
        let CanonicalValue::Record(record) = decoded else {
            panic!("record input");
        };
        let field = |name: &str| {
            let id = command
                .input()
                .record()
                .fields()
                .iter()
                .find(|f| f.name() == name)
                .unwrap()
                .id();
            record
                .fields()
                .iter()
                .find(|(f, _)| *f == id)
                .unwrap()
                .1
                .clone()
        };
        assert_eq!(field("account_id"), CanonicalValue::Uuid(uuid(0x44)));
        assert_eq!(field("org_id"), CanonicalValue::Uuid(uuid(0x42)));
        assert_eq!(field("delta"), CanonicalValue::I64(7));
        assert_ne!(
            field("req_key"),
            CanonicalValue::String(CanonicalString::new("probe-c").unwrap()),
            "the step's own idempotency key replaces the caller's"
        );
        // A different start input derives a different invocation, so a
        // pending one cannot be carried from another input.
        assert_ne!(compensation, derived(&bundle, &compensating(&bundle, 8)));
        assert_eq!(compensation, derived(&bundle, &compensating(&bundle, 7)));
    }

    // req: SGC-004
    #[test]
    fn declared_compensation_is_derived_only_for_a_pending_compensation() {
        let bundle = bundle();
        let saga = compensating(&bundle, 7);
        assert_eq!(declared_compensation(&bundle, &saga), Ok(None));
        let declared = declared_saga(&bundle);
        assert_eq!(
            declared_compensation(&bundle, &declared),
            Ok(Some(derived(&bundle, &saga)))
        );
        // A saga the bundle does not plan has no declaration.
        let unplanned = with_identity(&declared, |parts| parts.saga_name = "Other".to_owned());
        assert_eq!(
            declared_compensation(&bundle, &unplanned),
            Err(SagaStepDerivationError)
        );
    }
}
