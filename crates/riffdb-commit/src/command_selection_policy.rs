//! Current selected-row policy evidence for deterministic no-mutation failures.
use riffdb_catalog::ResolvedExecutablePlan;
use riffdb_contract_ir::RowPolicyOperationV1;
use riffdb_policy::{
    AuthorizedCommandRowPolicyContextV1, CommandRowPolicyContextErrorV1, RowPolicyVerdictV1,
};
use riffdb_storage_api::{
    EntityObservation, ExecutionFailureAwaitingDecision, StorageError, StorageErrorKind,
    TransactionCurrentPolicyLookupV1, TransactionCurrentPolicyRequestV1, TransactionCurrentState,
};

use crate::command_observation_policy::ObservationRecheck;

pub(super) fn check_fault<A: ExecutionFailureAwaitingDecision>(
    resolved: &ResolvedExecutablePlan,
    context: Option<&AuthorizedCommandRowPolicyContextV1>,
    awaiting: &A,
    current: &TransactionCurrentState,
) -> Result<ObservationRecheck, StorageError> {
    let Some((binding, _)) = resolved.plan().indexed_selection() else {
        return Ok(ObservationRecheck::Unchanged);
    };
    let Some(row) = current
        .bindings()
        .iter()
        .find(|row| row.target().entity_type_id() == binding.entity_type())
    else {
        return Ok(ObservationRecheck::Unchanged);
    };
    if !super::command_validation::entity_is_policy_protected(resolved, binding.entity_type()) {
        return Ok(ObservationRecheck::Unchanged);
    }
    let Some(context) = context else {
        return Ok(ObservationRecheck::Denied);
    };
    let EntityObservation::Present(row) = row else {
        return Ok(ObservationRecheck::Changed);
    };
    let operation = RowPolicyOperationV1::Update;
    let lookups = match context.relationship_lookups(
        binding.entity_type(),
        operation,
        Some(row.fields()),
        Some(row.fields()),
    ) {
        Ok(lookups) => lookups,
        // A plan defect is an integrity failure, never a hidden row.
        Err(CommandRowPolicyContextErrorV1::InvalidRelationshipPlan) => {
            return Err(StorageError::new(
                StorageErrorKind::InvariantViolation,
                None,
            ));
        }
        Err(
            CommandRowPolicyContextErrorV1::MissingOperationBinding
            | CommandRowPolicyContextErrorV1::StaleOrInconsistentAuthority,
        ) => return Ok(ObservationRecheck::Denied),
    };
    let lookups = lookups
        .iter()
        .map(|lookup| {
            TransactionCurrentPolicyLookupV1::new(
                lookup.target_entity(),
                lookup.index_id(),
                lookup.partition().clone(),
                lookup.index_prefix().to_vec(),
            )
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| StorageError::new(StorageErrorKind::InvariantViolation, None))?;
    let request = TransactionCurrentPolicyRequestV1::new(
        context
            .internal_authority()
            .internal_principal()
            .capability_id(),
        lookups,
    )
    .map_err(|_| StorageError::new(StorageErrorKind::InvariantViolation, None))?;
    let evidence = awaiting.read_transaction_current_policy(&request)?;
    if !evidence.capability().is_some_and(|capability| {
        super::command_validation::capability_matches_policy_context(context, capability)
    }) {
        return Ok(ObservationRecheck::Denied);
    }
    match context.allows_transition(
        binding.entity_type(),
        operation,
        Some(row.fields()),
        Some(row.fields()),
        evidence.relationship_exists(),
    ) {
        RowPolicyVerdictV1::Allow => Ok(ObservationRecheck::Unchanged),
        RowPolicyVerdictV1::Deny => Ok(ObservationRecheck::Changed),
        // Evidence that does not answer the plan's probes is a defect, never
        // a hidden row.
        RowPolicyVerdictV1::Integrity => Err(StorageError::new(
            StorageErrorKind::InvariantViolation,
            None,
        )),
    }
}
