//! Resolves event release in the command writer's ordered predecessor view.

use riffdb_policy::{EventPolicyCandidateV1, PolicyScopedView, RowDecisionErrorV1};
use riffdb_storage_api::{
    CapabilityLifecycleV1, CommandCandidateAwaitingValidation, StorageError,
    StoredCommandCausationV1, StoredDurableEventV1, TransactionCurrentPolicyLookupV1,
    TransactionCurrentPolicyRequestV1,
};
use riffdb_types::EVENT_HIDDEN_WORK_CEILING;

use crate::command_preparation::ProtectedCausePolicy;

pub(super) enum CauseResolutionError {
    Storage(StorageError),
    HiddenWorkCeiling,
    ContractMismatch(riffdb_types::ContractVersion),
    Integrity,
}

impl From<StorageError> for CauseResolutionError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

/// The lease already admitted execution. Only its public causal position is
/// decided here; denial suppresses the position, not the durable identity.
pub(super) fn resolve(
    candidate: &impl CommandCandidateAwaitingValidation,
    cause: StoredCommandCausationV1,
    context: &ProtectedCausePolicy,
    partition: riffdb_types::PartitionKeyHash,
) -> Result<StoredCommandCausationV1, CauseResolutionError> {
    use CauseResolutionError::{HiddenWorkCeiling, Integrity};
    let cause = cause.durable_identity();
    let trigger = cause.causing_event_id();
    if partition != context.partition {
        return Err(Integrity);
    }
    if let Some(active_version) =
        candidate.read_transaction_cause_catalog_mismatch(&context.trigger_bundle)?
    {
        return Err(CauseResolutionError::ContractMismatch(active_version));
    }
    let (capability_id, revision) = context
        .policy
        .internal_capability_identity()
        .ok_or(Integrity)?;
    let grant = context
        .policy
        .internal_row_policy_grant()
        .ok_or(Integrity)?;
    let request =
        TransactionCurrentPolicyRequestV1::new(capability_id, Vec::new()).map_err(|_| Integrity)?;
    let current = candidate.read_transaction_current_policy(&request)?;
    if !current.capability().is_some_and(|capability| {
        capability.revision() == revision
            && matches!(capability.lifecycle(), CapabilityLifecycleV1::Active)
            && capability.issued_at() <= context.observed_at
            && context.observed_at < capability.expires_at()
            && capability.grant().internal_row_policy() == Some(grant)
    }) {
        return Ok(cause);
    }
    let Some(commit) = candidate.read_transaction_cause_commit(partition, trigger)? else {
        return Ok(cause);
    };
    let mut rank = 0;
    let mut hidden = 0;
    for event in commit.events() {
        let admitted = admits(candidate, &context.policy, event)?;
        if !admitted {
            hidden += 1;
            if hidden >= EVENT_HIDDEN_WORK_CEILING {
                return Err(HiddenWorkCeiling);
            }
        }
        if event.event_id() == trigger {
            return if admitted {
                cause.with_released_event_rank(rank).map_err(|_| Integrity)
            } else {
                Ok(cause)
            };
        }
        rank += u32::from(admitted);
    }
    Err(Integrity)
}

fn admits(
    candidate: &impl CommandCandidateAwaitingValidation,
    policy: &PolicyScopedView,
    event: &StoredDurableEventV1,
) -> Result<bool, CauseResolutionError> {
    use CauseResolutionError::Integrity;
    let Some(anchor) = event.policy_anchor() else {
        return Ok(false);
    };
    let entity_type = anchor.source().entity_type_id();
    if !policy.protects(entity_type) {
        return Ok(false);
    }
    let Some(record) = candidate.read_transaction_cause_anchor(anchor.source())? else {
        return Ok(false);
    };
    let null_fill = policy.null_fill_for_writer(
        entity_type,
        record.written_by_contract(),
        record.schema_binding().bundle_hash(),
    );
    let row = record
        .project_fields_with_null_fill(&policy.event_anchor_field_ids(entity_type), null_fill)
        .map_err(|_| Integrity)?;
    let event = EventPolicyCandidateV1::new(
        event.event_id(),
        anchor.source().key().clone(),
        anchor.read_policy().clone(),
    );
    let decision = match policy.decide_event_release(&event, &row, |lookup| {
        let lookup = TransactionCurrentPolicyLookupV1::new(
            lookup.target_entity(),
            lookup.index_id(),
            lookup.partition().clone(),
            lookup.index_prefix().to_vec(),
        )
        .map_err(|_| Integrity)?;
        Ok(candidate.read_transaction_cause_relationship(&lookup)?)
    }) {
        Ok(decision) => decision,
        Err(RowDecisionErrorV1::PlanDefect) => return Err(Integrity),
        Err(RowDecisionErrorV1::EvidenceLookup(error)) => return Err(error),
    };
    if decision.is_integrity_fault() {
        return Err(Integrity);
    }
    Ok(decision.is_allowed())
}
