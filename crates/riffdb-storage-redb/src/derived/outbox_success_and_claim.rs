//! One success group and the next page's claim group as one write
//! (`ADR-0418` Amendment 2): a journal frame under Standard, an Immediate
//! transaction under Hardened.
//!
//! The successes are evaluated first, then the claims against the view
//! including the successes that apply, each group with its own checks and
//! typed result. The write carries whatever applies: a refused or wholly
//! changed claim group leaves the success group alone, and nothing applying
//! leaves no write.

use std::collections::BTreeMap;

use super::*;
use riffdb_storage_api::{
    OutboxClaimGroupCompletionV1, OutboxClaimGroupResultV1, OutboxClaimGroupV1,
    OutboxSucceedGroupCompletionV1, OutboxSucceedGroupResultV1, OutboxSucceedGroupV1,
};

pub(super) fn complete_and_claim<'a>(
    ports: &'a RedbOperationalPorts,
    page: Option<&'a SegmentMemo>,
    successes: &OutboxSucceedGroupV1,
    claims: &OutboxClaimGroupV1,
) -> Result<(OutboxSucceedGroupResultV1, OutboxClaimGroupResultV1), StorageError> {
    // Recheck both semantic boundaries and all encodings before admission.
    OutboxSucceedGroupV1::new(successes.transitions().to_vec()).map_err(request_value_error)?;
    OutboxClaimGroupV1::new(claims.claims().to_vec()).map_err(request_value_error)?;
    for transition in successes.transitions() {
        encode_outbox_status_v1(transition.updated())?;
    }
    for claim in claims.claims() {
        encode_outbox_status_v1(claim.updated())?;
    }
    let mut write = outbox_write::OutboxWrite::begin(ports, page)?;

    // The success group, as `outbox_success_group::complete` evaluates it.
    let mut succeeded = BTreeMap::new();
    let success_result = 'successes: {
        let mut results = Vec::with_capacity(successes.transitions().len());
        for transition in successes.transitions() {
            let Some(current) = write.observe(transition.event_id())? else {
                succeeded.clear();
                break 'successes OutboxSucceedGroupResultV1::AuthoritativeIntentMissing;
            };
            if current.status == OutboxStatusObservationV1::Present(transition.expected().clone()) {
                succeeded.insert(transition.event_id(), transition);
                results.push(OutboxTransitionResultV1::Applied(
                    transition.updated().clone(),
                ));
            } else {
                results.push(OutboxTransitionResultV1::StateChanged(current.status));
            }
        }
        OutboxSucceedGroupResultV1::Complete(
            OutboxSucceedGroupCompletionV1::new(successes, results).map_err(request_value_error)?,
        )
    };

    // The claim group, against the view including the applied successes.
    let mut claimed = Vec::with_capacity(claims.claims().len());
    let claim_result = 'claims: {
        let mut results = Vec::with_capacity(claims.claims().len());
        for claim in claims.claims() {
            let current = match succeeded.get(&claim.event_id()) {
                Some(success) => OutboxStatusObservationV1::Present(success.updated().clone()),
                None => match write.observe(claim.event_id())? {
                    Some(current) => current.status,
                    None => {
                        claimed.clear();
                        break 'claims OutboxClaimGroupResultV1::AuthoritativeIntentMissing;
                    }
                },
            };
            if &current == claim.expected() {
                claimed.push(claim);
                results.push(OutboxTransitionResultV1::Applied(claim.updated().clone()));
            } else {
                results.push(OutboxTransitionResultV1::StateChanged(current));
            }
        }
        OutboxClaimGroupResultV1::Complete(
            OutboxClaimGroupCompletionV1::new(claims, results).map_err(request_value_error)?,
        )
    };

    if succeeded.is_empty() && claimed.is_empty() {
        // Neither group applies: no frame.
        write.abort()?;
        return Ok((success_result, claim_result));
    }
    // Successes first, then claims: the frame's closed combined shape.
    for transition in succeeded.values() {
        write.put(
            &OutboxStatusObservationV1::Present(transition.expected().clone()),
            transition.updated(),
        )?;
    }
    for claim in &claimed {
        write.put(claim.expected(), claim.updated())?;
    }
    let succeeded = succeeded.into_keys().collect::<Vec<_>>();
    let claimed = claimed
        .iter()
        .map(|claim| claim.event_id())
        .collect::<Vec<_>>();
    let (delta, label) = match (succeeded.is_empty(), claimed.is_empty()) {
        (false, true) => (
            TransientIndexDelta::OutboxSucceeded(succeeded),
            TransitionLabel::Success,
        ),
        (true, false) => (
            TransientIndexDelta::OutboxClaimed(claimed),
            TransitionLabel::Claim,
        ),
        (false, false) => (
            TransientIndexDelta::OutboxSucceededAndClaimed { succeeded, claimed },
            TransitionLabel::SuccessAndClaim,
        ),
        (true, true) => return Err(storage_error(StorageErrorKind::InvariantViolation)),
    };
    write.commit(delta, label)?;
    Ok((success_result, claim_result))
}
