//! One checked claim group as one write (ADR-0284): a journal frame under
//! Standard, an Immediate transaction under Hardened (ADR-0418).

use super::*;
use riffdb_storage_api::{
    OutboxClaimGroupCompletionV1, OutboxClaimGroupResultV1, OutboxClaimGroupV1,
};

pub(super) fn claim<'a>(
    ports: &'a RedbOperationalPorts,
    page: Option<&'a SegmentMemo>,
    group: &OutboxClaimGroupV1,
) -> Result<OutboxClaimGroupResultV1, StorageError> {
    // Recheck the semantic boundary and all encodings before admission.
    OutboxClaimGroupV1::new(group.claims().to_vec()).map_err(request_value_error)?;
    for claim in group.claims() {
        encode_outbox_status_v1(claim.updated())?;
    }
    let mut write = outbox_write::OutboxWrite::begin(ports, page)?;
    let mut results = Vec::with_capacity(group.claims().len());
    let mut matched = Vec::with_capacity(group.claims().len());
    for (index, claim) in group.claims().iter().enumerate() {
        let Some(current) = write.observe(claim.event_id())? else {
            write.abort()?;
            return Ok(OutboxClaimGroupResultV1::AuthoritativeIntentMissing);
        };
        if &current.status != claim.expected() {
            results.push(OutboxTransitionResultV1::StateChanged(current.status));
        } else {
            matched.push(index);
            results.push(OutboxTransitionResultV1::Applied(claim.updated().clone()));
        }
    }
    let completion =
        OutboxClaimGroupCompletionV1::new(group, results).map_err(request_value_error)?;
    if matched.is_empty() {
        // An unchanged group emits no frame.
        write.abort()?;
        return Ok(OutboxClaimGroupResultV1::Complete(completion));
    }
    for &index in &matched {
        let claim = &group.claims()[index];
        write.put(claim.expected(), claim.updated())?;
    }
    write.commit(
        TransientIndexDelta::OutboxClaimed(
            matched
                .iter()
                .map(|&index| group.claims()[index].event_id())
                .collect(),
        ),
        TransitionLabel::Claim,
    )?;
    Ok(OutboxClaimGroupResultV1::Complete(completion))
}
