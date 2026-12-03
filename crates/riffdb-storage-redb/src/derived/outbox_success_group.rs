//! One checked success group as one write: a journal frame under Standard,
//! an Immediate transaction under Hardened (ADR-0418).

use super::*;
use riffdb_storage_api::{
    OutboxSucceedGroupCompletionV1, OutboxSucceedGroupResultV1, OutboxSucceedGroupV1,
};

pub(super) fn complete<'a>(
    ports: &'a RedbOperationalPorts,
    page: Option<&'a SegmentMemo>,
    group: &OutboxSucceedGroupV1,
) -> Result<OutboxSucceedGroupResultV1, StorageError> {
    // Recheck the semantic boundary and all encodings before admission.
    OutboxSucceedGroupV1::new(group.transitions().to_vec()).map_err(request_value_error)?;
    for transition in group.transitions() {
        encode_outbox_status_v1(transition.updated())?;
    }
    let mut write = outbox_write::OutboxWrite::begin(ports, page)?;
    let mut results = Vec::with_capacity(group.transitions().len());
    let mut matched = Vec::with_capacity(group.transitions().len());
    for (index, transition) in group.transitions().iter().enumerate() {
        let Some(current) = write.observe(transition.event_id())? else {
            write.abort()?;
            return Ok(OutboxSucceedGroupResultV1::AuthoritativeIntentMissing);
        };
        if current.status != OutboxStatusObservationV1::Present(transition.expected().clone()) {
            results.push(OutboxTransitionResultV1::StateChanged(current.status));
        } else {
            matched.push(index);
            results.push(OutboxTransitionResultV1::Applied(
                transition.updated().clone(),
            ));
        }
    }
    let completion =
        OutboxSucceedGroupCompletionV1::new(group, results).map_err(request_value_error)?;
    if matched.is_empty() {
        // An unchanged group emits no frame.
        write.abort()?;
        return Ok(OutboxSucceedGroupResultV1::Complete(completion));
    }
    for &index in &matched {
        let transition = &group.transitions()[index];
        write.put(
            &OutboxStatusObservationV1::Present(transition.expected().clone()),
            transition.updated(),
        )?;
    }
    write.commit(
        TransientIndexDelta::OutboxSucceeded(
            matched
                .iter()
                .map(|&index| group.transitions()[index].event_id())
                .collect(),
        ),
        TransitionLabel::Success,
    )?;
    Ok(OutboxSucceedGroupResultV1::Complete(completion))
}
