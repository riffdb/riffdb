//! Durable outbox and projection ports over the frozen redb layout.

mod batch;
pub(crate) mod binding;
pub(crate) mod follower_prune;
mod outbox_claim_group;
mod outbox_success_and_claim;
mod outbox_success_group;
mod outbox_write;
mod seeder;
pub(crate) mod source_base;

use std::ops::Bound::{Excluded, Unbounded};
use std::ops::Deref;

use redb::{ReadableDatabase, ReadableTable};
use riffdb_storage_api::{
    CanonicalStoredEnvelopeV1, CleanProjectionGenerationV1, EncodedContentCharge, EncodedPageItem,
    OutboxClaimV1, OutboxDeadLetterV1, OutboxPageLimit, OutboxRecoveryUpperFenceV1, OutboxRenewV1,
    OutboxRepository, OutboxRetryV1, OutboxStatusObservationV1, OutboxStatusReadResultV1,
    OutboxSucceedV1, OutboxTransitionResultV1, PendingOutboxItemV1, PendingOutboxScanV1,
    ProjectionApplyRequestV1, ProjectionApplyResult, ProjectionApplyRowObservation,
    ProjectionApplySnapshot, ProjectionApplySnapshotBuilder, ProjectionApplySnapshotReader,
    ProjectionApplySnapshotRequest, ProjectionControlOperation, ProjectionControlResult,
    ProjectionControlScanV1, ProjectionLifecycleV1, ProjectionLowerContinuation,
    ProjectionMutationRepository, ProjectionQueryReader, ProjectionQueryRequest,
    ProjectionQueryResult, ProjectionRecoveryContinuationV1, ProjectionRecoveryExpectedPageV1,
    ProjectionRecoveryFindingCodeV1, ProjectionRecoveryFindingV1, ProjectionRecoveryPageLimit,
    ProjectionRecoveryRepository, ProjectionRecoveryValidationRequestV1,
    ProjectionRecoveryValidationResultV1, ProjectionRowPrior, ProjectionStatus,
    ProjectionUnavailableReason, StorageError, StorageErrorKind, StorageValueError,
    StoredCommitRecordV1, StoredDurableEventV1, StoredOutboxIntentV1, StoredOutboxStatusV1,
    StoredProjectionApplyV1, StoredProjectionControlV1, StoredProjectionStateV1,
    UndeliveredOutboxStatusScanRequestV1, UndeliveredOutboxStatusScanV1, UndeliveredOutboxStatusV1,
    evaluate_projection_control_operation,
};
use riffdb_types::{
    CommitSequence, EventId, FrontierPosition, MAX_PROJECTION_WRITE_SET_BYTES, ProjectionApplyKey,
    ProjectionFrontierKey, ProjectionGeneration, ProjectionGroupKey, ProjectionIdentity,
};

use crate::codec::{
    decode_durable_event_v1, decode_outbox_intent_with_event, decode_outbox_status_v1,
    decode_projection_apply_v1, decode_projection_control_v1, decode_projection_state_v1,
    encode_durable_event_v1, encode_outbox_intent_v1, encode_outbox_status_v1,
    encode_projection_apply_v1, encode_projection_control_v1, encode_projection_state_v1,
};
use crate::command_authority::{
    SegmentMemo, command_member_at, command_member_at_access_remembering, commit_at,
    commit_at_access,
};
use crate::error::{precommit_storage_error, storage_error, table_error, transaction_error};
use crate::hooks::RedbTestOperation;
use crate::journal::JournalTable;
use crate::journal::transition_kill::TransitionLabel;
#[cfg(test)]
use crate::keys::encode_application_sequence_key;
use crate::keys::{
    decode_projection_frontier_key, decode_projection_group_key, encode_event_key,
    encode_projection_apply_key, encode_projection_frontier_key, encode_projection_group_key,
};
use crate::layout::{
    COMMITS, EVENTS, OUTBOX, OUTBOX_STATUS, PROJECTION_APPLIED, PROJECTION_FRONTIER,
    PROJECTION_STATE,
};
use crate::store::{RedbOperationalPorts, RedbReadAccess};

impl OutboxRepository for RedbOperationalPorts {
    fn supports_outbox_succeed_groups(&self) -> bool {
        true
    }

    fn succeed_outbox_group(
        &mut self,
        group: &riffdb_storage_api::OutboxSucceedGroupV1,
    ) -> Result<riffdb_storage_api::OutboxSucceedGroupResultV1, StorageError> {
        outbox_success_group::complete(self, None, group)
    }

    fn supports_outbox_claim_groups(&self) -> bool {
        true
    }

    fn claim_outbox_group(
        &mut self,
        group: &riffdb_storage_api::OutboxClaimGroupV1,
    ) -> Result<riffdb_storage_api::OutboxClaimGroupResultV1, StorageError> {
        outbox_claim_group::claim(self, None, group)
    }

    fn supports_outbox_succeed_and_claim(&self) -> bool {
        true
    }

    fn succeed_and_claim_outbox(
        &mut self,
        successes: &riffdb_storage_api::OutboxSucceedGroupV1,
        claims: &riffdb_storage_api::OutboxClaimGroupV1,
    ) -> Result<
        (
            riffdb_storage_api::OutboxSucceedGroupResultV1,
            riffdb_storage_api::OutboxClaimGroupResultV1,
        ),
        StorageError,
    > {
        outbox_success_and_claim::complete_and_claim(self, None, successes, claims)
    }

    fn has_undelivered_outbox(&self) -> Result<bool, StorageError> {
        let _lease = self.acquire_indexed_read_lease()?;
        crate::outbox_pending::undelivered_page(&self.begin_composite_read()?, None, 1)
            .map(|(event_ids, _)| !event_ids.is_empty())
    }

    fn read_outbox_status(
        &self,
        event_id: EventId,
    ) -> Result<OutboxStatusReadResultV1, StorageError> {
        let transaction = self.begin_composite_read()?;
        Ok(
            reciprocal_outbox_item_access(&transaction, event_id, &SegmentMemo::default())?.map_or(
                OutboxStatusReadResultV1::AuthoritativeIntentMissing,
                |item| OutboxStatusReadResultV1::Status(item.status),
            ),
        )
    }

    fn scan_pending_outbox(
        &self,
        after: Option<EventId>,
        limit: OutboxPageLimit,
    ) -> Result<PendingOutboxScanV1, StorageError> {
        self.scan_pending_outbox_in(after, limit, &SegmentMemo::default())
    }

    fn scan_undelivered_outbox_statuses(
        &self,
        request: UndeliveredOutboxStatusScanRequestV1,
    ) -> Result<UndeliveredOutboxStatusScanV1, StorageError> {
        let _lease = self.acquire_indexed_read_lease()?;
        // The page, its fence and every item come from one composite view
        // (ADR-0420 Amendment 1 decision 4).
        let transaction = self.begin_composite_read()?;
        let inclusive_upper = request
            .inclusive_upper()
            .or(crate::outbox_pending::intent_last(&transaction)?);
        let Some(inclusive_upper) = inclusive_upper else {
            if !transaction
                .read_range_to(JournalTable::OutboxStatus, &[], None, 1)?
                .is_empty()
            {
                return Err(corrupt());
            }
            return UndeliveredOutboxStatusScanV1::exact_end(
                request,
                OutboxRecoveryUpperFenceV1::BeforeFirst,
                Vec::new(),
            )
            .map_err(stored_value_error);
        };
        if request.after().is_some_and(|after| after > inclusive_upper) {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }

        let wanted = usize::from(request.limit().get().get());
        let (source, indexed_has_more) = crate::outbox_pending::undelivered_page(
            &transaction,
            request.after(),
            wanted.saturating_add(1),
        )?;
        let mut items = Vec::with_capacity(wanted);
        let mut encoded_bytes = 0usize;
        let mut has_more = indexed_has_more;
        let segments = SegmentMemo::default();

        for event_id in source {
            if event_id > inclusive_upper {
                break;
            }
            let item = reciprocal_outbox_item_access(&transaction, event_id, &segments)?
                .ok_or_else(corrupt)?;
            if !status_is_undelivered(&item.status) {
                continue;
            }
            let next_bytes = encoded_bytes
                .checked_add(item.encoded_bytes)
                .ok_or_else(corrupt)?;
            if items.len() == wanted || next_bytes > riffdb_storage_api::MAX_SCAN_PAGE_BYTES {
                if items.is_empty() {
                    return Err(storage_error(StorageErrorKind::LimitExceeded));
                }
                has_more = true;
                break;
            }
            let charge = EncodedContentCharge::new(item.encoded_bytes).ok_or_else(corrupt)?;
            let status = UndeliveredOutboxStatusV1::new(event_id, item.status)
                .map_err(stored_value_error)?;
            items.push(EncodedPageItem::new(status, charge));
            encoded_bytes = next_bytes;
        }

        if has_more {
            UndeliveredOutboxStatusScanV1::page(request, inclusive_upper, items)
                .map_err(stored_value_error)
        } else {
            UndeliveredOutboxStatusScanV1::exact_end(
                request,
                OutboxRecoveryUpperFenceV1::Inclusive(inclusive_upper),
                items,
            )
            .map_err(stored_value_error)
        }
    }

    fn claim_outbox(
        &mut self,
        transition: &OutboxClaimV1,
    ) -> Result<OutboxTransitionResultV1, StorageError> {
        self.transition_outbox(
            transition.event_id(),
            transition.expected(),
            transition.updated(),
            TransitionLabel::Claim,
            None,
        )
    }

    fn renew_outbox(
        &mut self,
        transition: &OutboxRenewV1,
    ) -> Result<OutboxTransitionResultV1, StorageError> {
        self.transition_outbox(
            transition.event_id(),
            &OutboxStatusObservationV1::Present(transition.expected().clone()),
            transition.updated(),
            TransitionLabel::Renew,
            None,
        )
    }

    fn succeed_outbox(
        &mut self,
        transition: &OutboxSucceedV1,
    ) -> Result<OutboxTransitionResultV1, StorageError> {
        self.transition_outbox(
            transition.event_id(),
            &OutboxStatusObservationV1::Present(transition.expected().clone()),
            transition.updated(),
            TransitionLabel::Success,
            None,
        )
    }

    fn retry_outbox(
        &mut self,
        transition: &OutboxRetryV1,
    ) -> Result<OutboxTransitionResultV1, StorageError> {
        self.transition_outbox(
            transition.event_id(),
            &OutboxStatusObservationV1::Present(transition.expected().clone()),
            transition.updated(),
            TransitionLabel::Retry,
            None,
        )
    }

    fn dead_letter_outbox(
        &mut self,
        transition: &OutboxDeadLetterV1,
    ) -> Result<OutboxTransitionResultV1, StorageError> {
        self.transition_outbox(
            transition.event_id(),
            transition.expected(),
            transition.updated(),
            TransitionLabel::DeadLetter,
            None,
        )
    }
}

impl RedbOperationalPorts {
    /// [`OutboxRepository::scan_pending_outbox`], decoding command segments
    /// through `segments`: a page's events come from few segments, and the
    /// open dispatch page's memo then serves its claim and success too.
    pub(crate) fn scan_pending_outbox_in(
        &self,
        after: Option<EventId>,
        limit: OutboxPageLimit,
        segments: &SegmentMemo,
    ) -> Result<PendingOutboxScanV1, StorageError> {
        let _lease = self.acquire_indexed_read_lease()?;
        let wanted = usize::from(limit.get().get());
        // The page and every item come from one composite view (ADR-0420
        // Amendment 1 decision 4).
        let transaction = self.begin_composite_read()?;
        let (event_ids, mut has_more) =
            crate::outbox_pending::pending_page(&transaction, after, wanted)?;
        let mut items = Vec::with_capacity(wanted);
        let mut encoded_bytes = 0usize;

        for event_id in event_ids {
            let item = reciprocal_outbox_item_access(&transaction, event_id, segments)?
                .ok_or_else(corrupt)?;
            if !item.status.is_pending() {
                return Err(corrupt());
            }
            let next_bytes = encoded_bytes
                .checked_add(item.encoded_bytes)
                .ok_or_else(corrupt)?;
            if next_bytes > riffdb_storage_api::MAX_SCAN_PAGE_BYTES {
                if items.is_empty() {
                    return Err(storage_error(StorageErrorKind::LimitExceeded));
                }
                has_more = true;
                break;
            }
            let charge = EncodedContentCharge::new(item.encoded_bytes).ok_or_else(corrupt)?;
            let pending = PendingOutboxItemV1::new(item.event, item.intent, item.status)
                .map_err(stored_value_error)?;
            items.push(EncodedPageItem::new(pending, charge));
            encoded_bytes = next_bytes;
        }

        PendingOutboxScanV1::page(items, has_more).map_err(stored_value_error)
    }

    /// [`OutboxRepository::claim_outbox_group`] through the open dispatch
    /// page's memo.
    pub(crate) fn claim_outbox_group_in(
        &self,
        group: &riffdb_storage_api::OutboxClaimGroupV1,
        page: Option<&SegmentMemo>,
    ) -> Result<riffdb_storage_api::OutboxClaimGroupResultV1, StorageError> {
        outbox_claim_group::claim(self, page, group)
    }

    /// [`OutboxRepository::succeed_outbox_group`] through the open dispatch
    /// page's memo.
    pub(crate) fn succeed_outbox_group_in(
        &self,
        group: &riffdb_storage_api::OutboxSucceedGroupV1,
        page: Option<&SegmentMemo>,
    ) -> Result<riffdb_storage_api::OutboxSucceedGroupResultV1, StorageError> {
        outbox_success_group::complete(self, page, group)
    }

    /// [`OutboxRepository::succeed_and_claim_outbox`] through the open
    /// dispatch page's memo.
    pub(crate) fn succeed_and_claim_outbox_in(
        &self,
        successes: &riffdb_storage_api::OutboxSucceedGroupV1,
        claims: &riffdb_storage_api::OutboxClaimGroupV1,
        page: Option<&SegmentMemo>,
    ) -> Result<
        (
            riffdb_storage_api::OutboxSucceedGroupResultV1,
            riffdb_storage_api::OutboxClaimGroupResultV1,
        ),
        StorageError,
    > {
        outbox_success_and_claim::complete_and_claim(self, page, successes, claims)
    }
}

impl RedbOperationalPorts {
    pub(crate) fn transition_outbox(
        &self,
        event_id: EventId,
        expected: &OutboxStatusObservationV1,
        updated: &StoredOutboxStatusV1,
        label: TransitionLabel,
        page: Option<&SegmentMemo>,
    ) -> Result<OutboxTransitionResultV1, StorageError> {
        if updated.event_id() != event_id {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let mut write = outbox_write::OutboxWrite::begin(self, page)?;
        let Some(current) = write.observe(event_id)? else {
            write.abort()?;
            return Ok(OutboxTransitionResultV1::AuthoritativeIntentMissing);
        };
        if &current.status != expected {
            let observed = current.status;
            write.abort()?;
            return Ok(OutboxTransitionResultV1::StateChanged(observed));
        }
        write.put(expected, updated)?;
        write.commit(label, None)?;
        Ok(OutboxTransitionResultV1::Applied(updated.clone()))
    }
}

fn status_is_undelivered(status: &OutboxStatusObservationV1) -> bool {
    !matches!(
        status,
        OutboxStatusObservationV1::Present(stored)
            if matches!(
                stored.state(),
                riffdb_storage_api::OutboxDeliveryStateV1::Delivered { .. }
            )
    )
}

struct ReciprocalOutboxItem {
    event: StoredDurableEventV1,
    intent: StoredOutboxIntentV1,
    status: OutboxStatusObservationV1,
    encoded_bytes: usize,
}

/// The reciprocal outbox item for `event_id`, read wholly from `access`: the
/// published composite view for readers, the sequenced view for a journaled
/// transition (`ADR-0418` decisions 3 and 4).
/// `segments` remembers the last command segment decoded, so a page or group
/// of events from one segment decodes it once (`ADR-0418` decision 3 keeps
/// the same reciprocal check; only repeated decodes of identical row bytes
/// are saved).
fn reciprocal_outbox_item_access(
    access: &RedbReadAccess,
    event_id: EventId,
    segments: &SegmentMemo,
) -> Result<Option<ReciprocalOutboxItem>, StorageError> {
    let key = encode_event_key(event_id);
    let read_status = || {
        access
            .read_value(JournalTable::OutboxStatus, &key)?
            .map(|encoded| decode_outbox_status_v1(&encoded))
            .transpose()
    };
    if let Some(command) =
        command_member_at_access_remembering(access, event_id.commit_sequence(), segments)?
    {
        let command = command.base();
        let commit = command.commit();
        let ordinal = usize::try_from(event_id.event_ordinal()).map_err(|_| corrupt())?;
        let event = commit.events().get(ordinal).ok_or_else(corrupt)?.clone();
        if event.event_id() != event_id || commit.outbox_event_ids().get(ordinal) != Some(&event_id)
        {
            return Err(corrupt());
        }
        let intent = StoredOutboxIntentV1::new(event.clone());
        let status = read_status()?;
        if status
            .as_ref()
            .is_some_and(|status| status.value().event_id() != event_id)
        {
            return Err(corrupt());
        }
        let event_bytes = encode_durable_event_v1(&event)?.as_bytes().len();
        let intent_bytes = encode_outbox_intent_v1(&intent)?.as_bytes().len();
        let encoded_bytes = event_bytes
            .checked_add(intent_bytes)
            .and_then(|bytes| {
                status.as_ref().map_or(Some(bytes), |status| {
                    bytes.checked_add(status.encoded_content_charge().get())
                })
            })
            .ok_or_else(corrupt)?;
        let status = status.map_or(OutboxStatusObservationV1::AbsentInitialPending, |status| {
            OutboxStatusObservationV1::Present(status.into_parts().0)
        });
        return Ok(Some(ReciprocalOutboxItem {
            event,
            intent,
            status,
            encoded_bytes,
        }));
    }
    let event = access
        .read_value(JournalTable::Events, &key)?
        .map(|encoded| decode_durable_event_v1(&encoded))
        .transpose()?;
    let encoded_intent = access.read_value(JournalTable::Outbox, &key)?;
    let intent = match (encoded_intent, event.as_ref()) {
        (Some(encoded), Some(event)) => Some(decode_outbox_intent_with_event(
            &encoded,
            event.value().clone(),
        )?),
        (Some(_), None) => return Err(corrupt()),
        (None, _) => None,
    };
    let status = read_status()?;
    if status
        .as_ref()
        .is_some_and(|status| status.value().event_id() != event_id)
    {
        return Err(corrupt());
    }
    let commit = commit_at_access(access, event_id.commit_sequence())?;
    let ordinal = usize::try_from(event_id.event_ordinal()).map_err(|_| corrupt())?;
    match (event, intent) {
        (None, None) => {
            if status.is_some()
                || commit.is_some_and(|commit| {
                    commit.events().get(ordinal).is_some()
                        || commit.outbox_event_ids().get(ordinal).is_some()
                })
            {
                return Err(corrupt());
            }
            Ok(None)
        }
        (Some(event), Some(intent)) => {
            if event.value().event_id() != event_id
                || intent.value().event_id() != event_id
                || intent.value().event() != event.value()
            {
                return Err(corrupt());
            }
            let commit = commit.ok_or_else(corrupt)?;
            if commit.events().get(ordinal) != Some(event.value())
                || commit.outbox_event_ids().get(ordinal) != Some(&event_id)
            {
                return Err(corrupt());
            }
            let encoded_bytes = event
                .encoded_content_charge()
                .get()
                .checked_add(intent.encoded_content_charge().get())
                .and_then(|bytes| {
                    status.as_ref().map_or(Some(bytes), |status| {
                        bytes.checked_add(status.encoded_content_charge().get())
                    })
                })
                .ok_or_else(corrupt)?;
            let status = status.map_or(OutboxStatusObservationV1::AbsentInitialPending, |status| {
                OutboxStatusObservationV1::Present(status.into_parts().0)
            });
            Ok(Some(ReciprocalOutboxItem {
                event: event.into_parts().0,
                intent: intent.into_parts().0,
                status,
                encoded_bytes,
            }))
        }
        (None | Some(_), None | Some(_)) => Err(corrupt()),
    }
}

fn reciprocal_outbox_item<E, I, S, C>(
    ports: &RedbOperationalPorts,
    events: &E,
    intents: &I,
    statuses: &S,
    commits: &C,
    event_id: EventId,
) -> Result<Option<ReciprocalOutboxItem>, StorageError>
where
    E: ReadableTable<&'static [u8], &'static [u8]>,
    I: ReadableTable<&'static [u8], &'static [u8]>,
    S: ReadableTable<&'static [u8], &'static [u8]>,
    C: ReadableTable<&'static [u8], &'static [u8]>,
{
    let key = encode_event_key(event_id);
    let ordinal = usize::try_from(event_id.event_ordinal()).map_err(|_| corrupt())?;
    // A cold transient index answers `None` for every sequence, which must not
    // read as "no command": a segment-owned event has no physical EVENTS or
    // OUTBOX row, so falling through would misclassify it as corrupt. Resolve
    // the command from its durable authority row instead, exactly as
    // `reciprocal_outbox_item_access` does. This runs under the write lease, so
    // it cannot warm the index here.
    let command_event = match ports.indexed_command_at(event_id.commit_sequence())? {
        Some(command) => Some(command.events().get(ordinal).ok_or_else(corrupt)?.clone()),
        None => match command_member_at(commits, events, event_id.commit_sequence())? {
            Some(command) => {
                let commit = command.base().commit();
                if commit.outbox_event_ids().get(ordinal) != Some(&event_id) {
                    return Err(corrupt());
                }
                Some(commit.events().get(ordinal).ok_or_else(corrupt)?.clone())
            }
            None => None,
        },
    };
    if let Some(event) = command_event {
        if event.event_id() != event_id {
            return Err(corrupt());
        }
        let intent = StoredOutboxIntentV1::new(event.clone());
        let status = statuses
            .get(key.as_slice())
            .map_err(precommit_storage_error)?
            .map(|encoded| decode_outbox_status_v1(encoded.value()))
            .transpose()?;
        if status
            .as_ref()
            .is_some_and(|status| status.value().event_id() != event_id)
        {
            return Err(corrupt());
        }
        let event_bytes = encode_durable_event_v1(&event)?.as_bytes().len();
        let intent_bytes = encode_outbox_intent_v1(&intent)?.as_bytes().len();
        let encoded_bytes = event_bytes
            .checked_add(intent_bytes)
            .and_then(|bytes| {
                status.as_ref().map_or(Some(bytes), |status| {
                    bytes.checked_add(status.encoded_content_charge().get())
                })
            })
            .ok_or_else(corrupt)?;
        let status = status.map_or(OutboxStatusObservationV1::AbsentInitialPending, |status| {
            OutboxStatusObservationV1::Present(status.into_parts().0)
        });
        return Ok(Some(ReciprocalOutboxItem {
            event,
            intent,
            status,
            encoded_bytes,
        }));
    }
    let event = events
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
        .map(|encoded| decode_durable_event_v1(encoded.value()))
        .transpose()?;
    let encoded_intent = intents
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
        .map(|encoded| encoded.value().to_vec());
    let intent = match (encoded_intent, event.as_ref()) {
        (Some(encoded), Some(event)) => Some(decode_outbox_intent_with_event(
            &encoded,
            event.value().clone(),
        )?),
        (Some(_), None) => return Err(corrupt()),
        (None, _) => None,
    };
    let status = statuses
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
        .map(|encoded| decode_outbox_status_v1(encoded.value()))
        .transpose()?;
    if status
        .as_ref()
        .is_some_and(|status| status.value().event_id() != event_id)
    {
        return Err(corrupt());
    }

    let commit = read_commit(commits, events, event_id.commit_sequence())?;
    match (event, intent) {
        (None, None) => {
            if status.is_some()
                || commit.is_some_and(|commit| {
                    commit.events().get(ordinal).is_some()
                        || commit.outbox_event_ids().get(ordinal).is_some()
                })
            {
                return Err(corrupt());
            }
            Ok(None)
        }
        (Some(event), Some(intent)) => {
            if event.value().event_id() != event_id
                || intent.value().event_id() != event_id
                || intent.value().event() != event.value()
            {
                return Err(corrupt());
            }
            let commit = commit.ok_or_else(corrupt)?;
            if commit.events().get(ordinal) != Some(event.value())
                || commit.outbox_event_ids().get(ordinal) != Some(&event_id)
            {
                return Err(corrupt());
            }
            let encoded_bytes = event
                .encoded_content_charge()
                .get()
                .checked_add(intent.encoded_content_charge().get())
                .and_then(|bytes| {
                    status.as_ref().map_or(Some(bytes), |status| {
                        bytes.checked_add(status.encoded_content_charge().get())
                    })
                })
                .ok_or_else(corrupt)?;
            let status = status.map_or(OutboxStatusObservationV1::AbsentInitialPending, |status| {
                OutboxStatusObservationV1::Present(status.into_parts().0)
            });
            Ok(Some(ReciprocalOutboxItem {
                event: event.into_parts().0,
                intent: intent.into_parts().0,
                status,
                encoded_bytes,
            }))
        }
        (None | Some(_), None | Some(_)) => Err(corrupt()),
    }
}

// An ordinary derived read retains its actual database/control domain even
// after every operational/shared ports owner has physically retired. No raw
// read, table, range, guard, callback, Clone or Deref escapes this boundary.
pub(crate) trait DerivedSidecarHost {
    fn begin_composite_read(&self) -> Result<RedbReadAccess, StorageError>;
    fn begin_derived_read(&self) -> Result<DerivedReadAccess, StorageError>;
    fn begin_derived_write(&self) -> Result<crate::store::DerivedWriteAccess, StorageError>;
    fn source_working_budget(&self) -> &riffdb_types::ProjectionSourceWorkingBudgetV1;
    fn source_pins(&self) -> Option<&crate::source_pins::SourcePins>;
}

impl DerivedSidecarHost for RedbOperationalPorts {
    fn begin_composite_read(&self) -> Result<RedbReadAccess, StorageError> {
        RedbOperationalPorts::begin_composite_read(self)
    }
    fn begin_derived_read(&self) -> Result<DerivedReadAccess, StorageError> {
        RedbOperationalPorts::begin_derived_read(self)
    }
    fn begin_derived_write(&self) -> Result<crate::store::DerivedWriteAccess, StorageError> {
        RedbOperationalPorts::begin_derived_write(self)
    }
    fn source_working_budget(&self) -> &riffdb_types::ProjectionSourceWorkingBudgetV1 {
        self.shared.database.source_working_budget()
    }
    fn source_pins(&self) -> Option<&crate::source_pins::SourcePins> {
        Some(&self.shared.source_pins)
    }
}

pub(crate) struct DerivedReadAccess {
    pub(crate) transaction: redb::ReadTransaction,
    _engine: Option<
        riffdb_types::OwnedCapacitySharedV1<crate::engine_owner::EngineOwner<redb::Database>>,
    >,
}
impl DerivedReadAccess {
    pub(crate) fn capture(
        engine: riffdb_types::OwnedCapacitySharedV1<
            crate::engine_owner::EngineOwner<redb::Database>,
        >,
    ) -> Result<Self, StorageError> {
        // The read is derived internally from this sole concrete owner. Any
        // native constructor error is mapped/destroyed while engine is live.
        let transaction = engine.begin_read().map_err(transaction_error)?;
        Ok(Self {
            transaction,
            _engine: Some(engine),
        })
    }
    pub(crate) fn standalone(database: &redb::Database) -> Result<Self, StorageError> {
        let transaction = database.begin_read().map_err(transaction_error)?;
        Ok(Self {
            transaction,
            _engine: None,
        })
    }
    pub(crate) fn read_apply_snapshot(
        &self,
        request: &ProjectionApplySnapshotRequest,
    ) -> Result<ProjectionApplySnapshot, StorageError> {
        let transaction = &self.transaction;
        let controls = transaction
            .open_table(PROJECTION_FRONTIER)
            .map_err(table_error)?;
        let rows = transaction
            .open_table(PROJECTION_STATE)
            .map_err(table_error)?;
        let control = read_projection_control(&controls, request.schema().identity())?
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        if !control.permits_application(request.generation()) {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let frontier = control
            .frontier_for(request.generation())
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let mut snapshot =
            ProjectionApplySnapshotBuilder::new(request, frontier).map_err(stored_value_error)?;
        for key in request.group_keys() {
            let observation = read_projection_state(&rows, request.schema(), key)?.map_or_else(
                || ProjectionApplyRowObservation::Absent(key.clone()),
                ProjectionApplyRowObservation::Present,
            );
            snapshot.push_row(observation).map_err(stored_value_error)?;
        }
        snapshot.finish().map_err(stored_value_error)
    }

    /// Reads an apply snapshot from `<db>.derived`, falling back to marker-based
    /// replay progress when no `PROJECTION_FRONTIER` control row has been
    /// persisted in the sidecar yet (used by legacy derived-only replay on
    /// followers and bootstrap candidates).
    pub(crate) fn read_apply_snapshot_with_replay_fallback(
        &self,
        request: &ProjectionApplySnapshotRequest,
    ) -> Result<ProjectionApplySnapshot, StorageError> {
        let controls = self
            .transaction
            .open_table(PROJECTION_FRONTIER)
            .map_err(table_error)?;
        let has_control =
            read_projection_control(&controls, request.schema().identity())?.is_some();
        drop(controls);
        if has_control {
            self.read_apply_snapshot(request)
        } else {
            crate::projection_replay::read_projection_replay_snapshot_from(
                &self.transaction,
                request,
            )
        }
    }

    pub(crate) fn query_projection(
        &self,
        request: &ProjectionQueryRequest,
        primary_head: Option<FrontierPosition>,
    ) -> Result<ProjectionQueryResult, StorageError> {
        let fallback_budget = riffdb_types::ProjectionSourceWorkingBudgetV1::new();
        let budget = self
            ._engine
            .as_ref()
            .map_or(&fallback_budget, |engine| engine.source_working_budget());
        query_projection_from_with_budget(&self.transaction, request, primary_head, Some(budget))
    }
    pub(crate) fn read_projection_status(
        &self,
        primary: &crate::store::RedbReadAccess,
        identity: &ProjectionIdentity,
    ) -> Result<ProjectionStatus, StorageError> {
        read_projection_status_from(primary, &self.transaction, identity)
    }
    pub(crate) fn scan_projection_controls(
        &self,
        after: Option<&ProjectionIdentity>,
        limit: ProjectionRecoveryPageLimit,
    ) -> Result<ProjectionControlScanV1, StorageError> {
        scan_projection_controls_from(&self.transaction, after, limit)
    }
    pub(crate) fn validate_projection_recovery_page(
        &self,
        primary: &crate::store::RedbReadAccess,
        request: &ProjectionRecoveryValidationRequestV1,
    ) -> Result<ProjectionRecoveryValidationResultV1, StorageError> {
        validate_projection_recovery_page_from(primary, &self.transaction, request)
    }
    pub(crate) fn collect_online_retention_fencing_inputs(
        &self,
        primary: &redb::ReadTransaction,
        holds: &riffdb_storage_api::StoredRetentionHoldsV1,
    ) -> Result<riffdb_storage_api::RetentionFencingInputs, StorageError> {
        crate::retention::collect_online_fencing_inputs(primary, &self.transaction, holds)
    }
}

impl ProjectionApplySnapshotReader for RedbOperationalPorts {
    fn capture_apply_batch_snapshot(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<Box<dyn riffdb_storage_api::ProjectionBatchSnapshot>, StorageError> {
        batch::capture(self, identity)
    }
    fn read_apply_snapshot(
        &self,
        request: &ProjectionApplySnapshotRequest,
    ) -> Result<ProjectionApplySnapshot, StorageError> {
        self.begin_derived_read()?.read_apply_snapshot(request)
    }
}

impl ProjectionMutationRepository for RedbOperationalPorts {
    fn resolve_projection_batch(
        &self,
        request: &riffdb_storage_api::ProjectionApplyBatchV1,
    ) -> Result<riffdb_storage_api::ProjectionApplyBatchResult, StorageError> {
        batch::resolve(self, request)
    }
    fn apply_projection_batch(
        &mut self,
        request: &riffdb_storage_api::ProjectionApplyBatchV1,
    ) -> Result<riffdb_storage_api::ProjectionApplyBatchResult, StorageError> {
        batch::apply_derived_batch(self, request)
    }
    fn apply_projection(
        &mut self,
        request: &ProjectionApplyRequestV1,
    ) -> Result<ProjectionApplyResult, StorageError> {
        apply_projection_on(self, request)
    }

    fn transition_projection_control(
        &mut self,
        operation: ProjectionControlOperation,
    ) -> Result<ProjectionControlResult, StorageError> {
        transition_projection_control_on(self, operation)
    }

    fn seed_candidate_from_authoritative_source(
        &mut self,
        schema: &riffdb_storage_api::CheckedProjectionSchema,
        expected: &StoredProjectionControlV1,
    ) -> Result<riffdb_storage_api::ProjectionSeedResult, StorageError> {
        seeder::seed_candidate_from_authoritative_source(self, schema, expected)
    }

    fn collect_retired_projection_generations(
        &mut self,
        identity: &ProjectionIdentity,
    ) -> Result<bool, StorageError> {
        seeder::collect_retired_projection_generations(self, identity)
    }
}

pub(crate) fn capture_apply_batch_snapshot_on(
    ports: &impl DerivedSidecarHost,
    identity: &ProjectionIdentity,
) -> Result<Box<dyn riffdb_storage_api::ProjectionBatchSnapshot>, StorageError> {
    batch::capture(ports, identity)
}

pub(crate) fn resolve_projection_batch_on(
    ports: &impl DerivedSidecarHost,
    request: &riffdb_storage_api::ProjectionApplyBatchV1,
) -> Result<riffdb_storage_api::ProjectionApplyBatchResult, StorageError> {
    batch::resolve(ports, request)
}

pub(crate) fn apply_projection_batch_on(
    ports: &impl DerivedSidecarHost,
    request: &riffdb_storage_api::ProjectionApplyBatchV1,
) -> Result<riffdb_storage_api::ProjectionApplyBatchResult, StorageError> {
    batch::apply_derived_batch(ports, request)
}

pub(crate) fn seed_candidate_from_authoritative_source_on(
    ports: &impl DerivedSidecarHost,
    schema: &riffdb_storage_api::CheckedProjectionSchema,
    expected: &StoredProjectionControlV1,
) -> Result<riffdb_storage_api::ProjectionSeedResult, StorageError> {
    seeder::seed_candidate_from_authoritative_source(ports, schema, expected)
}

pub(crate) fn collect_retired_projection_generations_on(
    ports: &impl DerivedSidecarHost,
    identity: &ProjectionIdentity,
) -> Result<bool, StorageError> {
    seeder::collect_retired_projection_generations(ports, identity)
}

pub(crate) fn read_generation_source_base_on(
    ports: &impl DerivedSidecarHost,
    schema: &riffdb_storage_api::CheckedProjectionSchema,
    generation: ProjectionGeneration,
) -> Result<Option<riffdb_storage_api::GenerationSourceBaseV1>, StorageError> {
    seeder::read_generation_source_base(ports, schema, generation)
}

pub(crate) fn read_generation_source_base_frontier_on(
    ports: &impl DerivedSidecarHost,
    schema: &riffdb_storage_api::CheckedProjectionSchema,
    generation: ProjectionGeneration,
) -> Result<Option<CommitSequence>, StorageError> {
    seeder::read_generation_source_base_frontier(ports, schema, generation)
}

pub(crate) fn read_generation_source_row_on(
    ports: &impl DerivedSidecarHost,
    schema: &riffdb_storage_api::CheckedProjectionSchema,
    generation: ProjectionGeneration,
    key: &ProjectionGroupKey,
) -> Result<Option<StoredProjectionStateV1>, StorageError> {
    seeder::read_generation_source_row(ports, schema, generation, key)
}

pub(crate) fn scan_generation_source_rows_page_on(
    ports: &impl DerivedSidecarHost,
    schema: &riffdb_storage_api::CheckedProjectionSchema,
    generation: ProjectionGeneration,
    after_raw_key: Option<&[u8]>,
) -> Result<riffdb_storage_api::ProjectionSourceSeedRowPageV1, StorageError> {
    seeder::scan_generation_source_rows_page(ports, schema, generation, after_raw_key)
}

pub(crate) fn read_selected_source_applied_through_on(
    ports: &impl DerivedSidecarHost,
    identity: &ProjectionIdentity,
) -> Result<Option<CommitSequence>, StorageError> {
    seeder::read_selected_source_applied_through(ports, identity)
}

pub(crate) fn read_retention_watermark_and_event_free_prefix_on(
    ports: &impl DerivedSidecarHost,
    after_exclusive: u64,
) -> Result<(u64, bool), StorageError> {
    let access = ports.begin_composite_read()?;
    let watermark = match access.read_value(
        JournalTable::Meta,
        crate::layout::META_RETENTION_WATERMARK.as_bytes(),
    )? {
        None => 0_u64,
        Some(encoded) => riffdb_storage_api::proto_codec::decode_retention_watermark_v1(&encoded)
            .map_err(crate::error::codec_error)?
            .into_parts()
            .0
            .watermark_sequence(),
    };
    if watermark == 0 {
        return Ok((0, false));
    }
    let event_free =
        crate::store::pruned_range_is_event_free_access(&access, after_exclusive, watermark)?;
    Ok((watermark, event_free))
}

pub(crate) fn apply_projection_on(
    ports: &impl DerivedSidecarHost,
    request: &ProjectionApplyRequestV1,
) -> Result<ProjectionApplyResult, StorageError> {
    let canonical = ProjectionApplyRequestV1::new(
        request.schema().clone(),
        request.generation(),
        request.sequence(),
        request.expected_frontier(),
        request.row_updates().to_vec(),
    )
    .map_err(request_value_error)?;
    if canonical.apply_hash() != request.apply_hash() {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }

    let access = ports.begin_derived_write()?;
    let primary = ports.begin_composite_read()?;
    let transaction = access.transaction()?;
    let has_base =
        source_base::exists_write(transaction, request.identity(), request.generation())?;
    // Preserve the old unseeded lookup/head/refusal ordering. A stored Base
    // alone changes only the need to refuse its prefix BEFORE primary
    // history lookup: commits<=F may legitimately have been pruned.
    let commit_present = if has_base {
        None
    } else {
        Some(commit_at_access(&primary, request.sequence())?.is_some())
    };
    let primary_head = overlay_head(&primary)?;
    if commit_present == Some(false) {
        access.abort()?;
        return Err(corrupt());
    }
    let current_control = {
        let controls = transaction
            .open_table(PROJECTION_FRONTIER)
            .map_err(table_error)?;
        read_projection_control(&controls, request.identity())?
    };
    let Some(current_control) = current_control else {
        access.abort()?;
        return Ok(ProjectionApplyResult::StateChanged);
    };
    let base = if has_base {
        let frontier = current_control
            .frontier_for(request.generation())
            .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?;
        source_base::read_write(
            transaction,
            request.identity(),
            request.generation(),
            frontier,
            ports.source_working_budget(),
        )?
    } else {
        None
    };
    if let Some(seed) = &base {
        if control_disagrees_with_head(&current_control, primary_head) {
            drop(base);
            discard_projection_identity(transaction, request.identity())?;
            access.commit_for(RedbTestOperation::ProjectionMutation)?;
            return Ok(ProjectionApplyResult::StateChanged);
        }
        if request.sequence() <= seed.applied_through() {
            let applied_through = seed.applied_through();
            drop(base);
            access.abort()?;
            return Ok(ProjectionApplyResult::NotAppliedInGeneration { applied_through });
        }
        if commit_at_access(&primary, request.sequence())?.is_none() {
            access.abort()?;
            return Err(corrupt());
        }
    }
    if control_disagrees_with_head(&current_control, primary_head) {
        discard_projection_identity(transaction, request.identity())?;
        access.commit_for(RedbTestOperation::ProjectionMutation)?;
        return Ok(ProjectionApplyResult::StateChanged);
    }
    let retained = current_control
        .frontier_for(request.generation())
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
    let marker_key = ProjectionApplyKey::new(
        request.identity().clone(),
        request.generation(),
        request.sequence(),
    );

    if sequence_is_at_or_before(request.sequence(), retained) {
        let marker = {
            let markers = transaction
                .open_table(PROJECTION_APPLIED)
                .map_err(table_error)?;
            read_projection_marker(&markers, &marker_key)?.ok_or_else(corrupt)?
        };
        if marker.canonical_hash() != request.apply_hash() {
            return Err(corrupt());
        }
        access.abort()?;
        return Ok(ProjectionApplyResult::AlreadyApplied(marker));
    }
    let base_seq = base.as_ref().map_or(0, |b| b.applied_through().get());
    drop(base);
    if request.sequence().get().saturating_sub(base_seq)
        > riffdb_storage_api::MAX_PROJECTION_GENERATION_TAIL
    {
        access.abort()?;
        return Err(storage_error(StorageErrorKind::LimitExceeded));
    }
    if !current_control.permits_application(request.generation())
        || retained != request.expected_frontier()
    {
        access.abort()?;
        return Ok(ProjectionApplyResult::StateChanged);
    }
    {
        let markers = transaction
            .open_table(PROJECTION_APPLIED)
            .map_err(table_error)?;
        if read_projection_marker(&markers, &marker_key)?.is_some() {
            return Err(corrupt());
        }
    }

    let mut prepared_rows = Vec::with_capacity(request.row_updates().len());
    {
        let rows = transaction
            .open_table(PROJECTION_STATE)
            .map_err(table_error)?;
        for update in request.row_updates() {
            let current = read_projection_state(&rows, request.schema(), update.key())?;
            let prior_matches = match (update.prior(), current.as_ref()) {
                (ProjectionRowPrior::Absent, None) => true,
                (ProjectionRowPrior::Present(expected), Some(current)) => {
                    current.last_changed_sequence() == expected
                }
                (ProjectionRowPrior::Absent | ProjectionRowPrior::Present(_), None | Some(_)) => {
                    false
                }
            };
            if !prior_matches {
                drop(rows);
                access.abort()?;
                return Ok(ProjectionApplyResult::StateChanged);
            }
            let post_image = projection_post_image(request, update)?;
            let encoded = encode_projection_state_v1(&post_image)?;
            prepared_rows.push(PreparedProjectionRow {
                key: update.key().clone(),
                current,
                encoded,
            });
        }
    }
    let control = current_control
        .after_apply(
            request.generation(),
            request.expected_frontier(),
            request.sequence(),
        )
        .map_err(request_value_error)?;
    let marker = StoredProjectionApplyV1::new(marker_key.clone(), request.apply_hash());
    let encoded_marker = encode_projection_apply_v1(&marker)?;
    let encoded_control = encode_projection_control_v1(&control)?;
    let encoded_bytes = prepared_rows.iter().try_fold(
        encoded_marker
            .encoded_content_charge()
            .get()
            .checked_add(encoded_control.encoded_content_charge().get())
            .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?,
        |bytes, row| {
            bytes
                .checked_add(row.encoded.encoded_content_charge().get())
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))
        },
    )?;
    if encoded_bytes > MAX_PROJECTION_WRITE_SET_BYTES {
        return Err(storage_error(StorageErrorKind::LimitExceeded));
    }

    {
        let mut rows = transaction
            .open_table(PROJECTION_STATE)
            .map_err(table_error)?;
        for row in &prepared_rows {
            let key = encode_projection_group_key(&row.key);
            let previous = rows
                .insert(key, row.encoded.as_bytes())
                .map_err(precommit_storage_error)?;
            match (&row.current, previous.as_ref()) {
                (None, None) => {}
                (Some(expected), Some(previous)) => {
                    let observed = decode_projection_state_v1(previous.value(), request.schema())?
                        .into_parts()
                        .0;
                    if &observed != expected || observed.key() != &row.key {
                        return Err(corrupt());
                    }
                }
                (None | Some(_), None | Some(_)) => {
                    return Err(storage_error(StorageErrorKind::InvariantViolation));
                }
            }
        }
    }
    {
        let mut markers = transaction
            .open_table(PROJECTION_APPLIED)
            .map_err(table_error)?;
        let key = encode_projection_apply_key(&marker_key);
        if markers
            .insert(key, encoded_marker.as_bytes())
            .map_err(precommit_storage_error)?
            .is_some()
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
    }
    {
        let key = ProjectionFrontierKey::new(request.identity().clone());
        let encoded_key = encode_projection_frontier_key(&key);
        let mut controls = transaction
            .open_table(PROJECTION_FRONTIER)
            .map_err(table_error)?;
        let previous = controls
            .insert(encoded_key, encoded_control.as_bytes())
            .map_err(precommit_storage_error)?
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let observed = decode_projection_control_v1(previous.value())?
            .into_parts()
            .0;
        if observed != current_control {
            return Err(corrupt());
        }
    }
    access.commit_for(RedbTestOperation::ProjectionMutation)?;
    Ok(ProjectionApplyResult::Applied { marker, control })
}

pub(crate) fn transition_projection_control_on(
    ports: &impl DerivedSidecarHost,
    operation: ProjectionControlOperation,
) -> Result<ProjectionControlResult, StorageError> {
    let identity = projection_operation_identity(&operation).clone();
    let access = ports.begin_derived_write()?;
    let primary = ports.begin_composite_read()?;
    let head = overlay_head(&primary)?;
    let transaction = access.transaction()?;
    let current = {
        let controls = transaction
            .open_table(PROJECTION_FRONTIER)
            .map_err(table_error)?;
        read_projection_control(&controls, &identity)?
    };
    if current
        .as_ref()
        .is_some_and(|control| control_disagrees_with_head(control, head))
    {
        discard_projection_identity(transaction, &identity)?;
        access.commit_for(RedbTestOperation::ProjectionMutation)?;
        return Ok(ProjectionControlResult::StateChanged);
    }
    let result = evaluate_projection_control_operation(current.as_ref(), &operation, head)
        .map_err(request_value_error)?;
    let ProjectionControlResult::Updated(updated) = result else {
        access.abort()?;
        return Ok(result);
    };
    let encoded = encode_projection_control_v1(&updated)?;
    {
        let key = ProjectionFrontierKey::new(identity);
        let encoded_key = encode_projection_frontier_key(&key);
        let mut controls = transaction
            .open_table(PROJECTION_FRONTIER)
            .map_err(table_error)?;
        let previous = controls
            .insert(encoded_key, encoded.as_bytes())
            .map_err(precommit_storage_error)?;
        match (current.as_ref(), previous.as_ref()) {
            (None, None) => {}
            (Some(expected), Some(previous)) => {
                let observed = decode_projection_control_v1(previous.value())?
                    .into_parts()
                    .0;
                if &observed != expected {
                    return Err(corrupt());
                }
            }
            (None | Some(_), None | Some(_)) => {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
        }
    }
    access.commit_for(RedbTestOperation::ProjectionMutation)?;
    Ok(ProjectionControlResult::Updated(updated))
}

struct PreparedProjectionRow {
    key: ProjectionGroupKey,
    current: Option<StoredProjectionStateV1>,
    encoded: CanonicalStoredEnvelopeV1,
}

pub(crate) fn projection_post_image(
    request: &ProjectionApplyRequestV1,
    update: &riffdb_storage_api::ProjectionRowUpdateV1,
) -> Result<StoredProjectionStateV1, StorageError> {
    StoredProjectionStateV1::new_with_mean_accumulators(
        request.schema(),
        update.key().clone(),
        update.measures().clone(),
        request.sequence(),
        update.mean_accumulators().to_vec(),
    )
    .map_err(request_value_error)
}

impl ProjectionQueryReader for RedbOperationalPorts {
    fn query_projection(
        &self,
        request: &ProjectionQueryRequest,
    ) -> Result<ProjectionQueryResult, StorageError> {
        let primary = self.begin_composite_read()?;
        let head = overlay_head(&primary)?;
        let derived = self.begin_derived_read()?;
        derived.query_projection(request, Some(head))
    }
    fn read_projection_status(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<ProjectionStatus, StorageError> {
        let primary = self.begin_composite_read()?;
        let derived = self.begin_derived_read()?;
        derived.read_projection_status(&primary, identity)
    }
}
pub(crate) fn query_projection_at(
    transaction: &crate::store::RedbReadAccess,
    request: &ProjectionQueryRequest,
) -> Result<ProjectionQueryResult, StorageError> {
    query_projection_from(transaction.deref(), request, None)
}

pub(crate) fn query_projection_from(
    transaction: &redb::ReadTransaction,
    request: &ProjectionQueryRequest,
    primary_head: Option<FrontierPosition>,
) -> Result<ProjectionQueryResult, StorageError> {
    let budget = riffdb_types::ProjectionSourceWorkingBudgetV1::new();
    query_projection_from_with_budget(transaction, request, primary_head, Some(&budget))
}

fn query_projection_from_with_budget(
    transaction: &redb::ReadTransaction,
    request: &ProjectionQueryRequest,
    primary_head: Option<FrontierPosition>,
    budget: Option<&riffdb_types::ProjectionSourceWorkingBudgetV1>,
) -> Result<ProjectionQueryResult, StorageError> {
    let controls = match transaction.open_table(PROJECTION_FRONTIER) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => {
            return Ok(ProjectionQueryResult::Degraded {
                generation: None,
                current: FrontierPosition::BeforeFirst,
                reason: ProjectionUnavailableReason::Building,
            });
        }
        Err(error) => return Err(table_error(error)),
    };
    let Some(control) = read_projection_control(&controls, request.selector().identity())? else {
        return Ok(ProjectionQueryResult::Degraded {
            generation: None,
            current: FrontierPosition::BeforeFirst,
            reason: ProjectionUnavailableReason::Building,
        });
    };
    if primary_head.is_some_and(|head| control_disagrees_with_head(&control, head)) {
        return Ok(ProjectionQueryResult::Degraded {
            generation: None,
            current: FrontierPosition::BeforeFirst,
            reason: ProjectionUnavailableReason::Building,
        });
    }
    query_projection_with_control(transaction, request, &control, budget)
}

/// Serves one follower projection page from the follower's `<db>.derived`
/// sidecar controls at `head` (`ADR-0392` decision 10).
pub(crate) fn query_follower_projection_from(
    transaction: &redb::ReadTransaction,
    request: &ProjectionQueryRequest,
    head: FrontierPosition,
) -> Result<ProjectionQueryResult, StorageError> {
    let budget = riffdb_types::ProjectionSourceWorkingBudgetV1::new();
    query_projection_from_with_budget(transaction, request, Some(head), Some(&budget))
}

/// Follower projection status from the follower's `<db>.derived` sidecar
/// controls (`ADR-0392` decision 10).
pub(crate) fn read_follower_projection_status_from(
    transaction: &redb::ReadTransaction,
    identity: &ProjectionIdentity,
    head: FrontierPosition,
) -> Result<ProjectionStatus, StorageError> {
    let controls = match transaction.open_table(PROJECTION_FRONTIER) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => {
            return Ok(ProjectionStatus::uninitialized(identity.clone(), head));
        }
        Err(error) => return Err(table_error(error)),
    };
    let control = read_projection_control(&controls, identity)?;
    if control
        .as_ref()
        .is_some_and(|control| control_disagrees_with_head(control, head))
    {
        return Ok(ProjectionStatus::uninitialized(identity.clone(), head));
    }
    Ok(control.map_or_else(
        || ProjectionStatus::uninitialized(identity.clone(), head),
        |control| ProjectionStatus::from_control(&control, head),
    ))
}

fn query_projection_with_control(
    transaction: &redb::ReadTransaction,
    request: &ProjectionQueryRequest,
    control: &StoredProjectionControlV1,
    budget: Option<&riffdb_types::ProjectionSourceWorkingBudgetV1>,
) -> Result<ProjectionQueryResult, StorageError> {
    let rows = transaction
        .open_table(PROJECTION_STATE)
        .map_err(table_error)?;
    let mut seeded_base_through = None;
    if matches!(control.lifecycle(), ProjectionLifecycleV1::Ready)
        && let Some(published) = control.published()
        && source_base::exists(transaction, control.identity(), published.generation())?
    {
        if let Some(budget) = budget {
            let base = source_base::read_read(
                transaction,
                control.identity(),
                published.generation(),
                published.frontier(),
                budget,
            )?
            .ok_or_else(corrupt)?;
            seeded_base_through = Some(base.applied_through());
        } else {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
    }
    if matches!(control.lifecycle(), ProjectionLifecycleV1::Ready)
        && let Some(published) = control.published()
        && let FrontierPosition::AppliedThrough(sequence) = published.frontier()
        && seeded_base_through != Some(sequence)
    {
        let markers = transaction
            .open_table(PROJECTION_APPLIED)
            .map_err(table_error)?;
        let key =
            ProjectionApplyKey::new(control.identity().clone(), published.generation(), sequence);
        if read_projection_marker(&markers, &key)?.is_none() {
            return Ok(ProjectionQueryResult::Degraded {
                generation: None,
                current: FrontierPosition::BeforeFirst,
                reason: ProjectionUnavailableReason::Building,
            });
        }
    }
    match control.lifecycle() {
        ProjectionLifecycleV1::Building | ProjectionLifecycleV1::CatchingUp => {
            let candidate = control.candidate().ok_or_else(corrupt)?;
            Ok(ProjectionQueryResult::Degraded {
                generation: Some(candidate.generation()),
                current: candidate.frontier(),
                reason: ProjectionUnavailableReason::Building,
            })
        }
        ProjectionLifecycleV1::Rebuilding => {
            let published = control.published().ok_or_else(corrupt)?;
            Ok(ProjectionQueryResult::Degraded {
                generation: Some(published.generation()),
                current: published.frontier(),
                reason: ProjectionUnavailableReason::Rebuilding,
            })
        }
        ProjectionLifecycleV1::Degraded => {
            let failure = control.failure().ok_or_else(corrupt)?;
            let current = control
                .frontier_for(failure.generation())
                .ok_or_else(corrupt)?;
            Ok(ProjectionQueryResult::Degraded {
                generation: Some(failure.generation()),
                current,
                reason: ProjectionUnavailableReason::Failure(failure.code()),
            })
        }
        ProjectionLifecycleV1::Invalid => {
            let failure = control.failure().ok_or_else(corrupt)?;
            let current = control
                .frontier_for(failure.generation())
                .ok_or_else(corrupt)?;
            let retained_sequence = (failure.code()
                == riffdb_storage_api::ProjectionFailureCodeV1::SourceUnavailable)
                .then(|| failure.at_sequence())
                .flatten();
            Ok(ProjectionQueryResult::Invalid {
                generation: failure.generation(),
                current,
                reason: failure.code(),
                retained_sequence,
            })
        }
        ProjectionLifecycleV1::Ready => query_ready_projection(&rows, request, control),
    }
}
#[cfg(any(test, feature = "projection-source-driver"))]
pub(crate) fn read_projection_control_for_schedule(
    controls: &impl ReadableTable<&'static [u8], &'static [u8]>,
    identity: &ProjectionIdentity,
) -> Result<Option<StoredProjectionControlV1>, StorageError> {
    read_projection_control(controls, identity)
}

pub(crate) fn read_projection_status_at(
    transaction: &crate::store::RedbReadAccess,
    identity: &ProjectionIdentity,
) -> Result<ProjectionStatus, StorageError> {
    read_projection_status_from(transaction, transaction.deref(), identity)
}

pub(crate) fn read_projection_status_from(
    primary: &RedbReadAccess,
    derived: &redb::ReadTransaction,
    identity: &ProjectionIdentity,
) -> Result<ProjectionStatus, StorageError> {
    let controls = derived
        .open_table(PROJECTION_FRONTIER)
        .map_err(table_error)?;
    let head = primary.application_frontier()?.map_or(
        FrontierPosition::BeforeFirst,
        FrontierPosition::AppliedThrough,
    );
    let control = read_projection_control(&controls, identity)?;
    if control
        .as_ref()
        .is_some_and(|control| control_disagrees_with_head(control, head))
    {
        return Ok(ProjectionStatus::uninitialized(identity.clone(), head));
    }
    Ok(control.map_or_else(
        || ProjectionStatus::uninitialized(identity.clone(), head),
        |control| ProjectionStatus::from_control(&control, head),
    ))
}

impl ProjectionRecoveryRepository for RedbOperationalPorts {
    fn scan_projection_controls(
        &self,
        after: Option<&ProjectionIdentity>,
        limit: ProjectionRecoveryPageLimit,
    ) -> Result<ProjectionControlScanV1, StorageError> {
        self.begin_derived_read()?
            .scan_projection_controls(after, limit)
    }
    fn validate_projection_recovery_page(
        &self,
        request: &ProjectionRecoveryValidationRequestV1,
    ) -> Result<ProjectionRecoveryValidationResultV1, StorageError> {
        let primary = self.begin_composite_read()?;
        let derived = self.begin_derived_read()?;
        derived.validate_projection_recovery_page(&primary, request)
    }
    fn read_generation_source_base(
        &self,
        schema: &riffdb_storage_api::CheckedProjectionSchema,
        generation: ProjectionGeneration,
    ) -> Result<Option<riffdb_storage_api::GenerationSourceBaseV1>, StorageError> {
        seeder::read_generation_source_base(self, schema, generation)
    }
    fn read_generation_source_base_frontier(
        &self,
        schema: &riffdb_storage_api::CheckedProjectionSchema,
        generation: ProjectionGeneration,
    ) -> Result<Option<CommitSequence>, StorageError> {
        seeder::read_generation_source_base_frontier(self, schema, generation)
    }
    fn read_generation_source_row(
        &self,
        schema: &riffdb_storage_api::CheckedProjectionSchema,
        generation: ProjectionGeneration,
        key: &ProjectionGroupKey,
    ) -> Result<Option<StoredProjectionStateV1>, StorageError> {
        seeder::read_generation_source_row(self, schema, generation, key)
    }
    fn scan_generation_source_rows_page(
        &self,
        schema: &riffdb_storage_api::CheckedProjectionSchema,
        generation: ProjectionGeneration,
        after_raw_key: Option<&[u8]>,
    ) -> Result<riffdb_storage_api::ProjectionSourceSeedRowPageV1, StorageError> {
        seeder::scan_generation_source_rows_page(self, schema, generation, after_raw_key)
    }
    fn read_selected_source_applied_through(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<Option<CommitSequence>, StorageError> {
        seeder::read_selected_source_applied_through(self, identity)
    }
    fn retention_rollover_demand(&self) -> u64 {
        self.shared
            .retention_rollover_demand
            .load(std::sync::atomic::Ordering::Acquire)
    }
    fn read_retention_watermark_and_event_free_prefix(
        &self,
        after_exclusive: u64,
    ) -> Result<(u64, bool), StorageError> {
        read_retention_watermark_and_event_free_prefix_on(self, after_exclusive)
    }
}
fn scan_projection_controls_from(
    transaction: &redb::ReadTransaction,
    after: Option<&ProjectionIdentity>,
    limit: ProjectionRecoveryPageLimit,
) -> Result<ProjectionControlScanV1, StorageError> {
    let controls = transaction
        .open_table(PROJECTION_FRONTIER)
        .map_err(table_error)?;
    let lower = after.map(|identity| {
        ProjectionFrontierKey::new(identity.clone())
            .as_bytes()
            .to_vec()
    });
    let bounds = lower
        .as_deref()
        .map_or((Unbounded, Unbounded), |lower| (Excluded(lower), Unbounded));
    let mut scan = controls.range(bounds).map_err(precommit_storage_error)?;
    let maximum = usize::from(limit.get().get());
    let mut result = Vec::with_capacity(maximum);
    let mut bytes = 0usize;
    let mut has_more = false;
    for entry in &mut scan {
        let (physical_key, encoded) = entry.map_err(precommit_storage_error)?;
        if result.len() == maximum {
            has_more = true;
            break;
        }
        let key = decode_projection_frontier_key(physical_key.value()).map_err(|_| corrupt())?;
        let decoded = decode_projection_control_v1(encoded.value())?;
        if decoded.value().identity() != key.identity() {
            return Err(corrupt());
        }
        let next = bytes
            .checked_add(decoded.encoded_content_charge().get())
            .ok_or_else(corrupt)?;
        if next > riffdb_storage_api::MAX_SCAN_PAGE_BYTES {
            if result.is_empty() {
                return Err(storage_error(StorageErrorKind::LimitExceeded));
            }
            has_more = true;
            break;
        }
        bytes = next;
        result.push(decoded);
    }
    ProjectionControlScanV1::page(result, has_more).map_err(stored_value_error)
}

fn validate_projection_recovery_page_from(
    primary: &RedbReadAccess,
    derived: &redb::ReadTransaction,
    request: &ProjectionRecoveryValidationRequestV1,
) -> Result<ProjectionRecoveryValidationResultV1, StorageError> {
    let controls = derived
        .open_table(PROJECTION_FRONTIER)
        .map_err(table_error)?;
    let markers = derived
        .open_table(PROJECTION_APPLIED)
        .map_err(table_error)?;
    let rows = derived.open_table(PROJECTION_STATE).map_err(table_error)?;
    let control = match read_projection_control(&controls, request.schema().identity()) {
        Ok(control) => control,
        Err(error) if error.kind() == StorageErrorKind::CorruptData => {
            return Ok(redb_projection_recovery_finding(
                request,
                ProjectionRecoveryFindingCodeV1::MalformedDerivedRecord,
            ));
        }
        Err(error) => return Err(error),
    };
    if overlay_head(primary)? != request.expected_authoritative_head()
        || control.as_ref() != Some(request.expected_control())
    {
        return Ok(ProjectionRecoveryValidationResultV1::FenceChanged);
    }

    let base_applied_through =
        if source_base::exists(derived, request.schema().identity(), request.generation())? {
            let budget = riffdb_types::ProjectionSourceWorkingBudgetV1::new();
            let base = source_base::read_read(
                derived,
                request.schema().identity(),
                request.generation(),
                request.expected_position().frontier(),
                &budget,
            )?
            .ok_or_else(corrupt)?;
            Some(base.applied_through())
        } else {
            None
        };
    if request.expected_position().frontier() == FrontierPosition::BeforeFirst {
        if base_applied_through.is_some()
            || projection_marker_namespace_has_any(
                &markers,
                request.schema().identity(),
                request.generation(),
            )?
            || projection_state_namespace_has_any(
                &rows,
                request.schema().identity(),
                request.generation(),
            )?
        {
            return Ok(redb_projection_recovery_finding(
                request,
                ProjectionRecoveryFindingCodeV1::BeforeFirstNotEmpty,
            ));
        }
        return Ok(ProjectionRecoveryValidationResultV1::ExactEnd(
            CleanProjectionGenerationV1::new(
                request.schema().identity().clone(),
                request.expected_position(),
                0,
            ),
        ));
    }

    match request.expected_page() {
        ProjectionRecoveryExpectedPageV1::Markers(expected) => {
            validate_redb_projection_marker_page(
                &markers,
                primary,
                request,
                expected,
                base_applied_through,
            )
        }
        ProjectionRecoveryExpectedPageV1::Rows(expected) => validate_redb_projection_state_page(
            &rows,
            &markers,
            primary,
            request,
            expected,
            base_applied_through,
        ),
    }
}

fn validate_redb_projection_marker_page<M>(
    markers: &M,
    primary: &RedbReadAccess,
    request: &ProjectionRecoveryValidationRequestV1,
    expected: &[StoredProjectionApplyV1],
    base_applied_through: Option<CommitSequence>,
) -> Result<ProjectionRecoveryValidationResultV1, StorageError>
where
    M: ReadableTable<&'static [u8], &'static [u8]>,
{
    let after = match request.continuation() {
        None => None,
        Some(ProjectionRecoveryContinuationV1::Markers { after }) => Some(*after),
        Some(ProjectionRecoveryContinuationV1::Rows { .. }) => {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
    };
    let prefix =
        projection_marker_namespace_prefix(request.schema().identity(), request.generation());
    // D12: a seeded generation must have NO fabricated individual markers at or
    // below its base frontier.
    if let Some(base_seq) = base_applied_through
        && after == Some(base_seq)
    {
        let mut early = markers
            .range((std::ops::Bound::Included(prefix.as_slice()), Unbounded))
            .map_err(precommit_storage_error)?;
        if let Some(entry) = early.next() {
            let (physical_key, _) = entry.map_err(precommit_storage_error)?;
            if physical_key.value().starts_with(&prefix) {
                let key = match riffdb_types::ProjectionApplyKey::from_bytes(
                    physical_key.value().to_vec(),
                ) {
                    Ok(key) => key,
                    Err(_) => {
                        return Ok(redb_projection_recovery_finding(
                            request,
                            ProjectionRecoveryFindingCodeV1::MalformedDerivedRecord,
                        ));
                    }
                };
                if key.commit_sequence() <= base_seq {
                    return Ok(redb_projection_recovery_finding(
                        request,
                        ProjectionRecoveryFindingCodeV1::MarkerSequenceMismatch,
                    ));
                }
            }
        }
    }
    let lower = after.map(|sequence| {
        ProjectionApplyKey::new(
            request.schema().identity().clone(),
            request.generation(),
            sequence,
        )
        .as_bytes()
        .to_vec()
    });
    let bounds = lower.as_deref().map_or(
        (std::ops::Bound::Included(prefix.as_slice()), Unbounded),
        |lower| (Excluded(lower), Unbounded),
    );
    let mut scan = markers.range(bounds).map_err(precommit_storage_error)?;
    let maximum = usize::from(request.limit().get().get());
    let mut actual = Vec::with_capacity(maximum);
    let mut bytes = 0usize;
    let mut has_more = false;
    let mut first_extra = None;
    for entry in &mut scan {
        let (physical_key, encoded) = entry.map_err(precommit_storage_error)?;
        if !physical_key.value().starts_with(&prefix) {
            break;
        }
        let key = match riffdb_types::ProjectionApplyKey::from_bytes(physical_key.value().to_vec())
        {
            Ok(key) => key,
            Err(_) => {
                return Ok(redb_projection_recovery_finding(
                    request,
                    ProjectionRecoveryFindingCodeV1::MalformedDerivedRecord,
                ));
            }
        };
        if actual.len() == maximum {
            has_more = true;
            first_extra = Some(key.commit_sequence());
            break;
        }
        let decoded = match decode_projection_apply_v1(encoded.value()) {
            Ok(decoded) => decoded,
            Err(_) => {
                return Ok(redb_projection_recovery_finding(
                    request,
                    ProjectionRecoveryFindingCodeV1::MalformedDerivedRecord,
                ));
            }
        };
        if decoded.value().key() != &key {
            return Ok(redb_projection_recovery_finding(
                request,
                ProjectionRecoveryFindingCodeV1::MalformedDerivedRecord,
            ));
        }
        let next = bytes
            .checked_add(decoded.encoded_content_charge().get())
            .ok_or_else(corrupt)?;
        if next > riffdb_storage_api::MAX_SCAN_PAGE_BYTES {
            if actual.is_empty() {
                return Err(storage_error(StorageErrorKind::LimitExceeded));
            }
            has_more = true;
            first_extra = Some(key.commit_sequence());
            break;
        }
        bytes = next;
        actual.push(decoded.into_parts().0);
    }
    if actual.len() != expected.len() {
        return Ok(redb_projection_recovery_finding(
            request,
            ProjectionRecoveryFindingCodeV1::MarkerMismatch,
        ));
    }
    let mut next_sequence =
        after.map_or(Some(CommitSequence::first()), CommitSequence::checked_next);
    let frontier = request.expected_position().frontier();
    for (actual, expected) in actual.iter().zip(expected) {
        let sequence = actual.key().commit_sequence();
        if actual.key().identity() != request.schema().identity()
            || actual.key().generation() != request.generation()
            || Some(sequence) != next_sequence
        {
            return Ok(redb_projection_recovery_finding(
                request,
                ProjectionRecoveryFindingCodeV1::MarkerSequenceMismatch,
            ));
        }
        if !sequence_is_at_or_before(sequence, frontier) {
            return Ok(redb_projection_recovery_finding(
                request,
                ProjectionRecoveryFindingCodeV1::MarkerAboveFrontier,
            ));
        }
        if commit_at_access(primary, sequence)?.is_none() {
            return Err(corrupt());
        }
        if actual != expected {
            return Ok(redb_projection_recovery_finding(
                request,
                ProjectionRecoveryFindingCodeV1::MarkerMismatch,
            ));
        }
        next_sequence = sequence.checked_next();
    }
    if has_more {
        if first_extra.is_some_and(|sequence| !sequence_is_at_or_before(sequence, frontier)) {
            return Ok(redb_projection_recovery_finding(
                request,
                ProjectionRecoveryFindingCodeV1::MarkerAboveFrontier,
            ));
        }
        let Some(last) = actual.last() else {
            return Ok(redb_projection_recovery_finding(
                request,
                ProjectionRecoveryFindingCodeV1::MarkerMismatch,
            ));
        };
        return Ok(ProjectionRecoveryValidationResultV1::Page {
            continuation: ProjectionRecoveryContinuationV1::markers(last.key().commit_sequence()),
        });
    }
    let validated_through = actual
        .last()
        .map(|marker| marker.key().commit_sequence())
        .or(after);
    if actual.is_empty()
        && let Some(after_seq) = after
        && base_applied_through != Some(after_seq)
    {
        let anchor_key = ProjectionApplyKey::new(
            request.schema().identity().clone(),
            request.generation(),
            after_seq,
        );
        match read_projection_marker(markers, &anchor_key) {
            Ok(Some(_)) => {}
            Ok(None) => {
                return Ok(redb_projection_recovery_finding(
                    request,
                    ProjectionRecoveryFindingCodeV1::MarkerMismatch,
                ));
            }
            Err(error) if error.kind() == StorageErrorKind::CorruptData => {
                return Ok(redb_projection_recovery_finding(
                    request,
                    ProjectionRecoveryFindingCodeV1::MalformedDerivedRecord,
                ));
            }
            Err(error) => return Err(error),
        }
    }
    if !matches!(
        frontier,
        FrontierPosition::AppliedThrough(frontier) if validated_through == Some(frontier)
    ) {
        return Ok(redb_projection_recovery_finding(
            request,
            ProjectionRecoveryFindingCodeV1::MarkerSequenceMismatch,
        ));
    }
    Ok(ProjectionRecoveryValidationResultV1::Page {
        continuation: ProjectionRecoveryContinuationV1::rows(None, 0),
    })
}

fn validate_redb_projection_state_page<S, M>(
    rows: &S,
    markers: &M,
    primary: &RedbReadAccess,
    request: &ProjectionRecoveryValidationRequestV1,
    expected: &[StoredProjectionStateV1],
    base_applied_through: Option<CommitSequence>,
) -> Result<ProjectionRecoveryValidationResultV1, StorageError>
where
    S: ReadableTable<&'static [u8], &'static [u8]>,
    M: ReadableTable<&'static [u8], &'static [u8]>,
{
    let (after, validated_rows) = match request.continuation() {
        Some(ProjectionRecoveryContinuationV1::Rows {
            after,
            validated_rows,
        }) => (after.as_ref(), *validated_rows),
        None | Some(ProjectionRecoveryContinuationV1::Markers { .. }) => {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
    };
    let prefix = riffdb_types::ProjectionGroupPrefixBuilder::new(
        request.schema().identity().clone(),
        request.generation(),
    )
    .finish();
    let bounds = after.map_or(
        (std::ops::Bound::Included(prefix.as_bytes()), Unbounded),
        |after| (Excluded(after.as_bytes()), Unbounded),
    );
    let mut scan = rows.range(bounds).map_err(precommit_storage_error)?;
    let maximum = usize::from(request.limit().get().get());
    let mut actual = Vec::with_capacity(maximum);
    let mut bytes = 0usize;
    let mut has_more = false;
    for entry in &mut scan {
        let (physical_key, encoded) = entry.map_err(precommit_storage_error)?;
        if !physical_key.value().starts_with(prefix.as_bytes()) {
            break;
        }
        if actual.len() == maximum {
            has_more = true;
            break;
        }
        let key = match decode_projection_group_key(physical_key.value()) {
            Ok(key) => key,
            Err(_) => {
                return Ok(redb_projection_recovery_finding(
                    request,
                    ProjectionRecoveryFindingCodeV1::MalformedDerivedRecord,
                ));
            }
        };
        let decoded = match decode_projection_state_v1(encoded.value(), request.schema()) {
            Ok(decoded) => decoded,
            Err(_) => {
                return Ok(redb_projection_recovery_finding(
                    request,
                    ProjectionRecoveryFindingCodeV1::MalformedDerivedRecord,
                ));
            }
        };
        if decoded.value().key() != &key {
            return Ok(redb_projection_recovery_finding(
                request,
                ProjectionRecoveryFindingCodeV1::MalformedDerivedRecord,
            ));
        }
        let next = bytes
            .checked_add(decoded.encoded_content_charge().get())
            .ok_or_else(corrupt)?;
        if next > riffdb_storage_api::MAX_SCAN_PAGE_BYTES {
            if actual.is_empty() {
                return Err(storage_error(StorageErrorKind::LimitExceeded));
            }
            has_more = true;
            break;
        }
        bytes = next;
        actual.push(decoded.into_parts().0);
    }
    if actual.len() != expected.len() {
        return Ok(redb_projection_recovery_finding(
            request,
            ProjectionRecoveryFindingCodeV1::StateMismatch,
        ));
    }
    let frontier = request.expected_position().frontier();
    for (actual, expected) in actual.iter().zip(expected) {
        if actual.identity() != request.schema().identity()
            || actual.generation() != request.generation()
            || !sequence_is_at_or_before(actual.last_changed_sequence(), frontier)
        {
            return Ok(redb_projection_recovery_finding(
                request,
                ProjectionRecoveryFindingCodeV1::StateLinkMismatch,
            ));
        }
        let covered_by_seed =
            base_applied_through.is_some_and(|base| actual.last_changed_sequence() <= base);
        if !covered_by_seed {
            let marker_key = ProjectionApplyKey::new(
                request.schema().identity().clone(),
                request.generation(),
                actual.last_changed_sequence(),
            );
            match read_projection_marker(markers, &marker_key) {
                Ok(Some(_)) => {}
                Ok(None) => {
                    return Ok(redb_projection_recovery_finding(
                        request,
                        ProjectionRecoveryFindingCodeV1::StateLinkMismatch,
                    ));
                }
                Err(error) if error.kind() == StorageErrorKind::CorruptData => {
                    return Ok(redb_projection_recovery_finding(
                        request,
                        ProjectionRecoveryFindingCodeV1::MalformedDerivedRecord,
                    ));
                }
                Err(error) => return Err(error),
            }
            if commit_at_access(primary, actual.last_changed_sequence())?.is_none()
                && !crate::retention::sequence_covered_by_watermark(
                    actual.last_changed_sequence().get(),
                    crate::retention::watermark_at_access(primary)?,
                )
            {
                return Err(corrupt());
            }
        }
        if actual != expected {
            return Ok(redb_projection_recovery_finding(
                request,
                ProjectionRecoveryFindingCodeV1::StateMismatch,
            ));
        }
    }
    let observed =
        u64::try_from(actual.len()).map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
    let validated_rows = validated_rows
        .checked_add(observed)
        .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
    if has_more {
        let Some(last) = actual.last() else {
            return Ok(redb_projection_recovery_finding(
                request,
                ProjectionRecoveryFindingCodeV1::StateMismatch,
            ));
        };
        return Ok(ProjectionRecoveryValidationResultV1::Page {
            continuation: ProjectionRecoveryContinuationV1::rows(
                Some(last.key().clone()),
                validated_rows,
            ),
        });
    }
    Ok(ProjectionRecoveryValidationResultV1::ExactEnd(
        CleanProjectionGenerationV1::new(
            request.schema().identity().clone(),
            request.expected_position(),
            validated_rows,
        ),
    ))
}

fn projection_state_namespace_prefix(
    identity: &ProjectionIdentity,
    generation: ProjectionGeneration,
) -> Vec<u8> {
    riffdb_types::ProjectionGroupPrefixBuilder::new(identity.clone(), generation)
        .finish()
        .as_bytes()
        .to_vec()
}

fn projection_marker_namespace_prefix(
    identity: &ProjectionIdentity,
    generation: ProjectionGeneration,
) -> Vec<u8> {
    let first = ProjectionApplyKey::new(identity.clone(), generation, CommitSequence::first());
    first.as_bytes()[..first.as_bytes().len() - std::mem::size_of::<u64>()].to_vec()
}

fn projection_marker_namespace_has_any<T>(
    table: &T,
    identity: &ProjectionIdentity,
    generation: ProjectionGeneration,
) -> Result<bool, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    let prefix = projection_marker_namespace_prefix(identity, generation);
    let mut scan = table
        .range(prefix.as_slice()..)
        .map_err(precommit_storage_error)?;
    let Some(entry) = scan.next() else {
        return Ok(false);
    };
    let (key, _) = entry.map_err(precommit_storage_error)?;
    Ok(key.value().starts_with(&prefix))
}

fn projection_state_namespace_has_any<T>(
    table: &T,
    identity: &ProjectionIdentity,
    generation: ProjectionGeneration,
) -> Result<bool, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    let prefix =
        riffdb_types::ProjectionGroupPrefixBuilder::new(identity.clone(), generation).finish();
    let mut scan = table
        .range(prefix.as_bytes()..)
        .map_err(precommit_storage_error)?;
    let Some(entry) = scan.next() else {
        return Ok(false);
    };
    let (key, _) = entry.map_err(precommit_storage_error)?;
    Ok(key.value().starts_with(prefix.as_bytes()))
}

fn redb_projection_recovery_finding(
    request: &ProjectionRecoveryValidationRequestV1,
    code: ProjectionRecoveryFindingCodeV1,
) -> ProjectionRecoveryValidationResultV1 {
    ProjectionRecoveryValidationResultV1::Finding(ProjectionRecoveryFindingV1::new(
        request.schema().identity().clone(),
        request.generation(),
        code,
    ))
}

fn query_ready_projection<T>(
    rows: &T,
    request: &ProjectionQueryRequest,
    control: &StoredProjectionControlV1,
) -> Result<ProjectionQueryResult, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    let published = control.published().ok_or_else(corrupt)?;
    if request.continuation().is_some_and(|continuation| {
        continuation.generation() != published.generation()
            || continuation.observed_frontier() != published.frontier()
    }) {
        return Ok(ProjectionQueryResult::ContinuationInvalidated);
    }
    let prefix = request
        .selector()
        .schema()
        .group_prefix(
            published.generation(),
            request.selector().leading_components(),
        )
        .map_err(request_value_error)?;
    let mut scan = match request.continuation() {
        Some(continuation) => rows
            .range((
                Excluded(continuation.exclusive_last_key().as_bytes()),
                Unbounded,
            ))
            .map_err(precommit_storage_error)?,
        None => rows
            .range(prefix.as_bytes()..)
            .map_err(precommit_storage_error)?,
    };
    let wanted = usize::from(request.limit().get());
    let mut result_rows = Vec::with_capacity(wanted);
    let mut encoded_bytes = 0usize;
    let mut has_more = false;

    for entry in &mut scan {
        let (physical_key, encoded) = entry.map_err(precommit_storage_error)?;
        if !physical_key.value().starts_with(prefix.as_bytes()) {
            break;
        }
        let key = decode_projection_group_key(physical_key.value()).map_err(|_| corrupt())?;
        if key.identity() != request.selector().identity()
            || key.generation() != published.generation()
        {
            return Err(corrupt());
        }
        if !request.selector().matches_trailing_component(&key) {
            continue;
        }
        if result_rows.len() == wanted {
            has_more = true;
            break;
        }
        let decoded = decode_projection_state_v1(encoded.value(), request.selector().schema())?;
        if decoded.value().key() != &key
            || !sequence_is_at_or_before(
                decoded.value().last_changed_sequence(),
                published.frontier(),
            )
        {
            return Err(corrupt());
        }
        let next_bytes = encoded_bytes
            .checked_add(decoded.encoded_content_charge().get())
            .ok_or_else(corrupt)?;
        if next_bytes > riffdb_types::MAX_PROJECTION_QUERY_CONTENT_BYTES {
            if result_rows.is_empty() {
                return Err(storage_error(StorageErrorKind::LimitExceeded));
            }
            has_more = true;
            break;
        }
        encoded_bytes = next_bytes;
        result_rows.push(decoded);
    }
    let next = if has_more {
        let last = result_rows.last().ok_or_else(corrupt)?;
        Some(
            ProjectionLowerContinuation::new(
                request.selector(),
                published.generation(),
                last.value().key().clone(),
                published.frontier(),
            )
            .map_err(stored_value_error)?,
        )
    } else {
        None
    };
    ProjectionQueryResult::ready(
        request,
        published.generation(),
        published.frontier(),
        result_rows,
        next,
    )
    .map_err(stored_value_error)
}

pub(crate) fn read_projection_control<T>(
    table: &T,
    identity: &ProjectionIdentity,
) -> Result<Option<StoredProjectionControlV1>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    let key = ProjectionFrontierKey::new(identity.clone());
    let Some(encoded) = table
        .get(encode_projection_frontier_key(&key))
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    let control = decode_projection_control_v1(encoded.value())?
        .into_parts()
        .0;
    if control.identity() != identity {
        return Err(corrupt());
    }
    Ok(Some(control))
}

pub(crate) fn read_projection_state<T>(
    table: &T,
    schema: &riffdb_storage_api::CheckedProjectionSchema,
    key: &ProjectionGroupKey,
) -> Result<Option<StoredProjectionStateV1>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    let Some(encoded) = table
        .get(encode_projection_group_key(key))
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    let row = decode_projection_state_v1(encoded.value(), schema)?
        .into_parts()
        .0;
    if row.key() != key {
        return Err(corrupt());
    }
    Ok(Some(row))
}

pub(crate) fn read_projection_marker<T>(
    table: &T,
    key: &ProjectionApplyKey,
) -> Result<Option<StoredProjectionApplyV1>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    let Some(encoded) = table
        .get(encode_projection_apply_key(key))
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    let marker = decode_projection_apply_v1(encoded.value())?.into_parts().0;
    if marker.key() != key {
        return Err(corrupt());
    }
    Ok(Some(marker))
}

pub(crate) fn read_commit<T>(
    table: &T,
    events: &impl ReadableTable<&'static [u8], &'static [u8]>,
    sequence: CommitSequence,
) -> Result<Option<StoredCommitRecordV1>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    commit_at(table, events, sequence)
}

pub(super) fn overlay_head(access: &RedbReadAccess) -> Result<FrontierPosition, StorageError> {
    Ok(access.application_frontier()?.map_or(
        FrontierPosition::BeforeFirst,
        FrontierPosition::AppliedThrough,
    ))
}

fn projection_operation_identity(operation: &ProjectionControlOperation) -> &ProjectionIdentity {
    match operation {
        ProjectionControlOperation::CreateInitial { schema } => schema.identity(),
        ProjectionControlOperation::StartInitialScan { expected }
        | ProjectionControlOperation::AllocateRebuild { expected }
        | ProjectionControlOperation::PublishCandidate { expected }
        | ProjectionControlOperation::RecordFailure { expected, .. }
        | ProjectionControlOperation::RecoverDegraded { expected }
        | ProjectionControlOperation::MarkInvalid { expected } => expected.identity(),
    }
}

fn sequence_is_at_or_before(sequence: CommitSequence, frontier: FrontierPosition) -> bool {
    matches!(frontier, FrontierPosition::AppliedThrough(applied) if sequence <= applied)
}

pub(super) fn control_disagrees_with_head(
    control: &StoredProjectionControlV1,
    head: FrontierPosition,
) -> bool {
    [control.published(), control.candidate()]
        .into_iter()
        .flatten()
        .any(|position| match (position.frontier(), head) {
            (FrontierPosition::AppliedThrough(_), FrontierPosition::BeforeFirst) => true,
            (
                FrontierPosition::AppliedThrough(claimed),
                FrontierPosition::AppliedThrough(available),
            ) => claimed > available,
            (FrontierPosition::BeforeFirst, _) => false,
        })
}

fn projection_identity_marker_prefix(identity: &ProjectionIdentity) -> Vec<u8> {
    let first = ProjectionApplyKey::new(
        identity.clone(),
        ProjectionGeneration::first(),
        CommitSequence::first(),
    );
    first.as_bytes()[..first.as_bytes().len() - 16].to_vec()
}

fn projection_identity_state_prefix(identity: &ProjectionIdentity) -> Vec<u8> {
    let prefix = riffdb_types::ProjectionGroupPrefixBuilder::new(
        identity.clone(),
        ProjectionGeneration::first(),
    )
    .finish();
    let bytes = prefix.as_bytes();
    bytes[..bytes.len() - 8].to_vec()
}

pub(super) fn discard_projection_identity(
    transaction: &redb::WriteTransaction,
    identity: &ProjectionIdentity,
) -> Result<(), StorageError> {
    let frontier = ProjectionFrontierKey::new(identity.clone());
    let frontier_key = encode_projection_frontier_key(&frontier);
    {
        let mut controls = transaction
            .open_table(PROJECTION_FRONTIER)
            .map_err(table_error)?;
        let _ = controls
            .remove(frontier_key)
            .map_err(precommit_storage_error)?;
    }
    let marker_prefix = projection_identity_marker_prefix(identity);
    {
        let mut markers = transaction
            .open_table(PROJECTION_APPLIED)
            .map_err(table_error)?;
        markers
            .retain(|key, _| !key.starts_with(&marker_prefix))
            .map_err(precommit_storage_error)?;
    }
    let state_prefix = projection_identity_state_prefix(identity);
    {
        let mut rows = transaction
            .open_table(PROJECTION_STATE)
            .map_err(table_error)?;
        rows.retain(|key, _| !key.starts_with(&state_prefix))
            .map_err(precommit_storage_error)?;
    }
    source_base::delete_identity_bases(transaction, identity)?;
    Ok(())
}

pub(super) fn request_value_error(error: StorageValueError) -> StorageError {
    match error {
        StorageValueError::LimitExceeded | StorageValueError::SizeOverflow => {
            storage_error(StorageErrorKind::LimitExceeded)
        }
        StorageValueError::Empty
        | StorageValueError::NonCanonicalOrder
        | StorageValueError::Duplicate
        | StorageValueError::IdentityMismatch
        | StorageValueError::InvalidShape => storage_error(StorageErrorKind::InvariantViolation),
    }
}

fn stored_value_error(error: StorageValueError) -> StorageError {
    match error {
        StorageValueError::LimitExceeded | StorageValueError::SizeOverflow => {
            storage_error(StorageErrorKind::LimitExceeded)
        }
        StorageValueError::Empty
        | StorageValueError::NonCanonicalOrder
        | StorageValueError::Duplicate
        | StorageValueError::IdentityMismatch
        | StorageValueError::InvalidShape => corrupt(),
    }
}

const fn corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}

/// The multi-command segment fixture, shared with the startup walk tests.
#[cfg(test)]
pub(crate) use tests::{TestDatabasePath, follower_indexes, operational};

#[cfg(test)]
mod tests {
    mod adr0240;
    mod bootstrap_projection;
    pub(crate) mod follower_indexes;
    mod follower_projection;
    mod journaled_transition_receipts;
    mod outbox_claim_group;
    mod outbox_completion;
    #[cfg(target_os = "linux")]
    mod outbox_delivery_native;
    mod outbox_success_and_claim;
    mod projection_batch;
    mod recovery_checkpoint_retention;
    mod source_base;
    use std::num::{NonZeroU16, NonZeroU32};
    use std::path::PathBuf;

    use redb::ReadableTableMetadata;
    use riffdb_contract_compiler::compile_contract_source;
    use riffdb_storage_api::{
        DeclaredOutcome, DurabilityMode, ExecutablePlanRef, OutboxDeliveryStateV1,
        OutboxDestinationIdV1, OutboxRetryV1, ProjectionQuerySelector, ProjectionRowUpdateV1,
        ReadDependencies, StoredReadDependenciesV1, derive_event_hash_v1,
    };
    use riffdb_types::{
        ActorId, ActorKind, AdmittedActorContext, AggregateTypeId, CanonicalInputHash,
        CanonicalRecord, CanonicalValue, CommandId, ContractBundleHash, ContractLineage,
        ContractVersion, DatabaseId, EventTypeId, FieldId, LogicalTime, OutcomeId,
        PartitionKeyBuilder, PlanHash, ProjectionId, ProjectionPlanHash, ProvenanceId, RequestId,
        TenantScope, Timestamp, hash_partition_key,
    };

    use super::*;
    use crate::codec::{
        encode_application_sequence_allocator_v1, encode_commit_record_v1, encode_durable_event_v1,
        encode_outbox_intent_v1, encode_projection_control_v1,
    };
    use crate::layout::{
        COMMITS, EVENTS, META, META_APPLICATION_SEQUENCE, OUTBOX, OUTBOX_STATUS,
        PROJECTION_FRONTIER,
    };
    use crate::store::RedbStore;

    /// Whole-directory scope: the database and every side file it grows live
    /// in one [`crate::test_path::ScopedDirectory`] removed on drop — pass,
    /// fail, or panic.
    pub(crate) struct TestDatabasePath(
        PathBuf,
        // Held only so `Drop` removes the whole scope.
        crate::test_path::ScopedDirectory,
    );

    impl TestDatabasePath {
        fn new(label: &str) -> Self {
            let scope = crate::test_path::ScopedDirectory::new(label);
            Self(scope.join("db.redb"), scope)
        }
    }

    fn uuid_bytes(fill: u8) -> [u8; 16] {
        let mut bytes = [fill; 16];
        bytes[6] = 0x70 | (fill & 0x0f);
        bytes[8] = 0x80 | (fill & 0x3f);
        bytes
    }

    fn database_id() -> DatabaseId {
        DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x11; 10])
            .expect("database ID")
    }

    pub(crate) fn operational(label: &str) -> (TestDatabasePath, RedbOperationalPorts) {
        operational_fixture(label)
    }

    pub(crate) fn operational_hardened(label: &str) -> (TestDatabasePath, RedbOperationalPorts) {
        operational_with_profile(label, crate::RedbCommitProfile::Hardened)
    }

    fn operational_fixture(label: &str) -> (TestDatabasePath, RedbOperationalPorts) {
        operational_with_profile(label, crate::RedbCommitProfile::Standard)
    }

    fn operational_with_profile(
        label: &str,
        profile: crate::RedbCommitProfile,
    ) -> (TestDatabasePath, RedbOperationalPorts) {
        let path = TestDatabasePath::new(label);
        let mut store = RedbStore::open_with_commit_profile(&path.0, profile).expect("open store");
        store
            .initialize_database(database_id())
            .expect("initialize store");
        let dormant = crate::store::RedbDormantPorts {
            shared: store.shared,
        };
        let ports = dormant
            .into_operational_after_catalog_validation()
            .expect("activate test ports");
        (path, ports)
    }

    fn timestamp(seconds: i64) -> Timestamp {
        Timestamp::new(seconds, 0).expect("timestamp")
    }

    fn destination() -> OutboxDestinationIdV1 {
        OutboxDestinationIdV1::new("primary").expect("destination")
    }

    fn projection_identity(seed: u8) -> ProjectionIdentity {
        ProjectionIdentity::new(
            ContractLineage::new(format!("redb-derived-{seed}")).expect("lineage"),
            ProjectionId::first(),
            ProjectionPlanHash::from_bytes([seed; 32]),
        )
    }

    fn recovery_projection_schema() -> riffdb_storage_api::CheckedProjectionSchema {
        let source = "\
contract Recovery version 1 {
  event Source { group: string<16> }
  projection Totals {
    source event Source
    key (group)
    measure total = count()
    frontier transactionally_ordered
  }
}
";
        riffdb_storage_api::CheckedProjectionSchema::new(
            compile_contract_source(source)
                .expect("recovery contract")
                .bound_projection_group_schema(ProjectionId::first())
                .expect("recovery projection"),
        )
    }

    fn recovery_measures(count: u64) -> CanonicalRecord {
        CanonicalRecord::new(vec![(FieldId::first(), CanonicalValue::U64(count))])
            .expect("recovery measures")
    }

    fn command_graph_at(
        sequence: CommitSequence,
        event_count: u32,
    ) -> (StoredCommitRecordV1, Vec<StoredDurableEventV1>) {
        let plan = ExecutablePlanRef::new(
            ContractLineage::new("redb-derived").expect("lineage"),
            ContractVersion::new(1).expect("contract version"),
            ContractBundleHash::from_bytes([0x21; 32]),
            CommandId::first(),
            PlanHash::from_bytes([0x22; 32]),
        );
        let actor = AdmittedActorContext::new(
            ActorId::new("maintainer").expect("actor"),
            ActorKind::Human,
            TenantScope::Global,
            None,
        );
        let sequence_byte = u8::try_from(sequence.get()).unwrap_or(0x40);
        let request_id =
            RequestId::from_bytes(uuid_bytes(sequence_byte.wrapping_add(0x11))).expect("request");
        let provenance_id = ProvenanceId::from_bytes(uuid_bytes(sequence_byte.wrapping_add(0x21)))
            .expect("provenance");
        let logical_time = LogicalTime::new(timestamp(42));
        let mut partition = PartitionKeyBuilder::new(AggregateTypeId::first());
        partition.push_u64(1).expect("partition component");
        let partition_hash = hash_partition_key(partition.finish().expect("partition").as_bytes());
        let events = (0..event_count)
            .map(|ordinal| {
                let event_id = EventId::new(sequence, ordinal);
                let event_type_id = EventTypeId::first();
                let payload = CanonicalRecord::new(Vec::new()).expect("event payload");
                let event_hash =
                    derive_event_hash_v1(event_id, event_type_id, &payload).expect("event hash");
                StoredDurableEventV1::new(event_id, event_type_id, payload, event_hash)
                    .expect("event")
            })
            .collect::<Vec<_>>();
        let event_ids = events
            .iter()
            .map(StoredDurableEventV1::event_id)
            .collect::<Vec<_>>();
        let outcome = DeclaredOutcome::new(
            OutcomeId::first(),
            CanonicalRecord::new(Vec::new()).expect("outcome record"),
        )
        .expect("declared outcome");
        let read_dependencies = StoredReadDependenciesV1::from_live(
            &ReadDependencies::new(Vec::new()).expect("empty dependencies"),
        )
        .expect("stored dependencies");
        let commit = StoredCommitRecordV1::new(
            sequence,
            request_id,
            plan,
            CanonicalInputHash::from_bytes([0x32; 32]),
            actor,
            logical_time,
            partition_hash,
            Vec::new(),
            read_dependencies,
            Vec::new(),
            events.clone(),
            outcome,
            provenance_id,
            event_ids,
            DurabilityMode::Sync,
        )
        .expect("commit");
        (commit, events)
    }

    fn seed_command(
        ports: &RedbOperationalPorts,
        sequence: CommitSequence,
        event_count: u32,
    ) -> Vec<StoredDurableEventV1> {
        let (commit, events) = command_graph_at(sequence, event_count);
        seed_commit(ports, &commit);
        events
    }

    fn seed_commit(ports: &RedbOperationalPorts, commit: &StoredCommitRecordV1) {
        let sequence = commit.commit_sequence();
        let events = commit.events();
        let encoded_commit = encode_commit_record_v1(commit).expect("encode commit");
        let encoded_events = events
            .iter()
            .map(|event| {
                let intent = StoredOutboxIntentV1::new(event.clone());
                (
                    encode_durable_event_v1(event).expect("encode event"),
                    encode_outbox_intent_v1(&intent).expect("encode intent"),
                )
            })
            .collect::<Vec<_>>();
        let access = ports.begin_write().expect("begin seed transaction");
        let transaction = access.transaction().expect("seed transaction");
        {
            let mut commits = transaction.open_table(COMMITS).expect("commit table");
            let key = encode_application_sequence_key(sequence);
            assert!(
                commits
                    .insert(key.as_slice(), encoded_commit.as_bytes())
                    .expect("insert commit")
                    .is_none()
            );
        }
        {
            let next = sequence.checked_next().map_or(
                riffdb_storage_api::ApplicationSequenceAllocator::Exhausted,
                riffdb_storage_api::ApplicationSequenceAllocator::Next,
            );
            let encoded = encode_application_sequence_allocator_v1(next)
                .expect("encode application allocator");
            let mut meta = transaction.open_table(META).expect("meta table");
            meta.insert(META_APPLICATION_SEQUENCE, encoded.as_bytes())
                .expect("advance application allocator");
        }
        {
            let mut event_table = transaction.open_table(EVENTS).expect("event table");
            let mut outbox_table = transaction.open_table(OUTBOX).expect("outbox table");
            for (event, (encoded_event, encoded_intent)) in events.iter().zip(encoded_events.iter())
            {
                let key = encode_event_key(event.event_id());
                assert!(
                    event_table
                        .insert(key.as_slice(), encoded_event.as_bytes())
                        .expect("insert event")
                        .is_none()
                );
                assert!(
                    outbox_table
                        .insert(key.as_slice(), encoded_intent.as_bytes())
                        .expect("insert intent")
                        .is_none()
                );
            }
        }
        // ADR-0420 Amendment 1: each planted intent enters state 1.
        crate::outbox_pending::insert_pending(
            transaction.command_locator_transaction(),
            &events
                .iter()
                .map(|event| encode_event_key(event.event_id()).to_vec())
                .collect::<Vec<_>>(),
        )
        .expect("seed pending-outbox rows");
        access
            .commit_for(RedbTestOperation::CommandBatch)
            .expect("commit seed transaction");
    }

    fn install_control(
        ports: &RedbOperationalPorts,
        physical_identity: &ProjectionIdentity,
        control: &StoredProjectionControlV1,
    ) {
        let encoded = encode_projection_control_v1(control).expect("encode control");
        let key = ProjectionFrontierKey::new(physical_identity.clone());
        let encoded_key = encode_projection_frontier_key(&key);
        let access = ports.begin_derived_write().expect("begin derived control");
        {
            let mut controls = access
                .transaction()
                .expect("derived control transaction")
                .open_table(PROJECTION_FRONTIER)
                .expect("derived control table");
            controls
                .insert(encoded_key, encoded.as_bytes())
                .expect("insert derived control");
        }
        access
            .commit_for(RedbTestOperation::ProjectionMutation)
            .expect("commit derived control");
    }

    // req: OUT-001, OUT-002, TXN-042
    #[test]
    fn armed_projection_control_transition_preserves_public_and_private_roles() {
        let path = TestDatabasePath::new("projection-control-preserving-lane");
        let mut store = RedbStore::open(&path.0).expect("open store");
        store
            .initialize_database(database_id())
            .expect("initialize store");
        let identity = projection_identity(0x30);
        let initial = StoredProjectionControlV1::initial(identity.clone());
        let encoded = encode_projection_control_v1(&initial).expect("encode control");
        let transaction = store
            .shared
            .derived_database()
            .expect("open derived sidecar")
            .begin_write()
            .expect("raw derived setup write");
        transaction
            .open_table(PROJECTION_FRONTIER)
            .expect("control table")
            .insert(
                encode_projection_frontier_key(&ProjectionFrontierKey::new(identity.clone())),
                encoded.as_bytes(),
            )
            .expect("insert pre-activation control");
        transaction.commit().expect("commit pre-activation setup");
        let dormant = crate::store::RedbDormantPorts {
            shared: store.shared,
        };
        let mut ports = dormant
            .into_operational_after_catalog_validation()
            .expect("activate test ports");

        assert!(matches!(
            ports
                .transition_projection_control(ProjectionControlOperation::StartInitialScan {
                    expected: initial,
                })
                .expect("execute real projection control transition"),
            ProjectionControlResult::Updated(_)
        ));
    }

    #[test]
    fn pending_scan_and_status_cas_use_real_envelope_charges() {
        let (_path, mut ports) = operational("outbox-cas");
        let events = seed_command(&ports, CommitSequence::first(), 2);
        let event_ids = events
            .iter()
            .map(StoredDurableEventV1::event_id)
            .collect::<Vec<_>>();
        let limit = OutboxPageLimit::new(NonZeroU16::new(1).expect("nonzero")).expect("limit");

        let PendingOutboxScanV1::Page { items, next_after } = ports
            .scan_pending_outbox(None, limit)
            .expect("first pending page")
        else {
            panic!("two pending rows at limit one must page");
        };
        assert_eq!(next_after, event_ids[0]);
        assert_eq!(items.len(), 1);
        let expected_initial_charge = encode_durable_event_v1(items[0].value().event())
            .expect("encode scanned event")
            .encoded_content_charge()
            .get()
            + encode_outbox_intent_v1(items[0].value().intent())
                .expect("encode scanned intent")
                .encoded_content_charge()
                .get();
        assert_eq!(
            items[0].encoded_content_charge().get(),
            expected_initial_charge
        );

        let claim = OutboxClaimV1::new(
            event_ids[0],
            OutboxStatusObservationV1::AbsentInitialPending,
            destination(),
            timestamp(10),
            timestamp(20),
        )
        .expect("claim");
        let OutboxTransitionResultV1::Applied(delivering) =
            ports.claim_outbox(&claim).expect("apply claim")
        else {
            panic!("claim must apply");
        };
        assert!(matches!(
            delivering.state(),
            OutboxDeliveryStateV1::Delivering { attempt, .. } if attempt.get() == 1
        ));
        assert_eq!(
            ports.claim_outbox(&claim).expect("stale claim"),
            OutboxTransitionResultV1::StateChanged(OutboxStatusObservationV1::Present(
                delivering.clone()
            ))
        );

        let PendingOutboxScanV1::ExactEnd { items } = ports
            .scan_pending_outbox(None, limit)
            .expect("only second event remains pending")
        else {
            panic!("one remaining pending row must reach exact end");
        };
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].value().event_id(), event_ids[1]);

        let retry = OutboxRetryV1::new(delivering, Some(timestamp(30)), None).expect("retry");
        let OutboxTransitionResultV1::Applied(pending) =
            ports.retry_outbox(&retry).expect("apply retry")
        else {
            panic!("retry must apply");
        };
        let two = OutboxPageLimit::new(NonZeroU16::new(2).expect("nonzero")).expect("limit");
        let PendingOutboxScanV1::ExactEnd { items } = ports
            .scan_pending_outbox(None, two)
            .expect("explicit and implicit pending scan")
        else {
            panic!("both pending rows must reach exact end");
        };
        assert_eq!(items.len(), 2);
        assert_eq!(
            items[0].value().status(),
            &OutboxStatusObservationV1::Present(pending.clone())
        );
        let status_charge = encode_outbox_status_v1(&pending)
            .expect("encode pending status")
            .encoded_content_charge()
            .get();
        assert_eq!(
            items[0].encoded_content_charge().get(),
            expected_initial_charge + status_charge
        );
    }

    // req: END-007, END-008
    #[test]
    fn outbox_accelerators_rebuild_every_undelivered_state_after_reopen() {
        let (path, mut ports) = operational("outbox-index-rebuild");
        let events = seed_command(&ports, CommitSequence::first(), 5);
        let event_ids = events
            .iter()
            .map(StoredDurableEventV1::event_id)
            .collect::<Vec<_>>();
        assert_eq!(
            ports
                .shared_ports()
                .pending_outbox_delivery_count()
                .unwrap(),
            5
        );
        let claim = |event_id, started, deadline| {
            OutboxClaimV1::new(
                event_id,
                OutboxStatusObservationV1::AbsentInitialPending,
                destination(),
                timestamp(started),
                timestamp(deadline),
            )
            .expect("claim")
        };
        let delivered = match ports
            .claim_outbox(&claim(event_ids[0], 10, 20))
            .expect("claim")
        {
            OutboxTransitionResultV1::Applied(status) => status,
            result => panic!("unexpected claim result: {result:?}"),
        };
        assert!(matches!(
            ports
                .succeed_outbox(&OutboxSucceedV1::new(delivered, timestamp(21)).expect("success"))
                .expect("success result"),
            OutboxTransitionResultV1::Applied(_)
        ));
        assert_eq!(
            ports
                .shared_ports()
                .pending_outbox_delivery_count()
                .unwrap(),
            4
        );
        assert!(matches!(
            ports
                .claim_outbox(&claim(event_ids[1], 30, 40))
                .expect("delivering claim"),
            OutboxTransitionResultV1::Applied(_)
        ));
        assert!(matches!(
            ports
                .dead_letter_outbox(
                    &OutboxDeadLetterV1::new(
                        event_ids[2],
                        OutboxStatusObservationV1::AbsentInitialPending,
                        Some(destination()),
                        timestamp(50),
                        None,
                    )
                    .expect("dead letter")
                )
                .expect("dead-letter result"),
            OutboxTransitionResultV1::Applied(_)
        ));
        let explicit_pending = match ports
            .claim_outbox(&claim(event_ids[3], 60, 70))
            .expect("claim")
        {
            OutboxTransitionResultV1::Applied(status) => status,
            result => panic!("unexpected claim result: {result:?}"),
        };
        assert!(matches!(
            ports
                .retry_outbox(
                    &OutboxRetryV1::new(explicit_pending, Some(timestamp(80)), None)
                        .expect("retry")
                )
                .expect("retry result"),
            OutboxTransitionResultV1::Applied(_)
        ));
        drop(ports);

        let store = RedbStore::open(&path.0).expect("reopen store");
        let dormant = crate::store::RedbDormantPorts {
            shared: store.shared,
        };
        let reopened = dormant
            .into_operational_after_catalog_validation()
            .expect("rebuild transient indexes");
        let limit = OutboxPageLimit::new(NonZeroU16::new(5).expect("nonzero")).expect("limit");
        let PendingOutboxScanV1::ExactEnd { items } = reopened
            .scan_pending_outbox(None, limit)
            .expect("scan rebuilt pending index")
        else {
            panic!("explicit and absent pending rows reach exact end");
        };
        assert_eq!(
            items
                .iter()
                .map(|item| item.value().event_id())
                .collect::<Vec<_>>(),
            vec![event_ids[3], event_ids[4]]
        );
        let undelivered = reopened
            .scan_undelivered_outbox_statuses(UndeliveredOutboxStatusScanRequestV1::initial(
                None, limit,
            ))
            .expect("scan rebuilt undelivered index");
        assert_eq!(
            undelivered
                .items()
                .iter()
                .map(|item| item.value().event_id())
                .collect::<Vec<_>>(),
            event_ids[1..].to_vec()
        );
        assert_eq!(undelivered.continuation(), None);
        assert_eq!(
            reopened
                .shared_ports()
                .pending_outbox_delivery_count()
                .unwrap(),
            4
        );
    }

    // req: END-007, END-008
    #[test]
    fn malformed_delivery_status_is_typed_corruption_without_blocking_core_activation() {
        let (path, ports) = operational("outbox-index-degraded");
        let event_id = seed_command(&ports, CommitSequence::first(), 1)[0].event_id();
        let access = ports.begin_write().expect("begin corruption transaction");
        {
            let mut statuses = access
                .transaction()
                .expect("corruption transaction")
                .open_table(OUTBOX_STATUS)
                .expect("status table");
            let key = encode_event_key(event_id);
            statuses
                .insert(key.as_slice(), b"not-a-stored-envelope".as_slice())
                .expect("insert malformed derived status");
        }
        access.commit().expect("commit derived corruption");
        drop(ports);

        let store = RedbStore::open(&path.0).expect("reopen store");
        let dormant = crate::store::RedbDormantPorts {
            shared: store.shared,
        };
        let reopened = dormant
            .into_operational_after_catalog_validation()
            .expect("derived corruption does not block core activation");
        let transaction = reopened.begin_read().expect("core read remains available");
        let commits = transaction.open_table(COMMITS).expect("commit table");
        let key = encode_application_sequence_key(CommitSequence::first());
        assert!(commits.get(key.as_slice()).expect("read commit").is_some());
        drop(commits);
        drop(transaction);

        // ADR-0420 Amendment 1: no in-memory index exists to degrade. The
        // durable pending row still names the event, and reading its
        // malformed status is typed corruption, never absence.
        let limit = OutboxPageLimit::new(NonZeroU16::MIN).expect("limit");
        assert_eq!(
            reopened
                .scan_pending_outbox(None, limit)
                .expect_err("a malformed status is corrupt")
                .kind(),
            StorageErrorKind::CorruptData
        );
        assert_eq!(
            reopened
                .shared_ports()
                .pending_outbox_delivery_count()
                .expect("the count reads only pending-outbox rows"),
            1
        );
        assert_eq!(
            reopened
                .scan_undelivered_outbox_statuses(UndeliveredOutboxStatusScanRequestV1::initial(
                    None, limit
                ),)
                .expect_err("a malformed undelivered status is corrupt")
                .kind(),
            StorageErrorKind::CorruptData
        );
    }

    #[test]
    fn missing_or_nonreciprocal_outbox_authority_never_repairs_state() {
        let (_path, mut ports) = operational("outbox-corruption");
        let missing = EventId::new(CommitSequence::first(), 0);
        let claim = OutboxClaimV1::new(
            missing,
            OutboxStatusObservationV1::AbsentInitialPending,
            destination(),
            timestamp(10),
            timestamp(20),
        )
        .expect("claim");
        assert_eq!(
            ports.claim_outbox(&claim).expect("missing authority"),
            OutboxTransitionResultV1::AuthoritativeIntentMissing
        );
        {
            let transaction = ports.begin_read().expect("read transaction");
            let statuses = transaction.open_table(OUTBOX_STATUS).expect("status table");
            assert!(statuses.is_empty().expect("empty status table"));
        }

        let event_id = seed_command(&ports, CommitSequence::first(), 1)[0].event_id();
        let access = ports.begin_write().expect("begin corruption transaction");
        {
            let mut commits = access
                .transaction()
                .expect("transaction")
                .open_table(COMMITS)
                .expect("commit table");
            let key = encode_application_sequence_key(CommitSequence::first());
            assert!(
                commits
                    .remove(key.as_slice())
                    .expect("remove authoritative commit")
                    .is_some()
            );
        }
        access.commit().expect("commit test corruption");
        assert_eq!(
            ports
                .read_outbox_status(event_id)
                .expect_err("orphan event and intent must fail")
                .kind(),
            StorageErrorKind::CorruptData
        );
        let transaction = ports.begin_read().expect("post-error read");
        let events = transaction.open_table(EVENTS).expect("event table");
        let intents = transaction.open_table(OUTBOX).expect("outbox table");
        let key = encode_event_key(event_id);
        assert!(events.get(key.as_slice()).expect("read event").is_some());
        assert!(intents.get(key.as_slice()).expect("read intent").is_some());
    }

    #[test]
    fn projection_control_cas_status_and_invalid_transition_are_atomic() {
        let (_path, mut ports) = operational("projection-control");
        seed_command(&ports, CommitSequence::first(), 0);
        let identity = projection_identity(0x31);
        let initial = StoredProjectionControlV1::initial(identity.clone());
        install_control(&ports, &identity, &initial);

        let status = ports
            .read_projection_status(&identity)
            .expect("projection status");
        assert_eq!(status.lifecycle(), ProjectionLifecycleV1::Building);
        assert_eq!(status.candidate(), initial.candidate());
        assert_eq!(
            status.authoritative_head(),
            FrontierPosition::AppliedThrough(CommitSequence::first())
        );

        let ProjectionControlResult::Updated(catching_up) = ports
            .transition_projection_control(ProjectionControlOperation::StartInitialScan {
                expected: initial.clone(),
            })
            .expect("start initial scan")
        else {
            panic!("start transition must update");
        };
        assert_eq!(catching_up.lifecycle(), ProjectionLifecycleV1::CatchingUp);
        assert_eq!(
            ports
                .transition_projection_control(ProjectionControlOperation::StartInitialScan {
                    expected: initial,
                })
                .expect("stale control CAS"),
            ProjectionControlResult::StateChanged
        );
        assert_eq!(
            ports
                .transition_projection_control(ProjectionControlOperation::PublishCandidate {
                    expected: catching_up.clone(),
                })
                .expect_err("before-first candidate is behind head")
                .kind(),
            StorageErrorKind::InvariantViolation
        );
        let retained = ports
            .read_projection_status(&identity)
            .expect("retained status after rejected publication");
        assert_eq!(retained.lifecycle(), ProjectionLifecycleV1::CatchingUp);
        assert_eq!(retained.candidate(), catching_up.candidate());
    }

    #[test]
    fn projection_control_key_payload_mismatch_is_corruption() {
        let (_path, ports) = operational("projection-key-mismatch");
        let physical_identity = projection_identity(0x41);
        let payload_identity = projection_identity(0x42);
        let payload = StoredProjectionControlV1::initial(payload_identity);
        install_control(&ports, &physical_identity, &payload);

        assert_eq!(
            ports
                .read_projection_status(&physical_identity)
                .expect_err("physical and repeated identities must agree")
                .kind(),
            StorageErrorKind::CorruptData
        );
    }

    #[test]
    fn projection_recovery_survives_reopen_and_fails_closed_on_corruption_or_fence_change() {
        let (path, mut ports) = operational("projection-recovery");
        let sequence = CommitSequence::first();
        seed_command(&ports, sequence, 0);
        let schema = recovery_projection_schema();
        let generation = ProjectionGeneration::first();
        let initial = StoredProjectionControlV1::new(
            schema.identity().clone(),
            generation,
            None,
            Some(riffdb_storage_api::ProjectionGenerationPosition::new(
                generation,
                FrontierPosition::BeforeFirst,
            )),
            None,
            ProjectionLifecycleV1::CatchingUp,
            None,
        )
        .expect("catching-up control");
        install_control(&ports, schema.identity(), &initial);
        let key = schema
            .group_key(
                generation,
                &[CanonicalValue::string("group-a").expect("group value")],
            )
            .expect("projection group key");
        let measures = recovery_measures(1);
        let apply = ProjectionApplyRequestV1::new(
            schema.clone(),
            generation,
            sequence,
            FrontierPosition::BeforeFirst,
            vec![
                ProjectionRowUpdateV1::new(
                    &schema,
                    key.clone(),
                    ProjectionRowPrior::Absent,
                    measures.clone(),
                )
                .expect("projection update"),
            ],
        )
        .expect("projection apply");
        let ProjectionApplyResult::Applied { marker, control } =
            ports.apply_projection(&apply).expect("apply projection")
        else {
            panic!("projection apply must advance the retained candidate");
        };
        let expected_row =
            StoredProjectionStateV1::new(&schema, key, measures, sequence).expect("expected row");
        let other_control = StoredProjectionControlV1::initial(projection_identity(0x52));
        install_control(&ports, other_control.identity(), &other_control);
        drop(ports);

        let store = RedbStore::open(&path.0).expect("reopen store");
        let dormant = crate::store::RedbDormantPorts {
            shared: store.shared,
        };
        let reopened = dormant
            .into_operational_after_catalog_validation()
            .expect("activate reopened projection store");
        let one = ProjectionRecoveryPageLimit::new(NonZeroU16::MIN).expect("one-row limit");
        let mut ordered = [control.clone(), other_control];
        ordered.sort_by(|left, right| {
            ProjectionFrontierKey::new(left.identity().clone())
                .as_bytes()
                .cmp(ProjectionFrontierKey::new(right.identity().clone()).as_bytes())
        });
        let ProjectionControlScanV1::Page {
            controls,
            next_after,
        } = reopened
            .scan_projection_controls(None, one)
            .expect("first control page")
        else {
            panic!("two controls at limit one must page");
        };
        assert_eq!(controls[0].value(), &ordered[0]);
        assert_eq!(&next_after, ordered[0].identity());
        let ProjectionControlScanV1::ExactEnd { controls } = reopened
            .scan_projection_controls(Some(&next_after), one)
            .expect("final control page")
        else {
            panic!("second control must reach exact end");
        };
        assert_eq!(controls[0].value(), &ordered[1]);

        let head = FrontierPosition::AppliedThrough(sequence);
        let marker_request = ProjectionRecoveryValidationRequestV1::new(
            schema.clone(),
            control.clone(),
            head,
            generation,
            one,
            None,
            ProjectionRecoveryExpectedPageV1::markers(vec![marker.clone()]),
        )
        .expect("marker request");
        let ProjectionRecoveryValidationResultV1::Page { continuation } = reopened
            .validate_projection_recovery_page(&marker_request)
            .expect("validate persisted marker")
        else {
            panic!("marker exact end must advance to state validation");
        };
        let row_request = ProjectionRecoveryValidationRequestV1::new(
            schema.clone(),
            control.clone(),
            head,
            generation,
            one,
            Some(continuation),
            ProjectionRecoveryExpectedPageV1::rows(vec![expected_row]),
        )
        .expect("row request");
        let ProjectionRecoveryValidationResultV1::ExactEnd(clean) = reopened
            .validate_projection_recovery_page(&row_request)
            .expect("validate persisted row")
        else {
            panic!("matching replay evidence must reach exact end");
        };
        assert_eq!(clean.position(), control.candidate().expect("candidate"));
        assert_eq!(clean.state_rows(), 1);

        let selector =
            ProjectionQuerySelector::new(schema.clone(), Vec::new()).expect("query selector");
        let query =
            ProjectionQueryRequest::new(selector, NonZeroU16::MIN, None).expect("projection query");
        assert_eq!(
            reopened
                .query_projection(&query)
                .expect("query retained catching-up projection"),
            ProjectionQueryResult::Degraded {
                generation: Some(generation),
                current: head,
                reason: ProjectionUnavailableReason::Building,
            }
        );

        let access = reopened
            .begin_derived_write()
            .expect("begin derived corruption transaction");
        {
            let mut markers = access
                .transaction()
                .expect("corruption transaction")
                .open_table(PROJECTION_APPLIED)
                .expect("marker table");
            markers
                .insert(
                    encode_projection_apply_key(marker.key()),
                    b"malformed-projection-marker".as_slice(),
                )
                .expect("corrupt marker");
        }
        access
            .commit_for(RedbTestOperation::ProjectionMutation)
            .expect("commit derived corruption");
        assert!(matches!(
            reopened
                .validate_projection_recovery_page(&marker_request)
                .expect("malformed marker is a derived finding"),
            ProjectionRecoveryValidationResultV1::Finding(finding)
                if finding.code() == ProjectionRecoveryFindingCodeV1::MalformedDerivedRecord
        ));

        seed_command(
            &reopened,
            CommitSequence::new(2).expect("second sequence"),
            0,
        );
        assert_eq!(
            reopened
                .validate_projection_recovery_page(&marker_request)
                .expect("stale head fence"),
            ProjectionRecoveryValidationResultV1::FenceChanged
        );
    }

    #[test]
    fn outbox_attempts_remain_nonzero_after_durable_round_trip() {
        let (_path, mut ports) = operational("outbox-attempt");
        let event_id = seed_command(&ports, CommitSequence::first(), 1)[0].event_id();
        let claim = OutboxClaimV1::new(
            event_id,
            OutboxStatusObservationV1::AbsentInitialPending,
            destination(),
            timestamp(10),
            timestamp(20),
        )
        .expect("claim");
        let OutboxTransitionResultV1::Applied(status) =
            ports.claim_outbox(&claim).expect("claim outbox")
        else {
            panic!("claim must apply");
        };
        assert!(matches!(
            status.state(),
            OutboxDeliveryStateV1::Delivering { attempt, .. }
                if *attempt == NonZeroU32::new(1).expect("nonzero")
        ));
        assert_eq!(
            ports.read_outbox_status(event_id).expect("read status"),
            OutboxStatusReadResultV1::Status(OutboxStatusObservationV1::Present(status))
        );
    }
}
