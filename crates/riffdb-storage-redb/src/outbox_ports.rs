//! Restricted native dispatcher handle over an activated database.
//!
//! Admission can wait for checkpoints without retaining the server's port
//! bundle lock. Every transition still uses the same sole FIFO mutation gate,
//! canonical validation, captured Immediate transaction and commit fencing.

use std::sync::Arc;

use riffdb_storage_api::{
    OutboxClaimV1, OutboxDeadLetterV1, OutboxPageLimit, OutboxRenewV1, OutboxRepository,
    OutboxRetryV1, OutboxStatusObservationV1, OutboxStatusReadResultV1, OutboxSucceedV1,
    OutboxTransitionResultV1, PendingOutboxScanV1, StorageError,
    UndeliveredOutboxStatusScanRequestV1, UndeliveredOutboxStatusScanV1,
};
use riffdb_types::EventId;

use crate::RedbOperationalPorts;
use crate::command_authority::SegmentMemo;
use crate::journal::transition_kill::TransitionLabel;

/// Move-only native outbox capability obtained from the activated storage bundle.
///
/// This is a server composition port, not an application write interface.
/// It exposes no command, administration or raw transaction authority.
///
/// ```compile_fail
/// fn requires_clone<T: Clone>() {}
/// requires_clone::<riffdb_storage_redb::RedbOutboxPorts>();
/// ```
pub struct RedbOutboxPorts {
    ports: RedbOperationalPorts,
    /// The open dispatch scope's decoded command segments (`ADR-0418`
    /// decision 3): at most two pages' segments within a byte cap, matched
    /// on the exact row bytes each scan and write re-reads. When a page ends
    /// only the next page's segments are kept, for its success; the rest are
    /// dropped.
    page: Option<SegmentMemo>,
}

impl RedbOperationalPorts {
    /// Obtains the narrow dispatcher capability over this activated database.
    /// Mutation ownership remains in the existing storage transaction states.
    #[must_use]
    pub fn outbox_ports(&self) -> RedbOutboxPorts {
        RedbOutboxPorts {
            ports: RedbOperationalPorts {
                shared: Arc::clone(&self.shared),
            },
            page: None,
        }
    }
}

impl OutboxRepository for RedbOutboxPorts {
    fn begin_outbox_page(&mut self) {
        if self.page.is_none() {
            self.page = Some(SegmentMemo::page());
        }
    }

    fn end_outbox_page(&mut self, next: &[EventId]) {
        match &self.page {
            Some(page) if !next.is_empty() => {
                let commits = next
                    .iter()
                    .map(|event| event.commit_sequence())
                    .collect::<Vec<_>>();
                page.retain_commits(&commits);
            }
            Some(_) | None => self.page = None,
        }
    }

    fn supports_outbox_claim_groups(&self) -> bool {
        OutboxRepository::supports_outbox_claim_groups(&self.ports)
    }

    fn claim_outbox_group(
        &mut self,
        group: &riffdb_storage_api::OutboxClaimGroupV1,
    ) -> Result<riffdb_storage_api::OutboxClaimGroupResultV1, StorageError> {
        self.ports.claim_outbox_group_in(group, self.page.as_ref())
    }

    fn supports_outbox_succeed_groups(&self) -> bool {
        OutboxRepository::supports_outbox_succeed_groups(&self.ports)
    }

    fn succeed_outbox_group(
        &mut self,
        group: &riffdb_storage_api::OutboxSucceedGroupV1,
    ) -> Result<riffdb_storage_api::OutboxSucceedGroupResultV1, StorageError> {
        self.ports
            .succeed_outbox_group_in(group, self.page.as_ref())
    }

    fn supports_outbox_succeed_and_claim(&self) -> bool {
        OutboxRepository::supports_outbox_succeed_and_claim(&self.ports)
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
        self.ports
            .succeed_and_claim_outbox_in(successes, claims, self.page.as_ref())
    }

    fn has_undelivered_outbox(&self) -> Result<bool, StorageError> {
        OutboxRepository::has_undelivered_outbox(&self.ports)
    }

    fn read_outbox_status(
        &self,
        event_id: EventId,
    ) -> Result<OutboxStatusReadResultV1, StorageError> {
        OutboxRepository::read_outbox_status(&self.ports, event_id)
    }

    fn scan_pending_outbox(
        &self,
        after: Option<EventId>,
        limit: OutboxPageLimit,
    ) -> Result<PendingOutboxScanV1, StorageError> {
        match &self.page {
            Some(page) => self.ports.scan_pending_outbox_in(after, limit, page),
            None => OutboxRepository::scan_pending_outbox(&self.ports, after, limit),
        }
    }

    fn scan_undelivered_outbox_statuses(
        &self,
        request: UndeliveredOutboxStatusScanRequestV1,
    ) -> Result<UndeliveredOutboxStatusScanV1, StorageError> {
        OutboxRepository::scan_undelivered_outbox_statuses(&self.ports, request)
    }

    fn claim_outbox(
        &mut self,
        transition: &OutboxClaimV1,
    ) -> Result<OutboxTransitionResultV1, StorageError> {
        self.ports.transition_outbox(
            transition.event_id(),
            transition.expected(),
            transition.updated(),
            TransitionLabel::Claim,
            self.page.as_ref(),
        )
    }

    fn renew_outbox(
        &mut self,
        transition: &OutboxRenewV1,
    ) -> Result<OutboxTransitionResultV1, StorageError> {
        self.ports.transition_outbox(
            transition.event_id(),
            &OutboxStatusObservationV1::Present(transition.expected().clone()),
            transition.updated(),
            TransitionLabel::Renew,
            self.page.as_ref(),
        )
    }

    fn succeed_outbox(
        &mut self,
        transition: &OutboxSucceedV1,
    ) -> Result<OutboxTransitionResultV1, StorageError> {
        self.ports.transition_outbox(
            transition.event_id(),
            &OutboxStatusObservationV1::Present(transition.expected().clone()),
            transition.updated(),
            TransitionLabel::Success,
            self.page.as_ref(),
        )
    }

    fn retry_outbox(
        &mut self,
        transition: &OutboxRetryV1,
    ) -> Result<OutboxTransitionResultV1, StorageError> {
        self.ports.transition_outbox(
            transition.event_id(),
            &OutboxStatusObservationV1::Present(transition.expected().clone()),
            transition.updated(),
            TransitionLabel::Retry,
            self.page.as_ref(),
        )
    }

    fn dead_letter_outbox(
        &mut self,
        transition: &OutboxDeadLetterV1,
    ) -> Result<OutboxTransitionResultV1, StorageError> {
        self.ports.transition_outbox(
            transition.event_id(),
            transition.expected(),
            transition.updated(),
            TransitionLabel::DeadLetter,
            self.page.as_ref(),
        )
    }
}
