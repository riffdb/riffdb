//! One outbox status write: a closed journal frame under the Standard
//! profile, the captured Immediate transaction under Hardened (`ADR-0418`
//! decisions 1, 3 and 8).

use super::*;
use crate::journal::transition_kill::TransitionLabel;
use crate::store::{JournaledTransition, RedbWriteAccess};

pub(super) struct OutboxWrite<'a> {
    ports: &'a RedbOperationalPorts,
    access: RedbWriteAccess,
    /// The composite view a journaled write sequences against; `None` for
    /// the Hardened direct transaction.
    sequenced: Option<RedbReadAccess>,
    /// The command segments this write decoded: its own memo, or the
    /// dispatch page's, which its claim and success writes share.
    segments: Segments<'a>,
    /// The memo's decodes when this write began, for the frame census.
    decodes_before: usize,
    staged: usize,
    /// When the writer lease was taken, for the outbox frame census.
    held: std::time::Instant,
}

impl<'a> OutboxWrite<'a> {
    /// Begins a write that decodes command segments through `page`, the
    /// open dispatch page's memo, or through its own memo when none is open.
    pub(super) fn begin(
        ports: &'a RedbOperationalPorts,
        page: Option<&'a SegmentMemo>,
    ) -> Result<Self, StorageError> {
        ports.refuse_transition_on_follower()?;
        let (access, sequenced) = if ports.standard_writer_journal_enabled() {
            // Under Standard there is no direct fallback: a fenced store
            // refuses the transition with the fence's cause (`ADR-0420`
            // decision 8), a not yet open journal `Unavailable`.
            let access = ports.begin_deferred_service_audit_write()?;
            let sequenced = access.sequenced_view()?;
            (access, Some(sequenced))
        } else {
            let access = ports.begin_attributed_write(
                riffdb_storage_api::ChangelogAttributionV3::OutboxTransition,
            )?;
            (access, None)
        };
        let segments = page.map_or_else(|| Segments::Own(SegmentMemo::default()), Segments::Page);
        Ok(Self {
            ports,
            access,
            sequenced,
            decodes_before: segments.memo().decodes(),
            segments,
            staged: 0,
            held: std::time::Instant::now(),
        })
    }

    /// The event, intent and status this write observes for `event_id`, or
    /// `None` when its authoritative intent is missing.
    pub(super) fn observe(
        &self,
        event_id: EventId,
    ) -> Result<Option<ReciprocalOutboxItem>, StorageError> {
        if let Some(view) = &self.sequenced {
            let began = std::time::Instant::now();
            let observed = reciprocal_outbox_item_access(view, event_id, self.segments.memo());
            crate::outbox_frame_census::FRAMES.span(
                crate::outbox_frame_census::Phase::Observe,
                began,
                std::time::Instant::now(),
            );
            return observed;
        }
        let transaction = self.access.transaction()?;
        let events = transaction.open_table(EVENTS).map_err(table_error)?;
        let intents = transaction.open_table(OUTBOX).map_err(table_error)?;
        let statuses = transaction.open_table(OUTBOX_STATUS).map_err(table_error)?;
        let commits = transaction.open_table(COMMITS).map_err(table_error)?;
        reciprocal_outbox_item(self.ports, &events, &intents, &statuses, &commits, event_id)
    }

    /// Writes `updated` over the exact `expected` status: its prior value is
    /// the expected bytes, or absent for an initial pending event.
    pub(super) fn put(
        &mut self,
        expected: &OutboxStatusObservationV1,
        updated: &StoredOutboxStatusV1,
    ) -> Result<(), StorageError> {
        let event_id = updated.event_id();
        let encoded = encode_outbox_status_v1(updated)?;
        let key = encode_event_key(event_id).to_vec();
        if self.sequenced.is_some() {
            let prior = self
                .access
                .read_command_value(JournalTable::OutboxStatus, &key)?;
            require_prior(expected, prior.as_deref(), event_id)?;
            self.access.put_proven_command_value(
                JournalTable::OutboxStatus,
                key,
                prior,
                encoded,
            )?;
        } else {
            let transaction = self.access.transaction()?;
            let mut statuses = transaction.open_table(OUTBOX_STATUS).map_err(table_error)?;
            let previous = statuses
                .insert(key.as_slice(), encoded.as_bytes())
                .map_err(precommit_storage_error)?
                .map(|previous| previous.value().to_vec());
            drop(statuses);
            require_prior(expected, previous.as_deref(), event_id)?;
            // ADR-0420 Amendment 1: the direct transition moves the event's
            // pending-outbox row in this same transaction, outside capture.
            crate::outbox_pending::apply_status_change(
                transaction.command_locator_transaction(),
                &key,
                previous.as_deref(),
                Some(encoded.as_bytes()),
            )?;
        }
        self.staged += 1;
        Ok(())
    }

    /// Discards this write; nothing is staged in the journal or redb.
    pub(super) fn abort(self) -> Result<(), StorageError> {
        self.access.abort()
    }

    /// Commits every staged status as one transition each; each status put
    /// moves its event's `OUTBOX_PENDING` row in the same frame's derived
    /// overlay entries, or in the direct transaction (ADR-0420 Amendment 1).
    /// `combined` names a combined frame's success and claim counts, for its
    /// census. Returns only once the write is durable and visible.
    pub(super) fn commit(
        self,
        label: TransitionLabel,
        combined: Option<(usize, usize)>,
    ) -> Result<(), StorageError> {
        if self.staged == 0 {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if self.sequenced.is_some() {
            let census = &crate::outbox_frame_census::FRAMES;
            census.span(
                crate::outbox_frame_census::Phase::Stage,
                self.held,
                std::time::Instant::now(),
            );
            let staged = self.staged;
            census.observe_decodes(
                self.segments
                    .memo()
                    .decodes()
                    .saturating_sub(self.decodes_before),
            );
            self.access
                .submit_journaled_transition(JournaledTransition::Outbox {
                    count: staged,
                    label,
                })?;
            match combined {
                Some((successes, claims)) => census.combined(successes, claims),
                None => census.frame(label, staged),
            }
            Ok(())
        } else {
            self.access.commit_for(RedbTestOperation::OutboxTransition)
        }
    }
}

/// The stored prior must be exactly the observed one.
fn require_prior(
    expected: &OutboxStatusObservationV1,
    prior: Option<&[u8]>,
    event_id: EventId,
) -> Result<(), StorageError> {
    match (expected, prior) {
        (OutboxStatusObservationV1::AbsentInitialPending, None) => Ok(()),
        (OutboxStatusObservationV1::Present(expected), Some(prior)) => {
            let prior = decode_outbox_status_v1(prior)?.into_parts().0;
            if &prior == expected && prior.event_id() == event_id {
                Ok(())
            } else {
                Err(corrupt())
            }
        }
        (
            OutboxStatusObservationV1::AbsentInitialPending | OutboxStatusObservationV1::Present(_),
            None | Some(_),
        ) => Err(corrupt()),
    }
}

/// The segment memo one outbox write decodes through.
enum Segments<'a> {
    /// The write's own memo, dropped with it.
    Own(SegmentMemo),
    /// The open dispatch page's memo (`RedbOutboxPorts::begin_outbox_page`).
    Page(&'a SegmentMemo),
}

impl Segments<'_> {
    fn memo(&self) -> &SegmentMemo {
        match self {
            Self::Own(memo) => memo,
            Self::Page(memo) => memo,
        }
    }
}
