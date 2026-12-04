//! Rebuildable operational accelerators derived from authoritative tables.
//!
//! Command locators are durable `COMMAND_LOCATORS` rows read through the
//! reader's own composite view (ADR-0420 decision 4); no locator directory
//! lives here. Event-route pages are per-request reads of that same view. Only
//! the outbox membership sets remain in memory, built lazily off readiness.

use std::collections::BTreeSet;
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use riffdb_storage_api::{
    CommandDerivedIndexKindV1, CommandDerivedMemberV1, EventRouteUpperFenceV1,
    OutboxDeliveryStateV1, StorageError, StorageErrorKind, StoredCommandCapsuleV2,
    StoredCommandSegmentV1, StoredEventRouteV1,
};
use riffdb_types::{CommitSequence, EventId, PartitionKeyHash};

use crate::codec::{decode_event_route_v1, decode_outbox_status_v1};
use crate::journal::JournalTable;
use crate::keys::{
    decode_event_key, encode_audit_by_request_key, encode_audit_key, encode_event_key,
    encode_event_route_key, encode_idempotency_key, encode_provenance_key,
};
use crate::store::RedbReadAccess;

/// Interim in-memory outbox membership (ADR-0420's Scale test is pending the
/// coordinator's ruling on its durable source). Each set is `None` when its
/// membership is unknown, which callers report as unavailable, never empty.
pub(crate) struct TransientIndexes {
    outbox_intents: Option<BTreeSet<EventId>>,
    pending_outbox: Option<BTreeSet<EventId>>,
    undelivered_outbox: Option<BTreeSet<EventId>>,
}

/// Exact empty membership, for a store holding no command or outbox row.
impl Default for TransientIndexes {
    fn default() -> Self {
        Self {
            outbox_intents: Some(BTreeSet::new()),
            pending_outbox: Some(BTreeSet::new()),
            undelivered_outbox: Some(BTreeSet::new()),
        }
    }
}

type EventRoutePage = Result<(EventRouteUpperFenceV1, Vec<StoredEventRouteV1>, bool), StorageError>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CommandDerivedLocator {
    pub(crate) segment_first: CommitSequence,
    pub(crate) command_ordinal: u16,
    pub(crate) member_ordinal: u16,
    pub(crate) member: CommandDerivedMemberV1,
}

/// Publications buffered while one outbox build scans its captured view.
/// Past this bound the build is abandoned and a later request retries.
pub(crate) const MAX_BUFFERED_OUTBOX_DELTAS: usize = 65_536;

#[derive(Default)]
#[allow(clippy::large_enum_variant)] // Ready is the one long-lived state; boxing adds read indirection.
pub(crate) enum TransientIndexState {
    /// Nothing built and nothing requested. Publications are not retained.
    #[default]
    Dormant,
    /// A builder was started but has not captured its view; publications are
    /// not retained because the view it captures will already contain them.
    Requested,
    /// A builder captured its view; every later publication is buffered here
    /// in publication order and applied when the build finishes.
    Building {
        deltas: Vec<TransientIndexDelta>,
        abandoned: Arc<AtomicBool>,
    },
    Ready(TransientIndexes),
    /// A failed publication left membership unknown; it stays unavailable.
    Invalid,
}

impl TransientIndexState {
    /// Applies or buffers one durable publication, in publication order.
    pub(crate) fn publish(&mut self, delta: TransientIndexDelta) {
        match self {
            Self::Ready(indexes) => indexes.apply_disposable_delta(delta),
            Self::Building { deltas, abandoned } => {
                if deltas.len() >= MAX_BUFFERED_OUTBOX_DELTAS {
                    abandoned.store(true, Ordering::Release);
                    *self = Self::Dormant;
                } else {
                    deltas.push(delta);
                }
            }
            Self::Dormant | Self::Requested | Self::Invalid => {}
        }
    }
}

/// One event's complete outbox membership, observed in a committed write view.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ObservedOutboxMembership {
    pub(crate) event_id: EventId,
    pub(crate) intent: bool,
    pub(crate) pending: bool,
    pub(crate) undelivered: bool,
}

pub(crate) enum TransientIndexDelta {
    PendingOutboxInserted(Vec<EventId>),
    /// At most sixty-four exact Delivering-to-Delivered transitions committed
    /// together under the sole writer's mutation lease.
    OutboxSucceeded(Vec<EventId>),
    /// At most sixty-four exact pending-to-Delivering claims committed
    /// together under the sole writer's mutation lease (ADR-0284).
    OutboxClaimed(Vec<EventId>),
    /// One success group then one claim group committed as one frame
    /// (ADR-0418 Amendment 2), applied in that order.
    OutboxSucceededAndClaimed {
        succeeded: Vec<EventId>,
        claimed: Vec<EventId>,
    },
    /// A published command segment: its events enter outbox membership.
    CommandSegmentPublished(Arc<StoredCommandSegmentV1>),
    PendingOutboxMembership {
        event_id: EventId,
        was_pending: bool,
        pending: bool,
        was_undelivered: bool,
        undelivered: bool,
    },
    /// Absolute membership a follower receipt left, read from its committed
    /// write view. Applying it twice is the same as applying it once.
    OutboxObserved(Vec<ObservedOutboxMembership>),
    /// ADR-0182 online retention removed every command row through `through`.
    HistoryPruned {
        through: CommitSequence,
    },
}

impl TransientIndexes {
    pub(crate) fn undelivered_outbox_page(
        &self,
        after: Option<EventId>,
        limit: usize,
    ) -> Option<(Vec<EventId>, bool)> {
        Some(page_event_index(
            self.undelivered_outbox.as_ref()?,
            after,
            limit,
        ))
    }

    /// Cardinality of commit-coupled undelivered membership, without a scan.
    /// Missing/degraded membership remains unknown rather than zero.
    pub(crate) fn undelivered_outbox_count(&self) -> Option<u64> {
        u64::try_from(self.undelivered_outbox.as_ref()?.len()).ok()
    }

    pub(crate) fn pending_outbox_page(
        &self,
        after: Option<EventId>,
        limit: usize,
    ) -> Option<(Vec<EventId>, bool)> {
        Some(page_event_index(
            self.pending_outbox.as_ref()?,
            after,
            limit,
        ))
    }

    pub(crate) fn outbox_intent_last(&self) -> Option<Option<EventId>> {
        Some(self.outbox_intents.as_ref()?.last().copied())
    }

    /// Test helper: every delta here is applied exactly as a publication.
    #[cfg(test)]
    pub(crate) fn apply(&mut self, delta: TransientIndexDelta) {
        self.apply_disposable_delta(delta);
    }

    pub(crate) fn apply_disposable_delta(&mut self, delta: TransientIndexDelta) {
        match delta {
            TransientIndexDelta::OutboxSucceeded(events) => {
                for event_id in events {
                    self.apply_disposable_delta(TransientIndexDelta::PendingOutboxMembership {
                        event_id,
                        was_pending: false,
                        pending: false,
                        was_undelivered: true,
                        undelivered: false,
                    });
                }
            }
            TransientIndexDelta::OutboxSucceededAndClaimed { succeeded, claimed } => {
                self.apply_disposable_delta(TransientIndexDelta::OutboxSucceeded(succeeded));
                self.apply_disposable_delta(TransientIndexDelta::OutboxClaimed(claimed));
            }
            TransientIndexDelta::OutboxClaimed(events) => {
                for event_id in events {
                    self.apply_disposable_delta(TransientIndexDelta::PendingOutboxMembership {
                        event_id,
                        was_pending: true,
                        pending: false,
                        was_undelivered: true,
                        undelivered: true,
                    });
                }
            }
            TransientIndexDelta::PendingOutboxInserted(events) => {
                let (Some(pending), Some(undelivered)) = (
                    self.pending_outbox.as_mut(),
                    self.undelivered_outbox.as_mut(),
                ) else {
                    return;
                };
                for event_id in events {
                    if !pending.insert(event_id) || !undelivered.insert(event_id) {
                        self.invalidate_outbox();
                        return;
                    }
                }
            }
            TransientIndexDelta::CommandSegmentPublished(segment) => {
                let (Some(intents), Some(pending), Some(undelivered)) = (
                    self.outbox_intents.as_mut(),
                    self.pending_outbox.as_mut(),
                    self.undelivered_outbox.as_mut(),
                ) else {
                    return;
                };
                for command in segment.commands() {
                    for event in command.events() {
                        let event_id = event.event_id();
                        if !intents.insert(event_id)
                            || !pending.insert(event_id)
                            || !undelivered.insert(event_id)
                        {
                            self.invalidate_outbox();
                            return;
                        }
                    }
                }
            }
            TransientIndexDelta::HistoryPruned { through } => self.prune_history(through),
            TransientIndexDelta::PendingOutboxMembership {
                event_id,
                was_pending,
                pending,
                was_undelivered,
                undelivered,
            } => {
                let (Some(pending_index), Some(undelivered_index)) = (
                    self.pending_outbox.as_mut(),
                    self.undelivered_outbox.as_mut(),
                ) else {
                    return;
                };
                if update_event_membership(pending_index, event_id, was_pending, pending).is_err()
                    || update_event_membership(
                        undelivered_index,
                        event_id,
                        was_undelivered,
                        undelivered,
                    )
                    .is_err()
                {
                    self.invalidate_outbox();
                }
            }
            TransientIndexDelta::OutboxObserved(observed) => {
                for membership in observed {
                    for (index, contains) in [
                        (&mut self.outbox_intents, membership.intent),
                        (&mut self.pending_outbox, membership.pending),
                        (&mut self.undelivered_outbox, membership.undelivered),
                    ] {
                        if let Some(index) = index.as_mut() {
                            if contains {
                                index.insert(membership.event_id);
                            } else {
                                index.remove(&membership.event_id);
                            }
                        }
                    }
                }
            }
        }
    }

    fn prune_history(&mut self, through: CommitSequence) {
        let Some(after) = through.checked_next() else {
            self.invalidate_outbox();
            return;
        };
        let boundary = EventId::new(after, 0);
        for set in [
            self.outbox_intents.as_mut(),
            self.pending_outbox.as_mut(),
            self.undelivered_outbox.as_mut(),
        ]
        .into_iter()
        .flatten()
        {
            *set = set.split_off(&boundary);
        }
    }

    fn invalidate_outbox(&mut self) {
        self.outbox_intents = None;
        self.pending_outbox = None;
        self.undelivered_outbox = None;
    }

    /// Builds outbox membership from one captured view with bounded composite
    /// range scans: every pending-outbox locator row (each event a retained
    /// command published), every standalone `OUTBOX` intent, then every
    /// `OUTBOX_STATUS` row. Interim under ADR-0420's Scale test pending the
    /// coordinator's ruling: this is history-proportional work, run only off
    /// readiness by the store's background builder.
    pub(crate) fn build_from_view(
        access: &RedbReadAccess,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Self, StorageError> {
        let mut intents = BTreeSet::new();
        let mut pending = BTreeSet::new();
        let mut undelivered = BTreeSet::new();
        let kind = CommandDerivedIndexKindV1::PendingOutbox;
        let start = crate::command_locators::encode_key(kind, &[]);
        let end = [crate::command_locators::kind_tag(kind) + 1];
        scan_view(
            access,
            JournalTable::CommandLocators,
            &start,
            Some(&end),
            cancelled,
            |key, value| {
                crate::command_locators::decode_value(kind, value)?;
                let id =
                    decode_event_key(key.get(1..).ok_or_else(corrupt)?).map_err(|_| corrupt())?;
                if !intents.insert(id) || !pending.insert(id) || !undelivered.insert(id) {
                    return Err(corrupt());
                }
                Ok(())
            },
        )?;
        scan_view(
            access,
            JournalTable::Outbox,
            &[],
            None,
            cancelled,
            |key, _| {
                let id = decode_event_key(key).map_err(|_| corrupt())?;
                // A transitional standalone row may duplicate the segment-owned fact.
                intents.insert(id);
                pending.insert(id);
                undelivered.insert(id);
                Ok(())
            },
        )?;
        let mut outbox_valid = true;
        scan_view(
            access,
            JournalTable::OutboxStatus,
            &[],
            None,
            cancelled,
            |key, bytes| {
                let (Ok(id), Ok(status)) = (decode_event_key(key), decode_outbox_status_v1(bytes))
                else {
                    outbox_valid = false;
                    return Ok(());
                };
                let status = status.into_parts().0;
                if status.event_id() != id || !intents.contains(&id) {
                    outbox_valid = false;
                    return Ok(());
                }
                if !status.state().is_pending() {
                    pending.remove(&id);
                }
                if matches!(status.state(), OutboxDeliveryStateV1::Delivered { .. }) {
                    undelivered.remove(&id);
                }
                Ok(())
            },
        )?;
        Ok(Self {
            outbox_intents: outbox_valid.then_some(intents),
            pending_outbox: outbox_valid.then_some(pending),
            undelivered_outbox: outbox_valid.then_some(undelivered),
        })
    }
}

impl TransientIndexes {
    /// The empty sets when `access` holds no pending-outbox locator, outbox
    /// intent or status row: three one-row probes, never a population scan.
    pub(crate) fn empty_in_view(access: &RedbReadAccess) -> Result<Option<Self>, StorageError> {
        let kind = CommandDerivedIndexKindV1::PendingOutbox;
        let start = crate::command_locators::encode_key(kind, &[]);
        let end = [crate::command_locators::kind_tag(kind) + 1];
        let empty = access
            .read_range_to(JournalTable::CommandLocators, &start, Some(&end), 1)?
            .is_empty()
            && access
                .read_range_to(JournalTable::Outbox, &[], None, 1)?
                .is_empty()
            && access
                .read_range_to(JournalTable::OutboxStatus, &[], None, 1)?
                .is_empty();
        Ok(empty.then(Self::default))
    }
}

/// Visits every row of `table` in `[start, end)` of one view, one bounded
/// composite page at a time, checking cancellation between rows.
fn scan_view(
    access: &RedbReadAccess,
    table: JournalTable,
    start: &[u8],
    end: Option<&[u8]>,
    cancelled: &dyn Fn() -> bool,
    mut visit: impl FnMut(&[u8], &[u8]) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    const PAGE_ROWS: usize = 512;
    let mut cursor = start.to_vec();
    loop {
        if cancelled() {
            return Err(unavailable());
        }
        let rows = access.read_range_to(table, &cursor, end, PAGE_ROWS)?;
        let full = rows.len() == PAGE_ROWS;
        for (key, value) in &rows {
            if cancelled() {
                return Err(unavailable());
            }
            if key.len() > riffdb_types::MAX_KEY_BYTES {
                return Err(corrupt());
            }
            visit(key, value)?;
        }
        let Some((last, _)) = rows.last() else {
            return Ok(());
        };
        if !full {
            return Ok(());
        }
        cursor = last.to_vec();
        cursor.push(0);
    }
}

/// One bounded page of one partition's event routes in `access`, the reader's
/// own composite view. Retained commands answer from their pending event-route
/// locator rows, resolved through the named segment; pruned commands answer
/// from the retained `EVENT_ROUTES` rows. A key in both must agree. Entries
/// covered by the view's retention watermark are not routes.
pub(crate) fn partition_event_route_page(
    access: &RedbReadAccess,
    scope: Option<u64>,
    partition_hash: PartitionKeyHash,
    after: Option<EventId>,
    requested_upper: Option<EventId>,
    limit: usize,
) -> EventRoutePage {
    let watermark = crate::retention::watermark_at_access(access)?;
    let covered = |event_id: EventId| {
        crate::retention::sequence_covered_by_watermark(event_id.commit_sequence().get(), watermark)
    };
    let inclusive_upper = match requested_upper {
        Some(event_id) => {
            let key = encode_event_route_key(partition_hash, event_id);
            let route = route_at(access, scope, &key)?.ok_or_else(corrupt)?;
            if route.event_id() != event_id || covered(event_id) {
                return Err(corrupt());
            }
            EventRouteUpperFenceV1::Inclusive(event_id)
        }
        None => match last_route(access, scope, partition_hash)? {
            Some(route) if !covered(route.event_id()) => {
                EventRouteUpperFenceV1::Inclusive(route.event_id())
            }
            _ => EventRouteUpperFenceV1::BeforeFirst,
        },
    };
    let EventRouteUpperFenceV1::Inclusive(fence) = inclusive_upper else {
        return Ok((inclusive_upper, Vec::new(), false));
    };
    if after.is_some_and(|after| after >= fence) {
        return Ok((inclusive_upper, Vec::new(), false));
    }
    // Covered events are a prefix of the partition: start past them.
    let first_retained = CommitSequence::new(watermark.saturating_add(1)).ok_or_else(corrupt)?;
    let mut lower = encode_event_route_key(partition_hash, EventId::new(first_retained, 0));
    if let Some(after) = after {
        let after_key = encode_event_route_key(partition_hash, after);
        if after_key > lower {
            lower = after_key;
        }
    }
    let mut upper = encode_event_route_key(partition_hash, fence).to_vec();
    upper.push(0);
    // One row beyond the page, plus the `after` row itself.
    let wanted = limit.saturating_add(2);
    let routes = merged_routes(access, scope, &lower, &upper, wanted)?;
    let mut page = Vec::with_capacity(limit.min(routes.len()));
    let mut has_more = false;
    for route in routes {
        if after.is_some_and(|after| route.event_id() <= after) {
            continue;
        }
        if page.len() == limit {
            has_more = true;
            break;
        }
        page.push(route);
    }
    Ok((inclusive_upper, page, has_more))
}

/// The route stored at one exact event-route key of `access`, from either
/// source; both present must agree.
fn route_at(
    access: &RedbReadAccess,
    scope: Option<u64>,
    key: &[u8],
) -> Result<Option<StoredEventRouteV1>, StorageError> {
    let derived = crate::command_locator_read::command_member(
        access,
        scope,
        CommandDerivedIndexKindV1::EventRoute,
        key,
    )?
    .map(|(segment, locator)| event_route_of(&segment, locator))
    .transpose()?;
    let retained = access
        .read_value(JournalTable::EventRoutes, key)?
        .map(|value| retained_route(key, &value))
        .transpose()?;
    agree(derived, retained)
}

/// The greatest route of one partition in `access`.
fn last_route(
    access: &RedbReadAccess,
    scope: Option<u64>,
    partition_hash: PartitionKeyHash,
) -> Result<Option<StoredEventRouteV1>, StorageError> {
    let lower = encode_event_route_key(partition_hash, EventId::new(CommitSequence::first(), 0));
    let mut prefix_end = [0xff_u8; 45];
    prefix_end[..32].copy_from_slice(partition_hash.as_bytes());
    let kind = CommandDerivedIndexKindV1::EventRoute;
    let derived = access
        .read_range_reverse(
            JournalTable::CommandLocators,
            &crate::command_locators::encode_key(kind, &lower),
            &crate::command_locators::encode_key(kind, &prefix_end),
            1,
        )?
        .into_iter()
        .next()
        .map(|(key, value)| locator_route(access, scope, &key, &value))
        .transpose()?;
    let retained = access
        .read_range_reverse(JournalTable::EventRoutes, &lower, &prefix_end, 1)?
        .into_iter()
        .next()
        .map(|(key, value)| retained_route(&key, &value))
        .transpose()?;
    Ok(match (derived, retained) {
        (Some(derived), Some(retained)) if derived.event_id() == retained.event_id() => {
            Some(agree(Some(derived), Some(retained))?.ok_or_else(corrupt)?)
        }
        (Some(derived), Some(retained)) => Some(if derived.event_id() > retained.event_id() {
            derived
        } else {
            retained
        }),
        (derived, retained) => derived.or(retained),
    })
}

/// Up to `wanted` routes in `[lower, upper)` of both sources, merged by key.
/// A truncated source bounds the merge at its last key so no row is skipped.
fn merged_routes(
    access: &RedbReadAccess,
    scope: Option<u64>,
    lower: &[u8],
    upper: &[u8],
    wanted: usize,
) -> Result<Vec<StoredEventRouteV1>, StorageError> {
    let kind = CommandDerivedIndexKindV1::EventRoute;
    let derived_rows = access.read_range(
        JournalTable::CommandLocators,
        &crate::command_locators::encode_key(kind, lower),
        &crate::command_locators::encode_key(kind, upper),
        wanted,
    )?;
    let retained_rows = access.read_range(JournalTable::EventRoutes, lower, upper, wanted)?;
    let mut cutoff: Option<Vec<u8>> = None;
    if derived_rows.len() == wanted
        && let Some((key, _)) = derived_rows.last()
    {
        cutoff = Some(key.get(1..).ok_or_else(corrupt)?.to_vec());
    }
    if retained_rows.len() == wanted
        && let Some((key, _)) = retained_rows.last()
        && cutoff.as_deref().is_none_or(|cut| key.as_ref() < cut)
    {
        cutoff = Some(key.to_vec());
    }
    let mut derived = Vec::with_capacity(derived_rows.len());
    for (key, value) in &derived_rows {
        let exact = key.get(1..).ok_or_else(corrupt)?;
        if cutoff.as_deref().is_some_and(|cut| exact > cut) {
            break;
        }
        derived.push((exact.to_vec(), locator_route(access, scope, key, value)?));
    }
    let mut retained = Vec::with_capacity(retained_rows.len());
    for (key, value) in &retained_rows {
        if cutoff.as_deref().is_some_and(|cut| key.as_ref() > cut) {
            break;
        }
        retained.push((key.to_vec(), retained_route(key, value)?));
    }
    let mut merged = Vec::with_capacity(derived.len() + retained.len());
    let (mut left, mut right) = (
        derived.into_iter().peekable(),
        retained.into_iter().peekable(),
    );
    loop {
        let next = match (left.peek(), right.peek()) {
            (Some((l, _)), Some((r, _))) if l == r => {
                let (_, derived) = left.next().ok_or_else(corrupt)?;
                let (_, retained) = right.next().ok_or_else(corrupt)?;
                agree(Some(derived), Some(retained))?.ok_or_else(corrupt)?
            }
            (Some((l, _)), Some((r, _))) if l < r => left.next().ok_or_else(corrupt)?.1,
            (Some(_), Some(_)) | (None, Some(_)) => right.next().ok_or_else(corrupt)?.1,
            (Some(_), None) => left.next().ok_or_else(corrupt)?.1,
            (None, None) => break,
        };
        merged.push(next);
    }
    Ok(merged)
}

/// The route one event-route locator row names, resolved through its segment
/// in `access`. The row key must be the kind byte and the route key.
fn locator_route(
    access: &RedbReadAccess,
    scope: Option<u64>,
    key: &[u8],
    value: &[u8],
) -> Result<StoredEventRouteV1, StorageError> {
    let kind = CommandDerivedIndexKindV1::EventRoute;
    if crate::command_locators::decode_key_kind(key)? != kind {
        return Err(corrupt());
    }
    let exact = key.get(1..).ok_or_else(corrupt)?;
    let locator = crate::command_locators::decode_value(kind, value)?;
    let segment = crate::command_locator_read::named_segment(access, scope, kind, exact, locator)?;
    let route = event_route_of(&segment, locator)?;
    let (_, event_id) = crate::keys::decode_event_route_key(exact).map_err(|_| corrupt())?;
    if route.event_id() != event_id {
        return Err(corrupt());
    }
    Ok(route)
}

fn event_route_of(
    segment: &StoredCommandSegmentV1,
    locator: CommandDerivedLocator,
) -> Result<StoredEventRouteV1, StorageError> {
    let event = segment
        .commands()
        .get(usize::from(locator.command_ordinal))
        .and_then(|command| command.events().get(usize::from(locator.member_ordinal)))
        .ok_or_else(corrupt)?;
    Ok(StoredEventRouteV1::new(
        event.event_id(),
        event.event_type_id(),
        event.event_hash(),
    ))
}

fn retained_route(key: &[u8], value: &[u8]) -> Result<StoredEventRouteV1, StorageError> {
    let (_, event_id) = crate::keys::decode_event_route_key(key).map_err(|_| corrupt())?;
    let route = decode_event_route_v1(value)?.into_parts().0;
    if route.event_id() != event_id {
        return Err(corrupt());
    }
    Ok(route)
}

fn agree(
    derived: Option<StoredEventRouteV1>,
    retained: Option<StoredEventRouteV1>,
) -> Result<Option<StoredEventRouteV1>, StorageError> {
    match (derived, retained) {
        (Some(derived), Some(retained)) if derived != retained => Err(corrupt()),
        (derived, retained) => Ok(derived.or(retained)),
    }
}

pub(crate) fn command_audit_from_locator(
    segment: &StoredCommandSegmentV1,
    locator: CommandDerivedLocator,
    sequence: riffdb_types::AdministrationSequence,
) -> Option<riffdb_storage_api::StoredServiceAuditRecordV1> {
    let command = segment
        .commands()
        .get(usize::from(locator.command_ordinal))?;
    let record = match locator.member {
        CommandDerivedMemberV1::AuditStarted => command.base().started_audit(),
        CommandDerivedMemberV1::AuditTerminal => command.base().terminal_audit(),
        CommandDerivedMemberV1::Command | CommandDerivedMemberV1::Event => return None,
    };
    (record.administration_sequence() == sequence).then(|| record.clone())
}

pub(crate) fn expected_manifest_key(
    command: &StoredCommandCapsuleV2,
    kind: CommandDerivedIndexKindV1,
    member: CommandDerivedMemberV1,
    member_ordinal: u16,
) -> Result<Vec<u8>, StorageError> {
    let base = command.base();
    match kind {
        CommandDerivedIndexKindV1::Idempotency => base
            .outcome()
            .identity()
            .storage_key()
            .map(|key| encode_idempotency_key(&key).to_vec())
            .map_err(|_| corrupt()),
        CommandDerivedIndexKindV1::Provenance => {
            Ok(encode_provenance_key(base.provenance().provenance_id()).to_vec())
        }
        CommandDerivedIndexKindV1::AuditSequence => {
            if member_ordinal != 0 {
                return Err(corrupt());
            }
            let record = match member {
                CommandDerivedMemberV1::AuditStarted => base.started_audit(),
                CommandDerivedMemberV1::AuditTerminal => base.terminal_audit(),
                CommandDerivedMemberV1::Command | CommandDerivedMemberV1::Event => {
                    return Err(corrupt());
                }
            };
            Ok(encode_audit_key(record.administration_sequence()).to_vec())
        }
        CommandDerivedIndexKindV1::AuditRequest => {
            if member_ordinal != 0 {
                return Err(corrupt());
            }
            let record = match member {
                CommandDerivedMemberV1::AuditStarted => base.started_audit(),
                CommandDerivedMemberV1::AuditTerminal => base.terminal_audit(),
                CommandDerivedMemberV1::Command | CommandDerivedMemberV1::Event => {
                    return Err(corrupt());
                }
            };
            Ok(
                encode_audit_by_request_key(record.request_id(), record.administration_sequence())
                    .to_vec(),
            )
        }
        CommandDerivedIndexKindV1::EventRoute => {
            let event = command
                .events()
                .get(usize::from(member_ordinal))
                .ok_or_else(corrupt)?;
            Ok(encode_event_route_key(base.commit().partition_hash(), event.event_id()).to_vec())
        }
        CommandDerivedIndexKindV1::PendingOutbox => {
            let event = command
                .events()
                .get(usize::from(member_ordinal))
                .ok_or_else(corrupt)?;
            Ok(encode_event_key(event.event_id()).to_vec())
        }
    }
}

fn page_event_index(
    index: &BTreeSet<EventId>,
    after: Option<EventId>,
    limit: usize,
) -> (Vec<EventId>, bool) {
    let mut events = match after {
        Some(after) => index
            .range((Excluded(after), Unbounded))
            .copied()
            .take(limit.saturating_add(1))
            .collect::<Vec<_>>(),
        None => index
            .iter()
            .copied()
            .take(limit.saturating_add(1))
            .collect::<Vec<_>>(),
    };
    let has_more = events.len() > limit;
    events.truncate(limit);
    (events, has_more)
}

fn update_event_membership(
    index: &mut BTreeSet<EventId>,
    event_id: EventId,
    expected: bool,
    updated: bool,
) -> Result<(), ()> {
    if index.contains(&event_id) != expected {
        return Err(());
    }
    if updated {
        index.insert(event_id);
    } else {
        index.remove(&event_id);
    }
    Ok(())
}

const fn corrupt() -> StorageError {
    StorageError::new(StorageErrorKind::CorruptData, None)
}

const fn unavailable() -> StorageError {
    StorageError::new(StorageErrorKind::Unavailable, None)
}

#[cfg(test)]
mod tests {
    use riffdb_types::CommitSequence;

    use super::*;

    #[test]
    fn pending_outbox_accelerator_pages_in_event_order_and_tracks_membership() {
        let first = EventId::new(CommitSequence::first(), 0);
        let second = EventId::new(CommitSequence::first(), 1);
        let third = EventId::new(CommitSequence::first(), 2);
        let mut indexes = TransientIndexes::default();
        indexes.apply(TransientIndexDelta::PendingOutboxInserted(vec![
            third, first, second,
        ]));

        assert_eq!(
            indexes.pending_outbox_page(None, 2),
            Some((vec![first, second], true))
        );
        indexes.apply(TransientIndexDelta::PendingOutboxMembership {
            event_id: second,
            was_pending: true,
            pending: false,
            was_undelivered: true,
            undelivered: true,
        });
        assert_eq!(
            indexes.pending_outbox_page(Some(first), 2),
            Some((vec![third], false))
        );
        assert_eq!(
            indexes.undelivered_outbox_page(Some(first), 2),
            Some((vec![second, third], false))
        );
    }

    // req: TXN-042, STO-032
    #[test]
    fn a_building_state_buffers_in_order_and_abandons_past_its_bound() {
        let abandoned = Arc::new(AtomicBool::new(false));
        let mut state = TransientIndexState::Building {
            deltas: Vec::new(),
            abandoned: Arc::clone(&abandoned),
        };
        let event = EventId::new(CommitSequence::first(), 0);
        state.publish(TransientIndexDelta::PendingOutboxInserted(vec![event]));
        let TransientIndexState::Building { deltas, .. } = &state else {
            panic!("a buffered publication keeps the build");
        };
        assert_eq!(deltas.len(), 1);
        for _ in 1..MAX_BUFFERED_OUTBOX_DELTAS {
            state.publish(TransientIndexDelta::HistoryPruned {
                through: CommitSequence::first(),
            });
        }
        assert!(!abandoned.load(Ordering::Acquire));
        state.publish(TransientIndexDelta::HistoryPruned {
            through: CommitSequence::first(),
        });
        assert!(abandoned.load(Ordering::Acquire));
        assert!(matches!(state, TransientIndexState::Dormant));
        // Dormant and Requested retain nothing: their capture contains it.
        state.publish(TransientIndexDelta::PendingOutboxInserted(vec![event]));
        assert!(matches!(state, TransientIndexState::Dormant));
    }

    // req: TXN-042, STO-032
    #[test]
    fn observed_follower_membership_is_absolute_and_idempotent() {
        let event = EventId::new(CommitSequence::first(), 0);
        let mut indexes = TransientIndexes::default();
        let observed = ObservedOutboxMembership {
            event_id: event,
            intent: true,
            pending: false,
            undelivered: true,
        };
        for _ in 0..2 {
            indexes.apply(TransientIndexDelta::OutboxObserved(vec![observed]));
        }
        assert_eq!(indexes.outbox_intent_last(), Some(Some(event)));
        assert_eq!(indexes.pending_outbox_page(None, 4), Some((vec![], false)));
        assert_eq!(
            indexes.undelivered_outbox_page(None, 4),
            Some((vec![event], false))
        );
    }
}
