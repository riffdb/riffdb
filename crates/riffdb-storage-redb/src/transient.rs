//! Per-request reads of operational state derived from authoritative tables.
//!
//! Command locators are durable `COMMAND_LOCATORS` rows read through the
//! reader's own composite view (ADR-0420 decision 4); no locator directory
//! lives here. Event-route pages are per-request reads of that same view, and
//! outbox enumeration reads durable `OUTBOX_PENDING` ranges
//! (`crate::outbox_pending`, ADR-0420 Amendment 1). Nothing here is held in
//! memory across requests.

use riffdb_storage_api::{
    CommandDerivedIndexKindV1, CommandDerivedMemberV1, EventRouteUpperFenceV1, StorageError,
    StorageErrorKind, StoredCommandCapsuleV2, StoredCommandSegmentV1, StoredEventRouteV1,
};
use riffdb_types::{CommitSequence, EventId, PartitionKeyHash};

use crate::codec::decode_event_route_v1;
use crate::journal::JournalTable;
use crate::keys::{
    encode_audit_by_request_key, encode_audit_key, encode_event_key, encode_event_route_key,
    encode_idempotency_key, encode_provenance_key,
};
use crate::store::RedbReadAccess;

type EventRoutePage = Result<(EventRouteUpperFenceV1, Vec<StoredEventRouteV1>, bool), StorageError>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CommandDerivedLocator {
    pub(crate) segment_first: CommitSequence,
    pub(crate) command_ordinal: u16,
    pub(crate) member_ordinal: u16,
    pub(crate) member: CommandDerivedMemberV1,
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

const fn corrupt() -> StorageError {
    StorageError::new(StorageErrorKind::CorruptData, None)
}
