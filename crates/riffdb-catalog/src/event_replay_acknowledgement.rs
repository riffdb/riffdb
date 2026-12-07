//! Identity-only replay of the selected prefix one acknowledgement proves.
//!
//! An acknowledgement needs only the selected stream prefix from the
//! consumer checkpoint through the acknowledged event: its event
//! identities, plus the selected event's type and policy anchor. The scan
//! uses the same frozen route pages, the same 65-item window bound and the
//! same reciprocal route, event, commit and provenance checks as the pull
//! replay, and validates every selected event against its historical
//! writer schema exactly as materialization does. It builds no symbolic
//! view unless the stream predicate must read selected fields.
//!
//! It reads less than the window in one way only. Once it reaches a route
//! past the acknowledged event while the window still has room, it reads
//! no further route: routes arrive in ascending `EventId` order, so none
//! can change the prefix. A route that fails to join, validate or match
//! there, and a route page the window would have read after that one, no
//! longer fails the acknowledgement; the next pull still reads them and
//! fails closed. Every route page the window reads before that point is
//! still read, including the next page when the acknowledged event ends a
//! page and the window has room, and so is the rest of a page on which the
//! window fills before the acknowledged event.

use std::fmt;
use std::num::NonZeroU16;

use riffdb_storage_api::{
    AuthoritativePointReader, EventRouteContinuationV1, EventRoutePageLimit,
    EventRouteScanRequestV1, PartitionEventRouteReader, StoredEventPolicyAnchorV1,
};
use riffdb_types::{EventId, EventTypeId};

use super::{
    EventReplayError, EventReplayErrorKind, EventReplayPosition, ReplayCommitCache,
    ResolvedReactiveEventStream, checked_route_join, predicate_matches,
};

/// One selected event's identity, without any payload.
#[derive(Clone, Eq, PartialEq)]
pub struct ReplayedEventIdentity {
    event_id: EventId,
    event_type_id: EventTypeId,
    policy_anchor: Option<StoredEventPolicyAnchorV1>,
}

impl ReplayedEventIdentity {
    /// Returns the unchanged authoritative event identity.
    #[must_use]
    pub const fn event_id(&self) -> EventId {
        self.event_id
    }

    /// Stable event type used to validate the retained policy-anchor schema.
    #[doc(hidden)]
    #[must_use]
    pub const fn event_type_id(&self) -> EventTypeId {
        self.event_type_id
    }

    /// Compiler-owned current-row anchor retained by a V2 event.
    #[doc(hidden)]
    #[must_use]
    pub const fn policy_anchor(&self) -> Option<&StoredEventPolicyAnchorV1> {
        self.policy_anchor.as_ref()
    }
}

impl fmt::Debug for ReplayedEventIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReplayedEventIdentity")
            .field("event_id", &self.event_id)
            .field("anchored", &self.policy_anchor.is_some())
            .finish()
    }
}

/// The selected stream prefix from a consumer checkpoint through one
/// acknowledged event, in ascending `EventId` order.
pub struct ReactiveAcknowledgementPrefix {
    preceding: Vec<ReplayedEventIdentity>,
    selected: ReplayedEventIdentity,
}

impl ReactiveAcknowledgementPrefix {
    /// Returns the prefix's event identities, ending at the acknowledged
    /// event.
    #[must_use]
    pub fn event_ids(&self) -> Vec<EventId> {
        let mut event_ids = Vec::with_capacity(self.preceding.len() + 1);
        event_ids.extend(self.preceding.iter().map(|identity| identity.event_id));
        event_ids.push(self.selected.event_id);
        event_ids
    }

    /// Returns every selected event's identity in ascending order, ending at
    /// the acknowledged event. A batched acknowledgement (`ADR-0421`)
    /// validates the policy anchor of each event it resolves.
    pub fn identities(&self) -> impl Iterator<Item = &ReplayedEventIdentity> {
        self.preceding.iter().chain(std::iter::once(&self.selected))
    }

    /// Returns the acknowledged event, which ends the prefix.
    #[must_use]
    pub const fn selected(&self) -> &ReplayedEventIdentity {
        &self.selected
    }
}

impl fmt::Debug for ReactiveAcknowledgementPrefix {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReactiveAcknowledgementPrefix")
            .field("items", &(self.preceding.len() + 1))
            .finish()
    }
}

/// A failed acknowledgement-prefix scan, with whether any page before the
/// failed one had selected an event (the window adapter's handover rule
/// reads it).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AcknowledgementPrefixError {
    error: EventReplayError,
    selected_any: bool,
}

impl AcknowledgementPrefixError {
    /// Returns the stable closed failure classification.
    #[must_use]
    pub const fn kind(&self) -> EventReplayErrorKind {
        self.error.kind()
    }

    /// Whether a page before the failed one had selected an event.
    #[must_use]
    pub const fn selected_any(&self) -> bool {
        self.selected_any
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ScanState {
    /// Still collecting the prefix.
    Open,
    /// The acknowledged event is selected.
    Found,
    /// The window filled before the acknowledged event.
    Full,
    /// A route passed the acknowledged event while the window had room.
    Absent,
}

/// What the scan does with the next route of a page.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RouteAdmission {
    /// Join, check and select the route, recording a selection.
    Record,
    /// Join, check and select the route as the window read does, so its
    /// failure fails the scan, but record nothing: the window is full.
    Check,
    /// Read no further route.
    Stop,
}

/// The pure bounded fold over routes in scan order. It closes as `Found`
/// once the acknowledged event is selected within the item bound, as
/// `Full` once the item bound fills first, and as `Absent` once a route
/// passes the acknowledged event while the window has room.
pub(super) struct AcknowledgementPrefixScan {
    target: EventId,
    item_limit: usize,
    preceding: Vec<ReplayedEventIdentity>,
    selected: Option<ReplayedEventIdentity>,
    state: ScanState,
    /// Whether any route past the acknowledged event has been reached.
    passed_target: bool,
}

impl AcknowledgementPrefixScan {
    pub(super) fn new(target: EventId, item_limit: NonZeroU16) -> Self {
        Self {
            target,
            item_limit: usize::from(item_limit.get()),
            preceding: Vec::new(),
            selected: None,
            state: ScanState::Open,
            passed_target: false,
        }
    }

    /// How the route at `event_id`, the next in scan order, is read.
    pub(super) fn admits(&mut self, event_id: EventId) -> RouteAdmission {
        if event_id > self.target {
            self.passed_target = true;
        }
        match self.state {
            // The window read reads the rest of the page it fills on.
            ScanState::Full => RouteAdmission::Check,
            ScanState::Open if event_id > self.target => {
                self.state = ScanState::Absent;
                RouteAdmission::Stop
            }
            ScanState::Open => RouteAdmission::Record,
            ScanState::Found | ScanState::Absent => RouteAdmission::Stop,
        }
    }

    /// Records one selected event in scan order. Only an open scan, whose
    /// item bound still has room, admits the route that selects it.
    pub(super) fn record(&mut self, identity: ReplayedEventIdentity) {
        if identity.event_id == self.target {
            self.selected = Some(identity);
            self.state = ScanState::Found;
        } else {
            self.preceding.push(identity);
            if self.preceding.len() >= self.item_limit {
                self.state = ScanState::Full;
            }
        }
    }

    pub(super) fn is_open(&self) -> bool {
        self.state == ScanState::Open
    }

    /// Whether the window read would read the page after the one that
    /// selected the acknowledged event: that page ended at the event, so
    /// no route past it has been reached, and the window still has room.
    /// That page's route scan can fail, and its failure failed the window.
    fn awaits_following_page(&self) -> bool {
        self.state == ScanState::Found
            && !self.passed_target
            && self.preceding.len() + 1 < self.item_limit
    }

    pub(super) fn selected_any(&self) -> bool {
        !self.preceding.is_empty() || self.selected.is_some()
    }

    pub(super) fn finish(self) -> Option<ReactiveAcknowledgementPrefix> {
        match (self.state, self.selected) {
            (ScanState::Found, Some(selected)) => Some(ReactiveAcknowledgementPrefix {
                preceding: self.preceding,
                selected,
            }),
            _ => None,
        }
    }
}

/// Pages the scan the way the consumer window adapter pages a window: at
/// most `max_pages` pages, ending at the scan's end, once the scan closes,
/// or after the one following page the window would still read.
pub(super) fn drive_acknowledgement_scan(
    mut scan: AcknowledgementPrefixScan,
    mut position: EventReplayPosition,
    max_pages: u16,
    mut page: impl FnMut(
        EventReplayPosition,
        &mut AcknowledgementPrefixScan,
    ) -> Result<Option<EventRouteContinuationV1>, EventReplayError>,
) -> Result<Option<ReactiveAcknowledgementPrefix>, AcknowledgementPrefixError> {
    let mut following = false;
    for _ in 0..max_pages {
        // A failed page contributes nothing, as a failed window page does.
        let selected_any = scan.selected_any();
        let continuation =
            page(position, &mut scan).map_err(|error| AcknowledgementPrefixError {
                error,
                selected_any,
            })?;
        if following {
            break;
        }
        match continuation {
            Some(continuation) if scan.is_open() => {
                position = EventReplayPosition::Continue(continuation);
            }
            Some(continuation) if scan.awaits_following_page() => {
                following = true;
                position = EventReplayPosition::Continue(continuation);
            }
            _ => break,
        }
    }
    Ok(scan.finish())
}

impl ResolvedReactiveEventStream {
    /// Reads the selected prefix from `after` through `target`, or `None`
    /// when `target` is not among the first `limit` selected events of at
    /// most `max_pages` route pages of `limit` routes each.
    ///
    /// It decides what locating `target` in the `limit`-item window that
    /// [`Self::replay_page`] pages build decides, and returns that window's
    /// prefix through `target`. It answers identically for every input
    /// except one whose window read fails only past the point where this
    /// scan stops: there it answers as the window would have without that
    /// failure. The module documentation states that point exactly.
    pub fn read_acknowledgement_prefix<R>(
        &self,
        reader: &R,
        after: Option<EventId>,
        target: EventId,
        limit: NonZeroU16,
        max_pages: u16,
    ) -> Result<Option<ReactiveAcknowledgementPrefix>, AcknowledgementPrefixError>
    where
        R: PartitionEventRouteReader + AuthoritativePointReader,
    {
        self.read_acknowledgement_prefix_with_bounds(reader, after, target, limit, limit, max_pages)
    }

    /// Reads the same exact prefix with independent route-page and selected-item
    /// bounds. A protected consumer applies the visible and hidden work limits
    /// to the resulting observations before the acknowledgement can commit.
    pub fn read_acknowledgement_prefix_with_bounds<R>(
        &self,
        reader: &R,
        after: Option<EventId>,
        target: EventId,
        item_limit: NonZeroU16,
        route_limit: NonZeroU16,
        max_pages: u16,
    ) -> Result<Option<ReactiveAcknowledgementPrefix>, AcknowledgementPrefixError>
    where
        R: PartitionEventRouteReader + AuthoritativePointReader,
    {
        let page_limit =
            EventRoutePageLimit::new(route_limit).map_err(|_| AcknowledgementPrefixError {
                error: EventReplayError::integrity(),
                selected_any: false,
            })?;
        drive_acknowledgement_scan(
            AcknowledgementPrefixScan::new(target, item_limit),
            EventReplayPosition::Initial { after },
            max_pages,
            |position, scan| self.scan_acknowledgement_page(reader, position, page_limit, scan),
        )
    }

    fn scan_acknowledgement_page<R>(
        &self,
        reader: &R,
        position: EventReplayPosition,
        limit: EventRoutePageLimit,
        scan: &mut AcknowledgementPrefixScan,
    ) -> Result<Option<EventRouteContinuationV1>, EventReplayError>
    where
        R: PartitionEventRouteReader + AuthoritativePointReader,
    {
        let request = match position {
            EventReplayPosition::Initial { after } => {
                EventRouteScanRequestV1::initial(self.partition_hash, after, limit)
            }
            EventReplayPosition::Continue(continuation) => {
                if continuation.partition_hash() != self.partition_hash {
                    return Err(EventReplayError::integrity());
                }
                EventRouteScanRequestV1::continuing(continuation, limit)
            }
        };
        let routes = reader
            .scan_partition_event_routes(request)
            .map_err(|error| EventReplayError {
                kind: EventReplayErrorKind::Storage(error.kind()),
            })?;
        let mut commit_cache = ReplayCommitCache::default();
        let mut materializers = self
            .materializers
            .iter()
            .map(|materializer| {
                (
                    materializer.event_type_id(),
                    materializer.page_materializer(),
                )
            })
            .collect::<Vec<_>>();
        for encoded_route in routes.items() {
            let route = *encoded_route.value();
            let record = match scan.admits(route.event_id()) {
                RouteAdmission::Record => true,
                RouteAdmission::Check => false,
                RouteAdmission::Stop => return Ok(None),
            };
            let Some((_, materializer)) = materializers
                .iter_mut()
                .find(|(event_type, _)| *event_type == route.event_type_id())
            else {
                continue;
            };
            let (event, cached) =
                checked_route_join(reader, &mut commit_cache, self.partition_hash, route)?;
            let plan = cached.commit.plan();
            let selected = if self.predicate.is_empty() {
                materializer.validate(plan, self.partition_hash, route, &event)?;
                true
            } else {
                let view = materializer.materialize(plan, self.partition_hash, route, &event)?;
                predicate_matches(&self.predicate, &self.parameters, &view)?
            };
            if selected && record {
                scan.record(ReplayedEventIdentity {
                    event_id: event.event_id(),
                    event_type_id: event.event_type_id(),
                    policy_anchor: event.policy_anchor().cloned(),
                });
            }
        }
        Ok(routes.continuation())
    }
}

#[cfg(test)]
#[path = "event_replay_acknowledgement_tests.rs"]
mod tests;
