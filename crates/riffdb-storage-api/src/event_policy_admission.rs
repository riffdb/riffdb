//! API-neutral optimistic fence for current-row event-policy admission.
//!
//! The policy engine produces this bounded observation after evaluating one
//! pinned application snapshot. A concrete backend receives no policy program:
//! it only rechecks the exact capability, event, row, and relationship
//! observations at its final mutation or release safe point.

use riffdb_types::{
    CommitSequence, EVENT_HIDDEN_WORK_CEILING, EventId, EventRankPrefixV1, EventTypeId,
    MAX_KEY_BYTES, PartitionKey, Timestamp,
};

use crate::{
    EventRoutePageLimit, EventRouteScanRequestV1, StorageValueError, StoredCapabilityRecordV1,
    StoredDurableEventV1, StoredEntityRecordV1,
};

/// Existing visible route work bound for one protected replay.
const REPLAY_VISIBLE_WORK_LIMIT: usize = 1_024;
/// Maximum event observations carried into one final safe-point recheck.
pub const MAX_EVENT_POLICY_ADMISSION_OBSERVATIONS_V1: usize =
    EVENT_HIDDEN_WORK_CEILING as usize + REPLAY_VISIBLE_WORK_LIMIT + crate::MAX_EVENT_INTENTS;

/// Bounded prefix planned under one current event-authorization snapshot.
#[doc(hidden)]
pub struct ProtectedEventReplayCutoffV1 {
    /// Last physical route whose delivery decision is complete.
    pub scanned_through: Option<EventId>,
    /// Delivery paused while mapping this earlier event prefix.
    pub pending_cause: Option<EventRankPrefixV1>,
    /// Physical route whose cause interrupted progress, if any.
    pub paused_before: Option<EventId>,
    /// Distinct hidden events examined by routing and causal mapping together.
    pub hidden_work: u16,
    /// Whether the shared hidden ceiling ended this prefix.
    pub bounded: bool,
}

/// One protected replay's work counters and visible rank within the current commit.
#[derive(Clone)]
#[doc(hidden)]
pub struct ProtectedEventReplayWork {
    event_type: EventTypeId,
    return_limit: usize,
    hidden_limit: usize,
    hidden: usize,
    visible: usize,
    returned: usize,
    rank_commit: Option<CommitSequence>,
    next_rank: u32,
    pending_seek: Option<EventId>,
}

impl ProtectedEventReplayWork {
    /// Starts a pass from the exact preserved scan position and any caller seek.
    pub fn new(
        event_type: EventTypeId,
        return_limit: EventRoutePageLimit,
        hidden_limit: u16,
        position: EventRouteScanRequestV1,
        seek: Option<EventId>,
    ) -> Result<Self, StorageValueError> {
        if hidden_limit == 0 || hidden_limit > EVENT_HIDDEN_WORK_CEILING {
            return Err(StorageValueError::InvalidShape);
        }
        let (rank_commit, next_rank, pending_seek) = match position {
            EventRouteScanRequestV1::Continue { continuation, .. } => {
                if seek.is_some() {
                    return Err(StorageValueError::InvalidShape);
                }
                (
                    Some(continuation.after().commit_sequence()),
                    continuation
                        .next_visible_rank()
                        .ok_or(StorageValueError::InvalidShape)?,
                    continuation.pending_seek(),
                )
            }
            EventRouteScanRequestV1::Initial { .. } => (None, 0, seek),
        };
        Ok(Self {
            event_type,
            return_limit: usize::from(return_limit.get().get()),
            hidden_limit: usize::from(hidden_limit),
            hidden: 0,
            visible: 0,
            returned: 0,
            rank_commit,
            next_rank,
            pending_seek,
        })
    }

    /// Charges a checked route. The returned ID is present only for a selected
    /// visible event strictly after the requested rank.
    pub fn charge(
        &mut self,
        observation: &EventPolicyAdmissionObservationV1,
    ) -> (bool, Option<EventId>) {
        let event = observation.event();
        let sequence = event.event_id().commit_sequence();
        if self.rank_commit != Some(sequence) {
            self.rank_commit = Some(sequence);
            self.next_rank = 0;
        }
        if self
            .pending_seek
            .is_some_and(|seek| seek.commit_sequence() < sequence)
        {
            self.pending_seek = None;
        }
        let mut released = None;
        if observation.admitted() {
            let position = EventId::new(sequence, self.next_rank);
            self.next_rank += 1;
            if self.pending_seek.is_none() {
                self.visible += 1;
                if event.event_type_id() == self.event_type {
                    self.returned += 1;
                    released = Some(position);
                }
            } else if self.pending_seek == Some(position) {
                self.pending_seek = None;
            }
        } else {
            self.hidden += 1;
        }
        let complete = self.hidden_ceiling_reached()
            || self.visible == REPLAY_VISIBLE_WORK_LIMIT
            || self.returned == self.return_limit;
        (complete, released)
    }

    /// Fixed hidden-work ceiling shared with the causal rank scan.
    #[must_use]
    pub const fn hidden_limit(&self) -> u16 {
        self.hidden_limit as u16
    }

    /// Distinguishes mandatory hidden progress from an ordinary page.
    #[must_use]
    pub const fn hidden_ceiling_reached(&self) -> bool {
        self.hidden == self.hidden_limit
    }

    /// Rank state retained behind the opaque cursor when stopping in a commit.
    #[must_use]
    pub const fn position(&self) -> (u32, Option<EventId>) {
        (self.next_rank, self.pending_seek)
    }
}

/// Maximum relationship observations charged to one event row.
pub const MAX_EVENT_POLICY_RELATIONSHIP_OBSERVATIONS_V1: usize = 1_024;

/// One exact neutral relationship-existence observation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventPolicyRelationshipObservationV1 {
    partition: PartitionKey,
    index_prefix: Vec<u8>,
    exists: bool,
}

impl EventPolicyRelationshipObservationV1 {
    /// Checks one bounded nonempty physical prefix.
    pub fn new(
        partition: PartitionKey,
        index_prefix: Vec<u8>,
        exists: bool,
    ) -> Result<Self, StorageValueError> {
        if index_prefix.is_empty() || index_prefix.len() > MAX_KEY_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(Self {
            partition,
            index_prefix,
            exists,
        })
    }

    /// Exact aggregate partition expected in a matching current index row.
    #[must_use]
    pub const fn partition(&self) -> &PartitionKey {
        &self.partition
    }

    /// Complete physical index prefix inspected by the policy engine.
    #[must_use]
    pub fn index_prefix(&self) -> &[u8] {
        &self.index_prefix
    }

    /// Exact existence result consumed by policy evaluation.
    #[must_use]
    pub const fn exists(&self) -> bool {
        self.exists
    }
}

/// One event and every current authoritative observation used to admit it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventPolicyAdmissionObservationV1 {
    event: StoredDurableEventV1,
    current: Option<StoredEntityRecordV1>,
    relationships: Vec<EventPolicyRelationshipObservationV1>,
    admitted: bool,
}

impl EventPolicyAdmissionObservationV1 {
    /// Binds an immutable event to its exact current-row observation.
    pub fn new(
        event: StoredDurableEventV1,
        current: Option<StoredEntityRecordV1>,
        relationships: Vec<EventPolicyRelationshipObservationV1>,
        admitted: bool,
    ) -> Result<Self, StorageValueError> {
        if relationships.len() > MAX_EVENT_POLICY_RELATIONSHIP_OBSERVATIONS_V1
            || event.policy_anchor().is_none() && (current.is_some() || admitted)
            || current.as_ref().is_some_and(|record| {
                event
                    .policy_anchor()
                    .is_none_or(|anchor| record.target() != anchor.source())
            })
            || admitted && current.is_none()
        {
            return Err(StorageValueError::InvalidShape);
        }
        Ok(Self {
            event,
            current,
            relationships,
            admitted,
        })
    }

    /// Stable immutable event rechecked at the final safe point.
    #[must_use]
    pub const fn event(&self) -> &StoredDurableEventV1 {
        &self.event
    }

    /// Exact current source row, including absence.
    #[must_use]
    pub const fn current(&self) -> Option<&StoredEntityRecordV1> {
        self.current.as_ref()
    }

    /// Ordered relationship observations consumed by the policy engine.
    #[must_use]
    pub fn relationships(&self) -> &[EventPolicyRelationshipObservationV1] {
        &self.relationships
    }

    /// Whether the policy engine admitted this exact observation.
    #[must_use]
    pub const fn admitted(&self) -> bool {
        self.admitted
    }
}

/// Complete bounded optimistic authority fence for one protected event operation.
#[derive(Clone, Eq, PartialEq)]
pub struct EventPolicyAdmissionFenceV1 {
    capability: StoredCapabilityRecordV1,
    observed_at: Timestamp,
    observations: Vec<EventPolicyAdmissionObservationV1>,
}

impl EventPolicyAdmissionFenceV1 {
    /// Checks nonempty strict event order and the independent candidate bound.
    pub fn new(
        capability: StoredCapabilityRecordV1,
        observed_at: Timestamp,
        observations: Vec<EventPolicyAdmissionObservationV1>,
    ) -> Result<Self, StorageValueError> {
        if observations.len() > MAX_EVENT_POLICY_ADMISSION_OBSERVATIONS_V1
            || observations
                .windows(2)
                .any(|pair| pair[0].event().event_id() >= pair[1].event().event_id())
        {
            return Err(StorageValueError::InvalidShape);
        }
        Ok(Self {
            capability,
            observed_at,
            observations,
        })
    }

    /// Exact durable capability record seen by authorization.
    #[must_use]
    pub const fn capability(&self) -> &StoredCapabilityRecordV1 {
        &self.capability
    }

    /// Service-owned instant used for capability validity.
    #[must_use]
    pub const fn observed_at(&self) -> Timestamp {
        self.observed_at
    }

    /// Strictly event-ordered observations.
    #[must_use]
    pub fn observations(&self) -> &[EventPolicyAdmissionObservationV1] {
        &self.observations
    }

    /// Transfers the checked observations into a combined admission fence.
    #[must_use]
    pub fn into_observations(self) -> Vec<EventPolicyAdmissionObservationV1> {
        self.observations
    }

    /// Checks that the observation window covers the whole selected prefix.
    #[must_use]
    pub fn covers(&self, event_ids: &[EventId]) -> bool {
        event_ids.iter().all(|event_id| {
            self.observations
                .binary_search_by_key(event_id, |observation| observation.event().event_id())
                .is_ok()
        })
    }

    /// Stable event IDs admitted by policy, retaining selected order.
    pub fn admitted_event_ids(&self) -> impl Iterator<Item = EventId> + '_ {
        self.observations
            .iter()
            .filter(|observation| observation.admitted())
            .map(|observation| observation.event().event_id())
    }

    /// Resolves the position while retaining a previously checked prefix of the
    /// same commit from an opaque, authorization-bound continuation.
    #[must_use]
    pub fn release_position_from(
        &self,
        event_id: EventId,
        prior: Option<EventRankPrefixV1>,
    ) -> Option<Option<EventId>> {
        let sequence = event_id.commit_sequence();
        let prior = prior.filter(|prefix| prefix.after().commit_sequence() == sequence);
        let (start_ordinal, start_rank) = prior.map_or((0, 0), |prefix| {
            (
                prefix.after().event_ordinal().saturating_add(1),
                prefix.next_rank(),
            )
        });
        let first = self.observations.partition_point(|observation| {
            observation.event().event_id().commit_sequence() < sequence
        });
        let offset = event_id.event_ordinal().checked_sub(start_ordinal)? as usize;
        let end = first.checked_add(offset)?;
        let prefix = self.observations.get(first..=end)?;
        if prefix.first()?.event().event_id() != EventId::new(sequence, start_ordinal)
            || prefix.last()?.event().event_id() != event_id
        {
            return None;
        }
        let last = prefix.last()?;
        Some(last.admitted().then(|| {
            let rank = prefix[..offset]
                .iter()
                .filter(|entry| entry.admitted())
                .count();
            EventId::new(sequence, start_rank + rank as u32)
        }))
    }

    /// Retains the exact candidate prefix through the requested admitted row.
    /// If fewer rows were admitted, the complete observed prefix remains.
    #[must_use]
    pub fn through_admitted_limit(mut self, limit: usize) -> Self {
        if limit == 0 {
            self.observations.clear();
            return self;
        }
        let mut admitted = 0usize;
        let mut truncate = None;
        for (index, observation) in self.observations.iter().enumerate() {
            if observation.admitted() {
                admitted = admitted.saturating_add(1);
                if admitted == limit {
                    truncate = Some(index.saturating_add(1));
                    break;
                }
            }
        }
        if let Some(length) = truncate {
            self.observations.truncate(length);
        }
        self
    }
}

impl std::fmt::Debug for EventPolicyAdmissionFenceV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EventPolicyAdmissionFenceV1")
            .field("capability_id", &self.capability.capability_id())
            .field("capability_revision", &self.capability.revision())
            .field("observations", &self.observations.len())
            .field("authority", &"[REDACTED]")
            .finish()
    }
}
