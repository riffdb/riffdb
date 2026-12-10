//! Durable event-consumer identity, state, and atomic transition protocol.

use riffdb_types::{
    DatabaseId, EventConsumerIdentityHash, EventConsumerName, EventConsumerPrincipalScopeV1,
    EventConsumerRevision, EventDeliveryAttempt, EventId, EventLeaseToken,
    MAX_EVENT_DELIVERY_ATTEMPTS, PartitionKeyHash, QueryParameterHash, ReactiveModuleHash,
    ReactiveOperationName, Timestamp, event_consumer_identity_hash,
    event_consumer_identity_hash_with_principal,
};

use crate::{StorageError, StorageErrorKind};

/// Maximum sparse terminal resolutions retained beyond the contiguous checkpoint.
pub const MAX_CONSUMER_SPARSE_RESOLUTIONS: usize = 64;
/// Maximum ordered policy observations in a protected selected-event window.
pub const MAX_PROTECTED_CONSUMER_WINDOW_ITEMS: usize =
    riffdb_types::EVENT_HIDDEN_WORK_CEILING as usize + MAX_CONSUMER_SPARSE_RESOLUTIONS + 1;
/// Maximum durable delivery rows retained by one consumer, including dead letters.
pub const MAX_CONSUMER_DELIVERY_RECORDS: usize = 4_096;
/// Maximum durable consumers admitted to one database inventory.
pub const MAX_EVENT_CONSUMERS: usize = 4_096;
/// Maximum events leased by one generic pull operation.
pub const MAX_CONSUMER_BATCH_ITEMS: usize = 64;
/// Maximum simultaneously live leased delivery rows.
pub const MAX_CONSUMER_IN_FLIGHT: usize = 64;

/// Complete canonical identity of one durable event consumer.
#[derive(Clone, Eq, PartialEq)]
pub struct EventConsumerIdentityV1 {
    database_id: DatabaseId,
    reactive_module_hash: ReactiveModuleHash,
    operation_name: ReactiveOperationName,
    parameter_hash: QueryParameterHash,
    consumer_name: EventConsumerName,
    principal: Option<EventConsumerPrincipalScopeV1>,
    identity_hash: EventConsumerIdentityHash,
}

impl EventConsumerIdentityV1 {
    /// Constructs and hashes the exact approved identity tuple.
    #[must_use]
    pub fn new(
        database_id: DatabaseId,
        reactive_module_hash: ReactiveModuleHash,
        operation_name: ReactiveOperationName,
        parameter_hash: QueryParameterHash,
        consumer_name: EventConsumerName,
    ) -> Self {
        let identity_hash = event_consumer_identity_hash(
            database_id,
            reactive_module_hash,
            &operation_name,
            parameter_hash,
            &consumer_name,
        );
        Self {
            database_id,
            reactive_module_hash,
            operation_name,
            parameter_hash,
            consumer_name,
            principal: None,
            identity_hash,
        }
    }

    /// Constructs and hashes one versioned principal-scoped durable consumer identity.
    #[must_use]
    pub fn new_for_principal(
        database_id: DatabaseId,
        reactive_module_hash: ReactiveModuleHash,
        operation_name: ReactiveOperationName,
        parameter_hash: QueryParameterHash,
        consumer_name: EventConsumerName,
        principal: EventConsumerPrincipalScopeV1,
    ) -> Self {
        let identity_hash = event_consumer_identity_hash_with_principal(
            database_id,
            reactive_module_hash,
            &operation_name,
            parameter_hash,
            &consumer_name,
            &principal,
        );
        Self {
            database_id,
            reactive_module_hash,
            operation_name,
            parameter_hash,
            consumer_name,
            principal: Some(principal),
            identity_hash,
        }
    }

    /// Returns the authenticated principal scope, when this consumer is isolated per principal.
    #[must_use]
    pub const fn principal(&self) -> Option<&EventConsumerPrincipalScopeV1> {
        self.principal.as_ref()
    }

    /// Returns the selected durable database identity.
    #[must_use]
    pub const fn database_id(&self) -> DatabaseId {
        self.database_id
    }

    /// Returns the exact immutable reactive module identity.
    #[must_use]
    pub const fn reactive_module_hash(&self) -> ReactiveModuleHash {
        self.reactive_module_hash
    }

    /// Borrows the exact operation name.
    #[must_use]
    pub const fn operation_name(&self) -> &ReactiveOperationName {
        &self.operation_name
    }

    /// Returns the canonical name-addressed parameter hash.
    #[must_use]
    pub const fn parameter_hash(&self) -> QueryParameterHash {
        self.parameter_hash
    }

    /// Borrows the application-selected consumer name.
    #[must_use]
    pub const fn consumer_name(&self) -> &EventConsumerName {
        &self.consumer_name
    }

    /// Returns the domain-separated physical identity hash.
    #[must_use]
    pub const fn identity_hash(&self) -> EventConsumerIdentityHash {
        self.identity_hash
    }
}

impl std::fmt::Debug for EventConsumerIdentityV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EventConsumerIdentityV1")
            .field("identity_hash", &self.identity_hash)
            .field("identity", &"[REDACTED]")
            .finish()
    }
}

/// Contiguous terminal prefix of one exact selected event stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConsumerCheckpointV1 {
    /// No selected event has been terminally resolved.
    BeforeFirst,
    /// Every selected event through this exact event is terminally resolved.
    After(EventId),
}

impl ConsumerCheckpointV1 {
    /// Returns whether `event_id` is strictly after this checkpoint.
    #[must_use]
    pub fn precedes(self, event_id: EventId) -> bool {
        match self {
            Self::BeforeFirst => true,
            Self::After(checkpoint) => event_id.to_be_bytes() > checkpoint.to_be_bytes(),
        }
    }

    /// Conservative inclusive retention watermark permitted by this checkpoint.
    #[must_use]
    pub const fn retention_frontier(self) -> u64 {
        match self {
            Self::BeforeFirst => 0,
            Self::After(event_id) => event_id.commit_sequence().get().saturating_sub(1),
        }
    }
}

/// Terminal disposition retained beyond the contiguous checkpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SparseResolutionKindV1 {
    /// The current lease was explicitly acknowledged.
    Acknowledged,
    /// Ten failed attempts durably dead-lettered the event.
    DeadLettered,
}

/// One canonical sparse terminal resolution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SparseConsumerResolutionV1 {
    event_id: EventId,
    kind: SparseResolutionKindV1,
}

impl SparseConsumerResolutionV1 {
    /// Constructs one terminal resolution.
    #[must_use]
    pub const fn new(event_id: EventId, kind: SparseResolutionKindV1) -> Self {
        Self { event_id, kind }
    }

    /// Returns the event identity.
    #[must_use]
    pub const fn event_id(self) -> EventId {
        self.event_id
    }

    /// Returns the terminal disposition.
    #[must_use]
    pub const fn kind(self) -> SparseResolutionKindV1 {
        self.kind
    }
}

/// Durable bounded state for one consumer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoredEventConsumerV1 {
    identity: EventConsumerIdentityV1,
    partition_hash: PartitionKeyHash,
    history_incarnation: u64,
    revision: EventConsumerRevision,
    checkpoint: ConsumerCheckpointV1,
    sparse_resolutions: Vec<SparseConsumerResolutionV1>,
}

impl StoredEventConsumerV1 {
    /// Creates a before-first consumer at its first revision.
    pub fn initial(
        identity: EventConsumerIdentityV1,
        partition_hash: PartitionKeyHash,
        history_incarnation: u64,
    ) -> Result<Self, ConsumerStateError> {
        Self::checked(
            identity,
            partition_hash,
            history_incarnation,
            EventConsumerRevision::first(),
            ConsumerCheckpointV1::BeforeFirst,
            Vec::new(),
        )
    }

    /// Validates a decoded or coordinator-produced complete state.
    pub fn checked(
        identity: EventConsumerIdentityV1,
        partition_hash: PartitionKeyHash,
        history_incarnation: u64,
        revision: EventConsumerRevision,
        checkpoint: ConsumerCheckpointV1,
        sparse_resolutions: Vec<SparseConsumerResolutionV1>,
    ) -> Result<Self, ConsumerStateError> {
        if history_incarnation == 0 || sparse_resolutions.len() > MAX_CONSUMER_SPARSE_RESOLUTIONS {
            return Err(ConsumerStateError::InvalidShape);
        }
        let mut previous = None;
        for resolution in &sparse_resolutions {
            if !checkpoint.precedes(resolution.event_id)
                || previous.is_some_and(|value: EventId| value >= resolution.event_id)
            {
                return Err(ConsumerStateError::InvalidShape);
            }
            previous = Some(resolution.event_id);
        }
        Ok(Self {
            identity,
            partition_hash,
            history_incarnation,
            revision,
            checkpoint,
            sparse_resolutions,
        })
    }

    /// Borrows the complete identity.
    #[must_use]
    pub const fn identity(&self) -> &EventConsumerIdentityV1 {
        &self.identity
    }

    /// Returns the checked stream partition hash.
    #[must_use]
    pub const fn partition_hash(&self) -> PartitionKeyHash {
        self.partition_hash
    }

    /// Returns the restore fence.
    #[must_use]
    pub const fn history_incarnation(&self) -> u64 {
        self.history_incarnation
    }

    /// Returns the compare-and-transition revision.
    #[must_use]
    pub const fn revision(&self) -> EventConsumerRevision {
        self.revision
    }

    /// Returns the contiguous terminal checkpoint.
    #[must_use]
    pub const fn checkpoint(&self) -> ConsumerCheckpointV1 {
        self.checkpoint
    }

    /// Borrows canonical sparse terminal resolutions.
    #[must_use]
    pub fn sparse_resolutions(&self) -> &[SparseConsumerResolutionV1] {
        &self.sparse_resolutions
    }

    /// Produces the exact next revision with coordinator-computed terminal state.
    pub fn advance(
        &self,
        checkpoint: ConsumerCheckpointV1,
        sparse_resolutions: Vec<SparseConsumerResolutionV1>,
    ) -> Result<Self, ConsumerStateError> {
        let revision = self
            .revision
            .checked_next()
            .ok_or(ConsumerStateError::RevisionExhausted)?;
        if checkpoint_order(checkpoint) < checkpoint_order(self.checkpoint) {
            return Err(ConsumerStateError::InvalidShape);
        }
        Self::checked(
            self.identity.clone(),
            self.partition_hash,
            self.history_incarnation,
            revision,
            checkpoint,
            sparse_resolutions,
        )
    }

    /// Produces an authorized seek state, including backward movement.
    pub fn seek(&self, checkpoint: ConsumerCheckpointV1) -> Result<Self, ConsumerStateError> {
        Self::checked(
            self.identity.clone(),
            self.partition_hash,
            self.history_incarnation,
            self.revision
                .checked_next()
                .ok_or(ConsumerStateError::RevisionExhausted)?,
            checkpoint,
            Vec::new(),
        )
    }

    /// Rebinds restored state to a new history incarnation and revision.
    pub fn restored(&self, history_incarnation: u64) -> Result<Self, ConsumerStateError> {
        Self::checked(
            self.identity.clone(),
            self.partition_hash,
            history_incarnation,
            self.revision
                .checked_next()
                .ok_or(ConsumerStateError::RevisionExhausted)?,
            self.checkpoint,
            self.sparse_resolutions.clone(),
        )
    }
}

const fn checkpoint_order(checkpoint: ConsumerCheckpointV1) -> Option<[u8; 12]> {
    match checkpoint {
        ConsumerCheckpointV1::BeforeFirst => None,
        ConsumerCheckpointV1::After(event_id) => Some(event_id.to_be_bytes()),
    }
}

/// Why the tenth failed attempt entered durable dead-letter state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConsumerDeadLetterReasonV1 {
    /// The lease expired before acknowledgement.
    LeaseExpired,
    /// The caller explicitly negatively acknowledged the attempt.
    NegativeAcknowledgement,
}

/// Closed durable state of one selected event for one consumer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConsumerDeliveryStateV1 {
    /// One exact attempt is currently leased.
    Leased {
        /// Attempt number in `1..=10`.
        attempt: EventDeliveryAttempt,
        /// Attempt-specific opaque token.
        token: EventLeaseToken,
        /// Wall-clock expiry supplied by the consumer coordinator.
        expires_at: Timestamp,
    },
    /// Prior attempt failed and the event is eligible at this instant.
    Retry {
        /// Number of failed attempts in `1..=9`.
        failed_attempts: EventDeliveryAttempt,
        /// Earliest next lease time; immediate retry uses the transition time.
        eligible_at: Timestamp,
    },
    /// Ten failed attempts terminally resolved delivery.
    DeadLettered {
        /// Fixed terminal attempt number ten.
        failed_attempts: EventDeliveryAttempt,
        /// Coordinator-observed terminal instant.
        dead_lettered_at: Timestamp,
        /// Closed final failure class.
        reason: ConsumerDeadLetterReasonV1,
    },
}

/// One durable consumer/event delivery row; it contains no event payload.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoredEventConsumerDeliveryV1 {
    consumer_identity_hash: EventConsumerIdentityHash,
    event_id: EventId,
    history_incarnation: u64,
    state: ConsumerDeliveryStateV1,
}

impl StoredEventConsumerDeliveryV1 {
    /// Checks the closed state and restore fence.
    pub fn new(
        consumer_identity_hash: EventConsumerIdentityHash,
        event_id: EventId,
        history_incarnation: u64,
        state: ConsumerDeliveryStateV1,
    ) -> Result<Self, ConsumerStateError> {
        if history_incarnation == 0 || !valid_delivery_state(state) {
            return Err(ConsumerStateError::InvalidShape);
        }
        Ok(Self {
            consumer_identity_hash,
            event_id,
            history_incarnation,
            state,
        })
    }

    /// Returns the owning consumer hash.
    #[must_use]
    pub const fn consumer_identity_hash(&self) -> EventConsumerIdentityHash {
        self.consumer_identity_hash
    }

    /// Returns the authoritative event identity.
    #[must_use]
    pub const fn event_id(&self) -> EventId {
        self.event_id
    }

    /// Returns the restore fence.
    #[must_use]
    pub const fn history_incarnation(&self) -> u64 {
        self.history_incarnation
    }

    /// Returns the closed delivery state.
    #[must_use]
    pub const fn state(&self) -> ConsumerDeliveryStateV1 {
        self.state
    }
}

const fn valid_delivery_state(state: ConsumerDeliveryStateV1) -> bool {
    match state {
        ConsumerDeliveryStateV1::Leased { .. } => true,
        ConsumerDeliveryStateV1::Retry {
            failed_attempts, ..
        } => failed_attempts.get() < 10,
        ConsumerDeliveryStateV1::DeadLettered {
            failed_attempts, ..
        } => failed_attempts.get() == 10,
    }
}

/// Bounded one-snapshot consumer state returned to its coordinator.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventConsumerSnapshotV1 {
    consumer: StoredEventConsumerV1,
    deliveries: Vec<StoredEventConsumerDeliveryV1>,
}

impl EventConsumerSnapshotV1 {
    /// Validates identity, incarnation, canonical order, bounds, and in-flight count.
    pub fn new(
        consumer: StoredEventConsumerV1,
        deliveries: Vec<StoredEventConsumerDeliveryV1>,
    ) -> Result<Self, ConsumerStateError> {
        if deliveries.len() > MAX_CONSUMER_DELIVERY_RECORDS {
            return Err(ConsumerStateError::LimitExceeded);
        }
        let mut previous = None;
        let mut in_flight = 0_usize;
        for delivery in &deliveries {
            if delivery.consumer_identity_hash != consumer.identity.identity_hash
                || delivery.history_incarnation != consumer.history_incarnation
                || previous.is_some_and(|event_id: EventId| event_id >= delivery.event_id)
            {
                return Err(ConsumerStateError::InvalidShape);
            }
            if matches!(delivery.state, ConsumerDeliveryStateV1::Leased { .. }) {
                in_flight += 1;
            }
            previous = Some(delivery.event_id);
        }
        if in_flight > MAX_CONSUMER_IN_FLIGHT {
            return Err(ConsumerStateError::LimitExceeded);
        }
        Ok(Self {
            consumer,
            deliveries,
        })
    }

    /// Borrows consumer state.
    #[must_use]
    pub const fn consumer(&self) -> &StoredEventConsumerV1 {
        &self.consumer
    }

    /// Borrows canonical delivery rows.
    #[must_use]
    pub fn deliveries(&self) -> &[StoredEventConsumerDeliveryV1] {
        &self.deliveries
    }

    /// Returns the exact delivery precondition for an eligible first or retry lease.
    #[must_use]
    pub fn eligible_lease(
        &self,
        event_id: EventId,
        observed_at: Timestamp,
    ) -> Option<ExpectedConsumerDeliveryV1> {
        if !self.consumer.checkpoint().precedes(event_id)
            || self
                .consumer
                .sparse_resolutions()
                .iter()
                .any(|row| row.event_id() == event_id)
        {
            return None;
        }
        match self
            .deliveries
            .binary_search_by_key(&event_id, |row| row.event_id())
        {
            Err(_) => Some(ExpectedConsumerDeliveryV1::Absent),
            Ok(index) => match self.deliveries[index].state() {
                ConsumerDeliveryStateV1::Retry {
                    failed_attempts,
                    eligible_at,
                } if eligible_at <= observed_at => Some(ExpectedConsumerDeliveryV1::Retry {
                    failed_attempts,
                    eligible_at,
                }),
                _ => None,
            },
        }
    }
}

/// One consumer state was structurally invalid or exhausted a fixed bound.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConsumerStateError {
    /// A field, ordering rule, or cross-reference was invalid.
    InvalidShape,
    /// A fixed collection bound was exceeded.
    LimitExceeded,
    /// The per-consumer transition revision cannot advance.
    RevisionExhausted,
}

/// Exact expected state of one delivery row in an atomic transition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExpectedConsumerDeliveryV1 {
    /// No row may exist; this is a first attempt.
    Absent,
    /// The exact retry row must exist.
    Retry {
        /// Failed attempt count.
        failed_attempts: EventDeliveryAttempt,
        /// Exact retained eligibility instant.
        eligible_at: Timestamp,
    },
}

/// One candidate first/retry lease in canonical event order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConsumerLeaseCandidateV1 {
    expected: ExpectedConsumerDeliveryV1,
    replacement: StoredEventConsumerDeliveryV1,
}

impl ConsumerLeaseCandidateV1 {
    /// Checks that the replacement is leased and matches expected attempt progression.
    pub fn new(
        expected: ExpectedConsumerDeliveryV1,
        replacement: StoredEventConsumerDeliveryV1,
    ) -> Result<Self, ConsumerStateError> {
        let ConsumerDeliveryStateV1::Leased { attempt, .. } = replacement.state else {
            return Err(ConsumerStateError::InvalidShape);
        };
        let valid = match expected {
            ExpectedConsumerDeliveryV1::Absent => attempt.get() == 1,
            ExpectedConsumerDeliveryV1::Retry {
                failed_attempts, ..
            } => failed_attempts.checked_next() == Some(attempt),
        };
        if !valid {
            return Err(ConsumerStateError::InvalidShape);
        }
        Ok(Self {
            expected,
            replacement,
        })
    }

    /// Returns expected prior state.
    #[must_use]
    pub const fn expected(&self) -> ExpectedConsumerDeliveryV1 {
        self.expected
    }

    /// Borrows the exact leased replacement.
    #[must_use]
    pub const fn replacement(&self) -> &StoredEventConsumerDeliveryV1 {
        &self.replacement
    }
}

/// Closed atomic consumer transition. Constructors live with coordinator logic.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EventConsumerTransitionV1 {
    /// Create a missing consumer and lease its first bounded batch atomically.
    CreateAndLease {
        /// Initial consumer state.
        consumer: StoredEventConsumerV1,
        /// Canonical leased candidates.
        candidates: Vec<ConsumerLeaseCandidateV1>,
    },
    /// Lease a bounded batch under an exact current revision.
    Lease {
        /// Exact consumer identity hash.
        consumer_identity_hash: EventConsumerIdentityHash,
        /// Required current revision.
        expected_revision: EventConsumerRevision,
        /// Consumer state at the next revision with unchanged terminal state.
        replacement_consumer: StoredEventConsumerV1,
        /// Canonical leased candidates.
        candidates: Vec<ConsumerLeaseCandidateV1>,
    },
    /// Atomically resolve policy-hidden candidates and lease only visible ones.
    ///
    /// Construction is reserved to the first-party protected-delivery adapter
    /// after it evaluates current capability, row, and relationship authority
    /// inside the same storage mutation fence.
    PolicySelect {
        /// Exact consumer identity hash.
        consumer_identity_hash: EventConsumerIdentityHash,
        /// Required current revision, or `None` only when creating a consumer.
        expected_revision: Option<EventConsumerRevision>,
        /// Exact post-selection consumer state.
        replacement_consumer: StoredEventConsumerV1,
        /// Canonical newly leased visible candidates.
        candidates: Vec<ConsumerLeaseCandidateV1>,
        /// Complete examined stream prefix in canonical order.
        examined_events: Vec<EventId>,
        /// Policy-visible subset in canonical order.
        visible_events: Vec<EventId>,
    },
    /// Acknowledge one live lease and replace terminal state.
    Acknowledge {
        /// Required current consumer revision.
        expected_revision: EventConsumerRevision,
        /// Exact next consumer state.
        replacement_consumer: StoredEventConsumerV1,
        /// Acknowledged event.
        event_id: EventId,
        /// Exact live attempt token.
        token: EventLeaseToken,
        /// Current history incarnation.
        history_incarnation: u64,
        /// Coordinator-observed transition time.
        observed_at: Timestamp,
    },
    /// Acknowledge 1 to 64 live leases of one consumer as one net transition
    /// (`ADR-0421` decision 2).
    AcknowledgeBatch {
        /// Required current consumer revision.
        expected_revision: EventConsumerRevision,
        /// Exact next consumer state.
        replacement_consumer: StoredEventConsumerV1,
        /// The live leases this transition resolves, in ascending event order.
        leases: Vec<ConsumerAcknowledgementLeaseV1>,
        /// Current history incarnation.
        history_incarnation: u64,
        /// Coordinator-observed transition time.
        observed_at: Timestamp,
    },
    /// Release or dead-letter one live lease.
    NegativeAcknowledge {
        /// Required current consumer revision.
        expected_revision: EventConsumerRevision,
        /// Exact next consumer state.
        replacement_consumer: StoredEventConsumerV1,
        /// Exact replacement retry/dead-letter row.
        replacement_delivery: StoredEventConsumerDeliveryV1,
        /// Exact live attempt token.
        token: EventLeaseToken,
        /// Coordinator-observed transition time.
        observed_at: Timestamp,
    },
    /// Set an authorized selected-event checkpoint and remove later delivery state.
    Seek {
        /// Required current consumer revision.
        expected_revision: EventConsumerRevision,
        /// Exact next consumer state.
        replacement_consumer: StoredEventConsumerV1,
    },
    /// Remove one consumer and all delivery state.
    Retire {
        /// Exact identity hash.
        consumer_identity_hash: EventConsumerIdentityHash,
        /// Required current revision.
        expected_revision: EventConsumerRevision,
    },
    /// Atomically publish startup/restore-normalized state.
    Recover {
        /// Required current revision.
        expected_revision: EventConsumerRevision,
        /// Canonical recovery instant used for expiry and failure timestamps.
        observed_at: Timestamp,
        /// Exact next consumer state.
        replacement_consumer: StoredEventConsumerV1,
        /// Exact complete canonical replacement delivery rows.
        replacement_deliveries: Vec<StoredEventConsumerDeliveryV1>,
    },
}

impl EventConsumerTransitionV1 {
    /// Returns the exact consumer selected by this transition.
    #[must_use]
    pub fn consumer_identity_hash(&self) -> EventConsumerIdentityHash {
        match self {
            Self::CreateAndLease { consumer, .. } => consumer.identity().identity_hash(),
            Self::Lease {
                consumer_identity_hash,
                ..
            }
            | Self::PolicySelect {
                consumer_identity_hash,
                ..
            }
            | Self::Retire {
                consumer_identity_hash,
                ..
            } => *consumer_identity_hash,
            Self::Acknowledge {
                replacement_consumer,
                ..
            }
            | Self::AcknowledgeBatch {
                replacement_consumer,
                ..
            }
            | Self::NegativeAcknowledge {
                replacement_consumer,
                ..
            }
            | Self::Seek {
                replacement_consumer,
                ..
            }
            | Self::Recover {
                replacement_consumer,
                ..
            } => replacement_consumer.identity().identity_hash(),
        }
    }
}

/// Closed result of an atomic consumer transition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventConsumerTransitionResultV1 {
    /// The exact transition committed.
    Applied,
    /// A consumer or delivery row changed since coordinator inspection.
    StateChanged,
    /// The consumer did not exist.
    NotFound,
    /// A live lease prevents seek or retirement.
    OutstandingLease,
    /// The supplied lease was absent, stale, or already resolved.
    StaleLease,
    /// The supplied lease expired before acknowledgement.
    LeaseExpired,
    /// The event is at or before the checkpoint or already a sparse
    /// resolution; nothing changed (`ADR-0421` decision 3).
    AlreadyResolved,
}

/// Complete storage mutation produced by the backend-neutral transition evaluator.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EvaluatedEventConsumerTransitionV1 {
    /// No row changes; return this typed semantic outcome.
    NoChange(EventConsumerTransitionResultV1),
    /// Atomically replace the complete bounded consumer working set.
    Replace(Box<EventConsumerSnapshotV1>),
    /// Atomically remove the consumer and every delivery row.
    Retire(EventConsumerIdentityHash),
}

/// Evaluates one transition against one exact storage snapshot.
pub fn evaluate_event_consumer_transition(
    current: Option<EventConsumerSnapshotV1>,
    transition: EventConsumerTransitionV1,
) -> Result<EvaluatedEventConsumerTransitionV1, ConsumerStateError> {
    use EvaluatedEventConsumerTransitionV1::{NoChange, Replace, Retire};
    let selected = transition.consumer_identity_hash();
    if current
        .as_ref()
        .is_some_and(|snapshot| snapshot.consumer().identity().identity_hash() != selected)
    {
        return Err(ConsumerStateError::InvalidShape);
    }
    match transition {
        EventConsumerTransitionV1::CreateAndLease {
            consumer,
            candidates,
        } => {
            if current.is_some() {
                return Ok(NoChange(EventConsumerTransitionResultV1::StateChanged));
            }
            if consumer.revision() != EventConsumerRevision::first()
                || (!candidates.is_empty()
                    && consumer.checkpoint() != ConsumerCheckpointV1::BeforeFirst)
                || !consumer.sparse_resolutions().is_empty()
            {
                return Err(ConsumerStateError::InvalidShape);
            }
            let deliveries = evaluate_candidates(&consumer, &[], candidates)?;
            Ok(Replace(Box::new(EventConsumerSnapshotV1::new(
                consumer, deliveries,
            )?)))
        }
        EventConsumerTransitionV1::Lease {
            expected_revision,
            replacement_consumer,
            candidates,
            ..
        } => {
            let Some(current) = current else {
                return Ok(NoChange(EventConsumerTransitionResultV1::NotFound));
            };
            if current.consumer().revision() != expected_revision {
                return Ok(NoChange(EventConsumerTransitionResultV1::StateChanged));
            }
            let empty_prefix_advance = candidates.is_empty()
                && replacement_consumer.checkpoint() != current.consumer().checkpoint();
            if empty_prefix_advance {
                let ConsumerCheckpointV1::After(new_upper) = replacement_consumer.checkpoint()
                else {
                    return Err(ConsumerStateError::InvalidShape);
                };
                if !current.consumer().checkpoint().precedes(new_upper)
                    || current.deliveries().iter().any(|row| {
                        row.event_id() <= new_upper
                            && matches!(
                                row.state(),
                                ConsumerDeliveryStateV1::Leased { .. }
                                    | ConsumerDeliveryStateV1::Retry { .. }
                            )
                    })
                    || replacement_consumer
                        .sparse_resolutions()
                        .iter()
                        .any(|res| res.event_id() <= new_upper)
                {
                    return Err(ConsumerStateError::InvalidShape);
                }
            }
            validate_consumer_replacement(
                current.consumer(),
                &replacement_consumer,
                false,
                empty_prefix_advance,
                false,
            )?;
            let mut deliveries = current.deliveries().to_vec();
            for row in evaluate_candidates(current.consumer(), &deliveries, candidates)? {
                match delivery_index(&deliveries, row.event_id()) {
                    Ok(index) => deliveries[index] = row,
                    Err(index) => deliveries.insert(index, row),
                }
            }
            evict_oldest_dead_letters_to_fit(&mut deliveries);
            Ok(Replace(Box::new(EventConsumerSnapshotV1::new(
                replacement_consumer,
                deliveries,
            )?)))
        }
        EventConsumerTransitionV1::PolicySelect {
            expected_revision,
            replacement_consumer,
            candidates,
            examined_events,
            visible_events,
            ..
        } => {
            if current
                .as_ref()
                .map(|snapshot| snapshot.consumer().revision())
                != expected_revision
            {
                return Ok(NoChange(EventConsumerTransitionResultV1::StateChanged));
            }
            if !strict_event_order(&examined_events)
                || !strict_event_order(&visible_events)
                || !ordered_subset(&examined_events, &visible_events)
            {
                return Err(ConsumerStateError::InvalidShape);
            }
            let identity = replacement_consumer.identity().identity_hash();
            let (checkpoint, sparse) = match current.as_ref() {
                Some(snapshot) => {
                    validate_consumer_replacement(
                        snapshot.consumer(),
                        &replacement_consumer,
                        true,
                        false,
                        false,
                    )?;
                    resolve_policy_hidden_state(
                        snapshot.consumer(),
                        &examined_events,
                        &visible_events,
                    )?
                }
                None => {
                    if replacement_consumer.revision() != EventConsumerRevision::first() {
                        return Err(ConsumerStateError::InvalidShape);
                    }
                    let initial = StoredEventConsumerV1::initial(
                        replacement_consumer.identity().clone(),
                        replacement_consumer.partition_hash(),
                        replacement_consumer.history_incarnation(),
                    )?;
                    resolve_policy_hidden_state(&initial, &examined_events, &visible_events)?
                }
            };
            if replacement_consumer.checkpoint() != checkpoint
                || replacement_consumer.sparse_resolutions() != sparse
            {
                return Err(ConsumerStateError::InvalidShape);
            }
            let existing = current
                .as_ref()
                .map_or(&[][..], |snapshot| snapshot.deliveries());
            let mut deliveries = existing
                .iter()
                .filter(|row| {
                    visible_events.binary_search(&row.event_id()).is_ok()
                        || examined_events.binary_search(&row.event_id()).is_err()
                })
                .cloned()
                .collect::<Vec<_>>();
            for row in evaluate_candidates(&replacement_consumer, existing, candidates)? {
                if !visible_events.contains(&row.event_id())
                    || row.consumer_identity_hash() != identity
                {
                    return Err(ConsumerStateError::InvalidShape);
                }
                match delivery_index(&deliveries, row.event_id()) {
                    Ok(index) => deliveries[index] = row,
                    Err(index) => deliveries.insert(index, row),
                }
            }
            evict_oldest_dead_letters_to_fit(&mut deliveries);
            Ok(Replace(Box::new(EventConsumerSnapshotV1::new(
                replacement_consumer,
                deliveries,
            )?)))
        }
        EventConsumerTransitionV1::Acknowledge {
            expected_revision,
            replacement_consumer,
            event_id,
            token,
            history_incarnation,
            observed_at,
        } => {
            let Some(current) = current else {
                return Ok(NoChange(EventConsumerTransitionResultV1::NotFound));
            };
            if current.consumer().revision() != expected_revision {
                return Ok(NoChange(EventConsumerTransitionResultV1::StateChanged));
            }
            validate_consumer_replacement(
                current.consumer(),
                &replacement_consumer,
                true,
                false,
                false,
            )?;
            let Ok(index) = delivery_index(current.deliveries(), event_id) else {
                return Ok(NoChange(EventConsumerTransitionResultV1::StaleLease));
            };
            match current.deliveries()[index].state() {
                ConsumerDeliveryStateV1::Leased {
                    token: live,
                    expires_at,
                    ..
                } if live == token
                    && history_incarnation == current.consumer().history_incarnation() =>
                {
                    if observed_at >= expires_at {
                        return Ok(NoChange(EventConsumerTransitionResultV1::LeaseExpired));
                    }
                }
                _ => return Ok(NoChange(EventConsumerTransitionResultV1::StaleLease)),
            }
            if !terminally_resolves(&replacement_consumer, event_id) {
                return Err(ConsumerStateError::InvalidShape);
            }
            let mut deliveries = current.deliveries().to_vec();
            deliveries.remove(index);
            Ok(Replace(Box::new(EventConsumerSnapshotV1::new(
                replacement_consumer,
                deliveries,
            )?)))
        }
        EventConsumerTransitionV1::AcknowledgeBatch {
            expected_revision,
            replacement_consumer,
            leases,
            history_incarnation,
            observed_at,
        } => {
            let Some(current) = current else {
                return Ok(NoChange(EventConsumerTransitionResultV1::NotFound));
            };
            if current.consumer().revision() != expected_revision {
                return Ok(NoChange(EventConsumerTransitionResultV1::StateChanged));
            }
            if leases.is_empty()
                || leases.len() > MAX_CONSUMER_ACKNOWLEDGEMENT_LEASES
                || !leases
                    .windows(2)
                    .all(|pair| pair[0].event_id < pair[1].event_id)
            {
                return Err(ConsumerStateError::InvalidShape);
            }
            validate_consumer_replacement(
                current.consumer(),
                &replacement_consumer,
                true,
                false,
                false,
            )?;
            let mut deliveries = current.deliveries().to_vec();
            for lease in &leases {
                let Ok(index) = delivery_index(&deliveries, lease.event_id) else {
                    return Ok(NoChange(EventConsumerTransitionResultV1::StateChanged));
                };
                match deliveries[index].state() {
                    ConsumerDeliveryStateV1::Leased {
                        token: live,
                        expires_at,
                        ..
                    } if live == lease.token
                        && history_incarnation == current.consumer().history_incarnation()
                        && observed_at < expires_at => {}
                    _ => return Ok(NoChange(EventConsumerTransitionResultV1::StateChanged)),
                }
                if !terminally_resolves(&replacement_consumer, lease.event_id) {
                    return Err(ConsumerStateError::InvalidShape);
                }
                deliveries.remove(index);
            }
            Ok(Replace(Box::new(EventConsumerSnapshotV1::new(
                replacement_consumer,
                deliveries,
            )?)))
        }
        EventConsumerTransitionV1::NegativeAcknowledge {
            expected_revision,
            replacement_consumer,
            replacement_delivery,
            token,
            observed_at,
        } => {
            let Some(current) = current else {
                return Ok(NoChange(EventConsumerTransitionResultV1::NotFound));
            };
            if current.consumer().revision() != expected_revision {
                return Ok(NoChange(EventConsumerTransitionResultV1::StateChanged));
            }
            validate_consumer_replacement(
                current.consumer(),
                &replacement_consumer,
                true,
                false,
                false,
            )?;
            let event_id = replacement_delivery.event_id();
            let Ok(index) = delivery_index(current.deliveries(), event_id) else {
                return Ok(NoChange(EventConsumerTransitionResultV1::StaleLease));
            };
            let old = &current.deliveries()[index];
            let ConsumerDeliveryStateV1::Leased {
                attempt,
                token: live,
                expires_at,
            } = old.state()
            else {
                return Ok(NoChange(EventConsumerTransitionResultV1::StaleLease));
            };
            if live != token
                || old.history_incarnation() != current.consumer().history_incarnation()
            {
                return Ok(NoChange(EventConsumerTransitionResultV1::StaleLease));
            }
            if observed_at >= expires_at {
                return Ok(NoChange(EventConsumerTransitionResultV1::LeaseExpired));
            }
            if replacement_delivery.consumer_identity_hash() != selected
                || replacement_delivery.history_incarnation()
                    != current.consumer().history_incarnation()
                || !valid_failure_replacement(attempt, replacement_delivery.state())
                || (matches!(
                    replacement_delivery.state(),
                    ConsumerDeliveryStateV1::DeadLettered { .. }
                ) != terminally_resolves(&replacement_consumer, event_id))
            {
                return Err(ConsumerStateError::InvalidShape);
            }
            let mut deliveries = current.deliveries().to_vec();
            deliveries[index] = replacement_delivery;
            Ok(Replace(Box::new(EventConsumerSnapshotV1::new(
                replacement_consumer,
                deliveries,
            )?)))
        }
        EventConsumerTransitionV1::Seek {
            expected_revision,
            replacement_consumer,
        } => {
            let Some(current) = current else {
                return Ok(NoChange(EventConsumerTransitionResultV1::NotFound));
            };
            if current.consumer().revision() != expected_revision {
                return Ok(NoChange(EventConsumerTransitionResultV1::StateChanged));
            }
            if current
                .deliveries()
                .iter()
                .any(|row| matches!(row.state(), ConsumerDeliveryStateV1::Leased { .. }))
            {
                return Ok(NoChange(EventConsumerTransitionResultV1::OutstandingLease));
            }
            validate_consumer_replacement(
                current.consumer(),
                &replacement_consumer,
                false,
                true,
                false,
            )?;
            if !replacement_consumer.sparse_resolutions().is_empty() {
                return Err(ConsumerStateError::InvalidShape);
            }
            Ok(Replace(Box::new(EventConsumerSnapshotV1::new(
                replacement_consumer,
                Vec::new(),
            )?)))
        }
        EventConsumerTransitionV1::Retire {
            expected_revision, ..
        } => {
            let Some(current) = current else {
                return Ok(NoChange(EventConsumerTransitionResultV1::NotFound));
            };
            if current.consumer().revision() != expected_revision {
                return Ok(NoChange(EventConsumerTransitionResultV1::StateChanged));
            }
            if current
                .deliveries()
                .iter()
                .any(|row| matches!(row.state(), ConsumerDeliveryStateV1::Leased { .. }))
            {
                return Ok(NoChange(EventConsumerTransitionResultV1::OutstandingLease));
            }
            Ok(Retire(selected))
        }
        EventConsumerTransitionV1::Recover {
            expected_revision,
            observed_at,
            replacement_consumer,
            replacement_deliveries,
        } => {
            let Some(current) = current else {
                return Ok(NoChange(EventConsumerTransitionResultV1::NotFound));
            };
            if current.consumer().revision() != expected_revision {
                return Ok(NoChange(EventConsumerTransitionResultV1::StateChanged));
            }
            validate_consumer_replacement(
                current.consumer(),
                &replacement_consumer,
                true,
                true,
                true,
            )?;
            validate_recovery_replacement(
                &current,
                observed_at,
                &replacement_consumer,
                &replacement_deliveries,
            )?;
            if current.consumer().history_incarnation()
                == replacement_consumer.history_incarnation()
                && current.deliveries() == replacement_deliveries
            {
                return Err(ConsumerStateError::InvalidShape);
            }
            Ok(Replace(Box::new(EventConsumerSnapshotV1::new(
                replacement_consumer,
                replacement_deliveries,
            )?)))
        }
    }
}

/// Reclaims oldest already-terminal `DeadLettered` rows FIFO when inserting new
/// delivery rows would exceed `MAX_CONSUMER_DELIVERY_RECORDS` (F-124 / D-16).
/// Live `Leased` and `Retry` rows are never evicted.
fn evict_oldest_dead_letters_to_fit(deliveries: &mut Vec<StoredEventConsumerDeliveryV1>) {
    while deliveries.len() > MAX_CONSUMER_DELIVERY_RECORDS {
        let Some(oldest_dead_letter) = deliveries
            .iter()
            .position(|row| matches!(row.state(), ConsumerDeliveryStateV1::DeadLettered { .. }))
        else {
            break;
        };
        deliveries.remove(oldest_dead_letter);
    }
}

fn validate_consumer_replacement(
    current: &StoredEventConsumerV1,
    replacement: &StoredEventConsumerV1,
    terminal_may_change: bool,
    checkpoint_may_change: bool,
    incarnation_may_change: bool,
) -> Result<(), ConsumerStateError> {
    if current.identity() != replacement.identity()
        || current.partition_hash() != replacement.partition_hash()
        || (!incarnation_may_change
            && current.history_incarnation() != replacement.history_incarnation())
        || current.revision().checked_next() != Some(replacement.revision())
        || (!terminal_may_change
            && !checkpoint_may_change
            && (current.checkpoint() != replacement.checkpoint()
                || current.sparse_resolutions() != replacement.sparse_resolutions()))
    {
        return Err(ConsumerStateError::InvalidShape);
    }
    Ok(())
}

fn evaluate_candidates(
    consumer: &StoredEventConsumerV1,
    existing: &[StoredEventConsumerDeliveryV1],
    candidates: Vec<ConsumerLeaseCandidateV1>,
) -> Result<Vec<StoredEventConsumerDeliveryV1>, ConsumerStateError> {
    if candidates.len() > MAX_CONSUMER_BATCH_ITEMS {
        return Err(ConsumerStateError::LimitExceeded);
    }
    let mut prior = None;
    let mut rows = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let row = candidate.replacement().clone();
        if row.consumer_identity_hash() != consumer.identity().identity_hash()
            || row.history_incarnation() != consumer.history_incarnation()
            || prior.is_some_and(|event: EventId| event >= row.event_id())
        {
            return Err(ConsumerStateError::InvalidShape);
        }
        match (
            candidate.expected(),
            delivery_index(existing, row.event_id()),
        ) {
            (ExpectedConsumerDeliveryV1::Absent, Err(_)) => {}
            (
                ExpectedConsumerDeliveryV1::Retry {
                    failed_attempts,
                    eligible_at,
                },
                Ok(index),
            ) if existing[index].state()
                == ConsumerDeliveryStateV1::Retry {
                    failed_attempts,
                    eligible_at,
                } => {}
            _ => return Err(ConsumerStateError::InvalidShape),
        }
        prior = Some(row.event_id());
        rows.push(row);
    }
    Ok(rows)
}

fn valid_failure_replacement(
    attempt: EventDeliveryAttempt,
    replacement: ConsumerDeliveryStateV1,
) -> bool {
    match replacement {
        ConsumerDeliveryStateV1::Retry {
            failed_attempts, ..
        } => failed_attempts == attempt && attempt.get() < MAX_EVENT_DELIVERY_ATTEMPTS,
        ConsumerDeliveryStateV1::DeadLettered {
            failed_attempts, ..
        } => failed_attempts == attempt && attempt.get() == MAX_EVENT_DELIVERY_ATTEMPTS,
        ConsumerDeliveryStateV1::Leased { .. } => false,
    }
}

fn terminally_resolves(consumer: &StoredEventConsumerV1, event_id: EventId) -> bool {
    !consumer.checkpoint().precedes(event_id)
        || consumer
            .sparse_resolutions()
            .iter()
            .any(|resolution| resolution.event_id() == event_id)
}

fn delivery_index(
    rows: &[StoredEventConsumerDeliveryV1],
    event_id: EventId,
) -> Result<usize, usize> {
    rows.binary_search_by_key(&event_id, |row| row.event_id())
}

/// Specialized storage port for consumer inspection and atomic transitions.
pub trait EventConsumerRepository {
    /// Reads one exact bounded consumer snapshot in one storage view.
    fn inspect_event_consumer(
        &self,
        consumer_identity_hash: EventConsumerIdentityHash,
    ) -> Result<Option<EventConsumerSnapshotV1>, StorageError>;

    /// Applies one closed transition atomically without an application sequence.
    fn transition_event_consumer(
        &mut self,
        transition: EventConsumerTransitionV1,
    ) -> Result<EventConsumerTransitionResultV1, StorageError>;

    /// Reads and validates the complete bounded consumer inventory.
    fn inspect_event_consumer_inventory(
        &self,
    ) -> Result<Vec<EventConsumerSnapshotV1>, StorageError>;

    /// Returns the exact minimum conservative consumer retention frontier.
    fn event_consumer_retention_low_water(&self) -> Result<Option<u64>, StorageError>;
}

/// Normalizes every consumer lease before public operations become available.
///
/// Ordinary restart retains unexpired leases. Expired leases become immediate
/// retries or terminal dead letters. A restore-incarnation change invalidates
/// every live lease and rebinds every retained delivery row to the new fence.
pub fn recover_event_consumers<R: EventConsumerRepository>(
    repository: &mut R,
    observed_at: Timestamp,
    history_incarnation: u64,
) -> Result<(), StorageError> {
    if history_incarnation == 0 {
        return Err(invariant_error("invalid recovery incarnation"));
    }
    let inventory = repository.inspect_event_consumer_inventory()?;
    if inventory.len() > MAX_EVENT_CONSUMERS {
        return Err(invariant_error("consumer inventory exceeded bound"));
    }
    for snapshot in inventory {
        let incarnation_changed = snapshot.consumer().history_incarnation() != history_incarnation;
        let has_expired = snapshot.deliveries().iter().any(|delivery| {
            matches!(
                delivery.state(),
                ConsumerDeliveryStateV1::Leased { expires_at, .. }
                    if observed_at >= expires_at
            )
        });
        if !incarnation_changed && !has_expired {
            continue;
        }
        let (replacement_consumer, replacement_deliveries) = normalize_consumer_recovery(
            &snapshot,
            observed_at,
            history_incarnation,
            incarnation_changed,
        )?;
        let result = repository.transition_event_consumer(EventConsumerTransitionV1::Recover {
            expected_revision: snapshot.consumer().revision(),
            observed_at,
            replacement_consumer,
            replacement_deliveries,
        })?;
        if result != EventConsumerTransitionResultV1::Applied {
            return Err(invariant_error(
                "consumer changed during exclusive recovery",
            ));
        }
    }
    Ok(())
}

fn validate_recovery_replacement(
    current: &EventConsumerSnapshotV1,
    observed_at: Timestamp,
    replacement_consumer: &StoredEventConsumerV1,
    replacement_deliveries: &[StoredEventConsumerDeliveryV1],
) -> Result<(), ConsumerStateError> {
    if current.deliveries().len() != replacement_deliveries.len() {
        return Err(ConsumerStateError::InvalidShape);
    }
    let incarnation_changed =
        current.consumer().history_incarnation() != replacement_consumer.history_incarnation();
    let mut expected_sparse = current.consumer().sparse_resolutions().to_vec();
    for (before, after) in current.deliveries().iter().zip(replacement_deliveries) {
        if before.consumer_identity_hash() != after.consumer_identity_hash()
            || before.event_id() != after.event_id()
            || after.history_incarnation() != replacement_consumer.history_incarnation()
        {
            return Err(ConsumerStateError::InvalidShape);
        }
        match before.state() {
            ConsumerDeliveryStateV1::Leased {
                attempt,
                token,
                expires_at,
            } if !incarnation_changed && observed_at < expires_at => {
                if after.state()
                    != (ConsumerDeliveryStateV1::Leased {
                        attempt,
                        token,
                        expires_at,
                    })
                {
                    return Err(ConsumerStateError::InvalidShape);
                }
            }
            ConsumerDeliveryStateV1::Leased { attempt, .. }
                if attempt.get() < MAX_EVENT_DELIVERY_ATTEMPTS =>
            {
                if after.state()
                    != (ConsumerDeliveryStateV1::Retry {
                        failed_attempts: attempt,
                        eligible_at: observed_at,
                    })
                {
                    return Err(ConsumerStateError::InvalidShape);
                }
            }
            ConsumerDeliveryStateV1::Leased { attempt, .. } => {
                if after.state()
                    != (ConsumerDeliveryStateV1::DeadLettered {
                        failed_attempts: attempt,
                        dead_lettered_at: observed_at,
                        reason: ConsumerDeadLetterReasonV1::LeaseExpired,
                    })
                {
                    return Err(ConsumerStateError::InvalidShape);
                }
                match expected_sparse
                    .binary_search_by_key(&before.event_id(), |item| item.event_id())
                {
                    Ok(_) => return Err(ConsumerStateError::InvalidShape),
                    Err(index) => expected_sparse.insert(
                        index,
                        SparseConsumerResolutionV1::new(
                            before.event_id(),
                            SparseResolutionKindV1::DeadLettered,
                        ),
                    ),
                }
            }
            state if after.state() == state => {}
            _ => return Err(ConsumerStateError::InvalidShape),
        }
    }
    let mut expected_checkpoint = current.consumer().checkpoint();
    compact_overflow_recovery_checkpoint(
        &mut expected_checkpoint,
        &mut expected_sparse,
        replacement_deliveries,
    );
    if replacement_consumer.checkpoint() != expected_checkpoint
        || replacement_consumer.sparse_resolutions() != expected_sparse
    {
        return Err(ConsumerStateError::InvalidShape);
    }
    Ok(())
}

/// When recovery dead-letters an expired head lease while the sparse-resolution
/// set is already at capacity (F-121), advance the checkpoint over the resolved
/// prefix strictly preceding the oldest remaining unresolved delivery row so
/// startup recovery never exceeds `MAX_CONSUMER_SPARSE_RESOLUTIONS`.
fn compact_overflow_recovery_checkpoint(
    checkpoint: &mut ConsumerCheckpointV1,
    sparse: &mut Vec<SparseConsumerResolutionV1>,
    deliveries: &[StoredEventConsumerDeliveryV1],
) {
    if sparse.len() <= MAX_CONSUMER_SPARSE_RESOLUTIONS {
        return;
    }
    let first_unresolved = deliveries
        .iter()
        .filter(|delivery| {
            matches!(
                delivery.state(),
                ConsumerDeliveryStateV1::Leased { .. } | ConsumerDeliveryStateV1::Retry { .. }
            )
        })
        .map(|delivery| delivery.event_id())
        .min();
    let mut advance_count = 0usize;
    let mut advanced_through = None;
    for item in sparse.iter() {
        if first_unresolved.is_some_and(|unresolved| item.event_id() >= unresolved) {
            break;
        }
        advanced_through = Some(item.event_id());
        advance_count += 1;
    }
    if let Some(event_id) = advanced_through {
        *checkpoint = ConsumerCheckpointV1::After(event_id);
        sparse.drain(0..advance_count);
    }
}

#[doc(hidden)]
pub fn normalize_consumer_recovery(
    snapshot: &EventConsumerSnapshotV1,
    observed_at: Timestamp,
    history_incarnation: u64,
    invalidate_all_leases: bool,
) -> Result<(StoredEventConsumerV1, Vec<StoredEventConsumerDeliveryV1>), StorageError> {
    let mut sparse = snapshot.consumer().sparse_resolutions().to_vec();
    let mut deliveries = Vec::with_capacity(snapshot.deliveries().len());
    for delivery in snapshot.deliveries() {
        let replacement_state = match delivery.state() {
            ConsumerDeliveryStateV1::Leased {
                attempt,
                expires_at,
                ..
            } if invalidate_all_leases || observed_at >= expires_at => {
                if attempt.get() == MAX_EVENT_DELIVERY_ATTEMPTS {
                    let resolution = SparseConsumerResolutionV1::new(
                        delivery.event_id(),
                        SparseResolutionKindV1::DeadLettered,
                    );
                    match sparse.binary_search_by_key(&delivery.event_id(), |item| item.event_id())
                    {
                        Ok(_) => return Err(invariant_error("duplicate recovery resolution")),
                        Err(index) => sparse.insert(index, resolution),
                    }
                    ConsumerDeliveryStateV1::DeadLettered {
                        failed_attempts: attempt,
                        dead_lettered_at: observed_at,
                        reason: ConsumerDeadLetterReasonV1::LeaseExpired,
                    }
                } else {
                    ConsumerDeliveryStateV1::Retry {
                        failed_attempts: attempt,
                        eligible_at: observed_at,
                    }
                }
            }
            state => state,
        };
        deliveries.push(
            StoredEventConsumerDeliveryV1::new(
                delivery.consumer_identity_hash(),
                delivery.event_id(),
                history_incarnation,
                replacement_state,
            )
            .map_err(|_| invariant_error("invalid recovered delivery"))?,
        );
    }
    let mut checkpoint = snapshot.consumer().checkpoint();
    compact_overflow_recovery_checkpoint(&mut checkpoint, &mut sparse, &deliveries);
    let replacement = if invalidate_all_leases {
        StoredEventConsumerV1::checked(
            snapshot.consumer().identity().clone(),
            snapshot.consumer().partition_hash(),
            history_incarnation,
            snapshot
                .consumer()
                .revision()
                .checked_next()
                .ok_or_else(|| invariant_error("consumer recovery revision exhausted"))?,
            checkpoint,
            sparse,
        )
    } else {
        snapshot.consumer().advance(checkpoint, sparse)
    }
    .map_err(|_| invariant_error("invalid recovered consumer"))?;
    Ok((replacement, deliveries))
}

/// Checked high-level lease intent supplied by the API-neutral coordinator.
pub struct CoordinateConsumerLeaseV1 {
    /// Complete exact durable consumer identity.
    pub identity: EventConsumerIdentityV1,
    /// Catalog-proven selected partition.
    pub partition_hash: PartitionKeyHash,
    /// Current durable history incarnation.
    pub history_incarnation: u64,
    /// Coordinator-observed current instant.
    pub observed_at: Timestamp,
    /// Common expiry for newly leased attempts.
    pub expires_at: Timestamp,
    /// Selected stream events after the current checkpoint, in order.
    pub selected_events: Vec<EventId>,
    /// Verified upper bound of an empty scanned non-matching prefix (F-123).
    /// When `selected_events` is empty and no live/retry delivery lies at or
    /// below this bound, the consumer checkpoint advances to `After(upper)`.
    pub scanned_upper: Option<EventId>,
    /// Fresh opaque tokens, one per possible returned lease.
    pub tokens: Vec<EventLeaseToken>,
    /// Requested batch bound in `1..=64`.
    pub batch_limit: u8,
    /// Requested live-lease bound in `1..=64`.
    pub in_flight_limit: u8,
}

/// One newly committed lease returned without an event payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CoordinatedConsumerLeaseV1 {
    /// Authoritative selected event.
    pub event_id: EventId,
    /// Caller-visible identity of the same event in the pinned policy view.
    pub released_id: EventId,
    /// Durable delivery attempt.
    pub attempt: EventDeliveryAttempt,
    /// Attempt-specific opaque token.
    pub token: EventLeaseToken,
    /// Exclusive acknowledgement deadline.
    pub expires_at: Timestamp,
}

/// Checked high-level acknowledgement intent.
pub struct CoordinateConsumerAcknowledgementV1 {
    /// Exact durable consumer identity.
    pub identity: EventConsumerIdentityV1,
    /// Selected leased event.
    pub event_id: EventId,
    /// Attempt-specific token.
    pub token: EventLeaseToken,
    /// Token restore fence.
    pub history_incarnation: u64,
    /// Coordinator-observed current instant.
    pub observed_at: Timestamp,
    /// Complete selected prefix strictly after the current checkpoint.
    pub selected_prefix: Vec<EventId>,
}

/// The most leases one acknowledgement carries: one pull's bound
/// (`ADR-0421` decision 1).
pub const MAX_CONSUMER_ACKNOWLEDGEMENT_LEASES: usize = MAX_CONSUMER_BATCH_ITEMS;

/// One leased event a batched acknowledgement names, with its attempt token.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConsumerAcknowledgementLeaseV1 {
    /// Leased event.
    pub event_id: EventId,
    /// Attempt-specific token.
    pub token: EventLeaseToken,
}

/// Checked batched acknowledgement intent (`ADR-0421` decisions 1 and 2).
pub struct CoordinateConsumerAcknowledgementBatchV1 {
    /// Exact durable consumer identity.
    pub identity: EventConsumerIdentityV1,
    /// 1 to 64 leases in strictly ascending event order.
    pub leases: Vec<ConsumerAcknowledgementLeaseV1>,
    /// Token restore fence.
    pub history_incarnation: u64,
    /// Coordinator-observed current instant.
    pub observed_at: Timestamp,
    /// The checkpoint the selected prefix was read from.
    pub prefix_after: ConsumerCheckpointV1,
    /// Complete selected prefix strictly after `prefix_after` through the
    /// highest lease above it; empty when no lease lies above it.
    pub selected_prefix: Vec<EventId>,
}

/// One already-inspected batched acknowledgement: one answer per lease in
/// request order, and the one net transition when any lease applies.
#[doc(hidden)]
#[derive(Debug)]
pub struct PreparedConsumerAcknowledgementBatchV1 {
    /// One answer per lease, in request order.
    pub answers: Vec<EventConsumerTransitionResultV1>,
    /// The net consumer transition, present only when a lease applies.
    pub transition: Option<EventConsumerTransitionV1>,
}

/// Checked high-level negative-acknowledgement intent.
pub struct CoordinateConsumerNegativeAcknowledgementV1 {
    /// Exact durable consumer identity.
    pub identity: EventConsumerIdentityV1,
    /// Selected leased event.
    pub event_id: EventId,
    /// Attempt-specific token.
    pub token: EventLeaseToken,
    /// Coordinator-observed current instant.
    pub observed_at: Timestamp,
    /// Retry eligibility, equal to or later than `observed_at`.
    pub eligible_at: Timestamp,
    /// Complete selected prefix strictly after the current checkpoint.
    pub selected_prefix: Vec<EventId>,
}

/// One already-inspected acknowledgement preparation.
///
/// First-party storage adapters use this closed result to keep capability,
/// current-row policy, and the resulting consumer transition inside one
/// authoritative mutation fence.
#[doc(hidden)]
#[allow(
    clippy::large_enum_variant,
    reason = "the move-only transition remains inline so the coordinator can consume it without a second allocation"
)]
pub enum PreparedConsumerResolutionV1 {
    /// No mutation is permitted or required.
    NoChange(EventConsumerTransitionResultV1),
    /// Exact transition derived from the supplied authoritative snapshot.
    Transition(EventConsumerTransitionV1),
}

/// Public-safe consumer status derived from one durable snapshot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoordinatedConsumerStatusV1 {
    /// Current compare-and-transition revision.
    pub revision: EventConsumerRevision,
    /// Current contiguous selected-event checkpoint.
    pub checkpoint: ConsumerCheckpointV1,
    /// Durable history incarnation.
    pub history_incarnation: u64,
    /// Number of live leases.
    pub live_leases: u8,
    /// Number of retry-ready or delayed rows.
    pub retries: u16,
    /// Number of retained dead-letter rows.
    pub dead_letters: u16,
}

/// Result of one high-level lease coordination attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoordinateConsumerLeaseResultV1 {
    /// Atomic transition outcome.
    pub transition: EventConsumerTransitionResultV1,
    /// Leases present only when `transition` is applied.
    pub leases: Vec<CoordinatedConsumerLeaseV1>,
    /// Post-transition status when available.
    pub status: Option<CoordinatedConsumerStatusV1>,
}

/// Move-only, process-local lease preparation. It carries the exact expected
/// consumer and transition, not a lease or permission to deliver a work item.
#[doc(hidden)]
pub struct PreparedEventConsumerLeaseV1 {
    /// Consumer snapshot used to select the exact delivery.
    pub expected: Option<EventConsumerSnapshotV1>,
    /// Proposed atomic consumer and checkpoint changes.
    pub transition: EventConsumerTransitionV1,
    /// One selected delivery (the current contextual pull limit).
    pub lease: CoordinatedConsumerLeaseV1,
    /// Protected event/rank evidence to revalidate on the writer.
    pub admission: Option<crate::EventPolicyAdmissionFenceV1>,
    /// Writer view in which protected release positions were checked.
    pub admission_head: Option<riffdb_types::CommitSequence>,
}

/// Maximum distinct entity scopes one hydration may declare as its read set.
pub const MAX_HYDRATION_READ_SCOPES_V1: usize = 256;

/// Conservative entity scopes read by one contextual hydration.
///
/// A scope is an entity type, optionally narrowed to keys that begin with an
/// exact encoded partition prefix. A later change to any key inside a scope
/// invalidates the hydrated view.
#[doc(hidden)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HydrationReadSetV1 {
    scopes: Vec<(riffdb_types::EntityTypeId, Option<Vec<u8>>)>,
}

impl HydrationReadSetV1 {
    /// Canonicalizes scopes; a whole-type scope subsumes that type's prefixes.
    /// Returns `None` above [`MAX_HYDRATION_READ_SCOPES_V1`].
    #[must_use]
    pub fn new(mut scopes: Vec<(riffdb_types::EntityTypeId, Option<Vec<u8>>)>) -> Option<Self> {
        scopes.sort_unstable();
        scopes.dedup();
        let whole = scopes
            .iter()
            .filter(|(_, prefix)| prefix.is_none())
            .map(|(entity, _)| *entity)
            .collect::<std::collections::BTreeSet<_>>();
        scopes.retain(|(entity, prefix)| prefix.is_none() || !whole.contains(entity));
        (scopes.len() <= MAX_HYDRATION_READ_SCOPES_V1).then_some(Self { scopes })
    }

    /// Whether a change to `target` may alter what the hydration read.
    #[must_use]
    pub fn covers(&self, target: &crate::EntityTarget) -> bool {
        let key = target.key().as_bytes();
        self.scopes.iter().any(|(entity, prefix)| {
            *entity == target.entity_type_id()
                && prefix
                    .as_deref()
                    .is_none_or(|prefix| key.starts_with(prefix))
        })
    }
}

/// Exact hydration evidence joined to one prepared lease by the service.
#[doc(hidden)]
pub struct HydratedEventConsumerLeaseV1 {
    /// The original, unpublished lease and its exact predecessor.
    pub prepared: PreparedEventConsumerLeaseV1,
    /// The common application view of every hydration for this trigger.
    pub context_head: riffdb_types::CommitSequence,
    /// Catalog binding under which every hydration executed.
    pub catalog_hash: riffdb_types::ContractBundleHash,
    /// Pinned reactive version which must still be inside the serving window.
    pub serving_version: riffdb_types::ContractVersion,
    /// The freshly authorized capability that will receive the lease.
    pub capability_id: riffdb_types::CapabilityId,
    /// Exact current capability revision.
    pub capability_revision: std::num::NonZeroU64,
    /// Entity scopes the hydration read at `context_head`.
    pub read_set: HydrationReadSetV1,
}
/// Inspects and projects one exact consumer without exposing durable rows.
pub fn coordinate_consumer_status<R: EventConsumerRepository>(
    repository: &R,
    identity: &EventConsumerIdentityV1,
) -> Result<Option<CoordinatedConsumerStatusV1>, StorageError> {
    repository
        .inspect_event_consumer(identity.identity_hash())
        .map(|snapshot| snapshot.as_ref().map(status_from_snapshot))
}

/// Closed result of validating one exact live lease without mutating it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CoordinatedConsumerLeaseValidationV1 {
    /// Every durable lease fence matches and the exclusive expiry is future.
    Live,
    /// The consumer does not exist.
    NotFound,
    /// The consumer exists but the requested attempt is not its exact live lease.
    Stale,
    /// The exact lease exists but its exclusive expiry has elapsed.
    Expired,
}

/// Validates one exact consumer lease in one bounded storage snapshot.
#[allow(clippy::too_many_arguments)]
pub fn coordinate_consumer_lease_validation<R: EventConsumerRepository>(
    repository: &R,
    identity: &EventConsumerIdentityV1,
    partition_hash: PartitionKeyHash,
    event_id: EventId,
    attempt: EventDeliveryAttempt,
    token: EventLeaseToken,
    history_incarnation: u64,
    observed_at: Timestamp,
) -> Result<CoordinatedConsumerLeaseValidationV1, StorageError> {
    let snapshot = repository.inspect_event_consumer(identity.identity_hash())?;
    evaluate_consumer_lease_validation(
        snapshot.as_ref(),
        identity,
        partition_hash,
        event_id,
        attempt,
        token,
        history_incarnation,
        observed_at,
    )
}

/// Evaluates one exact lease against a caller-owned authoritative snapshot.
///
/// This first-party seam lets storage implementations combine lease validation
/// with additional transaction-current authority checks without reopening a
/// second storage snapshot.
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn evaluate_consumer_lease_validation(
    snapshot: Option<&EventConsumerSnapshotV1>,
    identity: &EventConsumerIdentityV1,
    partition_hash: PartitionKeyHash,
    event_id: EventId,
    attempt: EventDeliveryAttempt,
    token: EventLeaseToken,
    history_incarnation: u64,
    observed_at: Timestamp,
) -> Result<CoordinatedConsumerLeaseValidationV1, StorageError> {
    let Some(snapshot) = snapshot else {
        return Ok(CoordinatedConsumerLeaseValidationV1::NotFound);
    };
    if snapshot.consumer().identity() != identity
        || snapshot.consumer().partition_hash() != partition_hash
        || snapshot.consumer().history_incarnation() != history_incarnation
    {
        return Err(invariant_error("consumer lease identity fence mismatch"));
    }
    let Ok(index) = delivery_index(snapshot.deliveries(), event_id) else {
        return Ok(CoordinatedConsumerLeaseValidationV1::Stale);
    };
    match snapshot.deliveries()[index].state() {
        ConsumerDeliveryStateV1::Leased {
            attempt: live_attempt,
            token: live_token,
            expires_at,
        } if live_attempt == attempt && live_token == token => {
            if observed_at < expires_at {
                Ok(CoordinatedConsumerLeaseValidationV1::Live)
            } else {
                Ok(CoordinatedConsumerLeaseValidationV1::Expired)
            }
        }
        ConsumerDeliveryStateV1::Leased { .. }
        | ConsumerDeliveryStateV1::Retry { .. }
        | ConsumerDeliveryStateV1::DeadLettered { .. } => {
            Ok(CoordinatedConsumerLeaseValidationV1::Stale)
        }
    }
}

/// Atomically leases selected events under the inspected revision.
pub fn coordinate_consumer_lease<R: EventConsumerRepository>(
    repository: &mut R,
    request: CoordinateConsumerLeaseV1,
) -> Result<CoordinateConsumerLeaseResultV1, StorageError> {
    coordinate_consumer_lease_inner(repository, request, None)
}

/// Plans a contextual lease without installing it. Empty scans and ordinary
/// expiry recovery still commit through the existing repository path.
#[doc(hidden)]
pub fn prepare_contextual_consumer_lease<R: EventConsumerRepository>(
    repository: &mut R,
    request: CoordinateConsumerLeaseV1,
) -> Result<
    (
        CoordinateConsumerLeaseResultV1,
        Option<PreparedEventConsumerLeaseV1>,
    ),
    StorageError,
> {
    let mut prepared = None;
    let result = coordinate_consumer_lease_inner(repository, request, Some(&mut prepared))?;
    Ok((result, prepared))
}

fn coordinate_consumer_lease_inner<R: EventConsumerRepository>(
    repository: &mut R,
    request: CoordinateConsumerLeaseV1,
    prepared: Option<&mut Option<PreparedEventConsumerLeaseV1>>,
) -> Result<CoordinateConsumerLeaseResultV1, StorageError> {
    let identity_hash = request.identity.identity_hash();
    if request.history_incarnation == 0
        || request.observed_at >= request.expires_at
        || request.batch_limit == 0
        || usize::from(request.batch_limit) > MAX_CONSUMER_BATCH_ITEMS
        || request.in_flight_limit == 0
        || usize::from(request.in_flight_limit) > MAX_CONSUMER_IN_FLIGHT
        || request.selected_events.len() > MAX_CONSUMER_SPARSE_RESOLUTIONS + 1
        || request.tokens.len() < usize::from(request.batch_limit)
        || !strict_event_order(&request.selected_events)
    {
        return Err(invariant_error("invalid coordinated consumer lease"));
    }
    let mut current = repository.inspect_event_consumer(identity_hash)?;
    if let Some(snapshot) = current.as_ref()
        && (snapshot.consumer().identity() != &request.identity
            || snapshot.consumer().partition_hash() != request.partition_hash
            || snapshot.consumer().history_incarnation() != request.history_incarnation)
    {
        return Err(invariant_error("consumer identity fence mismatch"));
    }

    if current.as_ref().is_some_and(|snapshot| {
        snapshot.deliveries().iter().any(|delivery| {
            matches!(
                delivery.state(),
                ConsumerDeliveryStateV1::Leased { expires_at, .. }
                    if request.observed_at >= expires_at
            )
        })
    }) {
        let snapshot = current
            .as_ref()
            .ok_or_else(|| invariant_error("consumer disappeared during lease normalization"))?;
        let (replacement_consumer, replacement_deliveries) = normalize_consumer_recovery(
            snapshot,
            request.observed_at,
            request.history_incarnation,
            false,
        )?;
        let transition =
            repository.transition_event_consumer(EventConsumerTransitionV1::Recover {
                expected_revision: snapshot.consumer().revision(),
                observed_at: request.observed_at,
                replacement_consumer,
                replacement_deliveries,
            })?;
        if transition != EventConsumerTransitionResultV1::Applied
            && transition != EventConsumerTransitionResultV1::StateChanged
        {
            return Err(invariant_error("consumer lease normalization failed"));
        }
        current = repository.inspect_event_consumer(identity_hash)?;
        return Ok(CoordinateConsumerLeaseResultV1 {
            transition: EventConsumerTransitionResultV1::StateChanged,
            leases: Vec::new(),
            status: current.as_ref().map(status_from_snapshot),
        });
    }

    let live = current.as_ref().map_or(0, |snapshot| {
        snapshot
            .deliveries()
            .iter()
            .filter(|row| matches!(row.state(), ConsumerDeliveryStateV1::Leased { .. }))
            .count()
    });
    let available = usize::from(request.batch_limit)
        .min(usize::from(request.in_flight_limit).saturating_sub(live));
    let mut candidates = Vec::with_capacity(available);
    let mut leases = Vec::with_capacity(available);
    for &event_id in &request.selected_events {
        if candidates.len() == available {
            break;
        }
        let expected = current.as_ref().and_then(|snapshot| {
            snapshot
                .deliveries()
                .iter()
                .find(|row| row.event_id() == event_id)
                .map(|row| row.state())
        });
        let attempt = match expected {
            None => EventDeliveryAttempt::first(),
            Some(ConsumerDeliveryStateV1::Retry {
                failed_attempts,
                eligible_at,
            }) if eligible_at <= request.observed_at => failed_attempts
                .checked_next()
                .ok_or_else(|| invariant_error("retry attempt exhausted"))?,
            Some(_) => continue,
        };
        if current.as_ref().is_some_and(|snapshot| {
            !snapshot.consumer().checkpoint().precedes(event_id)
                || snapshot
                    .consumer()
                    .sparse_resolutions()
                    .iter()
                    .any(|resolution| resolution.event_id() == event_id)
        }) {
            continue;
        }
        let token = request.tokens[candidates.len()];
        let replacement = StoredEventConsumerDeliveryV1::new(
            request.identity.identity_hash(),
            event_id,
            request.history_incarnation,
            ConsumerDeliveryStateV1::Leased {
                attempt,
                token,
                expires_at: request.expires_at,
            },
        )
        .map_err(|_| invariant_error("invalid coordinated lease row"))?;
        let expected = match expected {
            None => ExpectedConsumerDeliveryV1::Absent,
            Some(ConsumerDeliveryStateV1::Retry {
                failed_attempts,
                eligible_at,
            }) => ExpectedConsumerDeliveryV1::Retry {
                failed_attempts,
                eligible_at,
            },
            Some(_) => continue,
        };
        candidates.push(
            ConsumerLeaseCandidateV1::new(expected, replacement)
                .map_err(|_| invariant_error("invalid coordinated lease candidate"))?,
        );
        leases.push(CoordinatedConsumerLeaseV1 {
            event_id,
            released_id: event_id,
            attempt,
            token,
            expires_at: request.expires_at,
        });
    }

    let empty_prefix_target = if candidates.is_empty() && request.selected_events.is_empty() {
        request.scanned_upper.filter(|&upper| {
            current.as_ref().is_none_or(|snapshot| {
                snapshot.consumer().checkpoint().precedes(upper)
                    && !snapshot.deliveries().iter().any(|row| {
                        row.event_id() <= upper
                            && matches!(
                                row.state(),
                                ConsumerDeliveryStateV1::Leased { .. }
                                    | ConsumerDeliveryStateV1::Retry { .. }
                            )
                    })
            })
        })
    } else {
        None
    };

    if candidates.is_empty() && current.is_some() && empty_prefix_target.is_none() {
        return Ok(CoordinateConsumerLeaseResultV1 {
            transition: EventConsumerTransitionResultV1::Applied,
            leases,
            status: current.as_ref().map(status_from_snapshot),
        });
    }
    let transition = match current.as_ref() {
        None => {
            let initial = StoredEventConsumerV1::initial(
                request.identity,
                request.partition_hash,
                request.history_incarnation,
            )
            .map_err(|_| invariant_error("invalid initial consumer"))?;
            let consumer = if let Some(upper) = empty_prefix_target {
                StoredEventConsumerV1::checked(
                    initial.identity().clone(),
                    initial.partition_hash(),
                    initial.history_incarnation(),
                    initial.revision(),
                    ConsumerCheckpointV1::After(upper),
                    Vec::new(),
                )
                .map_err(|_| invariant_error("invalid initial consumer checkpoint"))?
            } else {
                initial
            };
            EventConsumerTransitionV1::CreateAndLease {
                consumer,
                candidates,
            }
        }
        Some(snapshot) => {
            let (next_checkpoint, next_sparse) = if let Some(upper) = empty_prefix_target {
                let retained = snapshot
                    .consumer()
                    .sparse_resolutions()
                    .iter()
                    .copied()
                    .filter(|res| res.event_id() > upper)
                    .collect();
                (ConsumerCheckpointV1::After(upper), retained)
            } else {
                (
                    snapshot.consumer().checkpoint(),
                    snapshot.consumer().sparse_resolutions().to_vec(),
                )
            };
            EventConsumerTransitionV1::Lease {
                consumer_identity_hash: request.identity.identity_hash(),
                expected_revision: snapshot.consumer().revision(),
                replacement_consumer: snapshot
                    .consumer()
                    .advance(next_checkpoint, next_sparse)
                    .map_err(|_| invariant_error("consumer revision exhausted"))?,
                candidates,
            }
        }
    };
    if let Some(prepared) = prepared
        && !leases.is_empty()
    {
        let [lease] = leases.as_slice() else {
            return Err(invariant_error(
                "contextual delivery must select exactly one lease",
            ));
        };
        let evaluated = evaluate_event_consumer_transition(current.clone(), transition.clone())
            .map_err(|_| invariant_error("invalid contextual lease preparation"))?;
        let EvaluatedEventConsumerTransitionV1::Replace(replacement) = evaluated else {
            return Err(invariant_error(
                "contextual lease preparation did not replace state",
            ));
        };
        *prepared = Some(PreparedEventConsumerLeaseV1 {
            expected: current,
            transition,
            lease: *lease,
            admission: None,
            admission_head: None,
        });
        return Ok(CoordinateConsumerLeaseResultV1 {
            transition: EventConsumerTransitionResultV1::Applied,
            leases,
            status: Some(status_from_snapshot(replacement.as_ref())),
        });
    }
    let outcome = repository.transition_event_consumer(transition)?;
    if outcome != EventConsumerTransitionResultV1::Applied {
        leases.clear();
    }
    let status = repository
        .inspect_event_consumer(identity_hash)?
        .as_ref()
        .map(status_from_snapshot);
    Ok(CoordinateConsumerLeaseResultV1 {
        transition: outcome,
        leases,
        status,
    })
}

/// Atomically acknowledges one lease and advances only a proven selected prefix.
pub fn coordinate_consumer_acknowledgement<R: EventConsumerRepository>(
    repository: &mut R,
    request: CoordinateConsumerAcknowledgementV1,
) -> Result<EventConsumerTransitionResultV1, StorageError> {
    coordinate_consumer_resolution(repository, request, None)
}

/// Atomically releases or dead-letters one lease.
pub fn coordinate_consumer_negative_acknowledgement<R: EventConsumerRepository>(
    repository: &mut R,
    request: CoordinateConsumerNegativeAcknowledgementV1,
) -> Result<EventConsumerTransitionResultV1, StorageError> {
    if request.eligible_at < request.observed_at {
        return Err(invariant_error("retry instant precedes observation"));
    }
    let acknowledgement = CoordinateConsumerAcknowledgementV1 {
        identity: request.identity,
        event_id: request.event_id,
        token: request.token,
        history_incarnation: 0,
        observed_at: request.observed_at,
        selected_prefix: request.selected_prefix,
    };
    coordinate_consumer_resolution(repository, acknowledgement, Some(request.eligible_at))
}

fn coordinate_consumer_resolution<R: EventConsumerRepository>(
    repository: &mut R,
    request: CoordinateConsumerAcknowledgementV1,
    retry_at: Option<Timestamp>,
) -> Result<EventConsumerTransitionResultV1, StorageError> {
    if request.selected_prefix.len() > MAX_CONSUMER_SPARSE_RESOLUTIONS + 1
        || !strict_event_order(&request.selected_prefix)
        || !request.selected_prefix.contains(&request.event_id)
    {
        return Err(invariant_error("invalid selected acknowledgement prefix"));
    }
    let Some(snapshot) = repository.inspect_event_consumer(request.identity.identity_hash())?
    else {
        return Ok(EventConsumerTransitionResultV1::NotFound);
    };
    match prepare_consumer_resolution(&snapshot, &request, retry_at)? {
        PreparedConsumerResolutionV1::NoChange(result) => Ok(result),
        PreparedConsumerResolutionV1::Transition(transition) => {
            repository.transition_event_consumer(transition)
        }
    }
}

/// Derives one acknowledgement transition from a snapshot read inside the
/// caller's authoritative transaction.
#[doc(hidden)]
pub fn prepare_consumer_resolution(
    snapshot: &EventConsumerSnapshotV1,
    request: &CoordinateConsumerAcknowledgementV1,
    retry_at: Option<Timestamp>,
) -> Result<PreparedConsumerResolutionV1, StorageError> {
    if request.selected_prefix.len() > MAX_CONSUMER_SPARSE_RESOLUTIONS + 1
        || !strict_event_order(&request.selected_prefix)
        || !request.selected_prefix.contains(&request.event_id)
        || retry_at.is_some_and(|eligible_at| eligible_at < request.observed_at)
    {
        return Err(invariant_error("invalid selected acknowledgement prefix"));
    }
    if snapshot.consumer().identity() != &request.identity {
        return Err(invariant_error(
            "consumer acknowledgement identity mismatch",
        ));
    }
    let Some(delivery) = snapshot
        .deliveries()
        .iter()
        .find(|row| row.event_id() == request.event_id)
    else {
        return Ok(PreparedConsumerResolutionV1::NoChange(
            EventConsumerTransitionResultV1::StaleLease,
        ));
    };
    let ConsumerDeliveryStateV1::Leased { attempt, .. } = delivery.state() else {
        return Ok(PreparedConsumerResolutionV1::NoChange(
            EventConsumerTransitionResultV1::StaleLease,
        ));
    };
    let terminal_kind = match retry_at {
        None => Some(SparseResolutionKindV1::Acknowledged),
        Some(_) if attempt.get() == MAX_EVENT_DELIVERY_ATTEMPTS => {
            Some(SparseResolutionKindV1::DeadLettered)
        }
        Some(_) => None,
    };
    let (checkpoint, sparse) = resolved_terminal_state(
        snapshot.consumer(),
        &request.selected_prefix,
        request.event_id,
        terminal_kind,
    )?;
    let replacement_consumer = snapshot
        .consumer()
        .advance(checkpoint, sparse)
        .map_err(|_| invariant_error("consumer terminal state exhausted"))?;
    let transition = match retry_at {
        None => EventConsumerTransitionV1::Acknowledge {
            expected_revision: snapshot.consumer().revision(),
            replacement_consumer,
            event_id: request.event_id,
            token: request.token,
            history_incarnation: request.history_incarnation,
            observed_at: request.observed_at,
        },
        Some(eligible_at) => {
            let state = if attempt.get() == MAX_EVENT_DELIVERY_ATTEMPTS {
                ConsumerDeliveryStateV1::DeadLettered {
                    failed_attempts: attempt,
                    dead_lettered_at: request.observed_at,
                    reason: ConsumerDeadLetterReasonV1::NegativeAcknowledgement,
                }
            } else {
                ConsumerDeliveryStateV1::Retry {
                    failed_attempts: attempt,
                    eligible_at,
                }
            };
            EventConsumerTransitionV1::NegativeAcknowledge {
                expected_revision: snapshot.consumer().revision(),
                replacement_consumer,
                replacement_delivery: StoredEventConsumerDeliveryV1::new(
                    request.identity.identity_hash(),
                    request.event_id,
                    snapshot.consumer().history_incarnation(),
                    state,
                )
                .map_err(|_| invariant_error("invalid nack delivery"))?,
                token: request.token,
                observed_at: request.observed_at,
            }
        }
    };
    Ok(PreparedConsumerResolutionV1::Transition(transition))
}

/// Evaluates a batched acknowledgement against one snapshot read under the
/// writer lease (`ADR-0421` decisions 2 and 3).
///
/// Each lease is answered in ascending order with the single-lease rules:
/// `AlreadyResolved` at or before the checkpoint or in the sparse set,
/// `StaleLease` when the event is not leased under that token in this
/// history, `LeaseExpired` when the lease expired by `observed_at`, and
/// `Applied` otherwise. The applied leases form one net transition: one
/// consumer row with the advanced checkpoint and sparse set, and deletes of
/// their delivery rows. When the checkpoint lies before the one the
/// selected prefix was read from, the prefix no longer covers the consumer
/// and every lease answers `StateChanged`.
#[doc(hidden)]
pub fn prepare_consumer_acknowledgement_batch(
    snapshot: &EventConsumerSnapshotV1,
    request: &CoordinateConsumerAcknowledgementBatchV1,
) -> Result<PreparedConsumerAcknowledgementBatchV1, StorageError> {
    let leases = &request.leases;
    let prefix = &request.selected_prefix;
    if leases.is_empty()
        || leases.len() > MAX_CONSUMER_ACKNOWLEDGEMENT_LEASES
        || !leases
            .windows(2)
            .all(|pair| pair[0].event_id < pair[1].event_id)
        || prefix.len() > MAX_CONSUMER_SPARSE_RESOLUTIONS + 1
        || !strict_event_order(prefix)
        || prefix
            .first()
            .is_some_and(|first| !request.prefix_after.precedes(*first))
        || leases.iter().any(|lease| {
            request.prefix_after.precedes(lease.event_id)
                && prefix.binary_search(&lease.event_id).is_err()
        })
    {
        return Err(invariant_error("invalid batched acknowledgement"));
    }
    if snapshot.consumer().identity() != &request.identity {
        return Err(invariant_error(
            "consumer acknowledgement identity mismatch",
        ));
    }
    let consumer = snapshot.consumer();
    let covered = match request.prefix_after {
        ConsumerCheckpointV1::BeforeFirst => true,
        ConsumerCheckpointV1::After(after) => !consumer.checkpoint().precedes(after),
    };
    if !covered {
        return Ok(PreparedConsumerAcknowledgementBatchV1 {
            answers: vec![EventConsumerTransitionResultV1::StateChanged; leases.len()],
            transition: None,
        });
    }
    let mut answers = Vec::with_capacity(leases.len());
    let mut applied = Vec::new();
    for lease in leases {
        let answer = if terminally_resolves(consumer, lease.event_id) {
            EventConsumerTransitionResultV1::AlreadyResolved
        } else {
            match delivery_index(snapshot.deliveries(), lease.event_id)
                .ok()
                .map(|index| snapshot.deliveries()[index].state())
            {
                Some(ConsumerDeliveryStateV1::Leased {
                    token, expires_at, ..
                }) if token == lease.token
                    && request.history_incarnation == consumer.history_incarnation() =>
                {
                    if request.observed_at >= expires_at {
                        EventConsumerTransitionResultV1::LeaseExpired
                    } else {
                        applied.push(*lease);
                        EventConsumerTransitionResultV1::Applied
                    }
                }
                _ => EventConsumerTransitionResultV1::StaleLease,
            }
        };
        answers.push(answer);
    }
    if applied.is_empty() {
        return Ok(PreparedConsumerAcknowledgementBatchV1 {
            answers,
            transition: None,
        });
    }
    let mut terminal = consumer.sparse_resolutions().to_vec();
    for lease in &applied {
        match terminal.binary_search_by_key(&lease.event_id, |resolution| resolution.event_id()) {
            Ok(_) => return Err(invariant_error("duplicate terminal event")),
            Err(index) => terminal.insert(
                index,
                SparseConsumerResolutionV1::new(
                    lease.event_id,
                    SparseResolutionKindV1::Acknowledged,
                ),
            ),
        }
    }
    let (checkpoint, sparse) = advance_through_prefix(consumer.checkpoint(), terminal, prefix)?;
    let replacement_consumer = consumer
        .advance(checkpoint, sparse)
        .map_err(|_| invariant_error("consumer terminal state exhausted"))?;
    Ok(PreparedConsumerAcknowledgementBatchV1 {
        answers,
        transition: Some(EventConsumerTransitionV1::AcknowledgeBatch {
            expected_revision: consumer.revision(),
            replacement_consumer,
            leases: applied,
            history_incarnation: request.history_incarnation,
            observed_at: request.observed_at,
        }),
    })
}

/// Atomically seeks one consumer after service-side stream membership proof.
pub fn coordinate_consumer_seek<R: EventConsumerRepository>(
    repository: &mut R,
    identity: &EventConsumerIdentityV1,
    checkpoint: ConsumerCheckpointV1,
) -> Result<EventConsumerTransitionResultV1, StorageError> {
    let Some(snapshot) = repository.inspect_event_consumer(identity.identity_hash())? else {
        return Ok(EventConsumerTransitionResultV1::NotFound);
    };
    if snapshot.consumer().identity() != identity {
        return Err(invariant_error("consumer seek identity mismatch"));
    }
    let replacement = snapshot
        .consumer()
        .seek(checkpoint)
        .map_err(|_| invariant_error("consumer seek revision exhausted"))?;
    repository.transition_event_consumer(EventConsumerTransitionV1::Seek {
        expected_revision: snapshot.consumer().revision(),
        replacement_consumer: replacement,
    })
}

/// Atomically retires one exact consumer and all delivery metadata.
pub fn coordinate_consumer_retire<R: EventConsumerRepository>(
    repository: &mut R,
    identity: &EventConsumerIdentityV1,
) -> Result<EventConsumerTransitionResultV1, StorageError> {
    let Some(snapshot) = repository.inspect_event_consumer(identity.identity_hash())? else {
        return Ok(EventConsumerTransitionResultV1::NotFound);
    };
    if snapshot.consumer().identity() != identity {
        return Err(invariant_error("consumer retire identity mismatch"));
    }
    repository.transition_event_consumer(EventConsumerTransitionV1::Retire {
        consumer_identity_hash: identity.identity_hash(),
        expected_revision: snapshot.consumer().revision(),
    })
}

#[doc(hidden)]
pub fn status_from_snapshot(snapshot: &EventConsumerSnapshotV1) -> CoordinatedConsumerStatusV1 {
    let mut live_leases = 0_u8;
    let mut retries = 0_u16;
    let mut dead_letters = 0_u16;
    for delivery in snapshot.deliveries() {
        match delivery.state() {
            ConsumerDeliveryStateV1::Leased { .. } => live_leases += 1,
            ConsumerDeliveryStateV1::Retry { .. } => retries += 1,
            ConsumerDeliveryStateV1::DeadLettered { .. } => dead_letters += 1,
        }
    }
    CoordinatedConsumerStatusV1 {
        revision: snapshot.consumer().revision(),
        checkpoint: snapshot.consumer().checkpoint(),
        history_incarnation: snapshot.consumer().history_incarnation(),
        live_leases,
        retries,
        dead_letters,
    }
}

fn resolved_terminal_state(
    consumer: &StoredEventConsumerV1,
    selected_prefix: &[EventId],
    resolved_event: EventId,
    resolved_kind: Option<SparseResolutionKindV1>,
) -> Result<(ConsumerCheckpointV1, Vec<SparseConsumerResolutionV1>), StorageError> {
    let mut terminal = consumer.sparse_resolutions().to_vec();
    if let Some(kind) = resolved_kind {
        match terminal.binary_search_by_key(&resolved_event, |resolution| resolution.event_id()) {
            Ok(_) => return Err(invariant_error("duplicate terminal event")),
            Err(index) => {
                terminal.insert(index, SparseConsumerResolutionV1::new(resolved_event, kind))
            }
        }
    }
    advance_through_prefix(consumer.checkpoint(), terminal, selected_prefix)
}

/// Advances `checkpoint` over the contiguous terminal events of the selected
/// prefix, removing them from the sparse set.
fn advance_through_prefix(
    mut checkpoint: ConsumerCheckpointV1,
    mut terminal: Vec<SparseConsumerResolutionV1>,
    selected_prefix: &[EventId],
) -> Result<(ConsumerCheckpointV1, Vec<SparseConsumerResolutionV1>), StorageError> {
    for event_id in selected_prefix {
        if !checkpoint.precedes(*event_id) {
            continue;
        }
        let Ok(index) = terminal.binary_search_by_key(event_id, |resolution| resolution.event_id())
        else {
            break;
        };
        checkpoint = ConsumerCheckpointV1::After(*event_id);
        terminal.remove(index);
    }
    if terminal.len() > MAX_CONSUMER_SPARSE_RESOLUTIONS {
        return Err(invariant_error("consumer sparse terminal bound exceeded"));
    }
    Ok((checkpoint, terminal))
}

fn strict_event_order(events: &[EventId]) -> bool {
    events.windows(2).all(|pair| pair[0] < pair[1])
}

fn ordered_subset(complete: &[EventId], subset: &[EventId]) -> bool {
    let mut next = subset.iter();
    let mut expected = next.next();
    for event in complete {
        if expected == Some(event) {
            expected = next.next();
        }
    }
    expected.is_none()
}

/// Advances through the observed hidden or already-resolved prefix. Hidden
/// rows beyond an unresolved visible event are evaluated again on later reads;
/// only actual sparse resolutions consume the durable sparse table bound.
#[doc(hidden)]
pub fn resolve_policy_hidden_state(
    consumer: &StoredEventConsumerV1,
    examined_events: &[EventId],
    visible_events: &[EventId],
) -> Result<(ConsumerCheckpointV1, Vec<SparseConsumerResolutionV1>), ConsumerStateError> {
    if examined_events.len() > MAX_PROTECTED_CONSUMER_WINDOW_ITEMS
        || visible_events.len() > MAX_CONSUMER_SPARSE_RESOLUTIONS + 1
        || !strict_event_order(examined_events)
        || !strict_event_order(visible_events)
        || !ordered_subset(examined_events, visible_events)
    {
        return Err(ConsumerStateError::InvalidShape);
    }
    let mut terminal = consumer.sparse_resolutions().to_vec();
    let mut checkpoint = consumer.checkpoint();
    for event_id in examined_events {
        if !checkpoint.precedes(*event_id) {
            continue;
        }
        match terminal.binary_search_by_key(event_id, |resolution| resolution.event_id()) {
            Ok(index) => {
                terminal.remove(index);
            }
            Err(_) if visible_events.binary_search(event_id).is_err() => {}
            Err(_) => break,
        }
        checkpoint = ConsumerCheckpointV1::After(*event_id);
    }
    Ok((checkpoint, terminal))
}

fn invariant_error(_safe_context: &'static str) -> StorageError {
    StorageError::new(StorageErrorKind::InvariantViolation, None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffdb_types::{CommitSequence, EventDeliveryAttempt};

    fn read_set_target(entity: u32, partition: u64, row: u64) -> crate::EntityTarget {
        let entity = riffdb_types::EntityTypeId::new(entity).unwrap();
        let mut key = riffdb_types::EntityKeyBuilder::new(entity);
        key.push_u64(partition).unwrap().push_u64(row).unwrap();
        crate::EntityTarget::new(entity, key.finish().unwrap()).unwrap()
    }

    fn read_set_prefix(entity: u32, partition: u64) -> Vec<u8> {
        let mut key =
            riffdb_types::EntityKeyBuilder::new(riffdb_types::EntityTypeId::new(entity).unwrap());
        key.push_u64(partition).unwrap();
        key.as_bytes().to_vec()
    }

    // req: CTX-002
    #[test]
    fn hydration_read_set_covers_exact_scopes_and_whole_types() {
        let entity = |id| riffdb_types::EntityTypeId::new(id).unwrap();
        let read_set = HydrationReadSetV1::new(vec![
            (entity(7), Some(read_set_prefix(7, 1))),
            (entity(9), None),
        ])
        .unwrap();
        assert!(read_set.covers(&read_set_target(7, 1, 4)));
        assert!(
            !read_set.covers(&read_set_target(7, 2, 4)),
            "another partition"
        );
        assert!(
            !read_set.covers(&read_set_target(8, 1, 4)),
            "another entity type"
        );
        assert!(
            read_set.covers(&read_set_target(9, 2, 4)),
            "a whole-type scope"
        );

        // A whole-type scope subsumes the same type's prefixes.
        let widened = HydrationReadSetV1::new(vec![
            (entity(7), Some(read_set_prefix(7, 1))),
            (entity(7), None),
        ])
        .unwrap();
        assert!(widened.covers(&read_set_target(7, 2, 4)));

        let over_bound = (0..=u32::try_from(MAX_HYDRATION_READ_SCOPES_V1).unwrap())
            .map(|id| (entity(id + 1), None))
            .collect();
        assert!(HydrationReadSetV1::new(over_bound).is_none());
    }

    struct TestRepository {
        snapshots: Vec<EventConsumerSnapshotV1>,
        transitions: usize,
    }

    impl EventConsumerRepository for TestRepository {
        fn inspect_event_consumer(
            &self,
            identity: EventConsumerIdentityHash,
        ) -> Result<Option<EventConsumerSnapshotV1>, StorageError> {
            Ok(self
                .snapshots
                .iter()
                .find(|snapshot| snapshot.consumer().identity().identity_hash() == identity)
                .cloned())
        }

        fn transition_event_consumer(
            &mut self,
            transition: EventConsumerTransitionV1,
        ) -> Result<EventConsumerTransitionResultV1, StorageError> {
            self.transitions += 1;
            let identity = transition.consumer_identity_hash();
            let current = self.inspect_event_consumer(identity)?;
            match evaluate_event_consumer_transition(current, transition)
                .map_err(|_| invariant_error("test transition invalid"))?
            {
                EvaluatedEventConsumerTransitionV1::NoChange(result) => Ok(result),
                EvaluatedEventConsumerTransitionV1::Replace(snapshot) => {
                    let index = self
                        .snapshots
                        .iter()
                        .position(|item| item.consumer().identity().identity_hash() == identity)
                        .ok_or_else(|| invariant_error("test consumer missing"))?;
                    self.snapshots[index] = *snapshot;
                    Ok(EventConsumerTransitionResultV1::Applied)
                }
                EvaluatedEventConsumerTransitionV1::Retire(_) => {
                    self.snapshots
                        .retain(|item| item.consumer().identity().identity_hash() != identity);
                    Ok(EventConsumerTransitionResultV1::Applied)
                }
            }
        }

        fn inspect_event_consumer_inventory(
            &self,
        ) -> Result<Vec<EventConsumerSnapshotV1>, StorageError> {
            Ok(self.snapshots.clone())
        }

        fn event_consumer_retention_low_water(&self) -> Result<Option<u64>, StorageError> {
            Ok(self
                .snapshots
                .iter()
                .map(|snapshot| snapshot.consumer().checkpoint().retention_frontier())
                .min())
        }
    }

    fn database_id() -> DatabaseId {
        DatabaseId::from_unix_milliseconds_and_random(1, [7; 10]).expect("database")
    }

    fn event(sequence: u64, ordinal: u16) -> EventId {
        EventId::new(
            CommitSequence::new(sequence).expect("sequence"),
            u32::from(ordinal),
        )
    }

    fn identity() -> EventConsumerIdentityV1 {
        EventConsumerIdentityV1::new(
            database_id(),
            ReactiveModuleHash::from_bytes([1; 32]),
            ReactiveOperationName::new("WorkspaceEvents").expect("operation"),
            QueryParameterHash::from_bytes([2; 32]),
            EventConsumerName::new("worker-1").expect("consumer"),
        )
    }

    fn initial_consumer() -> StoredEventConsumerV1 {
        StoredEventConsumerV1::initial(identity(), PartitionKeyHash::from_bytes([3; 32]), 1)
            .expect("initial")
    }

    fn leased_delivery(event_id: EventId) -> StoredEventConsumerDeliveryV1 {
        StoredEventConsumerDeliveryV1::new(
            identity().identity_hash(),
            event_id,
            1,
            ConsumerDeliveryStateV1::Leased {
                attempt: EventDeliveryAttempt::first(),
                token: EventLeaseToken::from_bytes([4; 32]),
                expires_at: Timestamp::new(10, 0).expect("timestamp"),
            },
        )
        .expect("delivery")
    }

    #[test]
    fn identity_hash_covers_every_identity_component() {
        let baseline = identity();
        let changed = EventConsumerIdentityV1::new(
            database_id(),
            ReactiveModuleHash::from_bytes([1; 32]),
            ReactiveOperationName::new("WorkspaceEvents").expect("operation"),
            QueryParameterHash::from_bytes([2; 32]),
            EventConsumerName::new("worker-2").expect("consumer"),
        );
        assert_ne!(baseline.identity_hash(), changed.identity_hash());
    }

    #[test]
    fn sparse_resolutions_are_bounded_ordered_and_after_checkpoint() {
        let initial =
            StoredEventConsumerV1::initial(identity(), PartitionKeyHash::from_bytes([3; 32]), 1)
                .expect("initial");
        let advanced = initial
            .advance(
                ConsumerCheckpointV1::After(event(1, 0)),
                vec![SparseConsumerResolutionV1::new(
                    event(2, 0),
                    SparseResolutionKindV1::Acknowledged,
                )],
            )
            .expect("advance");
        assert_eq!(advanced.revision().get(), 2);
        assert!(
            StoredEventConsumerV1::checked(
                identity(),
                PartitionKeyHash::from_bytes([3; 32]),
                1,
                EventConsumerRevision::first(),
                ConsumerCheckpointV1::After(event(2, 0)),
                vec![SparseConsumerResolutionV1::new(
                    event(1, 0),
                    SparseResolutionKindV1::Acknowledged,
                )],
            )
            .is_err()
        );
    }

    #[test]
    fn policy_hidden_prefix_advances_without_becoming_a_visible_lease() {
        let consumer = initial_consumer();
        let first = event(1, 0);
        let second = event(2, 0);
        let third = event(3, 0);
        let (checkpoint, sparse) =
            resolve_policy_hidden_state(&consumer, &[first, second, third], &[third])
                .expect("bounded hidden selection");
        assert_eq!(checkpoint, ConsumerCheckpointV1::After(second));
        assert!(sparse.is_empty());
    }

    #[test]
    fn policy_selection_atomically_resolves_hidden_and_leases_visible() {
        let current_consumer = initial_consumer();
        let hidden = event(1, 0);
        let visible = event(2, 0);
        let current =
            EventConsumerSnapshotV1::new(current_consumer.clone(), Vec::new()).expect("snapshot");
        let replacement_consumer = current_consumer
            .advance(ConsumerCheckpointV1::After(hidden), Vec::new())
            .expect("replacement");
        let delivery = leased_delivery(visible);
        let candidate =
            ConsumerLeaseCandidateV1::new(ExpectedConsumerDeliveryV1::Absent, delivery.clone())
                .expect("candidate");
        let evaluated = evaluate_event_consumer_transition(
            Some(current),
            EventConsumerTransitionV1::PolicySelect {
                consumer_identity_hash: identity().identity_hash(),
                expected_revision: Some(EventConsumerRevision::first()),
                replacement_consumer: replacement_consumer.clone(),
                candidates: vec![candidate],
                examined_events: vec![hidden, visible],
                visible_events: vec![visible],
            },
        )
        .expect("evaluate");
        assert_eq!(
            evaluated,
            EvaluatedEventConsumerTransitionV1::Replace(Box::new(
                EventConsumerSnapshotV1::new(replacement_consumer, vec![delivery])
                    .expect("replacement snapshot")
            ))
        );
    }

    #[test]
    fn policy_narrowing_closes_a_now_hidden_live_lease() {
        let current_consumer = initial_consumer();
        let hidden = event(1, 0);
        let current =
            EventConsumerSnapshotV1::new(current_consumer.clone(), vec![leased_delivery(hidden)])
                .expect("snapshot");
        let replacement_consumer = current_consumer
            .advance(ConsumerCheckpointV1::After(hidden), Vec::new())
            .expect("replacement");
        let evaluated = evaluate_event_consumer_transition(
            Some(current),
            EventConsumerTransitionV1::PolicySelect {
                consumer_identity_hash: identity().identity_hash(),
                expected_revision: Some(EventConsumerRevision::first()),
                replacement_consumer: replacement_consumer.clone(),
                candidates: Vec::new(),
                examined_events: vec![hidden],
                visible_events: Vec::new(),
            },
        )
        .expect("evaluate");
        assert_eq!(
            evaluated,
            EvaluatedEventConsumerTransitionV1::Replace(Box::new(
                EventConsumerSnapshotV1::new(replacement_consumer, Vec::new())
                    .expect("replacement snapshot")
            ))
        );
    }

    #[test]
    fn retention_frontier_keeps_the_complete_checkpoint_commit() {
        assert_eq!(ConsumerCheckpointV1::BeforeFirst.retention_frontier(), 0);
        assert_eq!(
            ConsumerCheckpointV1::After(event(7, 3)).retention_frontier(),
            6
        );
        assert_eq!(
            ConsumerCheckpointV1::After(event(1, 0)).retention_frontier(),
            0
        );
    }

    #[test]
    fn create_and_lease_is_one_checked_replacement() {
        let consumer = initial_consumer();
        let delivery = leased_delivery(event(1, 0));
        let candidate =
            ConsumerLeaseCandidateV1::new(ExpectedConsumerDeliveryV1::Absent, delivery.clone())
                .expect("candidate");
        let evaluated = evaluate_event_consumer_transition(
            None,
            EventConsumerTransitionV1::CreateAndLease {
                consumer: consumer.clone(),
                candidates: vec![candidate],
            },
        )
        .expect("evaluate");
        assert_eq!(
            evaluated,
            EvaluatedEventConsumerTransitionV1::Replace(Box::new(
                EventConsumerSnapshotV1::new(consumer, vec![delivery]).expect("snapshot")
            ))
        );
    }

    #[test]
    fn create_and_lease_empty_prefix_allows_after_checkpoint_but_refuses_non_empty_candidates() {
        let base = initial_consumer();
        let advanced = StoredEventConsumerV1::checked(
            base.identity().clone(),
            base.partition_hash(),
            base.history_incarnation(),
            base.revision(),
            ConsumerCheckpointV1::After(event(3, 0)),
            Vec::new(),
        )
        .expect("advanced initial consumer");
        let empty_eval = evaluate_event_consumer_transition(
            None,
            EventConsumerTransitionV1::CreateAndLease {
                consumer: advanced.clone(),
                candidates: Vec::new(),
            },
        )
        .expect("empty-prefix create_and_lease advances initial checkpoint");
        assert_eq!(
            empty_eval,
            EvaluatedEventConsumerTransitionV1::Replace(Box::new(
                EventConsumerSnapshotV1::new(advanced.clone(), Vec::new()).expect("snapshot")
            ))
        );

        let candidate = ConsumerLeaseCandidateV1::new(
            ExpectedConsumerDeliveryV1::Absent,
            leased_delivery(event(4, 0)),
        )
        .expect("candidate");
        assert_eq!(
            evaluate_event_consumer_transition(
                None,
                EventConsumerTransitionV1::CreateAndLease {
                    consumer: advanced,
                    candidates: vec![candidate],
                },
            ),
            Err(ConsumerStateError::InvalidShape)
        );
    }

    #[test]
    fn acknowledgement_at_the_expiry_deadline_is_expired() {
        let consumer = initial_consumer();
        let event_id = event(1, 0);
        let current =
            EventConsumerSnapshotV1::new(consumer.clone(), vec![leased_delivery(event_id)])
                .expect("snapshot");
        let replacement = consumer
            .advance(
                ConsumerCheckpointV1::BeforeFirst,
                vec![SparseConsumerResolutionV1::new(
                    event_id,
                    SparseResolutionKindV1::Acknowledged,
                )],
            )
            .expect("replacement");
        let evaluated = evaluate_event_consumer_transition(
            Some(current),
            EventConsumerTransitionV1::Acknowledge {
                expected_revision: EventConsumerRevision::first(),
                replacement_consumer: replacement,
                event_id,
                token: EventLeaseToken::from_bytes([4; 32]),
                history_incarnation: 1,
                observed_at: Timestamp::new(10, 0).expect("timestamp"),
            },
        )
        .expect("evaluate");
        assert_eq!(
            evaluated,
            EvaluatedEventConsumerTransitionV1::NoChange(
                EventConsumerTransitionResultV1::LeaseExpired
            )
        );
    }

    fn batch_request(
        leases: &[(EventId, [u8; 32])],
        observed_seconds: i64,
        selected_prefix: Vec<EventId>,
    ) -> CoordinateConsumerAcknowledgementBatchV1 {
        CoordinateConsumerAcknowledgementBatchV1 {
            identity: identity(),
            leases: leases
                .iter()
                .map(|(event_id, token)| ConsumerAcknowledgementLeaseV1 {
                    event_id: *event_id,
                    token: EventLeaseToken::from_bytes(*token),
                })
                .collect(),
            history_incarnation: 1,
            observed_at: Timestamp::new(observed_seconds, 0).expect("time"),
            prefix_after: ConsumerCheckpointV1::BeforeFirst,
            selected_prefix,
        }
    }

    // req: CON-003, CON-004, CON-005
    #[test]
    fn a_batched_acknowledgement_decides_each_lease_and_makes_one_transition() {
        let events = [event(1, 0), event(2, 0), event(3, 0), event(4, 0)];
        let snapshot = EventConsumerSnapshotV1::new(
            initial_consumer(),
            events.iter().copied().map(leased_delivery).collect(),
        )
        .expect("snapshot");
        let request = batch_request(
            &[
                (events[0], [4; 32]),
                (events[1], [5; 32]),
                (events[2], [4; 32]),
            ],
            9,
            events[..3].to_vec(),
        );
        let prepared =
            prepare_consumer_acknowledgement_batch(&snapshot, &request).expect("prepares");
        assert_eq!(
            prepared.answers,
            vec![
                EventConsumerTransitionResultV1::Applied,
                EventConsumerTransitionResultV1::StaleLease,
                EventConsumerTransitionResultV1::Applied,
            ]
        );
        let Some(transition) = prepared.transition else {
            panic!("an applied lease makes one transition");
        };
        let EvaluatedEventConsumerTransitionV1::Replace(next) =
            evaluate_event_consumer_transition(Some(snapshot), transition).expect("evaluates")
        else {
            panic!("the batch replaces the consumer");
        };
        assert_eq!(
            next.consumer().checkpoint(),
            ConsumerCheckpointV1::After(events[0])
        );
        // The sparse resolution and the checkpointed event are already
        // resolved, whatever token they carry; the stale lease now applies.
        let retry = batch_request(
            &[
                (events[0], [9; 32]),
                (events[1], [4; 32]),
                (events[2], [9; 32]),
            ],
            9,
            Vec::new(),
        );
        let retry = CoordinateConsumerAcknowledgementBatchV1 {
            prefix_after: ConsumerCheckpointV1::After(events[0]),
            selected_prefix: events[1..3].to_vec(),
            ..retry
        };
        let prepared = prepare_consumer_acknowledgement_batch(&next, &retry).expect("prepares");
        assert_eq!(
            prepared.answers,
            vec![
                EventConsumerTransitionResultV1::AlreadyResolved,
                EventConsumerTransitionResultV1::Applied,
                EventConsumerTransitionResultV1::AlreadyResolved,
            ]
        );
    }

    // req: CON-003
    #[test]
    fn a_batched_acknowledgement_at_the_expiry_deadline_expires_only_that_lease() {
        let events = [event(1, 0), event(2, 0)];
        let mut deliveries = vec![leased_delivery(events[0])];
        deliveries.push(
            StoredEventConsumerDeliveryV1::new(
                identity().identity_hash(),
                events[1],
                1,
                ConsumerDeliveryStateV1::Leased {
                    attempt: EventDeliveryAttempt::first(),
                    token: EventLeaseToken::from_bytes([4; 32]),
                    expires_at: Timestamp::new(20, 0).expect("timestamp"),
                },
            )
            .expect("delivery"),
        );
        let snapshot =
            EventConsumerSnapshotV1::new(initial_consumer(), deliveries).expect("snapshot");
        let request = batch_request(
            &[(events[0], [4; 32]), (events[1], [4; 32])],
            10,
            events.to_vec(),
        );
        let prepared =
            prepare_consumer_acknowledgement_batch(&snapshot, &request).expect("prepares");
        assert_eq!(
            prepared.answers,
            vec![
                EventConsumerTransitionResultV1::LeaseExpired,
                EventConsumerTransitionResultV1::Applied,
            ]
        );
        assert!(prepared.transition.is_some());
    }

    // req: CON-005
    #[test]
    fn a_batched_acknowledgement_refuses_an_unordered_or_oversized_batch() {
        let events = [event(1, 0), event(2, 0)];
        let snapshot = EventConsumerSnapshotV1::new(
            initial_consumer(),
            events.iter().copied().map(leased_delivery).collect(),
        )
        .expect("snapshot");
        for leases in [
            Vec::new(),
            vec![(events[1], [4; 32]), (events[0], [4; 32])],
            vec![(events[0], [4; 32]), (events[0], [4; 32])],
            vec![(events[0], [4; 32]); MAX_CONSUMER_ACKNOWLEDGEMENT_LEASES + 1],
        ] {
            let request = batch_request(&leases, 9, events.to_vec());
            assert!(prepare_consumer_acknowledgement_batch(&snapshot, &request).is_err());
        }
    }

    #[test]
    fn acknowledgement_can_be_prepared_inside_an_authoritative_storage_fence() {
        let event_id = event(1, 0);
        let snapshot =
            EventConsumerSnapshotV1::new(initial_consumer(), vec![leased_delivery(event_id)])
                .expect("snapshot");
        let request = CoordinateConsumerAcknowledgementV1 {
            identity: identity(),
            event_id,
            token: EventLeaseToken::from_bytes([4; 32]),
            history_incarnation: 1,
            observed_at: Timestamp::new(9, 0).expect("time"),
            selected_prefix: vec![event_id],
        };
        assert!(matches!(
            prepare_consumer_resolution(&snapshot, &request, None).expect("resolution prepares"),
            PreparedConsumerResolutionV1::Transition(EventConsumerTransitionV1::Acknowledge { .. })
        ));
        assert!(
            prepare_consumer_resolution(
                &snapshot,
                &request,
                Some(Timestamp::new(8, 0).expect("earlier retry")),
            )
            .is_err(),
            "negative acknowledgement cannot move eligibility backward"
        );
    }

    #[test]
    fn only_recovery_may_change_the_history_incarnation() {
        let consumer = initial_consumer();
        let current = EventConsumerSnapshotV1::new(consumer.clone(), Vec::new()).expect("snapshot");
        let restored = consumer.restored(2).expect("restored");
        assert_eq!(
            evaluate_event_consumer_transition(
                Some(current.clone()),
                EventConsumerTransitionV1::Seek {
                    expected_revision: EventConsumerRevision::first(),
                    replacement_consumer: restored.clone(),
                },
            ),
            Err(ConsumerStateError::InvalidShape)
        );
        assert!(matches!(
            evaluate_event_consumer_transition(
                Some(current),
                EventConsumerTransitionV1::Recover {
                    expected_revision: EventConsumerRevision::first(),
                    observed_at: Timestamp::new(1, 0).expect("time"),
                    replacement_consumer: restored,
                    replacement_deliveries: Vec::new(),
                },
            ),
            Ok(EvaluatedEventConsumerTransitionV1::Replace(_))
        ));
    }

    #[test]
    fn recovery_may_normalize_delivery_state_without_a_restore() {
        let consumer = initial_consumer();
        let event_id = event(1, 0);
        let current =
            EventConsumerSnapshotV1::new(consumer.clone(), vec![leased_delivery(event_id)])
                .expect("snapshot");
        let replacement_consumer = consumer
            .advance(
                consumer.checkpoint(),
                consumer.sparse_resolutions().to_vec(),
            )
            .expect("next revision");
        let replacement_delivery = StoredEventConsumerDeliveryV1::new(
            identity().identity_hash(),
            event_id,
            1,
            ConsumerDeliveryStateV1::Retry {
                failed_attempts: EventDeliveryAttempt::first(),
                eligible_at: Timestamp::new(10, 0).expect("timestamp"),
            },
        )
        .expect("retry");

        assert!(matches!(
            evaluate_event_consumer_transition(
                Some(current),
                EventConsumerTransitionV1::Recover {
                    expected_revision: EventConsumerRevision::first(),
                    observed_at: Timestamp::new(10, 0).expect("time"),
                    replacement_consumer,
                    replacement_deliveries: vec![replacement_delivery],
                },
            ),
            Ok(EvaluatedEventConsumerTransitionV1::Replace(_))
        ));
    }

    #[test]
    fn restart_retains_unexpired_leases_without_a_transition() {
        let snapshot =
            EventConsumerSnapshotV1::new(initial_consumer(), vec![leased_delivery(event(1, 0))])
                .expect("snapshot");
        let mut repository = TestRepository {
            snapshots: vec![snapshot.clone()],
            transitions: 0,
        };

        recover_event_consumers(
            &mut repository,
            Timestamp::new(9, 999_999_999).expect("time"),
            1,
        )
        .expect("recover");

        assert_eq!(repository.transitions, 0);
        assert_eq!(repository.snapshots, vec![snapshot]);
    }

    #[test]
    fn restart_releases_an_expired_lease_as_an_immediate_retry() {
        let snapshot =
            EventConsumerSnapshotV1::new(initial_consumer(), vec![leased_delivery(event(1, 0))])
                .expect("snapshot");
        let mut repository = TestRepository {
            snapshots: vec![snapshot],
            transitions: 0,
        };
        let observed_at = Timestamp::new(10, 0).expect("time");

        recover_event_consumers(&mut repository, observed_at, 1).expect("recover");

        assert_eq!(repository.transitions, 1);
        assert_eq!(repository.snapshots[0].consumer().revision().get(), 2);
        assert_eq!(
            repository.snapshots[0].deliveries()[0].state(),
            ConsumerDeliveryStateV1::Retry {
                failed_attempts: EventDeliveryAttempt::first(),
                eligible_at: observed_at,
            }
        );
    }

    #[test]
    fn normal_lease_coordination_releases_expired_work_before_redelivery() {
        let event_id = event(1, 0);
        let snapshot =
            EventConsumerSnapshotV1::new(initial_consumer(), vec![leased_delivery(event_id)])
                .expect("snapshot");
        let mut repository = TestRepository {
            snapshots: vec![snapshot],
            transitions: 0,
        };
        let request = || CoordinateConsumerLeaseV1 {
            identity: identity(),
            partition_hash: PartitionKeyHash::from_bytes([3; 32]),
            history_incarnation: 1,
            observed_at: Timestamp::new(11, 0).expect("observation"),
            expires_at: Timestamp::new(20, 0).expect("expiry"),
            selected_events: vec![event_id],
            scanned_upper: None,
            tokens: vec![EventLeaseToken::from_bytes([5; 32])],
            batch_limit: 1,
            in_flight_limit: 1,
        };

        let normalized =
            coordinate_consumer_lease(&mut repository, request()).expect("normalize expired lease");
        assert_eq!(
            normalized.transition,
            EventConsumerTransitionResultV1::StateChanged
        );
        assert!(normalized.leases.is_empty());
        assert_eq!(repository.transitions, 1);
        assert_eq!(
            repository.snapshots[0].deliveries()[0].state(),
            ConsumerDeliveryStateV1::Retry {
                failed_attempts: EventDeliveryAttempt::first(),
                eligible_at: Timestamp::new(11, 0).expect("observation"),
            }
        );

        let redelivered =
            coordinate_consumer_lease(&mut repository, request()).expect("redeliver event");
        assert_eq!(
            redelivered.transition,
            EventConsumerTransitionResultV1::Applied
        );
        assert_eq!(redelivered.leases.len(), 1);
        assert_eq!(redelivered.leases[0].event_id, event_id);
        assert_eq!(redelivered.leases[0].attempt.get(), 2);
        assert_eq!(repository.transitions, 2);
    }

    #[test]
    fn tenth_expired_attempt_is_dead_lettered_and_terminally_sparse() {
        let event_id = event(1, 0);
        let attempt =
            EventDeliveryAttempt::new(MAX_EVENT_DELIVERY_ATTEMPTS).expect("tenth attempt");
        let delivery = StoredEventConsumerDeliveryV1::new(
            identity().identity_hash(),
            event_id,
            1,
            ConsumerDeliveryStateV1::Leased {
                attempt,
                token: EventLeaseToken::from_bytes([4; 32]),
                expires_at: Timestamp::new(10, 0).expect("expiry"),
            },
        )
        .expect("delivery");
        let snapshot =
            EventConsumerSnapshotV1::new(initial_consumer(), vec![delivery]).expect("snapshot");
        let mut repository = TestRepository {
            snapshots: vec![snapshot],
            transitions: 0,
        };
        let observed_at = Timestamp::new(10, 0).expect("time");

        recover_event_consumers(&mut repository, observed_at, 1).expect("recover");

        assert_eq!(
            repository.snapshots[0].consumer().sparse_resolutions(),
            &[SparseConsumerResolutionV1::new(
                event_id,
                SparseResolutionKindV1::DeadLettered,
            )]
        );
        assert_eq!(
            repository.snapshots[0].deliveries()[0].state(),
            ConsumerDeliveryStateV1::DeadLettered {
                failed_attempts: attempt,
                dead_lettered_at: observed_at,
                reason: ConsumerDeadLetterReasonV1::LeaseExpired,
            }
        );
    }

    #[test]
    fn restore_rebinds_rows_and_invalidates_even_unexpired_leases() {
        let snapshot =
            EventConsumerSnapshotV1::new(initial_consumer(), vec![leased_delivery(event(1, 0))])
                .expect("snapshot");
        let mut repository = TestRepository {
            snapshots: vec![snapshot],
            transitions: 0,
        };
        let observed_at = Timestamp::new(5, 0).expect("time");

        recover_event_consumers(&mut repository, observed_at, 2).expect("recover");

        let recovered = &repository.snapshots[0];
        assert_eq!(recovered.consumer().history_incarnation(), 2);
        assert_eq!(recovered.deliveries()[0].history_incarnation(), 2);
        assert_eq!(
            recovered.deliveries()[0].state(),
            ConsumerDeliveryStateV1::Retry {
                failed_attempts: EventDeliveryAttempt::first(),
                eligible_at: observed_at,
            }
        );
    }

    #[test]
    fn retry_history_does_not_consume_the_live_lease_budget() {
        let consumer = initial_consumer();
        let retries = (1_u64..=65)
            .map(|sequence| {
                StoredEventConsumerDeliveryV1::new(
                    identity().identity_hash(),
                    event(sequence, 0),
                    1,
                    ConsumerDeliveryStateV1::Retry {
                        failed_attempts: EventDeliveryAttempt::first(),
                        eligible_at: Timestamp::new(10, 0).expect("timestamp"),
                    },
                )
                .expect("retry")
            })
            .collect();
        assert!(EventConsumerSnapshotV1::new(consumer.clone(), retries).is_ok());

        let leases = (1_u64..=65)
            .map(|sequence| leased_delivery(event(sequence, 0)))
            .collect();
        assert_eq!(
            EventConsumerSnapshotV1::new(consumer, leases),
            Err(ConsumerStateError::LimitExceeded)
        );
    }

    #[test]
    fn recovery_dead_letter_at_full_sparse_window_advances_checkpoint_f121() {
        // Poison head event e1 expires on attempt 10 while e2..=e65 occupy all
        // 64 sparse-resolution slots (F-121). Recovery must compact the
        // contiguous resolved prefix into the checkpoint rather than failing.
        let sparse = (2_u64..=65)
            .map(|seq| {
                SparseConsumerResolutionV1::new(event(seq, 0), SparseResolutionKindV1::Acknowledged)
            })
            .collect::<Vec<_>>();
        let consumer = StoredEventConsumerV1::checked(
            identity(),
            initial_consumer().partition_hash(),
            1,
            EventConsumerRevision::first(),
            ConsumerCheckpointV1::BeforeFirst,
            sparse,
        )
        .expect("consumer with 64 sparse resolutions");
        let attempt = EventDeliveryAttempt::new(MAX_EVENT_DELIVERY_ATTEMPTS).expect("attempt");
        let head_lease = StoredEventConsumerDeliveryV1::new(
            identity().identity_hash(),
            event(1, 0),
            1,
            ConsumerDeliveryStateV1::Leased {
                attempt,
                token: EventLeaseToken::from_bytes([0x55; 32]),
                expires_at: Timestamp::new(5, 0).expect("expires"),
            },
        )
        .expect("head lease");
        let snapshot = EventConsumerSnapshotV1::new(consumer, vec![head_lease]).expect("snapshot");
        let mut repository = TestRepository {
            snapshots: vec![snapshot],
            transitions: 0,
        };
        let observed_at = Timestamp::new(10, 0).expect("observed");

        recover_event_consumers(&mut repository, observed_at, 1)
            .expect("recovery must compact full sparse window instead of wedging startup");

        let recovered = &repository.snapshots[0];
        assert_eq!(
            recovered.consumer().checkpoint(),
            ConsumerCheckpointV1::After(event(65, 0))
        );
        assert!(recovered.consumer().sparse_resolutions().is_empty());
        assert_eq!(
            recovered.deliveries()[0].state(),
            ConsumerDeliveryStateV1::DeadLettered {
                failed_attempts: attempt,
                dead_lettered_at: observed_at,
                reason: ConsumerDeadLetterReasonV1::LeaseExpired,
            }
        );
    }

    #[test]
    fn empty_non_matching_prefix_advances_checkpoint_without_wedging_f123() {
        let mut repository = TestRepository {
            snapshots: vec![EventConsumerSnapshotV1::new(initial_consumer(), Vec::new()).unwrap()],
            transitions: 0,
        };
        let scanned_upper = event(20_000, 0);
        let result = coordinate_consumer_lease(
            &mut repository,
            CoordinateConsumerLeaseV1 {
                identity: identity(),
                partition_hash: initial_consumer().partition_hash(),
                history_incarnation: 1,
                observed_at: Timestamp::new(10, 0).expect("ts"),
                expires_at: Timestamp::new(70, 0).expect("ts"),
                selected_events: Vec::new(),
                scanned_upper: Some(scanned_upper),
                tokens: vec![EventLeaseToken::from_bytes([0x41; 32])],
                batch_limit: 1,
                in_flight_limit: 1,
            },
        )
        .expect("empty prefix advance");
        assert_eq!(result.transition, EventConsumerTransitionResultV1::Applied);
        assert!(result.leases.is_empty());
        assert_eq!(
            repository.snapshots[0].consumer().checkpoint(),
            ConsumerCheckpointV1::After(scanned_upper)
        );
    }

    #[test]
    fn dead_letter_rows_reclaim_oldest_fifo_beyond_4096_cap_f124() {
        let attempt = EventDeliveryAttempt::new(MAX_EVENT_DELIVERY_ATTEMPTS).expect("attempt");
        let ts = Timestamp::new(10, 0).expect("ts");
        let dead_letters = (1_u64..=MAX_CONSUMER_DELIVERY_RECORDS as u64)
            .map(|seq| {
                StoredEventConsumerDeliveryV1::new(
                    identity().identity_hash(),
                    event(seq, 0),
                    1,
                    ConsumerDeliveryStateV1::DeadLettered {
                        failed_attempts: attempt,
                        dead_lettered_at: ts,
                        reason: ConsumerDeadLetterReasonV1::NegativeAcknowledgement,
                    },
                )
                .expect("dead letter row")
            })
            .collect::<Vec<_>>();
        let consumer = StoredEventConsumerV1::checked(
            identity(),
            initial_consumer().partition_hash(),
            1,
            EventConsumerRevision::first(),
            ConsumerCheckpointV1::After(event(MAX_CONSUMER_DELIVERY_RECORDS as u64, 0)),
            Vec::new(),
        )
        .expect("consumer at 4096 dead letters");
        let mut repository = TestRepository {
            snapshots: vec![
                EventConsumerSnapshotV1::new(consumer, dead_letters).expect("snapshot"),
            ],
            transitions: 0,
        };
        let next_event = event((MAX_CONSUMER_DELIVERY_RECORDS as u64) + 1, 0);
        let result = coordinate_consumer_lease(
            &mut repository,
            CoordinateConsumerLeaseV1 {
                identity: identity(),
                partition_hash: initial_consumer().partition_hash(),
                history_incarnation: 1,
                observed_at: Timestamp::new(20, 0).expect("ts"),
                expires_at: Timestamp::new(80, 0).expect("ts"),
                selected_events: vec![next_event],
                scanned_upper: None,
                tokens: vec![EventLeaseToken::from_bytes([0x42; 32])],
                batch_limit: 1,
                in_flight_limit: 1,
            },
        )
        .expect("lease must succeed past 4096 dead letters via FIFO reclaim");
        assert_eq!(result.transition, EventConsumerTransitionResultV1::Applied);
        assert_eq!(result.leases.len(), 1);
        assert_eq!(result.leases[0].event_id, next_event);
        assert_eq!(
            repository.snapshots[0].deliveries().len(),
            MAX_CONSUMER_DELIVERY_RECORDS
        );
        assert_eq!(
            repository.snapshots[0].deliveries()[0].event_id(),
            event(2, 0)
        );
        assert_eq!(
            repository.snapshots[0]
                .deliveries()
                .last()
                .expect("leased row")
                .event_id(),
            next_event
        );
    }
}
