#![expect(
    clippy::expect_used,
    reason = "fixed cursor validation issues satisfy the closed public validation and application-code contract"
)]

//! API-neutral durable event-consumer requests and orchestration.

use std::collections::BTreeMap;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::{Duration, Instant};

use riffdb_catalog::{
    ReactiveAcknowledgementPrefix, ResolvedReactiveEventStream, SymbolicEventEnvelope,
    ValidatedContractBundle,
};
use riffdb_contract_ir::ExecutionClass;
use riffdb_errors::{ApplicationErrorCode, ValidationCode};
use riffdb_errors::{ExecutionLimitResource, PublicError};
use riffdb_policy::{
    AuditClass, AuthorizedOperation, AuthorizedQueryRowPolicyContextV1, CommandExecutionClass,
    Decision, EventConsumerOperationTarget, OperationRequest, OperationTenantScope,
    OutputClassification, PartitionConstraint, resolve_authorized_contextual_row_policy_context,
    resolve_authorized_event_row_policy_context,
};
use riffdb_query_executor::{
    EventRankHiddenObservations, QueryExecutionRequest, QueryOwnedSnapshot,
};
use riffdb_types::{
    CommitSequence, ContractVersion, EntityTypeId, EventConsumerName,
    EventConsumerPrincipalScopeV1, EventConsumerRevision, EventDeliveryAttempt, EventId,
    EventLeaseToken, PartitionKey, PartitionKeyHash, ProtectedEventDeliveryProgressV1,
    QueryParameterHash, ReactiveModuleHash, ReactiveOperationName, ServiceAuditLinkV1,
    ServiceAuditPhaseV1, ServiceOperationV1, TenantScope, Timestamp, event_consumer_identity_hash,
    event_consumer_identity_hash_with_principal,
};

use crate::cursor::{
    CURSOR_TOKEN_BYTES, CursorAccessError, CursorToken, EventConsumerProgressCursorLookup,
    EventConsumerProgressCursorState,
};
use crate::event_operations::{TailWaitError, wait_for_tail_notification};
use crate::orchestration::{AuditScope, BegunInvocation};
use crate::symbolic_query::query_parameter_hash;
use crate::wait::{ControlledWaitError, wait_with_control};
use crate::{
    AuthoritativeCommitNotification, AuthoritativeCommitSubscriptionRequest,
    AvailableContextualReaction, CommitNotificationSource, ConsumeContextualSubscriptionResult,
    ContextualCausationClaimsV2, ContextualHydration, ContextualWorkItem, ExecuteCommandResult,
    ExecuteContextualReactionRequest, InternalDefect, PageLimit, PortAdmissionError,
    PortDriverStopped, QueryParameters, ReactionIdempotencyValue, RequestContext, RiffDbService,
    RiffDbServiceInner, ServiceAuditTargetMap, ServiceDtoError, ServiceFailure, ServiceFuture,
    ServiceResult, SubmittedFieldIdentity,
};

#[cfg(feature = "test-fixtures")]
static BEFORE_PROTECTED_REACTION_COMMAND: std::sync::OnceLock<Box<dyn Fn() + Send + Sync>> =
    std::sync::OnceLock::new();

/// Observes a protected reaction after the consumer catalog recheck, before child resolution.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub fn install_before_protected_reaction_command_probe(
    probe: impl Fn() + Send + Sync + 'static,
) -> bool {
    BEFORE_PROTECTED_REACTION_COMMAND
        .set(Box::new(probe))
        .is_ok()
}

#[cfg(feature = "test-fixtures")]
static BEFORE_CONTEXTUAL_HYDRATION_EXECUTION: std::sync::OnceLock<Box<dyn Fn() + Send + Sync>> =
    std::sync::OnceLock::new();

/// Observes contextual hydration after its catalog refresh and program
/// binding, immediately before the first query group executes.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub fn install_before_contextual_hydration_execution_probe(
    probe: impl Fn() + Send + Sync + 'static,
) -> bool {
    BEFORE_CONTEXTUAL_HYDRATION_EXECUTION
        .set(Box::new(probe))
        .is_ok()
}

#[cfg(feature = "test-fixtures")]
static BEFORE_HYDRATED_LEASE_COMMIT: std::sync::OnceLock<Box<dyn Fn() + Send + Sync>> =
    std::sync::OnceLock::new();

/// Observes a hydrated contextual delivery after its snapshot was read,
/// immediately before the writer is asked to commit its lease.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub fn install_before_hydrated_lease_commit_probe(
    probe: impl Fn() + Send + Sync + 'static,
) -> bool {
    BEFORE_HYDRATED_LEASE_COMMIT.set(Box::new(probe)).is_ok()
}

/// Maximum selected events retained while coordinating one consumer transition.
///
/// One item beyond the maximum batch is retained so checkpoint advancement and
/// continuation decisions never infer stream adjacency from physical routes.
pub const MAX_CONSUMER_EVENT_WINDOW_ITEMS: u16 = 65;
/// Maximum one-call pull batch.
pub const MAX_CONSUMER_BATCH_ITEMS: u8 = 64;
/// Maximum live leases selected by one consumer.
pub const MAX_CONSUMER_IN_FLIGHT_ITEMS: u8 = 64;
/// Default live-lease bound.
pub const DEFAULT_CONSUMER_IN_FLIGHT_ITEMS: u8 = 16;
/// Minimum attempt lease.
pub const MIN_CONSUMER_LEASE: Duration = Duration::from_secs(5);
/// Maximum attempt lease.
pub const MAX_CONSUMER_LEASE: Duration = Duration::from_secs(900);
/// Default attempt lease.
pub const DEFAULT_CONSUMER_LEASE: Duration = Duration::from_secs(60);
/// Maximum long-poll wait.
pub const MAX_CONSUMER_WAIT: Duration = Duration::from_secs(30);
/// Maximum caller-selected retry delay.
pub const MAX_CONSUMER_RETRY_DELAY: Duration = Duration::from_secs(3_600);
/// Maximum denied candidates examined by one protected pull.
pub const MAX_PROTECTED_CONSUMER_CANDIDATES: u16 = riffdb_types::EVENT_HIDDEN_WORK_CEILING;
const MAX_PROTECTED_CONSUMER_WINDOW_ITEMS: u16 =
    MAX_PROTECTED_CONSUMER_CANDIDATES + MAX_CONSUMER_EVENT_WINDOW_ITEMS;

/// Opaque process-bound continuation for a protected durable consumer.
///
/// The bytes reveal neither the durable checkpoint nor an event identity.
#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct EventConsumerProgressCursor(CursorToken);

impl EventConsumerProgressCursor {
    /// Retains one exact opaque token received from a public protocol.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; CURSOR_TOKEN_BYTES]) -> Self {
        Self(CursorToken::from_bytes(bytes))
    }

    /// Borrows the exact opaque bytes for transport conversion.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; CURSOR_TOKEN_BYTES] {
        self.0.as_bytes()
    }

    const fn token(self) -> CursorToken {
        self.0
    }
}

impl std::fmt::Debug for EventConsumerProgressCursor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("EventConsumerProgressCursor([REDACTED])")
    }
}

/// Exact symbolic durable-consumer selection shared by every operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventConsumerSelection {
    module_hash: ReactiveModuleHash,
    operation_name: ReactiveOperationName,
    parameters: QueryParameters,
    consumer_name: EventConsumerName,
}

impl EventConsumerSelection {
    /// Joins one immutable module operation, canonical parameters, and consumer name.
    #[must_use]
    pub const fn new(
        module_hash: ReactiveModuleHash,
        operation_name: ReactiveOperationName,
        parameters: QueryParameters,
        consumer_name: EventConsumerName,
    ) -> Self {
        Self {
            module_hash,
            operation_name,
            parameters,
            consumer_name,
        }
    }
    /// Immutable reactive module identity.
    #[must_use]
    pub const fn module_hash(&self) -> ReactiveModuleHash {
        self.module_hash
    }
    /// Exact stream operation name.
    #[must_use]
    pub const fn operation_name(&self) -> &ReactiveOperationName {
        &self.operation_name
    }
    /// Canonically name-ordered parameters.
    #[must_use]
    pub const fn parameters(&self) -> &QueryParameters {
        &self.parameters
    }
    /// Application-selected durable consumer name.
    #[must_use]
    pub const fn consumer_name(&self) -> &EventConsumerName {
        &self.consumer_name
    }
}

/// One bounded pull/long-poll request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConsumeEventStreamRequest {
    selection: EventConsumerSelection,
    batch_limit: u8,
    in_flight_limit: u8,
    lease: Duration,
    maximum_wait: Duration,
    progress_cursor: Option<EventConsumerProgressCursor>,
}

impl ConsumeEventStreamRequest {
    /// Checks all fixed delivery and wait bounds.
    pub fn new(
        selection: EventConsumerSelection,
        batch_limit: u8,
        in_flight_limit: u8,
        lease: Duration,
        maximum_wait: Duration,
    ) -> Result<Self, ServiceDtoError> {
        if batch_limit == 0
            || batch_limit > MAX_CONSUMER_BATCH_ITEMS
            || in_flight_limit == 0
            || in_flight_limit > MAX_CONSUMER_IN_FLIGHT_ITEMS
            || !(MIN_CONSUMER_LEASE..=MAX_CONSUMER_LEASE).contains(&lease)
            || maximum_wait > MAX_CONSUMER_WAIT
        {
            return Err(ServiceDtoError::OutOfRange);
        }
        Ok(Self {
            selection,
            batch_limit,
            in_flight_limit,
            lease,
            maximum_wait,
            progress_cursor: None,
        })
    }

    /// Supplies the last protected-consumer continuation returned by RiffDB.
    #[must_use]
    pub const fn with_progress_cursor(mut self, cursor: EventConsumerProgressCursor) -> Self {
        self.progress_cursor = Some(cursor);
        self
    }

    /// Narrows `maximum_wait` to the remaining budget after a cutover rebind.
    #[must_use]
    pub fn with_remaining_maximum_wait(mut self, remaining: Duration) -> Self {
        self.maximum_wait = remaining.min(self.maximum_wait);
        self
    }
    /// Exact durable consumer selection.
    #[must_use]
    pub const fn selection(&self) -> &EventConsumerSelection {
        &self.selection
    }
    /// Requested batch bound.
    #[must_use]
    pub const fn batch_limit(&self) -> u8 {
        self.batch_limit
    }
    /// Requested live-lease bound.
    #[must_use]
    pub const fn in_flight_limit(&self) -> u8 {
        self.in_flight_limit
    }
    /// Requested attempt lease.
    #[must_use]
    pub const fn lease(&self) -> Duration {
        self.lease
    }
    /// Requested long-poll wait.
    #[must_use]
    pub const fn maximum_wait(&self) -> Duration {
        self.maximum_wait
    }

    /// Optional protected-consumer continuation.
    #[must_use]
    pub const fn progress_cursor(&self) -> Option<EventConsumerProgressCursor> {
        self.progress_cursor
    }
}

/// One leased selected event.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConsumedEvent {
    event: crate::SymbolicEvent,
    stored_id: EventId,
    attempt: EventDeliveryAttempt,
    token: EventLeaseToken,
    expires_at: Timestamp,
}

impl ConsumedEvent {
    pub(crate) const fn new(
        event: crate::SymbolicEvent,
        attempt: EventDeliveryAttempt,
        token: EventLeaseToken,
        expires_at: Timestamp,
    ) -> Self {
        Self {
            stored_id: event.event_id(),
            event,
            attempt,
            token,
            expires_at,
        }
    }
    fn with_released_positions(mut self, id: EventId, cause: Option<EventId>) -> Self {
        self.event = self.event.with_released_positions(id, cause);
        self
    }

    /// Selected symbolic event payload.
    #[must_use]
    pub const fn event(&self) -> &crate::SymbolicEvent {
        &self.event
    }
    /// Durable attempt number.
    #[must_use]
    pub const fn attempt(&self) -> EventDeliveryAttempt {
        self.attempt
    }
    /// Opaque attempt token; possession is not authority.
    #[must_use]
    pub const fn token(&self) -> EventLeaseToken {
        self.token
    }
    /// Exclusive acknowledgement deadline.
    #[must_use]
    pub const fn expires_at(&self) -> Timestamp {
        self.expires_at
    }
}

/// Consumer checkpoint released through the shared service.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventConsumerCheckpoint {
    /// No selected event is terminally resolved.
    BeforeFirst,
    /// All selected events through this identity are terminally resolved.
    After(EventId),
}

/// Bounded consumer status safe for public release.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventConsumerStatus {
    revision: EventConsumerRevision,
    checkpoint: EventConsumerCheckpoint,
    history_incarnation: u64,
    live_leases: u8,
    retries: u16,
    dead_letters: u16,
}

/// Metadata-safe protected-consumer status.
///
/// Raw revision, checkpoint, queue counts, and hidden event identities remain
/// server-private. The opaque cursor is the only continuation released.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProtectedEventConsumerStatus {
    history_incarnation: u64,
    progress_cursor: EventConsumerProgressCursor,
}

impl ProtectedEventConsumerStatus {
    #[must_use]
    pub(crate) const fn new(
        history_incarnation: u64,
        progress_cursor: EventConsumerProgressCursor,
    ) -> Self {
        Self {
            history_incarnation,
            progress_cursor,
        }
    }

    /// Restore incarnation for visible delivery fencing.
    #[must_use]
    pub const fn history_incarnation(&self) -> u64 {
        self.history_incarnation
    }

    /// Opaque continuation bound to current authority and internal progress.
    #[must_use]
    pub const fn progress_cursor(&self) -> EventConsumerProgressCursor {
        self.progress_cursor
    }
}

/// Public status shape selected by the authorization model.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EventConsumerPublicStatus {
    /// Exact status for an unprotected event stream.
    Exact(EventConsumerStatus),
    /// Metadata-safe status for a row-policy-protected event stream.
    Protected(ProtectedEventConsumerStatus),
}

/// Closed result class for one bounded consumer pull.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventConsumerPullDisposition {
    /// The bounded check completed normally, with zero or more visible items.
    Ready,
    /// The caller's long-poll bound elapsed without a visible item.
    WaitTimedOut,
    /// The protected hidden work ceiling was consumed. The page may contain visible items.
    BoundedProgress,
}

impl EventConsumerStatus {
    /// Constructs a lower-port checked status.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub const fn new(
        revision: EventConsumerRevision,
        checkpoint: EventConsumerCheckpoint,
        history_incarnation: u64,
        live_leases: u8,
        retries: u16,
        dead_letters: u16,
    ) -> Self {
        Self {
            revision,
            checkpoint,
            history_incarnation,
            live_leases,
            retries,
            dead_letters,
        }
    }
    /// Current durable revision.
    #[must_use]
    pub const fn revision(&self) -> EventConsumerRevision {
        self.revision
    }
    /// Contiguous selected-event checkpoint.
    #[must_use]
    pub const fn checkpoint(&self) -> EventConsumerCheckpoint {
        self.checkpoint
    }
    /// Restore incarnation.
    #[must_use]
    pub const fn history_incarnation(&self) -> u64 {
        self.history_incarnation
    }
    /// Number of live leases.
    #[must_use]
    pub const fn live_leases(&self) -> u8 {
        self.live_leases
    }
    /// Number of retry rows.
    #[must_use]
    pub const fn retries(&self) -> u16 {
        self.retries
    }
    /// Number of dead letters.
    #[must_use]
    pub const fn dead_letters(&self) -> u16 {
        self.dead_letters
    }
}

/// Successful bounded pull result.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConsumeEventStreamResult {
    events: Vec<ConsumedEvent>,
    status: EventConsumerPublicStatus,
    disposition: EventConsumerPullDisposition,
    cutover_rebind: bool,
}

impl ConsumeEventStreamResult {
    pub(crate) fn new(
        events: Vec<ConsumedEvent>,
        status: EventConsumerPublicStatus,
        disposition: EventConsumerPullDisposition,
    ) -> Self {
        Self {
            events,
            status,
            disposition,
            cutover_rebind: false,
        }
    }

    pub(crate) const fn with_cutover_rebind(mut self, cutover_rebind: bool) -> Self {
        self.cutover_rebind = cutover_rebind;
        self
    }

    /// Test-only empty `WaitTimedOut` pull result for transport cutover conformance.
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    #[must_use]
    pub const fn empty_wait_timed_out_for_test(history_incarnation: u64) -> Self {
        Self {
            events: Vec::new(),
            status: EventConsumerPublicStatus::Exact(EventConsumerStatus::new(
                EventConsumerRevision::first(),
                EventConsumerCheckpoint::BeforeFirst,
                history_incarnation,
                0,
                0,
                0,
            )),
            disposition: EventConsumerPullDisposition::WaitTimedOut,
            cutover_rebind: false,
        }
    }
    /// Leased events in selected stream order.
    #[must_use]
    pub fn events(&self) -> &[ConsumedEvent] {
        &self.events
    }
    /// Post-operation durable status.
    #[must_use]
    pub const fn status(&self) -> &EventConsumerPublicStatus {
        &self.status
    }
    /// Closed completion class.
    #[must_use]
    pub const fn disposition(&self) -> EventConsumerPullDisposition {
        self.disposition
    }
    /// Whether the bounded long poll elapsed without a lease.
    #[must_use]
    pub const fn wait_timed_out(&self) -> bool {
        matches!(self.disposition, EventConsumerPullDisposition::WaitTimedOut)
    }
    /// Whether an idle tail wait ended early so the transport can release its
    /// retiring-generation permit and rebind across `CutoverHoldGate`.
    #[must_use]
    pub const fn cutover_rebind(&self) -> bool {
        self.cutover_rebind
    }
}

/// Exact lease identity supplied to acknowledge or negatively acknowledge.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventConsumerLeaseSelection {
    selection: EventConsumerSelection,
    event_id: EventId,
    token: EventLeaseToken,
    history_incarnation: u64,
}

impl EventConsumerLeaseSelection {
    /// Joins the exact authorized consumer and attempt identity.
    pub fn new(
        selection: EventConsumerSelection,
        event_id: EventId,
        token: EventLeaseToken,
        history_incarnation: u64,
    ) -> Result<Self, ServiceDtoError> {
        if history_incarnation == 0 {
            return Err(ServiceDtoError::OutOfRange);
        }
        Ok(Self {
            selection,
            event_id,
            token,
            history_incarnation,
        })
    }
    /// Exact consumer selection.
    #[must_use]
    pub const fn selection(&self) -> &EventConsumerSelection {
        &self.selection
    }
    /// Leased event.
    #[must_use]
    pub const fn event_id(&self) -> EventId {
        self.event_id
    }
    /// Attempt token.
    #[must_use]
    pub const fn token(&self) -> EventLeaseToken {
        self.token
    }
    /// Restore fence carried by the token response.
    #[must_use]
    pub const fn history_incarnation(&self) -> u64 {
        self.history_incarnation
    }
}

/// The most leases one acknowledgement carries: one pull's bound
/// (`ADR-0421` decision 1).
pub const MAX_ACKNOWLEDGEMENT_LEASES: usize = 64;

/// One leased event and the token of its live attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EventLeaseEvidence {
    event_id: EventId,
    token: EventLeaseToken,
}

impl EventLeaseEvidence {
    /// Joins one leased event and its attempt token.
    #[must_use]
    pub const fn new(event_id: EventId, token: EventLeaseToken) -> Self {
        Self { event_id, token }
    }
    /// Leased event.
    #[must_use]
    pub const fn event_id(&self) -> EventId {
        self.event_id
    }
    /// Attempt token.
    #[must_use]
    pub const fn token(&self) -> EventLeaseToken {
        self.token
    }
}

/// Acknowledges 1 to 64 leases of one consumer in strictly ascending
/// `EventId` order; a single acknowledgement is a batch of one
/// (`ADR-0421` decision 1). No cumulative form exists.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AcknowledgeEventStreamRequest {
    selection: EventConsumerSelection,
    leases: Vec<EventLeaseEvidence>,
    history_incarnation: u64,
}

impl AcknowledgeEventStreamRequest {
    /// Checks the lease count, their strict ascending order and the restore
    /// fence.
    pub fn new(
        selection: EventConsumerSelection,
        leases: Vec<EventLeaseEvidence>,
        history_incarnation: u64,
    ) -> Result<Self, ServiceDtoError> {
        if history_incarnation == 0 {
            return Err(ServiceDtoError::OutOfRange);
        }
        if leases.is_empty() {
            return Err(ServiceDtoError::Empty);
        }
        if leases.len() > MAX_ACKNOWLEDGEMENT_LEASES {
            return Err(ServiceDtoError::TooManyItems);
        }
        if !leases
            .windows(2)
            .all(|pair| pair[0].event_id < pair[1].event_id)
        {
            return Err(ServiceDtoError::InvalidShape);
        }
        Ok(Self {
            selection,
            leases,
            history_incarnation,
        })
    }
    /// Exact consumer selection.
    #[must_use]
    pub const fn selection(&self) -> &EventConsumerSelection {
        &self.selection
    }
    /// Leases in strictly ascending event order.
    #[must_use]
    pub fn leases(&self) -> &[EventLeaseEvidence] {
        &self.leases
    }
    /// Restore fence carried by the pull response.
    #[must_use]
    pub const fn history_incarnation(&self) -> u64 {
        self.history_incarnation
    }
}

/// The answer for one acknowledged lease.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EventConsumerAcknowledgement {
    event_id: EventId,
    result: EventConsumerMutationResult,
}

impl EventConsumerAcknowledgement {
    /// Joins one acknowledged event and its answer.
    #[must_use]
    pub const fn new(event_id: EventId, result: EventConsumerMutationResult) -> Self {
        Self { event_id, result }
    }
    /// Acknowledged event.
    #[must_use]
    pub const fn event_id(&self) -> EventId {
        self.event_id
    }
    /// Its answer.
    #[must_use]
    pub const fn result(&self) -> EventConsumerMutationResult {
        self.result
    }
}

/// One answer per acknowledged lease, in request order (`ADR-0421`
/// decision 3).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AcknowledgeEventStreamResult {
    acknowledgements: Vec<EventConsumerAcknowledgement>,
}

impl AcknowledgeEventStreamResult {
    /// Joins one answer per lease; 1 to 64 entries.
    pub fn new(
        acknowledgements: Vec<EventConsumerAcknowledgement>,
    ) -> Result<Self, ServiceDtoError> {
        if acknowledgements.is_empty() {
            return Err(ServiceDtoError::Empty);
        }
        if acknowledgements.len() > MAX_ACKNOWLEDGEMENT_LEASES {
            return Err(ServiceDtoError::TooManyItems);
        }
        Ok(Self { acknowledgements })
    }
    /// Answers in request order.
    #[must_use]
    pub fn acknowledgements(&self) -> &[EventConsumerAcknowledgement] {
        &self.acknowledgements
    }
}

/// One negative acknowledgement with bounded retry delay.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NegativeAcknowledgeEventStreamRequest {
    lease: EventConsumerLeaseSelection,
    retry_delay: Duration,
}

impl NegativeAcknowledgeEventStreamRequest {
    /// Checks the retry delay.
    pub fn new(
        lease: EventConsumerLeaseSelection,
        retry_delay: Duration,
    ) -> Result<Self, ServiceDtoError> {
        if retry_delay > MAX_CONSUMER_RETRY_DELAY {
            return Err(ServiceDtoError::OutOfRange);
        }
        Ok(Self { lease, retry_delay })
    }
    /// Exact lease selection.
    #[must_use]
    pub const fn lease(&self) -> &EventConsumerLeaseSelection {
        &self.lease
    }
    /// Retry delay after the observed nack instant.
    #[must_use]
    pub const fn retry_delay(&self) -> Duration {
        self.retry_delay
    }
}

/// Authorized checkpoint movement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SeekEventStreamConsumerRequest {
    selection: EventConsumerSelection,
    target: EventConsumerSeekTarget,
}

/// Closed seek target selected by the stream's authorization model.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventConsumerSeekTarget {
    /// Exact checkpoint for an unprotected stream.
    Exact(EventConsumerCheckpoint),
    /// Opaque retained policy-bound position for a protected stream.
    Protected(EventConsumerProgressCursor),
}

impl SeekEventStreamConsumerRequest {
    /// Joins an exact consumer and selected-event checkpoint.
    #[must_use]
    pub const fn new(
        selection: EventConsumerSelection,
        checkpoint: EventConsumerCheckpoint,
    ) -> Self {
        Self {
            selection,
            target: EventConsumerSeekTarget::Exact(checkpoint),
        }
    }
    /// Joins an exact consumer and opaque protected progress position.
    #[must_use]
    pub const fn protected(
        selection: EventConsumerSelection,
        cursor: EventConsumerProgressCursor,
    ) -> Self {
        Self {
            selection,
            target: EventConsumerSeekTarget::Protected(cursor),
        }
    }
    /// Exact consumer selection.
    #[must_use]
    pub const fn selection(&self) -> &EventConsumerSelection {
        &self.selection
    }
    /// Requested checkpoint.
    #[must_use]
    pub const fn target(&self) -> EventConsumerSeekTarget {
        self.target
    }
}

/// Closed mutation result common to acknowledgement, nack, seek, and retirement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventConsumerMutationResult {
    /// The exact transition committed.
    Applied,
    /// The consumer changed concurrently; retry with fresh state.
    StateChanged,
    /// The consumer does not exist.
    NotFound,
    /// A live lease blocks seek or retirement.
    OutstandingLease,
    /// The lease token is stale or already terminal.
    StaleLease,
    /// The attempt expired before this operation.
    LeaseExpired,
    /// The event is at or before the checkpoint or already resolved; nothing
    /// changed (`ADR-0421` decision 3).
    AlreadyResolved,
}

/// Narrow lower-port exact identity with no storage record types.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventConsumerPortIdentity {
    /// Immutable module identity.
    pub module_hash: ReactiveModuleHash,
    /// Exact operation name.
    pub operation_name: ReactiveOperationName,
    /// Canonical parameter identity.
    pub parameter_hash: QueryParameterHash,
    /// Consumer name.
    pub consumer_name: EventConsumerName,
    /// Authenticated principal scope for row-policy-protected consumers.
    pub principal: Option<EventConsumerPrincipalScopeV1>,
}

/// Authoritative pre-admission observation for one compound acknowledgement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventConsumerAcknowledgementObservation {
    /// The consumer identity was absent.
    Absent,
    /// The consumer was found and its selected prefix was resolved.
    Present,
    /// An issued position no longer resolves in the caller's policy view.
    PolicyChanged,
}

/// One closed request crossing the consumer-owned lower port.
pub enum EventConsumerPortRequest {
    /// Inspect status without mutation.
    Inspect {
        /// Exact immutable consumer identity.
        identity: EventConsumerPortIdentity,
    },
    /// Maps application-supplied ranks in the consumer's policy view.
    MapVisiblePositions {
        /// Exact immutable consumer identity.
        identity: EventConsumerPortIdentity,
        /// Catalog-resolved stream partition.
        partition_hash: PartitionKeyHash,
        /// Strictly ordered caller-visible ranks.
        positions: Vec<EventId>,
        /// Canonical invocation instant.
        observed_at: Timestamp,
        /// Current capability and compiled row-policy authority.
        policy: AuthorizedQueryRowPolicyContextV1,
    },
    /// Validate one exact live lease without mutating durable consumer state.
    ValidateLease {
        /// Exact immutable consumer identity.
        identity: EventConsumerPortIdentity,
        /// Catalog-resolved stream partition.
        partition_hash: PartitionKeyHash,
        /// Leased event.
        event_id: EventId,
        /// Exact attempt number.
        attempt: EventDeliveryAttempt,
        /// Attempt-specific opaque token.
        token: EventLeaseToken,
        /// Restore fence.
        history_incarnation: u64,
        /// Canonical current time used for exclusive-expiry validation.
        observed_at: Timestamp,
    },
    /// Validate one exact reaction lease together with current trigger-event
    /// capability and row-policy authority.
    ProtectedValidateLease {
        /// Exact immutable consumer identity.
        identity: EventConsumerPortIdentity,
        /// Catalog-resolved stream partition.
        partition_hash: PartitionKeyHash,
        /// Leased trigger event.
        event_id: EventId,
        /// Exact attempt number.
        attempt: EventDeliveryAttempt,
        /// Attempt-specific opaque token.
        token: EventLeaseToken,
        /// Restore fence.
        history_incarnation: u64,
        /// Canonical current time used for exclusive-expiry validation.
        observed_at: Timestamp,
        /// Shared server-resolved capability and compiled row-policy authority.
        policy: std::sync::Arc<AuthorizedQueryRowPolicyContextV1>,
    },
    /// Lease a catalog-selected window.
    Lease {
        /// Exact immutable consumer identity.
        identity: EventConsumerPortIdentity,
        /// Canonical selected-stream partition.
        partition_hash: PartitionKeyHash,
        /// Authoritative history incarnation observed for the selection.
        history_incarnation: u64,
        /// Canonical lease transition time.
        observed_at: Timestamp,
        /// Exclusive lease expiration.
        expires_at: Timestamp,
        /// Catalog-selected events in exact delivery order.
        selected_events: Vec<EventId>,
        /// Verified upper bound of an empty scanned prefix for bounded progress (F-123).
        scanned_upper: Option<EventId>,
        /// Fresh opaque tokens corresponding one-to-one with selected events.
        tokens: Vec<EventLeaseToken>,
        /// Maximum events that may be returned by this lease operation.
        batch_limit: u8,
        /// Maximum concurrent live leases for this consumer.
        in_flight_limit: u8,
        /// Prepare a nonempty contextual delivery instead of committing its lease.
        prepare_contextual: bool,
    },
    /// Atomically filter one compiler-anchored window and lease only events
    /// visible under transaction-current row policy.
    ProtectedLease {
        /// Exact immutable consumer identity.
        identity: EventConsumerPortIdentity,
        /// Catalog-resolved stream partition.
        partition_hash: PartitionKeyHash,
        /// Authoritative history incarnation observed for the selection.
        history_incarnation: u64,
        /// Canonical lease transition time.
        observed_at: Timestamp,
        /// Exclusive lease expiration.
        expires_at: Timestamp,
        /// Complete catalog-selected event window and each event's stored cause.
        selected_events: Vec<(EventId, Option<EventId>)>,
        /// Actual exclusive scan position, including an opaque continuation.
        scan_after: Option<EventId>,
        /// Previously checked delivery and causal rank prefixes.
        progress: ProtectedEventDeliveryProgressV1,
        /// Verified upper bound of an empty scanned prefix for bounded progress (F-123).
        scanned_upper: Option<EventId>,
        /// Request-local hidden work remaining before bounded progress.
        remaining_hidden: u16,
        /// Fresh opaque tokens for every possible visible lease.
        tokens: Vec<EventLeaseToken>,
        /// Maximum visible events returned by this operation.
        batch_limit: u8,
        /// Maximum concurrent live leases for this consumer.
        in_flight_limit: u8,
        /// Prepare a nonempty contextual delivery instead of committing its lease.
        prepare_contextual: bool,
        /// Move-only current capability and compiled row-policy authority.
        policy: AuthorizedQueryRowPolicyContextV1,
    },
    /// Commit the exact candidate after successful shared-snapshot hydration.
    CommitHydratedLease {
        /// Exact immutable consumer identity.
        identity: EventConsumerPortIdentity,
        /// Move-only hydration and lease preparation evidence.
        proof: Box<HydratedConsumerPortLease>,
    },
    /// Acknowledge only if the leased event remains visible under
    /// transaction-current capability and row-policy authority.
    ProtectedAcknowledge {
        /// Exact immutable consumer identity.
        identity: EventConsumerPortIdentity,
        /// Event whose lease is acknowledged.
        event_id: EventId,
        /// Opaque token proving ownership of the live lease.
        token: EventLeaseToken,
        /// Authoritative history incarnation used for prefix validation.
        history_incarnation: u64,
        /// Canonical acknowledgement transition time.
        observed_at: Timestamp,
        /// Catalog-proven selected prefix ending at the acknowledged event.
        selected_prefix: Vec<EventId>,
        /// Policy observations already spent resolving the public rank.
        rank_observations: EventRankHiddenObservations,
        /// Move-only current capability and compiled row-policy authority.
        policy: AuthorizedQueryRowPolicyContextV1,
    },
    /// Negative acknowledge only if the leased event remains visible under
    /// transaction-current capability and row-policy authority.
    ProtectedNegativeAcknowledge {
        /// Exact immutable consumer identity.
        identity: EventConsumerPortIdentity,
        /// Event whose lease is negatively acknowledged.
        event_id: EventId,
        /// Opaque token proving ownership of the live lease.
        token: EventLeaseToken,
        /// Canonical negative-acknowledgement transition time.
        observed_at: Timestamp,
        /// Earliest canonical instant at which redelivery is eligible.
        eligible_at: Timestamp,
        /// Catalog-proven selected prefix ending at the rejected event.
        selected_prefix: Vec<EventId>,
        /// Policy observations already spent resolving the public rank.
        rank_observations: EventRankHiddenObservations,
        /// Move-only current capability and compiled row-policy authority.
        policy: AuthorizedQueryRowPolicyContextV1,
    },
    /// Acknowledge with selected-prefix evidence.
    Acknowledge {
        /// Exact immutable consumer identity.
        identity: EventConsumerPortIdentity,
        /// Event whose lease is acknowledged.
        event_id: EventId,
        /// Opaque token proving ownership of the live lease.
        token: EventLeaseToken,
        /// Authoritative history incarnation used for prefix validation.
        history_incarnation: u64,
        /// Canonical acknowledgement transition time.
        observed_at: Timestamp,
        /// Catalog-proven selected prefix ending at the acknowledged event.
        selected_prefix: Vec<EventId>,
    },
    /// Acknowledge 1 to 64 leases as one net transition together with its
    /// `Started` and `Succeeded` service-audit pair (`ADR-0421` decisions 2 to
    /// 5).
    AcknowledgeBatch {
        /// Exact immutable consumer identity.
        identity: EventConsumerPortIdentity,
        /// Result of pre-admission consumer and position resolution.
        observation: EventConsumerAcknowledgementObservation,
        /// Leases in strictly ascending event order.
        leases: Vec<EventLeaseEvidence>,
        /// Authoritative history incarnation used for prefix validation.
        history_incarnation: u64,
        /// Canonical acknowledgement transition time.
        observed_at: Timestamp,
        /// The checkpoint the selected prefix was read from.
        prefix_after: EventConsumerCheckpoint,
        /// Catalog-proven selected prefix after `prefix_after` through the
        /// highest lease above it.
        selected_prefix: Vec<EventId>,
        /// For protected leases, hidden observations from their rank lookups.
        rank_observations: Option<EventRankHiddenObservations>,
        /// For a row-policy-protected consumer, move-only current capability
        /// and compiled row-policy authority.
        policy: Option<AuthorizedQueryRowPolicyContextV1>,
        /// Checked `Started` audit input for this acknowledgement.
        started_audit: Box<dyn riffdb_commit::AdministrationAuditInputView>,
        /// Checked `Succeeded` audit input for this acknowledgement.
        succeeded_audit: Box<dyn riffdb_commit::AdministrationAuditInputView>,
    },
    /// Negative acknowledgement with selected-prefix evidence.
    NegativeAcknowledge {
        /// Exact immutable consumer identity.
        identity: EventConsumerPortIdentity,
        /// Event whose lease is negatively acknowledged.
        event_id: EventId,
        /// Opaque token proving ownership of the live lease.
        token: EventLeaseToken,
        /// Canonical negative-acknowledgement transition time.
        observed_at: Timestamp,
        /// Earliest canonical instant at which redelivery is eligible.
        eligible_at: Timestamp,
        /// Catalog-proven selected prefix ending at the rejected event.
        selected_prefix: Vec<EventId>,
    },
    /// Seek after service-side stream membership proof.
    Seek {
        /// Exact immutable consumer identity.
        identity: EventConsumerPortIdentity,
        /// Proven selected-stream checkpoint target.
        checkpoint: EventConsumerCheckpoint,
    },
    /// Retire one exact consumer.
    Retire {
        /// Exact immutable consumer identity.
        identity: EventConsumerPortIdentity,
    },
}

impl EventConsumerPortRequest {
    const fn identity(&self) -> &EventConsumerPortIdentity {
        match self {
            Self::Inspect { identity }
            | Self::MapVisiblePositions { identity, .. }
            | Self::ValidateLease { identity, .. }
            | Self::ProtectedValidateLease { identity, .. }
            | Self::Lease { identity, .. }
            | Self::ProtectedLease { identity, .. }
            | Self::CommitHydratedLease { identity, .. }
            | Self::ProtectedAcknowledge { identity, .. }
            | Self::ProtectedNegativeAcknowledge { identity, .. }
            | Self::Acknowledge { identity, .. }
            | Self::AcknowledgeBatch { identity, .. }
            | Self::NegativeAcknowledge { identity, .. }
            | Self::Seek { identity, .. }
            | Self::Retire { identity } => identity,
        }
    }
}

impl std::fmt::Debug for EventConsumerPortRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("EventConsumerPortRequest([REDACTED])")
    }
}

/// Service-owned proof of one candidate hydrated against a single view.
#[doc(hidden)]
pub struct HydratedConsumerPortLease {
    /// Adapter-owned preparation, never decoded in the service.
    pub prepared: Box<dyn std::any::Any + Send>,
    /// Authoritative application head of the hydration view.
    pub context_head: CommitSequence,
    /// Active compiled contract binding for that view.
    pub catalog_hash: riffdb_types::ContractBundleHash,
    /// Pinned reactive version which must still be served.
    pub serving_version: ContractVersion,
    /// Fresh capability receiving the work item.
    pub capability_id: riffdb_types::CapabilityId,
    /// Exact revision of that capability.
    pub capability_revision: std::num::NonZeroU64,
    /// Stored event hydrated by this request.
    pub hydrated_event_id: EventId,
    /// Exact preparation token joined to the hydrated event.
    pub hydrated_token: EventLeaseToken,
    /// Entity scopes read by the hydration: a type, optionally narrowed to an
    /// encoded partition key prefix. The writer refuses the lease if a later
    /// command changed any key inside them.
    pub read_scopes: Vec<(riffdb_types::EntityTypeId, Option<Vec<u8>>)>,
}

/// One payload-free lower-port lease.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EventConsumerPortLease {
    /// Durable identity of the selected event.
    pub event_id: EventId,
    /// Identity released to this caller.
    pub released_id: EventId,
    /// Caller-visible cause of a protected delivery, absent when hidden.
    pub causing_event_id: Option<EventId>,
    /// Durable attempt.
    pub attempt: EventDeliveryAttempt,
    /// Opaque token.
    pub token: EventLeaseToken,
    /// Exclusive acknowledgement deadline.
    pub expires_at: Timestamp,
}

/// Closed response from the consumer-owned lower port.
pub enum EventConsumerPortResponse {
    /// Optional consumer status.
    Status(Option<EventConsumerStatus>),
    /// Ordinals corresponding to the caller's positions at this safe point.
    MappedPositions {
        /// One stored ordinal per mapped input rank. An absent position had no match.
        positions: Vec<Option<EventId>>,
        /// Hidden observations from the same rank lookup.
        hidden_observations: EventRankHiddenObservations,
    },
    /// Rank lookup was refused by the current capability.
    PositionAuthorizationChanged,
    /// Exact read-only lease validation result.
    LeaseValidation(EventConsumerLeaseValidation),
    /// Lease result and required post-operation status.
    Leased {
        /// Closed transition result.
        result: EventConsumerMutationResult,
        /// Newly durable leases, without event payloads.
        leases: Vec<EventConsumerPortLease>,
        /// An unpublished exact lease that still requires successful hydration and confirmation.
        preparation: Option<Box<dyn std::any::Any + Send>>,
        /// Hidden candidates checked by an applied protected selection.
        hidden_candidates: u16,
        /// Last checked protected delivery and causal rank prefixes.
        progress: ProtectedEventDeliveryProgressV1,
        /// Post-operation consumer status when the consumer exists.
        status: Option<EventConsumerStatus>,
    },
    /// Result at the writer safe point for a hydrated contextual lease.
    HydratedLeaseCommitted {
        /// Whether the exact lease became durable or its evidence changed.
        result: EventConsumerMutationResult,
        /// Status after the transition, only present for an existing consumer.
        status: Option<EventConsumerStatus>,
    },
    /// Mutation result.
    Mutated(EventConsumerMutationResult),
    /// One answer per acknowledged lease, in request order.
    Acknowledged(Vec<EventConsumerMutationResult>),
}

impl std::fmt::Debug for EventConsumerPortResponse {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("EventConsumerPortResponse([REDACTED])")
    }
}
/// Closed public-service classification of exact lease validation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventConsumerLeaseValidation {
    /// Every requested fence matches a currently live attempt.
    Live,
    /// Live protected attempt and the cause rank proven at this safe point.
    ProtectedLive(u32),
    /// The consumer does not exist.
    NotFound,
    /// The attempt identity is stale or no longer leased.
    Stale,
    /// The exact lease expired.
    Expired,
    /// Current capability or trigger-event row authority denied release.
    Denied,
}

/// Closed lower-port failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventConsumerPortError {
    /// Bounded durable operation was unavailable.
    Unavailable,
    /// The protected acknowledgement reached its fixed work ceiling.
    HiddenWorkCeiling,
    /// Storage refused the transition before durability for capacity
    /// (`ADR-0420` decision 8): answered with its typed refusal, never as
    /// `StorageUnavailable`.
    StorageCapacity(crate::StorageCapacityRefusal),
    /// The request's `request_id` already carries a durable audit lifecycle;
    /// nothing was written (`ADR-0421` decision 5).
    RequestConflict,
    /// Durable commit status could not be distinguished from rollback.
    OutcomeUnknown,
    /// Exact identity or durable semantic evidence disagreed.
    Integrity,
}

/// Closed injected clock failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EventConsumerClockError;

/// Service-owned time source boundary for consumer transitions.
pub trait EventConsumerClock: Send + Sync {
    /// Samples one canonical transition instant.
    fn now(&self) -> Result<Timestamp, EventConsumerClockError>;
}

/// Closed injected token-source failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EventLeaseTokenSourceError;

/// Service-owned entropy boundary for attempt tokens.
pub trait EventLeaseTokenSource: Send + Sync {
    /// Generates one fresh opaque 32-byte token.
    fn generate(&self) -> Result<EventLeaseToken, EventLeaseTokenSourceError>;
}

/// API-neutral durable event-consumer application surface.
pub trait EventConsumerServiceApplication: Send + Sync {
    /// Pulls one bounded leased batch, optionally waiting for a commit notification.
    fn consume_event_stream(
        &self,
        context: RequestContext,
        request: ConsumeEventStreamRequest,
    ) -> ServiceFuture<'_, ConsumeEventStreamResult>;

    /// Acknowledges 1 to 64 exact live attempts of one consumer, answering
    /// each (`ADR-0421`).
    fn acknowledge_event_stream(
        &self,
        context: RequestContext,
        request: AcknowledgeEventStreamRequest,
    ) -> ServiceFuture<'_, AcknowledgeEventStreamResult>;

    /// Releases or dead-letters one exact live attempt.
    fn negative_acknowledge_event_stream(
        &self,
        context: RequestContext,
        request: NegativeAcknowledgeEventStreamRequest,
    ) -> ServiceFuture<'_, EventConsumerMutationResult>;

    /// Moves one consumer checkpoint after exact seek authorization.
    fn seek_event_stream_consumer(
        &self,
        context: RequestContext,
        request: SeekEventStreamConsumerRequest,
    ) -> ServiceFuture<'_, EventConsumerMutationResult>;

    /// Removes one consumer and all of its delivery metadata.
    fn retire_event_stream_consumer(
        &self,
        context: RequestContext,
        selection: EventConsumerSelection,
    ) -> ServiceFuture<'_, EventConsumerMutationResult>;

    /// Reads bounded status for one exact consumer.
    fn get_event_stream_consumer_status(
        &self,
        context: RequestContext,
        selection: EventConsumerSelection,
    ) -> ServiceFuture<'_, Option<EventConsumerPublicStatus>>;
}

impl EventConsumerServiceApplication for RiffDbService {
    fn consume_event_stream(
        &self,
        context: RequestContext,
        request: ConsumeEventStreamRequest,
    ) -> ServiceFuture<'_, ConsumeEventStreamResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::ConsumeEventStream,
            ingress,
            async move {
                consume_stream(
                    service,
                    context,
                    request,
                    ServiceOperationV1::ConsumeEventStream,
                )
                .await
            },
        )
    }

    fn acknowledge_event_stream(
        &self,
        context: RequestContext,
        request: AcknowledgeEventStreamRequest,
    ) -> ServiceFuture<'_, AcknowledgeEventStreamResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::AcknowledgeEventStream,
            ingress,
            async move { acknowledge_batch(service, context, request).await },
        )
    }

    fn negative_acknowledge_event_stream(
        &self,
        context: RequestContext,
        request: NegativeAcknowledgeEventStreamRequest,
    ) -> ServiceFuture<'_, EventConsumerMutationResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::NegativeAcknowledgeEventStream,
            ingress,
            async move {
                let delay = request.retry_delay();
                acknowledge(
                    service,
                    context,
                    request.lease,
                    Some(delay),
                    ServiceOperationV1::NegativeAcknowledgeEventStream,
                )
                .await
            },
        )
    }

    fn seek_event_stream_consumer(
        &self,
        context: RequestContext,
        request: SeekEventStreamConsumerRequest,
    ) -> ServiceFuture<'_, EventConsumerMutationResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::SeekEventStreamConsumer,
            ingress,
            async move { seek(service, context, request).await },
        )
    }

    fn retire_event_stream_consumer(
        &self,
        context: RequestContext,
        selection: EventConsumerSelection,
    ) -> ServiceFuture<'_, EventConsumerMutationResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::RetireEventStreamConsumer,
            ingress,
            async move { retire(service, context, selection).await },
        )
    }

    fn get_event_stream_consumer_status(
        &self,
        context: RequestContext,
        selection: EventConsumerSelection,
    ) -> ServiceFuture<'_, Option<EventConsumerPublicStatus>> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::GetEventStreamConsumerStatus,
            ingress,
            async move {
                status(
                    service,
                    context,
                    selection,
                    ServiceOperationV1::GetEventStreamConsumerStatus,
                )
                .await
            },
        )
    }
}

struct PreparedConsumer {
    catalog: riffdb_catalog::ActiveCatalogSnapshot,
    pinned_bundle: ValidatedContractBundle,
    operation: riffdb_query_module::CompiledReactiveOperationV1,
    stream_operation: riffdb_query_module::CompiledReactiveOperationV1,
    stream_parameters: BTreeMap<String, riffdb_types::CanonicalValue>,
    partition: PartitionKey,
    partition_hash: PartitionKeyHash,
    parameter_hash: QueryParameterHash,
    selection: EventConsumerSelection,
}

fn consumer_principal_scope(
    context: &RequestContext,
    authorization: &AuthorizedOperation,
) -> Option<EventConsumerPrincipalScopeV1> {
    authorization.internal_row_policy_authority().map(|_| {
        EventConsumerPrincipalScopeV1::new(
            context.principal().principal_id().clone(),
            context.principal().actor_kind(),
        )
    })
}

impl PreparedConsumer {
    fn port_identity_for(
        &self,
        context: &RequestContext,
        authorization: &AuthorizedOperation,
    ) -> EventConsumerPortIdentity {
        EventConsumerPortIdentity {
            module_hash: self.selection.module_hash(),
            operation_name: self.selection.operation_name().clone(),
            parameter_hash: self.parameter_hash,
            consumer_name: self.selection.consumer_name().clone(),
            principal: consumer_principal_scope(context, authorization),
        }
    }

    fn resolve_stream(&self) -> ServiceResult<ResolvedReactiveEventStream> {
        self.catalog
            .resolve_reactive_event_stream_for_bundle(
                &self.pinned_bundle,
                &self.stream_operation,
                self.stream_parameters.clone(),
            )
            .map_err(|_| invalid_consumer_request())
    }

    fn checkpoint_after(&self, status: Option<&EventConsumerStatus>) -> Option<EventId> {
        status.and_then(|value| match value.checkpoint() {
            EventConsumerCheckpoint::BeforeFirst => None,
            EventConsumerCheckpoint::After(event_id) => Some(event_id),
        })
    }

    fn progress_cursor_lookup(
        &self,
        service: &RiffDbServiceInner,
        context: &RequestContext,
        authorization: &AuthorizedOperation,
    ) -> Option<EventConsumerProgressCursorLookup> {
        let authority = authorization.internal_row_policy_authority()?;
        let principal = consumer_principal_scope(context, authorization)?;
        let (capability_id, capability_revision) = authorization.internal_capability_identity();
        Some(EventConsumerProgressCursorLookup::new(
            event_consumer_identity_hash_with_principal(
                service.identity.database_id(),
                self.selection.module_hash(),
                self.selection.operation_name(),
                self.parameter_hash,
                self.selection.consumer_name(),
                &principal,
            ),
            service.identity.history_incarnation(),
            capability_id,
            capability_revision,
            authority.internal_grant().application_role_hash(),
        ))
    }
}

async fn prepare_consumer(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    selection: EventConsumerSelection,
    operation: ServiceOperationV1,
) -> ServiceResult<PreparedConsumer> {
    let catalog = match wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        service
            .providers
            .catalog
            .prepare_active_catalog(context.control()),
    )
    .await
    {
        Ok(Ok(Some(catalog))) => catalog,
        Ok(Ok(None)) | Ok(Err(_)) => return Err(PublicError::storage_unavailable().into()),
        Err(error) => return Err(controlled_failure(error)),
    };
    let modules = service
        .providers
        .reactive_modules
        .as_ref()
        .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
    let mut resolved_reactive = None;
    for candidate in catalog.serving_window_bundles().iter().rev() {
        match wait_with_control(
            context.control(),
            service.providers.deadline_scheduler.as_ref(),
            modules.prepare_reactive_module(
                context.control(),
                candidate.clone(),
                selection.module_hash(),
            ),
        )
        .await
        {
            Ok(Ok(Some(module))) => {
                resolved_reactive = Some((candidate.clone(), module));
                break;
            }
            Ok(Ok(None)) => {}
            Ok(Err(crate::ReactiveModuleReadError::Unavailable)) => {
                return Err(PublicError::storage_unavailable().into());
            }
            Ok(Err(crate::ReactiveModuleReadError::Integrity)) => {
                return Err(service.internal_failure(operation, InternalDefect::ProofMismatch));
            }
            Err(error) => return Err(controlled_failure(error)),
        }
    }
    let (pinned_bundle, module) = match resolved_reactive {
        Some(pair) => pair,
        None => {
            for retired_raw in (1..catalog.serving_floor_version().get()).rev() {
                let Some(retired_version) = ContractVersion::new(retired_raw) else {
                    continue;
                };
                let Some(retired_bundle) = catalog.lineage_bundle(retired_version) else {
                    continue;
                };
                let maybe_retired = wait_with_control(
                    context.control(),
                    service.providers.deadline_scheduler.as_ref(),
                    modules.prepare_reactive_module(
                        context.control(),
                        retired_bundle.clone(),
                        selection.module_hash(),
                    ),
                )
                .await
                .map_err(controlled_failure)?;
                if matches!(maybe_retired, Ok(Some(_))) {
                    return Err(PublicError::contract_mismatch(
                        catalog.pointer().contract_version(),
                    )
                    .into());
                }
            }
            return Err(invalid_consumer_request());
        }
    };
    let compiled = module
        .plan()
        .operation(selection.operation_name().as_str())
        .cloned()
        .ok_or_else(invalid_consumer_request)?;
    let parameters = selection
        .parameters()
        .iter()
        .map(|(name, value)| (name.to_owned(), value.clone()))
        .collect::<BTreeMap<_, _>>();
    let parameter_hash =
        query_parameter_hash(selection.parameters()).ok_or_else(invalid_consumer_request)?;
    let contextual = matches!(
        operation,
        ServiceOperationV1::ConsumeContextualSubscription
            | ServiceOperationV1::AcknowledgeContextualSubscription
            | ServiceOperationV1::NegativeAcknowledgeContextualSubscription
            | ServiceOperationV1::GetContextualSubscriptionStatus
            | ServiceOperationV1::ExecuteContextualReaction
    );
    let (stream_operation, stream_parameters) = match compiled.plan() {
        riffdb_query_module::ReactiveOperationPlanV1::Stream { .. } if !contextual => {
            (compiled.clone(), parameters.clone())
        }
        riffdb_query_module::ReactiveOperationPlanV1::Subscription {
            stream_name,
            stream_hash,
            stream_arguments,
            ..
        } if contextual => {
            let stream_operation = module
                .plan()
                .operation(stream_name.as_str())
                .filter(|stream| stream.identity() == *stream_hash)
                .cloned()
                .ok_or_else(invalid_consumer_request)?;
            let stream_parameters = riffdb_query_module::bind_reactive_arguments(
                stream_arguments,
                &parameters,
                &BTreeMap::new(),
            )
            .map_err(|_| invalid_consumer_request())?;
            (stream_operation, stream_parameters)
        }
        _ => return Err(invalid_consumer_request()),
    };
    let stream = catalog
        .resolve_reactive_event_stream_for_bundle(
            &pinned_bundle,
            &stream_operation,
            stream_parameters.clone(),
        )
        .map_err(|_| invalid_consumer_request())?;
    let partition = stream.partition_key().clone();
    let partition_hash = stream.partition_hash();
    Ok(PreparedConsumer {
        catalog,
        pinned_bundle,
        operation: compiled,
        stream_operation,
        stream_parameters,
        partition,
        partition_hash,
        parameter_hash,
        selection,
    })
}

fn policy_request(
    prepared: &PreparedConsumer,
    operation: ServiceOperationV1,
    requested_rows: u8,
) -> ServiceResult<OperationRequest> {
    let target = EventConsumerOperationTarget::new(
        prepared.pinned_bundle.lineage().clone(),
        prepared.pinned_bundle.contract_version(),
        prepared.pinned_bundle.bundle_hash(),
        prepared.selection.module_hash(),
        prepared.selection.operation_name().clone(),
        prepared.parameter_hash,
        prepared.selection.consumer_name().clone(),
        OperationTenantScope::global_only(),
        prepared.partition.clone(),
    );
    Ok(match operation {
        ServiceOperationV1::ConsumeEventStream => OperationRequest::consume_event_stream(
            target,
            NonZeroU16::new(u16::from(requested_rows)).ok_or_else(invalid_consumer_request)?,
        ),
        ServiceOperationV1::AcknowledgeEventStream => {
            OperationRequest::acknowledge_event_stream(target)
        }
        ServiceOperationV1::NegativeAcknowledgeEventStream => {
            OperationRequest::negative_acknowledge_event_stream(target)
        }
        ServiceOperationV1::SeekEventStreamConsumer => {
            OperationRequest::seek_event_stream_consumer(target)
        }
        ServiceOperationV1::RetireEventStreamConsumer => {
            OperationRequest::retire_event_stream_consumer(target)
        }
        ServiceOperationV1::GetEventStreamConsumerStatus => {
            OperationRequest::get_event_stream_consumer_status(target)
        }
        ServiceOperationV1::ConsumeContextualSubscription => {
            OperationRequest::consume_contextual_subscription(
                target,
                NonZeroU16::new(u16::from(requested_rows)).ok_or_else(invalid_consumer_request)?,
            )
        }
        ServiceOperationV1::AcknowledgeContextualSubscription => {
            OperationRequest::acknowledge_contextual_subscription(target)
        }
        ServiceOperationV1::NegativeAcknowledgeContextualSubscription => {
            OperationRequest::negative_acknowledge_contextual_subscription(target)
        }
        ServiceOperationV1::GetContextualSubscriptionStatus => {
            OperationRequest::get_contextual_subscription_status(target)
        }
        ServiceOperationV1::ExecuteContextualReaction => {
            OperationRequest::execute_contextual_reaction(target)
        }
        _ => return Err(invalid_consumer_request()),
    })
}

async fn begin_consumer(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    prepared: &PreparedConsumer,
    request: OperationRequest,
) -> ServiceResult<BegunInvocation> {
    let operation = request.operation();
    let identity_hash = event_consumer_identity_hash(
        service.identity.database_id(),
        prepared.selection.module_hash(),
        prepared.selection.operation_name(),
        prepared.parameter_hash,
        prepared.selection.consumer_name(),
    );
    service
        .begin_invocation(
            context,
            request,
            ServiceAuditTargetMap::event_consumer(
                prepared.catalog.pointer().lineage().clone(),
                prepared.selection.module_hash(),
                prepared.selection.operation_name().clone(),
                identity_hash,
            )
            .map_err(|_| service.internal_failure(operation, InternalDefect::ProofMismatch))?,
            AuditScope::Intrinsic,
        )
        .await
}

async fn begin_compound_acknowledgement(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    prepared: &PreparedConsumer,
    request: OperationRequest,
) -> ServiceResult<BegunInvocation> {
    let operation = request.operation();
    let identity_hash = event_consumer_identity_hash(
        service.identity.database_id(),
        prepared.selection.module_hash(),
        prepared.selection.operation_name(),
        prepared.parameter_hash,
        prepared.selection.consumer_name(),
    );
    service
        .begin_compound_acknowledgement_invocation(
            context,
            request,
            ServiceAuditTargetMap::event_consumer(
                prepared.catalog.pointer().lineage().clone(),
                prepared.selection.module_hash(),
                prepared.selection.operation_name().clone(),
                identity_hash,
            )
            .map_err(|_| service.internal_failure(operation, InternalDefect::ProofMismatch))?,
        )
        .await
}

/// Refreshes the active catalog snapshot and proves `prepared.pinned_bundle`
/// remains in the active serving window (`[v_floor ..= v_active]`).
async fn refresh_consumer_catalog(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    prepared: &mut PreparedConsumer,
) -> ServiceResult<()> {
    let current = match wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        service
            .providers
            .catalog
            .prepare_active_catalog(context.control()),
    )
    .await
    {
        Ok(Ok(Some(catalog))) => catalog,
        Ok(Ok(None)) | Ok(Err(_)) => return Err(PublicError::storage_unavailable().into()),
        Err(error) => return Err(controlled_failure(error)),
    };
    if current
        .serving_window_exact_bundle(
            prepared.pinned_bundle.contract_version(),
            prepared.pinned_bundle.bundle_hash(),
        )
        .is_none()
    {
        return Err(PublicError::contract_mismatch(current.pointer().contract_version()).into());
    }
    prepared.catalog = current;
    Ok(())
}

async fn inspect_consumer(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    prepared: &mut PreparedConsumer,
) -> ServiceResult<Option<EventConsumerStatus>> {
    let port = service.providers.event_consumers.as_ref().ok_or_else(|| {
        service.internal_failure(
            begun.initial_authorization().operation(),
            InternalDefect::ProofMismatch,
        )
    })?;
    let permit = wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        port.reserve_event_consumer(context.control()),
    )
    .await
    .map_err(controlled_failure)?
    .map_err(map_admission)?;
    refresh_consumer_catalog(service, context, prepared).await?;
    let authorization = begun.reauthorize(service, context).await?;
    ensure_consumer_authorization(
        service,
        &authorization,
        begun.initial_authorization().operation(),
        prepared,
    )?;
    let receipt = permit
        .submit(EventConsumerPortRequest::Inspect {
            identity: prepared.port_identity_for(context, &authorization),
        })
        .map_err(map_admission)?;
    match receipt.completion().await {
        Ok(Ok(EventConsumerPortResponse::Status(status))) => Ok(status),
        Ok(Ok(_))
        | Ok(Err(EventConsumerPortError::Integrity | EventConsumerPortError::RequestConflict)) => {
            Err(service.internal_failure(
                begun.initial_authorization().operation(),
                InternalDefect::ProofMismatch,
            ))
        }
        Ok(Err(EventConsumerPortError::HiddenWorkCeiling)) => Err(
            PublicError::execution_resource_limit(ExecutionLimitResource::HiddenWorkCeiling).into(),
        ),
        Ok(Err(EventConsumerPortError::OutcomeUnknown)) => {
            Err(PublicError::outcome_unknown().into())
        }
        Ok(Err(EventConsumerPortError::StorageCapacity(reason))) => {
            Err(service.storage_capacity_refusal(reason).into())
        }
        Ok(Err(EventConsumerPortError::Unavailable)) | Err(PortDriverStopped) => {
            Err(PublicError::storage_unavailable().into())
        }
    }
}

async fn read_window(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    prepared: &mut PreparedConsumer,
    after: Option<EventId>,
    limit: u16,
) -> ServiceResult<AuthoritativeReactiveEventWindow> {
    const MAX_ACTIVATION_REBIND_RETRIES: u8 = 4;
    for attempt in 0..=MAX_ACTIVATION_REBIND_RETRIES {
        let permit = wait_with_control(
            context.control(),
            service.providers.deadline_scheduler.as_ref(),
            service
                .providers
                .authoritative
                .reserve_reactive_event_window(context.control()),
        )
        .await
        .map_err(controlled_failure)?
        .map_err(map_admission)?;
        refresh_consumer_catalog(service, context, prepared).await?;
        let prior_pointer = prepared.catalog.pointer().clone();
        let authorization = begun.reauthorize(service, context).await?;
        ensure_consumer_authorization(
            service,
            &authorization,
            begun.initial_authorization().operation(),
            prepared,
        )?;
        let request = AuthoritativeReactiveEventWindowRequest::new(
            prepared.resolve_stream()?,
            after,
            limit,
            service.identity.history_incarnation(),
        )
        .ok_or_else(invalid_consumer_request)?;
        let receipt = permit.submit(request).map_err(map_admission)?;
        match receipt.completion().await {
            Ok(Ok(window)) if window.events().len() <= usize::from(limit) => return Ok(window),
            Ok(Ok(_)) => {
                return Err(service.internal_failure(
                    begun.initial_authorization().operation(),
                    InternalDefect::ProofMismatch,
                ));
            }
            Ok(Err(crate::AuthoritativeReadError::Cancelled)) => {
                return Err(ServiceFailure::Cancelled);
            }
            Ok(Err(crate::AuthoritativeReadError::DeadlineExceeded)) => {
                return Err(ServiceFailure::DeadlineExceeded);
            }
            Ok(Err(crate::AuthoritativeReadError::Unavailable)) | Err(PortDriverStopped) => {
                return Err(PublicError::storage_unavailable().into());
            }
            // Retired history is a correct-request client outcome (RDB-HISTORY-0102),
            // never an internal defect. Registered consumers fence prune through
            // consumer_low_water, but the window position is client-chosen: a
            // consumer registered after a prune (or seeking an explicit stale
            // checkpoint) can always resolve below the retention watermark.
            Ok(Err(crate::AuthoritativeReadError::HistoryPruned)) => {
                return Err(PublicError::history_pruned().into());
            }
            Ok(Err(crate::AuthoritativeReadError::ContractMismatch {
                active_contract_version,
            })) => return Err(PublicError::contract_mismatch(active_contract_version).into()),
            Ok(Err(crate::AuthoritativeReadError::Integrity))
                if attempt < MAX_ACTIVATION_REBIND_RETRIES =>
            {
                refresh_consumer_catalog(service, context, prepared).await?;
                if prepared.catalog.pointer() != &prior_pointer {
                    continue;
                }
                return Err(service.internal_failure(
                    begun.initial_authorization().operation(),
                    InternalDefect::ProofMismatch,
                ));
            }
            Ok(Err(_)) => {
                return Err(service.internal_failure(
                    begun.initial_authorization().operation(),
                    InternalDefect::ProofMismatch,
                ));
            }
        }
    }
    Err(PublicError::storage_unavailable().into())
}

/// Reads only the selected prefix from the consumer checkpoint through the
/// acknowledged event. It answers exactly as locating that event in the
/// 65-event window [`read_window`] reads would, without reading or
/// materializing the window past it.
async fn read_acknowledgement_prefix(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    prepared: &mut PreparedConsumer,
    after: Option<EventId>,
    event_id: EventId,
) -> ServiceResult<Option<ReactiveAcknowledgementPrefix>> {
    const MAX_ACTIVATION_REBIND_RETRIES: u8 = 4;
    for attempt in 0..=MAX_ACTIVATION_REBIND_RETRIES {
        let permit = wait_with_control(
            context.control(),
            service.providers.deadline_scheduler.as_ref(),
            service
                .providers
                .authoritative
                .reserve_reactive_acknowledgement_prefix(context.control()),
        )
        .await
        .map_err(controlled_failure)?
        .map_err(map_admission)?;
        refresh_consumer_catalog(service, context, prepared).await?;
        let prior_pointer = prepared.catalog.pointer().clone();
        let authorization = begun.reauthorize(service, context).await?;
        ensure_consumer_authorization(
            service,
            &authorization,
            begun.initial_authorization().operation(),
            prepared,
        )?;
        let request = AuthoritativeReactiveAcknowledgementPrefixRequest::new(
            prepared.resolve_stream()?,
            after,
            event_id,
            service.identity.history_incarnation(),
        )
        .ok_or_else(invalid_consumer_request)?
        .with_protection(authorization.internal_row_policy_authority().is_some());
        let receipt = permit.submit(request).map_err(map_admission)?;
        match receipt.completion().await {
            Ok(Ok(prefix)) => return Ok(prefix),
            Ok(Err(crate::AuthoritativeReadError::Cancelled)) => {
                return Err(ServiceFailure::Cancelled);
            }
            Ok(Err(crate::AuthoritativeReadError::DeadlineExceeded)) => {
                return Err(ServiceFailure::DeadlineExceeded);
            }
            Ok(Err(crate::AuthoritativeReadError::Unavailable)) | Err(PortDriverStopped) => {
                return Err(PublicError::storage_unavailable().into());
            }
            // As for the window: retired history is a correct-request outcome.
            Ok(Err(crate::AuthoritativeReadError::HistoryPruned)) => {
                return Err(PublicError::history_pruned().into());
            }
            Ok(Err(crate::AuthoritativeReadError::ContractMismatch {
                active_contract_version,
            })) => return Err(PublicError::contract_mismatch(active_contract_version).into()),
            Ok(Err(crate::AuthoritativeReadError::Integrity))
                if attempt < MAX_ACTIVATION_REBIND_RETRIES =>
            {
                refresh_consumer_catalog(service, context, prepared).await?;
                if prepared.catalog.pointer() != &prior_pointer {
                    continue;
                }
                return Err(service.internal_failure(
                    begun.initial_authorization().operation(),
                    InternalDefect::ProofMismatch,
                ));
            }
            Ok(Err(_)) => {
                return Err(service.internal_failure(
                    begun.initial_authorization().operation(),
                    InternalDefect::ProofMismatch,
                ));
            }
        }
    }
    Err(PublicError::storage_unavailable().into())
}

async fn validate_event_policy_anchors(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    prepared: &PreparedConsumer,
    events: &[(
        riffdb_types::EventTypeId,
        Option<&riffdb_catalog::StoredEventPolicyAnchorV1>,
    )],
) -> ServiceResult<Vec<EntityTypeId>> {
    #[expect(
        clippy::mutable_key_type,
        reason = "Schema identity ordering uses immutable lineage text, version and bundle hash; accounting is nonsemantic."
    )]
    let mut retained = BTreeMap::new();
    let mut entities = Vec::new();
    for &(event_type_id, anchor) in events {
        let Some(anchor) = anchor else {
            // Readable predecessor records have no compiler-owned anchor and
            // remain indistinguishable policy-hidden history.
            continue;
        };
        let binding = anchor.contract();
        if binding.lineage() != prepared.catalog.pointer().lineage()
            || anchor.event_type_id() != event_type_id
            || anchor.source().entity_type_id() != anchor.source().key().entity_type_id()
        {
            return Err(service.internal_failure(
                event_delivery_operation(prepared),
                InternalDefect::ProofMismatch,
            ));
        }
        if !retained.contains_key(binding) {
            let observed = wait_with_control(
                context.control(),
                service.providers.deadline_scheduler.as_ref(),
                service.providers.catalog.prepare_contract_version(
                    context.control(),
                    binding.lineage().clone(),
                    binding.contract_version(),
                ),
            )
            .await
            .map_err(controlled_failure)?
            .map_err(|error| {
                if error.kind() == riffdb_catalog::CatalogErrorKind::Storage {
                    ServiceFailure::from(PublicError::storage_unavailable())
                } else {
                    service.internal_failure(
                        event_delivery_operation(prepared),
                        InternalDefect::ProofMismatch,
                    )
                }
            })?
            .ok_or_else(|| {
                service.internal_failure(
                    event_delivery_operation(prepared),
                    InternalDefect::ProofMismatch,
                )
            })?;
            if observed.lineage() != binding.lineage()
                || observed.contract_version() != binding.contract_version()
                || observed.bundle_hash() != binding.bundle_hash()
            {
                return Err(service.internal_failure(
                    event_delivery_operation(prepared),
                    InternalDefect::ProofMismatch,
                ));
            }
            retained.insert(binding.clone(), observed);
        }
        let historical = retained.get(binding).ok_or_else(|| {
            service.internal_failure(
                event_delivery_operation(prepared),
                InternalDefect::ProofMismatch,
            )
        })?;
        let schema = historical.bundle().schema();
        let declared = schema
            .events()
            .iter()
            .find(|declared| declared.id() == event_type_id)
            .and_then(|declared| declared.policy_anchor())
            .ok_or_else(|| {
                service.internal_failure(
                    event_delivery_operation(prepared),
                    InternalDefect::ProofMismatch,
                )
            })?;
        let entity = schema
            .entity(anchor.source().entity_type_id())
            .ok_or_else(|| {
                service.internal_failure(
                    event_delivery_operation(prepared),
                    InternalDefect::ProofMismatch,
                )
            })?;
        let source_values = entity
            .primary_key()
            .decode_entity(anchor.source().key())
            .map_err(|_| {
                service.internal_failure(
                    event_delivery_operation(prepared),
                    InternalDefect::ProofMismatch,
                )
            })?;
        let declared_event = schema
            .events()
            .iter()
            .find(|candidate| candidate.id() == event_type_id)
            .ok_or_else(|| {
                service.internal_failure(
                    event_delivery_operation(prepared),
                    InternalDefect::ProofMismatch,
                )
            })?;
        let partition = declared_event.partition().ok_or_else(|| {
            service.internal_failure(
                event_delivery_operation(prepared),
                InternalDefect::ProofMismatch,
            )
        })?;
        let source_partition = source_values
            .get(..partition.fields().len())
            .and_then(|values| partition.key_schema().encode_partition(values).ok())
            .ok_or_else(|| {
                service.internal_failure(
                    event_delivery_operation(prepared),
                    InternalDefect::ProofMismatch,
                )
            })?;
        if declared.source_entity() != entity.id()
            || declared.read_policy() != anchor.read_policy().as_str()
            || source_partition != prepared.partition
            || !historical
                .bundle()
                .row_policies()
                .policies()
                .iter()
                .any(|policy| {
                    policy.entity() == entity.id() && policy.name() == anchor.read_policy().as_str()
                })
        {
            return Err(service.internal_failure(
                event_delivery_operation(prepared),
                InternalDefect::ProofMismatch,
            ));
        }
        entities.push(entity.id());
    }
    entities.sort_unstable();
    entities.dedup();
    Ok(entities)
}

fn event_delivery_operation(prepared: &PreparedConsumer) -> ServiceOperationV1 {
    match prepared.operation.plan() {
        riffdb_query_module::ReactiveOperationPlanV1::Subscription { .. } => {
            ServiceOperationV1::ConsumeContextualSubscription
        }
        riffdb_query_module::ReactiveOperationPlanV1::Stream { .. } => {
            ServiceOperationV1::ConsumeEventStream
        }
        riffdb_query_module::ReactiveOperationPlanV1::Watch { .. } => {
            ServiceOperationV1::ConsumeEventStream
        }
    }
}

async fn submit_consumer_mutation(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    prepared: &mut PreparedConsumer,
    request: EventConsumerPortRequest,
) -> ServiceResult<EventConsumerPortResponse> {
    let port = service.providers.event_consumers.as_ref().ok_or_else(|| {
        service.internal_failure(
            begun.initial_authorization().operation(),
            InternalDefect::ProofMismatch,
        )
    })?;
    let permit = wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        port.reserve_event_consumer(context.control()),
    )
    .await
    .map_err(controlled_failure)?
    .map_err(map_admission)?;
    refresh_consumer_catalog(service, context, prepared).await?;
    let authorization = begun.reauthorize(service, context).await?;
    ensure_consumer_authorization(
        service,
        &authorization,
        begun.initial_authorization().operation(),
        prepared,
    )?;
    if request.identity().principal != consumer_principal_scope(context, &authorization) {
        return Err(PublicError::authorization_denied().into());
    }
    let receipt = permit.submit(request).map_err(map_admission)?;
    match receipt.completion().await {
        Ok(Ok(response)) => Ok(response),
        Ok(Err(EventConsumerPortError::HiddenWorkCeiling)) => Err(
            PublicError::execution_resource_limit(ExecutionLimitResource::HiddenWorkCeiling).into(),
        ),
        Ok(Err(EventConsumerPortError::OutcomeUnknown)) => {
            Err(PublicError::outcome_unknown().into())
        }
        Ok(Err(EventConsumerPortError::StorageCapacity(reason))) => {
            Err(service.storage_capacity_refusal(reason).into())
        }
        Ok(Err(EventConsumerPortError::Unavailable)) | Err(PortDriverStopped) => {
            Err(PublicError::storage_unavailable().into())
        }
        Ok(Err(EventConsumerPortError::Integrity | EventConsumerPortError::RequestConflict)) => {
            Err(service.internal_failure(
                begun.initial_authorization().operation(),
                InternalDefect::ProofMismatch,
            ))
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn submit_protected_consumer_lease(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    prepared: &mut PreparedConsumer,
    entities: &[EntityTypeId],
    observed_at: Timestamp,
    expires_at: Timestamp,
    selected_events: Vec<(EventId, Option<EventId>)>,
    scan_after: Option<EventId>,
    progress: ProtectedEventDeliveryProgressV1,
    scanned_upper: Option<EventId>,
    remaining_hidden: u16,
    tokens: Vec<EventLeaseToken>,
    batch_limit: u8,
    in_flight_limit: u8,
    prepare_contextual: bool,
) -> ServiceResult<EventConsumerPortResponse> {
    let operation = begun.initial_authorization().operation();
    let port = service
        .providers
        .event_consumers
        .as_ref()
        .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
    let permit = wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        port.reserve_event_consumer(context.control()),
    )
    .await
    .map_err(controlled_failure)?
    .map_err(map_admission)?;
    refresh_consumer_catalog(service, context, prepared).await?;
    let authorization = begun.reauthorize(service, context).await?;
    ensure_consumer_authorization(service, &authorization, operation, prepared)?;
    let policy = resolve_authorized_event_row_policy_context(
        &authorization,
        prepared.pinned_bundle.bundle(),
        entities,
    )
    .map_err(|error| service.row_policy_resolution_failure(operation, error))?
    .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
    let receipt = permit
        .submit(EventConsumerPortRequest::ProtectedLease {
            identity: prepared.port_identity_for(context, &authorization),
            partition_hash: prepared.partition_hash,
            history_incarnation: service.identity.history_incarnation(),
            observed_at,
            expires_at,
            selected_events,
            scan_after,
            progress,
            scanned_upper,
            remaining_hidden,
            tokens,
            batch_limit,
            in_flight_limit,
            prepare_contextual,
            policy,
        })
        .map_err(map_admission)?;
    match receipt.completion().await {
        Ok(Ok(response)) => Ok(response),
        Ok(Err(EventConsumerPortError::HiddenWorkCeiling)) => Err(
            PublicError::execution_resource_limit(ExecutionLimitResource::HiddenWorkCeiling).into(),
        ),
        Ok(Err(EventConsumerPortError::OutcomeUnknown)) => {
            Err(PublicError::outcome_unknown().into())
        }
        Ok(Err(EventConsumerPortError::StorageCapacity(reason))) => {
            Err(service.storage_capacity_refusal(reason).into())
        }
        Ok(Err(EventConsumerPortError::Unavailable)) | Err(PortDriverStopped) => {
            Err(PublicError::storage_unavailable().into())
        }
        Ok(Err(EventConsumerPortError::Integrity | EventConsumerPortError::RequestConflict)) => {
            Err(service.internal_failure(operation, InternalDefect::ProofMismatch))
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn submit_protected_consumer_resolution(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    prepared: &mut PreparedConsumer,
    entities: &[EntityTypeId],
    event_id: EventId,
    token: EventLeaseToken,
    history_incarnation: u64,
    observed_at: Timestamp,
    selected_prefix: Vec<EventId>,
    rank_observations: EventRankHiddenObservations,
    eligible_at: Option<Timestamp>,
) -> ServiceResult<EventConsumerPortResponse> {
    let operation = begun.initial_authorization().operation();
    let port = service
        .providers
        .event_consumers
        .as_ref()
        .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
    let permit = wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        port.reserve_event_consumer(context.control()),
    )
    .await
    .map_err(controlled_failure)?
    .map_err(map_admission)?;
    refresh_consumer_catalog(service, context, prepared).await?;
    let authorization = begun.reauthorize(service, context).await?;
    ensure_consumer_authorization(service, &authorization, operation, prepared)?;
    let policy = resolve_authorized_event_row_policy_context(
        &authorization,
        prepared.pinned_bundle.bundle(),
        entities,
    )
    .map_err(|error| service.row_policy_resolution_failure(operation, error))?
    .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
    let request = match eligible_at {
        None => EventConsumerPortRequest::ProtectedAcknowledge {
            identity: prepared.port_identity_for(context, &authorization),
            event_id,
            token,
            history_incarnation,
            observed_at,
            selected_prefix,
            rank_observations,
            policy,
        },
        Some(eligible_at) => EventConsumerPortRequest::ProtectedNegativeAcknowledge {
            identity: prepared.port_identity_for(context, &authorization),
            event_id,
            token,
            observed_at,
            eligible_at,
            selected_prefix,
            rank_observations,
            policy,
        },
    };
    let receipt = permit.submit(request).map_err(map_admission)?;
    match receipt.completion().await {
        Ok(Ok(response)) => Ok(response),
        Ok(Err(EventConsumerPortError::HiddenWorkCeiling)) => Err(
            PublicError::execution_resource_limit(ExecutionLimitResource::HiddenWorkCeiling).into(),
        ),
        Ok(Err(EventConsumerPortError::OutcomeUnknown)) => {
            Err(PublicError::outcome_unknown().into())
        }
        Ok(Err(EventConsumerPortError::StorageCapacity(reason))) => {
            Err(service.storage_capacity_refusal(reason).into())
        }
        Ok(Err(EventConsumerPortError::Unavailable)) | Err(PortDriverStopped) => {
            Err(PublicError::storage_unavailable().into())
        }
        Ok(Err(EventConsumerPortError::Integrity | EventConsumerPortError::RequestConflict)) => {
            Err(service.internal_failure(operation, InternalDefect::ProofMismatch))
        }
    }
}

enum ConsumerDispatchResult {
    Stream(ConsumeEventStreamResult),
    Contextual(ConsumeContextualSubscriptionResult),
}

async fn consume_stream(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    request: ConsumeEventStreamRequest,
    operation: ServiceOperationV1,
) -> ServiceResult<ConsumeEventStreamResult> {
    match consume_dispatch(service, context, request, operation).await? {
        ConsumerDispatchResult::Stream(result) => Ok(result),
        ConsumerDispatchResult::Contextual(_) => Err(invalid_consumer_request()),
    }
}

async fn consume_dispatch(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    request: ConsumeEventStreamRequest,
    operation: ServiceOperationV1,
) -> ServiceResult<ConsumerDispatchResult> {
    const MAX_STATE_CHANGE_RETRIES: u8 = 8;
    const MAX_NOTIFICATIONS: u16 = 256;
    const DELIVERY_RECHECK_INTERVAL: Duration = Duration::from_millis(250);
    let requested_progress_cursor = request.progress_cursor;
    let mut prepared = prepare_consumer(&service, &context, request.selection, operation).await?;
    let (batch_limit, in_flight_limit, lease) = match prepared.operation.plan() {
        riffdb_query_module::ReactiveOperationPlanV1::Subscription { limits, .. } => (
            // A contextual request carries one work item on every transport.
            request.batch_limit.min(limits.batch()),
            limits.in_flight(),
            Duration::from_secs(u64::from(limits.lease_seconds())),
        ),
        riffdb_query_module::ReactiveOperationPlanV1::Stream { .. } => {
            (request.batch_limit, request.in_flight_limit, request.lease)
        }
        riffdb_query_module::ReactiveOperationPlanV1::Watch { .. } => {
            return Err(invalid_consumer_request());
        }
    };
    let begun = begin_consumer(
        &service,
        &context,
        &prepared,
        policy_request(&prepared, operation, batch_limit)?,
    )
    .await?;
    let protected_delivery = begun
        .initial_authorization()
        .internal_row_policy_authority()
        .is_some();
    let initial_status = match inspect_consumer(&service, &context, &begun, &mut prepared).await {
        Ok(status) => status,
        Err(failure) => return Err(finish_failure(&service, &context, &begun, failure).await),
    };
    let mut resume_progress = ProtectedEventDeliveryProgressV1::default();
    let protected_cursor_lookup = if protected_delivery {
        let lookup = prepared
            .progress_cursor_lookup(&service, &context, begun.initial_authorization())
            .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
        if let Some(cursor) = requested_progress_cursor {
            let resolved = match service.cursors.resolve_event_consumer_progress(
                cursor.token(),
                context.principal().principal_id(),
                &lookup,
            ) {
                Ok(state) => state,
                Err(CursorAccessError::InvalidCursor) => {
                    return Err(finish_failure(
                        &service,
                        &context,
                        &begun,
                        invalid_consumer_cursor(),
                    )
                    .await);
                }
                Err(CursorAccessError::Unavailable) => {
                    return Err(finish_failure(
                        &service,
                        &context,
                        &begun,
                        PublicError::storage_unavailable().into(),
                    )
                    .await);
                }
            };
            let current = initial_status.as_ref();
            if current.is_none_or(|status| {
                let checkpoint = prepared.checkpoint_after(Some(status));
                if resolved.scan().is_resuming() {
                    checkpoint < resolved.checkpoint()
                } else {
                    resolved.revision() != status.revision() || resolved.checkpoint() != checkpoint
                }
            }) {
                return Err(
                    finish_failure(&service, &context, &begun, invalid_consumer_cursor()).await,
                );
            }
            resume_progress = resolved.scan();
        }
        Some(lookup)
    } else {
        if requested_progress_cursor.is_some() {
            return Err(
                finish_failure(&service, &context, &begun, invalid_consumer_cursor()).await,
            );
        }
        None
    };
    let _subscriber_lease = if request.maximum_wait.is_zero() {
        None
    } else {
        match service.reserve_commit_subscriber() {
            Ok(lease) => Some(lease),
            Err(_) => {
                return Err(finish_failure(
                    &service,
                    &context,
                    &begun,
                    PublicError::storage_unavailable().into(),
                )
                .await);
            }
        }
    };
    let mut notification_source = if request.maximum_wait.is_zero() {
        None
    } else {
        let after = prepared
            .checkpoint_after(initial_status.as_ref())
            .map(EventId::commit_sequence);
        match establish_consumer_notification_source(
            &service,
            &context,
            &begun,
            &mut prepared,
            after,
            operation,
        )
        .await
        {
            Ok(source) => Some(source),
            Err(failure) => {
                return Err(finish_failure(&service, &context, &begun, failure).await);
            }
        }
    };
    let wait_deadline = if request.maximum_wait.is_zero() {
        None
    } else {
        Some(
            Instant::now()
                .checked_add(request.maximum_wait)
                .ok_or_else(|| {
                    service.internal_failure(operation, InternalDefect::ProofMismatch)
                })?,
        )
    };
    let mut state_changes = 0_u8;
    let mut notifications = 0_u16;
    let mut examined_hidden = 0_u16;
    loop {
        let status = match inspect_consumer(&service, &context, &begun, &mut prepared).await {
            Ok(status) => status,
            Err(failure) => {
                return Err(finish_failure(&service, &context, &begun, failure).await);
            }
        };
        let remaining_hidden = MAX_PROTECTED_CONSUMER_CANDIDATES.saturating_sub(examined_hidden);
        if protected_delivery && remaining_hidden == 0 {
            let status = status.ok_or_else(|| {
                service.internal_failure(operation, InternalDefect::ProofMismatch)
            })?;
            return finalize_consumer_delivery(
                &service,
                &context,
                &begun,
                &mut prepared,
                Vec::new(),
                Vec::new(),
                status,
                EventConsumerPullDisposition::BoundedProgress,
                protected_cursor_lookup.as_ref(),
                resume_progress,
                operation,
            )
            .await;
        }
        let window_limit = if protected_delivery {
            remaining_hidden + MAX_CONSUMER_EVENT_WINDOW_ITEMS
        } else {
            MAX_CONSUMER_EVENT_WINDOW_ITEMS
        };
        let checkpoint_before = prepared.checkpoint_after(status.as_ref());
        let scan_after =
            checkpoint_before.max(resume_progress.delivery.map(|prefix| prefix.after()));
        let progress = ProtectedEventDeliveryProgressV1 {
            delivery: resume_progress
                .delivery
                .filter(|prefix| Some(prefix.after()) == scan_after),
            cause: resume_progress.cause,
        };
        let window = match read_window(
            &service,
            &context,
            &begun,
            &mut prepared,
            scan_after,
            window_limit,
        )
        .await
        {
            Ok(window) => window,
            Err(failure) => {
                return Err(finish_failure(&service, &context, &begun, failure).await);
            }
        };
        let window_had_events = !window.events().is_empty();
        let observed_at = service
            .providers
            .consumer_clock
            .as_ref()
            .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?
            .now()
            .map_err(|_| PublicError::storage_unavailable())?;
        let expires_at = add_duration(observed_at, lease)
            .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
        let token_source = service
            .providers
            .event_lease_tokens
            .as_ref()
            .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
        let tokens = (0..batch_limit)
            .map(|_| token_source.generate())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| PublicError::storage_unavailable())?;
        let event_ids = window
            .events()
            .iter()
            .map(SymbolicEventEnvelope::event_id)
            .collect::<Vec<_>>();
        let response = if protected_delivery {
            let anchors = window
                .events()
                .iter()
                .map(|event| (event.event_type_id(), event.policy_anchor()))
                .collect::<Vec<_>>();
            let entities = match validate_event_policy_anchors(
                &service, &context, &prepared, &anchors,
            )
            .await
            {
                Ok(entities) => entities,
                Err(failure) => {
                    return Err(finish_failure(&service, &context, &begun, failure).await);
                }
            };
            let scanned_upper = event_ids
                .is_empty()
                .then(|| window.observed_upper())
                .flatten();
            submit_protected_consumer_lease(
                &service,
                &context,
                &begun,
                &mut prepared,
                &entities,
                observed_at,
                expires_at,
                window
                    .events()
                    .iter()
                    .map(|event| (event.event_id(), event.causing_event_id()))
                    .collect(),
                scan_after,
                progress,
                scanned_upper,
                remaining_hidden,
                tokens,
                batch_limit,
                in_flight_limit,
                operation == ServiceOperationV1::ConsumeContextualSubscription,
            )
            .await
        } else {
            let identity = prepared.port_identity_for(&context, begun.initial_authorization());
            let partition_hash = prepared.partition_hash;
            submit_consumer_mutation(
                &service,
                &context,
                &begun,
                &mut prepared,
                EventConsumerPortRequest::Lease {
                    identity,
                    partition_hash,
                    history_incarnation: service.identity.history_incarnation(),
                    observed_at,
                    expires_at,
                    scanned_upper: event_ids
                        .is_empty()
                        .then(|| window.observed_upper())
                        .flatten(),
                    selected_events: event_ids,
                    tokens,
                    batch_limit,
                    in_flight_limit,
                    prepare_contextual: operation
                        == ServiceOperationV1::ConsumeContextualSubscription,
                },
            )
            .await
        };
        let response = match response {
            Ok(response) => response,
            Err(failure) => {
                return Err(finish_failure(&service, &context, &begun, failure).await);
            }
        };
        let EventConsumerPortResponse::Leased {
            result,
            leases,
            hidden_candidates,
            progress,
            status,
            preparation,
        } = response
        else {
            let failure = service.internal_failure(operation, InternalDefect::ProofMismatch);
            return Err(finish_failure(&service, &context, &begun, failure).await);
        };
        if result == EventConsumerMutationResult::StateChanged {
            state_changes = state_changes.saturating_add(1);
            if state_changes <= MAX_STATE_CHANGE_RETRIES {
                continue;
            }
            return Err(finish_failure(
                &service,
                &context,
                &begun,
                PublicError::storage_unavailable().into(),
            )
            .await);
        }
        if result != EventConsumerMutationResult::Applied
            || hidden_candidates > remaining_hidden
            || (!protected_delivery && hidden_candidates != 0)
        {
            let failure = service.internal_failure(operation, InternalDefect::ProofMismatch);
            return Err(finish_failure(&service, &context, &begun, failure).await);
        }
        examined_hidden += hidden_candidates;
        let status = status
            .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
        let mut events = window.into_events();
        let mut consumed = Vec::with_capacity(leases.len());
        for lease in leases {
            let index = events
                .iter()
                .position(|event| event.event_id() == lease.event_id)
                .ok_or_else(|| {
                    service.internal_failure(operation, InternalDefect::ProofMismatch)
                })?;
            let event = events.remove(index);
            let delivery = ConsumedEvent::new(
                crate::SymbolicEvent::from_catalog(&event),
                lease.attempt,
                lease.token,
                lease.expires_at,
            );
            consumed.push(if protected_delivery {
                delivery.with_released_positions(lease.released_id, lease.causing_event_id)
            } else {
                delivery
            });
        }
        let (status, hydrated) = match preparation {
            Some(preparation) if operation == ServiceOperationV1::ConsumeContextualSubscription => {
                match hydrate_and_commit_contextual_lease(
                    &service,
                    &context,
                    &begun,
                    &mut prepared,
                    preparation,
                    std::mem::take(&mut consumed),
                    protected_delivery,
                )
                .await
                {
                    Ok(result) => result,
                    Err(failure) => {
                        return Err(finish_failure(&service, &context, &begun, failure).await);
                    }
                }
            }
            None if consumed.is_empty()
                || operation != ServiceOperationV1::ConsumeContextualSubscription =>
            {
                (status, Vec::new())
            }
            _ => {
                let failure = service.internal_failure(operation, InternalDefect::ProofMismatch);
                return Err(finish_failure(&service, &context, &begun, failure).await);
            }
        };
        if !consumed.is_empty()
            || !hydrated.is_empty()
            || (protected_delivery && examined_hidden == MAX_PROTECTED_CONSUMER_CANDIDATES)
        {
            let bounded = examined_hidden == MAX_PROTECTED_CONSUMER_CANDIDATES;
            let disposition = if bounded {
                EventConsumerPullDisposition::BoundedProgress
            } else {
                EventConsumerPullDisposition::Ready
            };
            return finalize_consumer_delivery(
                &service,
                &context,
                &begun,
                &mut prepared,
                consumed,
                hydrated,
                status,
                disposition,
                protected_cursor_lookup.as_ref(),
                if bounded { progress } else { resume_progress },
                operation,
            )
            .await;
        }
        let awaiting_delivery = window_had_events
            && (status.live_leases() > 0 || status.retries() > 0)
            && prepared.checkpoint_after(Some(&status)) == checkpoint_before;
        if protected_delivery && window_had_events && !awaiting_delivery {
            if progress
                .delivery
                .is_some_and(|prefix| Some(prefix.after()) > scan_after)
            {
                resume_progress = progress;
            }
            continue;
        }
        if notification_source.is_none() {
            return finalize_consumer_delivery(
                &service,
                &context,
                &begun,
                &mut prepared,
                Vec::new(),
                Vec::new(),
                status,
                EventConsumerPullDisposition::Ready,
                protected_cursor_lookup.as_ref(),
                resume_progress,
                operation,
            )
            .await;
        }
        let source = notification_source
            .as_mut()
            .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
        let deadline = wait_deadline
            .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
        let wait_until = if awaiting_delivery {
            deadline.min(Instant::now() + DELIVERY_RECHECK_INTERVAL)
        } else {
            deadline
        };
        match wait_for_tail_notification(
            context.control(),
            service.providers.deadline_scheduler.as_ref(),
            wait_until,
            source.next(),
        )
        .await
        {
            Ok(Ok(AuthoritativeCommitNotification::Advanced(_))) => {
                if let Err(failure) =
                    refresh_consumer_catalog(&service, &context, &mut prepared).await
                {
                    return Err(finish_failure(&service, &context, &begun, failure).await);
                }
                notifications = notifications.saturating_add(1);
                if notifications >= MAX_NOTIFICATIONS {
                    let authorization = begun.reauthorize(&service, &context).await?;
                    ensure_consumer_authorization(&service, &authorization, operation, &prepared)?;
                    return finalize_consumer_delivery(
                        &service,
                        &context,
                        &begun,
                        &mut prepared,
                        Vec::new(),
                        Vec::new(),
                        status,
                        EventConsumerPullDisposition::Ready,
                        protected_cursor_lookup.as_ref(),
                        resume_progress,
                        operation,
                    )
                    .await;
                }
            }
            Ok(Ok(AuthoritativeCommitNotification::CutoverDrain)) => {
                if let Err(failure) =
                    refresh_consumer_catalog(&service, &context, &mut prepared).await
                {
                    return Err(finish_failure(&service, &context, &begun, failure).await);
                }
                let authorization = begun.reauthorize(&service, &context).await?;
                ensure_consumer_authorization(&service, &authorization, operation, &prepared)?;
                let mut out = finalize_consumer_delivery(
                    &service,
                    &context,
                    &begun,
                    &mut prepared,
                    Vec::new(),
                    Vec::new(),
                    status,
                    EventConsumerPullDisposition::WaitTimedOut,
                    protected_cursor_lookup.as_ref(),
                    resume_progress,
                    operation,
                )
                .await?;
                if let ConsumerDispatchResult::Stream(ref mut stream_res) = out {
                    *stream_res = stream_res.clone().with_cutover_rebind(true);
                }
                return Ok(out);
            }
            Err(TailWaitError::MaximumWait) if wait_until < deadline => {
                if let Err(failure) =
                    refresh_consumer_catalog(&service, &context, &mut prepared).await
                {
                    return Err(finish_failure(&service, &context, &begun, failure).await);
                }
                continue;
            }
            Err(TailWaitError::MaximumWait) => {
                if let Err(failure) =
                    refresh_consumer_catalog(&service, &context, &mut prepared).await
                {
                    return Err(finish_failure(&service, &context, &begun, failure).await);
                }
                let authorization = begun.reauthorize(&service, &context).await?;
                ensure_consumer_authorization(&service, &authorization, operation, &prepared)?;
                return finalize_consumer_delivery(
                    &service,
                    &context,
                    &begun,
                    &mut prepared,
                    Vec::new(),
                    Vec::new(),
                    status,
                    EventConsumerPullDisposition::WaitTimedOut,
                    protected_cursor_lookup.as_ref(),
                    resume_progress,
                    operation,
                )
                .await;
            }
            Err(TailWaitError::Cancelled) => {
                return Err(finish_controlled(
                    &service,
                    &context,
                    &begun,
                    ControlledWaitError::Cancelled,
                )
                .await);
            }
            Err(TailWaitError::RequestDeadline) => {
                return Err(finish_controlled(
                    &service,
                    &context,
                    &begun,
                    ControlledWaitError::DeadlineExceeded,
                )
                .await);
            }
            Ok(Ok(
                AuthoritativeCommitNotification::Gap { .. }
                | AuthoritativeCommitNotification::Lagged { .. }
                | AuthoritativeCommitNotification::Closed,
            ))
            | Ok(Err(_)) => {
                return Err(finish_failure(
                    &service,
                    &context,
                    &begun,
                    PublicError::storage_unavailable().into(),
                )
                .await);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn finalize_consumer_delivery(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    prepared: &mut PreparedConsumer,
    consumed: Vec<ConsumedEvent>,
    hydrated: Vec<ContextualWorkItem>,
    status: EventConsumerStatus,
    disposition: EventConsumerPullDisposition,
    protected_cursor_lookup: Option<&EventConsumerProgressCursorLookup>,
    progress: ProtectedEventDeliveryProgressV1,
    operation: ServiceOperationV1,
) -> ServiceResult<ConsumerDispatchResult> {
    if let Err(failure) = refresh_consumer_catalog(service, context, prepared).await {
        return Err(finish_failure(service, context, begun, failure).await);
    }
    let (public_status, cursor_guard) = match protected_cursor_lookup {
        Some(lookup) => {
            let authorization = begun.reauthorize(service, context).await?;
            ensure_consumer_authorization(service, &authorization, operation, prepared)?;
            if prepared
                .progress_cursor_lookup(service, context, &authorization)
                .as_ref()
                != Some(lookup)
            {
                return Err(finish_failure(
                    service,
                    context,
                    begun,
                    PublicError::authorization_denied().into(),
                )
                .await);
            }
            let guard = service
                .cursors
                .register_event_consumer_progress_unpublished(
                    context.principal().principal_id(),
                    lookup.clone(),
                    EventConsumerProgressCursorState::new(
                        status.revision(),
                        prepared.checkpoint_after(Some(&status)),
                    )
                    .with_scan(progress),
                )
                .map_err(|_| PublicError::storage_unavailable())?;
            let public = EventConsumerPublicStatus::Protected(ProtectedEventConsumerStatus::new(
                status.history_incarnation(),
                EventConsumerProgressCursor(guard.token()),
            ));
            (public, Some(guard))
        }
        None => (EventConsumerPublicStatus::Exact(status), None),
    };
    if operation == ServiceOperationV1::ConsumeContextualSubscription {
        let authorization = begun.reauthorize(service, context).await?;
        ensure_consumer_authorization(service, &authorization, operation, prepared)?;
        finish_success(service, context, begun).await?;
        if let Some(guard) = cursor_guard {
            guard.publish();
        }
        Ok(ConsumerDispatchResult::Contextual(
            ConsumeContextualSubscriptionResult::new(
                hydrated,
                public_status,
                disposition,
                prepared.pinned_bundle.enum_variant_names().clone(),
            ),
        ))
    } else {
        if let Err(failure) = refresh_consumer_catalog(service, context, prepared).await {
            return Err(finish_failure(service, context, begun, failure).await);
        }
        finish_success(service, context, begun).await?;
        if let Some(guard) = cursor_guard {
            guard.publish();
        }
        Ok(ConsumerDispatchResult::Stream(
            ConsumeEventStreamResult::new(consumed, public_status, disposition),
        ))
    }
}

async fn hydrate_and_commit_contextual_lease(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    prepared: &mut PreparedConsumer,
    preparation: Box<dyn std::any::Any + Send>,
    deliveries: Vec<ConsumedEvent>,
    protected: bool,
) -> ServiceResult<(EventConsumerStatus, Vec<ContextualWorkItem>)> {
    let operation = ServiceOperationV1::ConsumeContextualSubscription;
    let invalid = || service.internal_failure(operation, InternalDefect::ProofMismatch);
    let [delivery] = deliveries.as_slice() else {
        return Err(invalid());
    };
    let hydrated_event_id = delivery.stored_id;
    let hydrated_token = delivery.token();
    refresh_consumer_catalog(service, context, prepared).await?;
    let authorization = begun.reauthorize(service, context).await?;
    ensure_consumer_authorization(service, &authorization, operation, prepared)?;
    let (items, read_scopes) = hydrate_contextual_delivery(
        service,
        context,
        prepared,
        &authorization,
        deliveries,
        protected,
    )
    .await?;
    let [item] = items.as_slice() else {
        return Err(invalid());
    };

    #[cfg(feature = "test-fixtures")]
    if let Some(probe) = BEFORE_HYDRATED_LEASE_COMMIT.get() {
        probe();
    }
    let identity = prepared.port_identity_for(context, &authorization);
    let proof = HydratedConsumerPortLease {
        prepared: preparation,
        context_head: item.context_head(),
        catalog_hash: prepared.catalog.pointer().bundle_hash(),
        serving_version: prepared.pinned_bundle.bundle().contract_version(),
        capability_id: context.principal().capability_id(),
        capability_revision: context.principal().capability_revision(),
        hydrated_event_id,
        hydrated_token,
        read_scopes,
    };
    let result = submit_consumer_mutation(
        service,
        context,
        begun,
        prepared,
        EventConsumerPortRequest::CommitHydratedLease {
            identity,
            proof: Box::new(proof),
        },
    )
    .await?;
    match result {
        EventConsumerPortResponse::HydratedLeaseCommitted {
            result: EventConsumerMutationResult::Applied,
            status: Some(status),
        } => Ok((status, items)),
        EventConsumerPortResponse::HydratedLeaseCommitted {
            result: EventConsumerMutationResult::StateChanged,
            ..
        } => {
            // No lease or cursor was committed. Do not restart a hydration in
            // this request and silently replenish its hidden-work allowance.
            Err(PublicError::storage_unavailable().into())
        }
        _ => Err(invalid()),
    }
}

/// Adds the entity scopes one hydration program reads.
///
/// A step is narrowed to its partition only when its partition predicate binds
/// the program's partition parameter to the entity's leading primary-key
/// field; the key then begins with that encoded value. Every other step is
/// read as its whole entity type, which can only over-refuse.
fn hydration_read_scopes(
    schema: &riffdb_contract_ir::SchemaIr,
    program: &riffdb_query_ir::QueryAccessProgramV1,
    parameters: &QueryParameters,
    scopes: &mut Vec<(riffdb_types::EntityTypeId, Option<Vec<u8>>)>,
) {
    let partition = program.partition_parameter();
    for step in program.steps() {
        let entity = step.internal_entity_id();
        let prefix = step
            .predicates()
            .iter()
            .find(|predicate| {
                predicate.operator() == riffdb_query_ir::QueryPredicateOperator::Equal
                    && matches!(
                        predicate.value(),
                        riffdb_query_ir::QueryPredicateValue::Parameter(name) if name == partition
                    )
            })
            .and_then(|predicate| {
                let field = program
                    .internal_entity_access(step.entity())?
                    .internal_field_id(predicate.field())?;
                let leading = schema.entity(entity)?.primary_key_fields().first().copied();
                (leading == Some(field)).then_some(())?;
                let value = riffdb_query_executor::coerce_point_key_component_value(
                    step.internal_entity_key_schema(),
                    0,
                    parameters.get(partition)?.clone(),
                )?;
                step.internal_entity_key_schema()
                    .encode_entity_prefix(std::slice::from_ref(&value))
                    .ok()
            });
        scopes.push((entity, prefix));
    }
}

async fn hydrate_contextual_delivery(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    prepared: &mut PreparedConsumer,
    authorization: &AuthorizedOperation,
    consumed: Vec<ConsumedEvent>,
    protected: bool,
) -> ServiceResult<(
    Vec<ContextualWorkItem>,
    Vec<(riffdb_types::EntityTypeId, Option<Vec<u8>>)>,
)> {
    let compiled_operation = prepared.operation.clone();
    let riffdb_query_module::ReactiveOperationPlanV1::Subscription {
        hydrations,
        reactions,
        ..
    } = compiled_operation.plan()
    else {
        return Err(service.internal_failure(
            ServiceOperationV1::ConsumeContextualSubscription,
            InternalDefect::ProofMismatch,
        ));
    };
    let query_modules = service.providers.query_modules.as_ref().ok_or_else(|| {
        service.internal_failure(
            ServiceOperationV1::ConsumeContextualSubscription,
            InternalDefect::ProofMismatch,
        )
    })?;
    let mut compiled_hydrations = Vec::with_capacity(hydrations.len());
    for hydration in hydrations {
        let module = wait_with_control(
            context.control(),
            service.providers.deadline_scheduler.as_ref(),
            query_modules.prepare_query_module(
                context.control(),
                prepared.pinned_bundle.clone(),
                hydration.module_hash(),
            ),
        )
        .await
        .map_err(controlled_failure)?
        .map_err(|error| match error {
            crate::QueryModuleReadError::Unavailable => PublicError::storage_unavailable().into(),
            crate::QueryModuleReadError::Integrity => service.internal_failure(
                ServiceOperationV1::ConsumeContextualSubscription,
                InternalDefect::ProofMismatch,
            ),
        })?
        .ok_or_else(|| {
            service.internal_failure(
                ServiceOperationV1::ConsumeContextualSubscription,
                InternalDefect::ProofMismatch,
            )
        })?;
        let query = module
            .module()
            .query(hydration.query_name())
            .filter(|query| query.plan().identity() == hydration.plan_hash())
            .ok_or_else(|| {
                service.internal_failure(
                    ServiceOperationV1::ConsumeContextualSubscription,
                    InternalDefect::ProofMismatch,
                )
            })?;
        let raw_program = query.shared_ordinary_program().ok_or_else(|| {
            service.internal_failure(
                ServiceOperationV1::ConsumeContextualSubscription,
                InternalDefect::ProofMismatch,
            )
        })?;
        let program = riffdb_types::OwnedCapacitySharedV1::new(
            prepared
                .catalog
                .bind_query_program(&raw_program)
                .map_err(|_| {
                    service.internal_failure(
                        ServiceOperationV1::ConsumeContextualSubscription,
                        InternalDefect::ProofMismatch,
                    )
                })?,
        );
        compiled_hydrations.push((hydration, program));
    }
    let mut hydration_entities = compiled_hydrations
        .iter()
        .flat_map(|(_, program)| program.steps())
        .map(riffdb_query_ir::QueryAccessStep::internal_entity_id)
        .collect::<Vec<_>>();
    hydration_entities.sort_unstable();
    hydration_entities.dedup();
    let row_policy = resolve_authorized_contextual_row_policy_context(
        authorization,
        prepared.pinned_bundle.bundle(),
        &hydration_entities,
    )
    .map_err(|error| {
        service
            .row_policy_resolution_failure(ServiceOperationV1::ConsumeContextualSubscription, error)
    })?;
    let executor = service.providers.query_executor.as_ref().ok_or_else(|| {
        service.internal_failure(
            ServiceOperationV1::ConsumeContextualSubscription,
            InternalDefect::ProofMismatch,
        )
    })?;
    let selection_parameters = prepared
        .selection
        .parameters()
        .iter()
        .map(|(name, value)| (name.to_owned(), value.clone()))
        .collect::<BTreeMap<_, _>>();
    // A policy's relationship evidence can change membership through another
    // entity type in any partition, so those types are read whole.
    let mut read_scopes = row_policy
        .iter()
        .flat_map(|policy| {
            hydration_entities
                .iter()
                .flat_map(|entity| policy.internal_relationship_entities(*entity))
        })
        .map(|entity| (entity, None))
        .collect::<Vec<_>>();
    let mut items = Vec::with_capacity(consumed.len());
    for delivery in consumed {
        let event_fields = delivery
            .event()
            .fields()
            .iter()
            .map(|field| (field.name().to_owned(), field.value().clone()))
            .collect::<BTreeMap<_, _>>();
        let parameters = compiled_hydrations
            .iter()
            .map(|(hydration, _)| {
                riffdb_query_module::bind_reactive_arguments(
                    hydration.arguments(),
                    &selection_parameters,
                    &event_fields,
                )
                .ok()
                .and_then(QueryParameters::checked)
                .ok_or_else(|| {
                    service.internal_failure(
                        ServiceOperationV1::ConsumeContextualSubscription,
                        InternalDefect::ProofMismatch,
                    )
                })
            })
            .collect::<ServiceResult<Vec<_>>>()?;
        #[cfg(feature = "test-fixtures")]
        if let Some(probe) = BEFORE_CONTEXTUAL_HYDRATION_EXECUTION.get() {
            probe();
        }
        let prior_pointer = prepared.catalog.pointer().clone();
        let requests = compiled_hydrations
            .iter()
            .zip(&parameters)
            .map(|((_, program), parameters)| {
                QueryExecutionRequest::new(program.as_ref(), parameters)
            })
            .collect::<Vec<_>>();
        let executed = match row_policy.as_ref() {
            Some(policy) => executor.execute_policy_query_group(&requests, policy),
            None => executor.execute_query_group(&requests),
        };
        let snapshots = match executed {
            Ok(snapshots) => snapshots,
            Err(riffdb_query_executor::QueryExecutionError::HiddenWorkCeiling) => {
                return Err(PublicError::execution_resource_limit(
                    ExecutionLimitResource::HiddenWorkCeiling,
                )
                .into());
            }
            Err(riffdb_query_executor::QueryExecutionError::BackendIntegrity) => {
                refresh_consumer_catalog(service, context, prepared).await?;
                if prepared.catalog.pointer() != &prior_pointer {
                    // No lease or cursor has been committed. Restarting here
                    // would replenish this request's hidden-work allowance;
                    // the next pull hydrates under the new catalog.
                    return Err(PublicError::storage_unavailable().into());
                }
                return Err(service.internal_failure(
                    ServiceOperationV1::ConsumeContextualSubscription,
                    InternalDefect::ProofMismatch,
                ));
            }
            Err(_) => {
                return Err(service.internal_failure(
                    ServiceOperationV1::ConsumeContextualSubscription,
                    InternalDefect::ProofMismatch,
                ));
            }
        };
        for ((_, program), parameters) in compiled_hydrations.iter().zip(&parameters) {
            hydration_read_scopes(
                prepared.pinned_bundle.bundle().schema(),
                program.as_ref(),
                parameters,
                &mut read_scopes,
            );
        }
        let context_head =
            validate_contextual_snapshot_head(&snapshots, delivery.event().event_id()).ok_or_else(
                || {
                    service.internal_failure(
                        ServiceOperationV1::ConsumeContextualSubscription,
                        InternalDefect::ProofMismatch,
                    )
                },
            )?;
        let pinned_enum_names = prepared.pinned_bundle.enum_variant_names();
        let active_enum_names = prepared.catalog.bundle().enum_variant_names();
        let needs_enum_check = !std::ptr::eq(&**pinned_enum_names, &**active_enum_names)
            && pinned_enum_names.len() < active_enum_names.len();
        let hydrated = compiled_hydrations
            .iter()
            .zip(snapshots)
            .map(|((dependency, _), snapshot)| {
                let outcome = snapshot.outcome().to_owned();
                let fields = snapshot.into_fields();
                if needs_enum_check
                    && !fields.values().all(|val| {
                        let check_row = |row: &riffdb_query_executor::QueryRow| {
                            row.fields().all(|(_, v)| {
                                crate::enum_coexistence::canonical_value_enums_representable(
                                    v,
                                    pinned_enum_names,
                                )
                            })
                        };
                        match val {
                            riffdb_query_executor::QueryResultValue::One(row) => check_row(row),
                            riffdb_query_executor::QueryResultValue::Maybe(row) => {
                                row.as_ref().is_none_or(check_row)
                            }
                            riffdb_query_executor::QueryResultValue::Many(rows) => {
                                rows.iter().all(check_row)
                            }
                            riffdb_query_executor::QueryResultValue::AggregateOne(_)
                            | riffdb_query_executor::QueryResultValue::AggregateMany(_) => true,
                        }
                    })
                {
                    return Err(PublicError::contract_mismatch(
                        prepared.catalog.pointer().contract_version(),
                    )
                    .into());
                }
                Ok(ContextualHydration::new(
                    dependency.name().to_owned(),
                    outcome,
                    fields,
                ))
            })
            .collect::<ServiceResult<Vec<_>>>()?;
        let available_reactions = filter_contextual_reactions(
            service, context, prepared, &delivery, reactions, protected,
        )?;
        items.push(ContextualWorkItem::new(
            delivery,
            context_head,
            hydrated,
            available_reactions,
        ));
    }
    Ok((items, read_scopes))
}

fn validate_contextual_snapshot_head(
    snapshots: &[QueryOwnedSnapshot],
    event_id: EventId,
) -> Option<CommitSequence> {
    let first = snapshots.first()?.application_head();
    (snapshots
        .iter()
        .all(|snapshot| snapshot.application_head() == first)
        && first >= event_id.commit_sequence().get())
    .then(|| CommitSequence::new(first))
    .flatten()
}

fn filter_contextual_reactions(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    prepared: &PreparedConsumer,
    delivery: &ConsumedEvent,
    reactions: &[riffdb_query_ir::ReactiveCommandDependencyV1],
    protected: bool,
) -> ServiceResult<Vec<AvailableContextualReaction>> {
    let codec = service
        .providers
        .contextual_causation
        .as_ref()
        .ok_or_else(|| {
            service.internal_failure(
                ServiceOperationV1::ConsumeContextualSubscription,
                InternalDefect::ProofMismatch,
            )
        })?;
    let mut available = Vec::with_capacity(reactions.len());
    for reaction in reactions {
        let command = prepared
            .pinned_bundle
            .bundle()
            .command(reaction.internal_command_id())
            .ok_or_else(|| {
                service.internal_failure(
                    ServiceOperationV1::ConsumeContextualSubscription,
                    InternalDefect::ProofMismatch,
                )
            })?;
        let class = match command.execution_class() {
            ExecutionClass::ReadOnly => CommandExecutionClass::ReadOnly,
            ExecutionClass::IdempotentMutation => CommandExecutionClass::Mutation,
        };
        let request = OperationRequest::execute_command(
            prepared.pinned_bundle.lineage().clone(),
            prepared.pinned_bundle.contract_version(),
            reaction.internal_command_id(),
            class,
            prepared.partition.clone(),
        );
        match service
            .providers
            .policy
            .authorize(context.principal(), request)
        {
            Ok(Decision::Deny(_)) => continue,
            Ok(Decision::Allow(authorization))
                if authorization.database_id() == service.identity.database_id()
                    && authorization.environment() == service.identity.environment()
                    && authorization.operation() == ServiceOperationV1::ExecuteCommand => {}
            Ok(Decision::Allow(_) | Decision::PrepareCapabilityMutation(_)) => {
                return Err(service.internal_failure(
                    ServiceOperationV1::ConsumeContextualSubscription,
                    InternalDefect::ProofMismatch,
                ));
            }
            Err(_) => return Err(PublicError::storage_unavailable().into()),
        }
        let claims = ContextualCausationClaimsV2::new(
            service.identity.database_id(),
            service.identity.history_incarnation(),
            prepared.selection.module_hash(),
            prepared.operation.identity(),
            prepared.selection.operation_name().clone(),
            prepared.parameter_hash,
            prepared.selection.consumer_name().clone(),
            delivery.stored_id,
            delivery.attempt(),
            delivery.token(),
            context.principal().principal_id().clone(),
            context.principal().capability_id(),
            context.principal().capability_revision(),
            reaction.internal_command_id(),
            delivery.expires_at(),
            delivery.event().root_request_id(),
        )
        .and_then(|claims| {
            if protected {
                claims.with_released_event_id(delivery.event().event_id())
            } else {
                Ok(claims)
            }
        })
        .map_err(|_| {
            service.internal_failure(
                ServiceOperationV1::ConsumeContextualSubscription,
                InternalDefect::ProofMismatch,
            )
        })?;
        let token = codec.seal(&claims).map_err(|_| {
            service.internal_failure(
                ServiceOperationV1::ConsumeContextualSubscription,
                InternalDefect::ProofMismatch,
            )
        })?;
        available.push(AvailableContextualReaction::new(
            reaction.reaction_name().to_owned(),
            reaction.command_name().to_owned(),
            reaction.internal_command_id(),
            token,
        ));
    }
    Ok(available)
}

async fn establish_consumer_notification_source(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    prepared: &mut PreparedConsumer,
    after: Option<riffdb_types::CommitSequence>,
    operation: ServiceOperationV1,
) -> ServiceResult<Box<dyn CommitNotificationSource>> {
    let permit = wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        service
            .providers
            .authoritative
            .reserve_subscribe_to_commits(context.control()),
    )
    .await
    .map_err(controlled_failure)?
    .map_err(map_admission)?;
    refresh_consumer_catalog(service, context, prepared).await?;
    let authorization = begun.reauthorize(service, context).await?;
    ensure_consumer_authorization(service, &authorization, operation, prepared)?;
    let request = AuthoritativeCommitSubscriptionRequest::new(after, PageLimit::default())
        .map_err(|_| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
    let receipt = permit.submit(request).map_err(map_admission)?;
    match wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        receipt,
    )
    .await
    {
        Ok(Ok(Ok(source))) => Ok(source),
        Ok(Ok(Err(_))) | Ok(Err(PortDriverStopped)) => {
            Err(PublicError::storage_unavailable().into())
        }
        Err(error) => Err(controlled_failure(error)),
    }
}

pub(crate) async fn consume_contextual_events(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    selection: EventConsumerSelection,
    maximum_wait: Duration,
    progress_cursor: Option<EventConsumerProgressCursor>,
) -> ServiceResult<ConsumeContextualSubscriptionResult> {
    let mut request =
        ConsumeEventStreamRequest::new(selection, 1, 1, MIN_CONSUMER_LEASE, maximum_wait)
            .map_err(|_| invalid_consumer_request())?;
    if let Some(cursor) = progress_cursor {
        request = request.with_progress_cursor(cursor);
    }
    match consume_dispatch(
        service,
        context,
        request,
        ServiceOperationV1::ConsumeContextualSubscription,
    )
    .await?
    {
        ConsumerDispatchResult::Contextual(result) => Ok(result),
        ConsumerDispatchResult::Stream(_) => Err(invalid_consumer_request()),
    }
}

pub(crate) async fn acknowledge_contextual_event(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    lease: EventConsumerLeaseSelection,
    retry_delay: Option<Duration>,
) -> ServiceResult<EventConsumerMutationResult> {
    let operation = if retry_delay.is_some() {
        ServiceOperationV1::NegativeAcknowledgeContextualSubscription
    } else {
        ServiceOperationV1::AcknowledgeContextualSubscription
    };
    acknowledge(service, context, lease, retry_delay, operation).await
}

pub(crate) async fn contextual_consumer_status(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    selection: EventConsumerSelection,
) -> ServiceResult<Option<EventConsumerPublicStatus>> {
    status(
        service,
        context,
        selection,
        ServiceOperationV1::GetContextualSubscriptionStatus,
    )
    .await
}

pub(crate) async fn execute_contextual_reaction_operation(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    request: ExecuteContextualReactionRequest,
) -> ServiceResult<ExecuteCommandResult> {
    let (selection, token, reaction_name, command_request) = request.into_parts();
    let codec = service
        .providers
        .contextual_causation
        .as_ref()
        .ok_or_else(|| {
            service.internal_failure(
                ServiceOperationV1::ExecuteContextualReaction,
                InternalDefect::ProofMismatch,
            )
        })?;
    let claims = codec.open(&token).map_err(|_| {
        // ADR-0080 amendment, decision 4: an authentic token of an earlier
        // version is refused like a token of another capability.
        if codec.is_authentic_earlier_version(&token) {
            service.authorization_denied_for_policy_code_only(
                riffdb_policy::PolicyCode::InactiveOrStaleCapability,
            )
        } else {
            PublicError::authorization_denied()
        }
    })?;
    let mut prepared = prepare_consumer(
        &service,
        &context,
        selection,
        ServiceOperationV1::ExecuteContextualReaction,
    )
    .await?;
    if claims.database_id() != service.identity.database_id()
        || claims.history_incarnation() != service.identity.history_incarnation()
        || claims.module_hash() != prepared.selection.module_hash()
        || claims.operation_hash() != prepared.operation.identity()
        || claims.operation_name() != prepared.selection.operation_name()
        || claims.parameter_hash() != prepared.parameter_hash
        || claims.consumer_name() != prepared.selection.consumer_name()
        || claims.principal_id() != context.principal().principal_id()
    {
        return Err(PublicError::authorization_denied().into());
    }
    // ADR-0080 amendment: only the capability that pulled the item, at the
    // revision it had then, may react to it.
    if claims.capability_id() != context.principal().capability_id()
        || claims.capability_revision() != context.principal().capability_revision()
    {
        return Err(service
            .authorization_denied_for_policy_code_only(
                riffdb_policy::PolicyCode::InactiveOrStaleCapability,
            )
            .into());
    }
    let riffdb_query_module::ReactiveOperationPlanV1::Subscription { reactions, .. } =
        prepared.operation.plan()
    else {
        return Err(service.internal_failure(
            ServiceOperationV1::ExecuteContextualReaction,
            InternalDefect::ProofMismatch,
        ));
    };
    let reaction = reactions
        .iter()
        .find(|reaction| reaction.reaction_name() == reaction_name)
        .filter(|reaction| {
            reaction.internal_command_id() == claims.command_id()
                && reaction.command_name() == command_request.command().as_str()
        })
        .ok_or_else(PublicError::authorization_denied)?;
    let command = prepared
        .pinned_bundle
        .bundle()
        .command(reaction.internal_command_id())
        .ok_or_else(|| {
            service.internal_failure(
                ServiceOperationV1::ExecuteContextualReaction,
                InternalDefect::ProofMismatch,
            )
        })?;
    let command_request =
        bind_reaction_idempotency(&claims, &reaction_name, command, command_request)?;
    let begun = begin_consumer(
        &service,
        &context,
        &prepared,
        policy_request(&prepared, ServiceOperationV1::ExecuteContextualReaction, 1)?,
    )
    .await?;
    if let Err(failure) = refresh_consumer_catalog(&service, &context, &mut prepared).await {
        return Err(finish_failure(&service, &context, &begun, failure).await);
    }
    let authorization = begun.reauthorize(&service, &context).await?;
    ensure_consumer_authorization(
        &service,
        &authorization,
        ServiceOperationV1::ExecuteContextualReaction,
        &prepared,
    )?;
    let stream_entities = prepared.resolve_stream()?.policy_anchor_entities();
    let row_policy = match resolve_authorized_event_row_policy_context(
        &authorization,
        prepared.pinned_bundle.bundle(),
        &stream_entities,
    ) {
        Ok(row_policy) => row_policy,
        Err(error) => {
            let failure = service.row_policy_resolution_failure(
                ServiceOperationV1::ExecuteContextualReaction,
                error,
            );
            return Err(finish_failure(&service, &context, &begun, failure).await);
        }
    };
    let observed_at = service
        .providers
        .consumer_clock
        .as_ref()
        .ok_or_else(|| {
            service.internal_failure(
                ServiceOperationV1::ExecuteContextualReaction,
                InternalDefect::ProofMismatch,
            )
        })?
        .now()
        .map_err(|_| PublicError::storage_unavailable())?;
    let row_policy = row_policy.map(std::sync::Arc::new);
    let validation_request = match row_policy.clone() {
        Some(policy) => EventConsumerPortRequest::ProtectedValidateLease {
            identity: prepared.port_identity_for(&context, &authorization),
            partition_hash: prepared.partition_hash,
            event_id: claims.event_id(),
            attempt: claims.attempt(),
            token: claims.lease_token(),
            history_incarnation: claims.history_incarnation(),
            observed_at,
            policy,
        },
        None => EventConsumerPortRequest::ValidateLease {
            identity: prepared.port_identity_for(&context, &authorization),
            partition_hash: prepared.partition_hash,
            event_id: claims.event_id(),
            attempt: claims.attempt(),
            token: claims.lease_token(),
            history_incarnation: claims.history_incarnation(),
            observed_at,
        },
    };
    let validation = submit_consumer_mutation(
        &service,
        &context,
        &begun,
        &mut prepared,
        validation_request,
    )
    .await;
    let validation = match validation {
        Ok(EventConsumerPortResponse::LeaseValidation(validation)) => validation,
        Ok(_) => {
            let failure = service.internal_failure(
                ServiceOperationV1::ExecuteContextualReaction,
                InternalDefect::ProofMismatch,
            );
            return Err(finish_failure(&service, &context, &begun, failure).await);
        }
        Err(failure) => return Err(finish_failure(&service, &context, &begun, failure).await),
    };
    // Only a live lease under an unexpired token admits a new command. Any
    // other lease state runs the reaction replay-only (ADR-0382, CTX-005): an
    // outcome already stored under the token-bound key, for this principal
    // and command and passing the ordinary stored-fact checks, is returned,
    // and a reaction with no stored outcome is refused as unauthorized. A
    // reaction whose reply was lost and whose lease then expired or was
    // redelivered therefore resolves to its committed outcome.
    let admit_new = matches!(
        validation,
        EventConsumerLeaseValidation::Live | EventConsumerLeaseValidation::ProtectedLive(_)
    ) && observed_at < claims.expires_at();
    if let Err(failure) = refresh_consumer_catalog(&service, &context, &mut prepared).await {
        return Err(finish_failure(&service, &context, &begun, failure).await);
    }
    let authorization = begun.reauthorize(&service, &context).await?;
    ensure_consumer_authorization(
        &service,
        &authorization,
        ServiceOperationV1::ExecuteContextualReaction,
        &prepared,
    )?;
    #[cfg(feature = "test-fixtures")]
    if admit_new
        && row_policy.is_some()
        && let Some(probe) = BEFORE_PROTECTED_REACTION_COMMAND.get()
    {
        probe();
    }
    let mode = crate::command_operations::CommandInvocationMode::Contextual {
        causation: crate::command_operations::TrustedCommandCausation {
            causing_event_id: claims.event_id(),
            policy: row_policy,
            partition: prepared.partition_hash,
            observed_at,
            root_request_id: claims.root_request_id(),
            trigger_bundle: prepared.pinned_bundle,
        },
        admit_new,
    };
    let command_context = context.child(
        crate::derive_reaction_request_id(context.request_id(), &claims, &reaction_name)
            .map_err(|_| invalid_consumer_request())?,
    );
    let command = crate::service::observe_inline_operation(
        service.as_ref(),
        ServiceOperationV1::ExecuteCommand,
        command_context.ingress(),
        crate::command_operations::execute_command(
            service.as_ref(),
            &command_context,
            &command_request,
            mode,
        ),
    )
    .await;
    match command {
        Ok(result) => {
            finish_success(&service, &context, &begun).await?;
            Ok(result)
        }
        Err(failure) => Err(finish_failure(&service, &context, &begun, failure).await),
    }
}

pub(crate) fn bind_reaction_idempotency(
    claims: &ContextualCausationClaimsV2,
    reaction_name: &str,
    command: &riffdb_contract_ir::CommandPlan,
    request: crate::ExecuteCommandRequest,
) -> ServiceResult<crate::ExecuteCommandRequest> {
    let target = command
        .idempotency_input()
        .ok_or_else(invalid_consumer_request)?;
    let field = command
        .input()
        .record()
        .field(target)
        .ok_or_else(invalid_consumer_request)?;
    let uuid_input = field.value_type().tag() == riffdb_contract_ir::ValueTypeTag::Uuid;
    let expected = crate::derive_reaction_idempotency(claims, reaction_name, uuid_input)
        .map_err(|_| invalid_consumer_request())?;
    let expected = match expected {
        ReactionIdempotencyValue::String(value) => {
            crate::SubmittedValue::string(value).map_err(|_| invalid_consumer_request())?
        }
        ReactionIdempotencyValue::Uuid(value) => crate::SubmittedValue::Uuid(value),
    };
    let mut matches = 0_u8;
    let mut fields = Vec::with_capacity(request.input().len().saturating_add(1));
    for submitted in request.input().fields() {
        let identity_matches = match submitted.identity() {
            SubmittedFieldIdentity::Id(id) => *id == target,
            SubmittedFieldIdentity::Name(name) => name.as_str() == field.name(),
            SubmittedFieldIdentity::IdAndName { id, name } => {
                *id == target && name.as_str() == field.name()
            }
        };
        if identity_matches {
            matches = matches.saturating_add(1);
            fields.push(crate::SubmittedField::new(
                submitted.identity().clone(),
                expected.clone(),
            ));
        } else {
            fields.push(submitted.clone());
        }
    }
    match matches {
        0 => fields.push(crate::SubmittedField::new(
            SubmittedFieldIdentity::Id(target),
            expected,
        )),
        1 => {}
        _ => return Err(PublicError::authorization_denied().into()),
    }
    let input = crate::SubmittedRecord::new_command_input(fields)
        .map_err(|_| invalid_consumer_request())?;
    crate::ExecuteCommandRequest::new(
        request.command().clone(),
        request.expected_contract_version(),
        input,
    )
    .map_err(|_| invalid_consumer_request())
}

fn resolve_consumer_position_policy(
    service: &RiffDbServiceInner,
    prepared: &PreparedConsumer,
    authorization: &AuthorizedOperation,
    operation: ServiceOperationV1,
) -> ServiceResult<AuthorizedQueryRowPolicyContextV1> {
    let stream_entities = prepared.resolve_stream()?.policy_anchor_entities();
    resolve_authorized_event_row_policy_context(
        authorization,
        prepared.pinned_bundle.bundle(),
        &stream_entities,
    )
    .map_err(|error| service.row_policy_resolution_failure(operation, error))?
    .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))
}

async fn map_visible_consumer_positions(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    prepared: &mut PreparedConsumer,
    positions: Vec<EventId>,
) -> ServiceResult<(Option<Vec<EventId>>, EventRankHiddenObservations)> {
    let operation = begun.initial_authorization().operation();
    let authorization = begun.reauthorize(service, context).await?;
    let policy = resolve_consumer_position_policy(service, prepared, &authorization, operation)?;
    let count = positions.len();
    let observed_at = service
        .providers
        .consumer_clock
        .as_ref()
        .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?
        .now()
        .map_err(|_| PublicError::storage_unavailable())?;
    let request = EventConsumerPortRequest::MapVisiblePositions {
        identity: prepared.port_identity_for(context, &authorization),
        partition_hash: prepared.partition_hash,
        positions,
        observed_at,
        policy,
    };
    match submit_consumer_mutation(service, context, begun, prepared, request).await? {
        EventConsumerPortResponse::MappedPositions {
            positions,
            hidden_observations,
        } if positions.len() == count => Ok((positions.into_iter().collect(), hidden_observations)),
        EventConsumerPortResponse::PositionAuthorizationChanged => {
            Err(PublicError::authorization_denied().into())
        }
        _ => Err(service.internal_failure(operation, InternalDefect::ProofMismatch)),
    }
}

async fn acknowledge(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    lease: EventConsumerLeaseSelection,
    retry_delay: Option<Duration>,
    operation: ServiceOperationV1,
) -> ServiceResult<EventConsumerMutationResult> {
    if lease.history_incarnation() != service.identity.history_incarnation() {
        return Err(PublicError::history_incarnation_mismatch().into());
    }
    let event_id = lease.event_id();
    let token = lease.token();
    let history_incarnation = lease.history_incarnation();
    let mut prepared = prepare_consumer(&service, &context, lease.selection, operation).await?;
    let begun = begin_consumer(
        &service,
        &context,
        &prepared,
        policy_request(&prepared, operation, 1)?,
    )
    .await?;
    let protected = begun
        .initial_authorization()
        .internal_row_policy_authority()
        .is_some();
    if protected
        && let Err(failure) = resolve_consumer_position_policy(
            &service,
            &prepared,
            begun.initial_authorization(),
            operation,
        )
    {
        return Err(finish_failure(&service, &context, &begun, failure).await);
    }
    let status = match inspect_consumer(&service, &context, &begun, &mut prepared).await {
        Ok(Some(status)) => status,
        Ok(None) => {
            finish_success(&service, &context, &begun).await?;
            return Ok(EventConsumerMutationResult::NotFound);
        }
        Err(failure) => return Err(finish_failure(&service, &context, &begun, failure).await),
    };
    let checkpoint_after = prepared.checkpoint_after(Some(&status));
    if protected
        && checkpoint_after
            .is_some_and(|after| event_id.commit_sequence() < after.commit_sequence())
    {
        finish_success(&service, &context, &begun).await?;
        return Ok(EventConsumerMutationResult::AlreadyResolved);
    }
    let (event_id, rank_observations) = if protected {
        match map_visible_consumer_positions(
            &service,
            &context,
            &begun,
            &mut prepared,
            vec![event_id],
        )
        .await
        {
            Ok((Some(mut mapped), hidden_observations)) => (
                mapped.pop().ok_or_else(invalid_consumer_request)?,
                Some(hidden_observations),
            ),
            Ok((None, _)) => {
                finish_success(&service, &context, &begun).await?;
                return Ok(EventConsumerMutationResult::StateChanged);
            }
            Err(failure) => return Err(finish_failure(&service, &context, &begun, failure).await),
        }
    } else {
        (event_id, None)
    };
    let prefix = match read_acknowledgement_prefix(
        &service,
        &context,
        &begun,
        &mut prepared,
        checkpoint_after,
        event_id,
    )
    .await
    {
        Ok(prefix) => prefix,
        Err(failure) => return Err(finish_failure(&service, &context, &begun, failure).await),
    };
    let Some(prefix) = prefix.filter(|prefix| prefix.selected().event_id() == event_id) else {
        if protected {
            finish_success(&service, &context, &begun).await?;
            return Ok(EventConsumerMutationResult::StateChanged);
        }
        let failure = invalid_consumer_request();
        return Err(finish_failure(&service, &context, &begun, failure).await);
    };
    let selected_prefix = prefix.event_ids();
    let observed_at = service
        .providers
        .consumer_clock
        .as_ref()
        .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?
        .now()
        .map_err(|_| PublicError::storage_unavailable())?;
    let eligible_at = retry_delay
        .map(|delay| {
            add_duration(observed_at, delay)
                .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))
        })
        .transpose()?;
    let response = if let Some(rank_observations) = rank_observations {
        let anchored = prefix
            .identities()
            .map(|identity| (identity.event_type_id(), identity.policy_anchor()))
            .collect::<Vec<_>>();
        let entities =
            match validate_event_policy_anchors(&service, &context, &prepared, &anchored).await {
                Ok(entities) => entities,
                Err(failure) => {
                    return Err(finish_failure(&service, &context, &begun, failure).await);
                }
            };
        submit_protected_consumer_resolution(
            &service,
            &context,
            &begun,
            &mut prepared,
            &entities,
            event_id,
            token,
            history_incarnation,
            observed_at,
            selected_prefix,
            rank_observations,
            eligible_at,
        )
        .await
    } else {
        let port_request = match eligible_at {
            None => EventConsumerPortRequest::Acknowledge {
                identity: prepared.port_identity_for(&context, begun.initial_authorization()),
                event_id,
                token,
                history_incarnation,
                observed_at,
                selected_prefix,
            },
            Some(eligible_at) => EventConsumerPortRequest::NegativeAcknowledge {
                identity: prepared.port_identity_for(&context, begun.initial_authorization()),
                event_id,
                token,
                observed_at,
                eligible_at,
                selected_prefix,
            },
        };
        submit_consumer_mutation(&service, &context, &begun, &mut prepared, port_request).await
    };
    finish_mutation_response(&service, &context, &begun, response).await
}

/// Acknowledges 1 to 64 leases of one consumer (`ADR-0421` decisions 1 to
/// 4): one prefix read from the inspected checkpoint through the highest
/// lease above it, and one net transition evaluated under the writer lease.
async fn acknowledge_batch(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    request: AcknowledgeEventStreamRequest,
) -> ServiceResult<AcknowledgeEventStreamResult> {
    let operation = ServiceOperationV1::AcknowledgeEventStream;
    if request.history_incarnation() != service.identity.history_incarnation() {
        return Err(PublicError::history_incarnation_mismatch().into());
    }
    let AcknowledgeEventStreamRequest {
        selection,
        leases,
        history_incarnation,
    } = request;
    let mut prepared = prepare_consumer(&service, &context, selection, operation).await?;
    let begun = begin_compound_acknowledgement(
        &service,
        &context,
        &prepared,
        policy_request(&prepared, operation, 1)?,
    )
    .await?;
    let answer = |results: Vec<EventConsumerMutationResult>| {
        AcknowledgeEventStreamResult::new(
            leases
                .iter()
                .zip(results)
                .map(|(lease, result)| EventConsumerAcknowledgement::new(lease.event_id(), result))
                .collect(),
        )
        .map_err(|_| service.internal_failure(operation, InternalDefect::ProofMismatch))
    };
    let protected = begun
        .initial_authorization()
        .internal_row_policy_authority()
        .is_some();
    if protected
        && let Err(failure) = resolve_consumer_position_policy(
            &service,
            &prepared,
            begun.initial_authorization(),
            operation,
        )
    {
        return Err(finish_failure(&service, &context, &begun, failure).await);
    }
    use EventConsumerAcknowledgementObservation::{Absent, PolicyChanged, Present};
    let policy_changed = |prefix_after| {
        (
            PolicyChanged,
            prefix_after,
            Vec::new(),
            Vec::new(),
            leases.clone(),
            None,
        )
    };
    let (observation, prefix_after, selected_prefix, entities, stored_leases, rank_observations) = 'inspection: {
        match inspect_consumer(&service, &context, &begun, &mut prepared).await {
            Ok(None) => (
                Absent,
                EventConsumerCheckpoint::BeforeFirst,
                Vec::new(),
                Vec::new(),
                leases.clone(),
                None,
            ),
            Ok(Some(status)) => {
                let prefix_after = status.checkpoint();
                let checkpoint = prepared.checkpoint_after(Some(&status));
                // The writer rechecks this checkpoint before answering. An ordinal
                // from an earlier commit cannot advance it or resolve a live lease.
                let resolved = leases.partition_point(|lease| {
                    checkpoint.is_some_and(|after| {
                        lease.event_id().commit_sequence() < after.commit_sequence()
                    })
                });
                let (stored_leases, rank_observations) = if protected && resolved < leases.len() {
                    let pending = &leases[resolved..];
                    let ids = pending.iter().map(EventLeaseEvidence::event_id).collect();
                    match map_visible_consumer_positions(
                        &service,
                        &context,
                        &begun,
                        &mut prepared,
                        ids,
                    )
                    .await
                    {
                        Ok((Some(mapped), hidden_observations)) => {
                            (
                                leases[..resolved]
                                    .iter()
                                    .cloned()
                                    .chain(mapped.into_iter().zip(pending).map(|(id, lease)| {
                                        EventLeaseEvidence::new(id, lease.token())
                                    }))
                                    .collect::<Vec<_>>(),
                                Some(hidden_observations),
                            )
                        }
                        Ok((None, _)) => break 'inspection policy_changed(prefix_after),
                        Err(failure) => {
                            return Err(finish_failure(&service, &context, &begun, failure).await);
                        }
                    }
                } else {
                    (leases.clone(), None)
                };
                let above = stored_leases
                    .iter()
                    .map(EventLeaseEvidence::event_id)
                    .filter(|event_id| checkpoint.is_none_or(|after| *event_id > after))
                    .collect::<Vec<_>>();
                // Every lease above the checkpoint must name a stream event inside
                // the one prefix read from the checkpoint through the highest of them.
                let prefix = match above.last() {
                    None => None,
                    Some(&highest) => {
                        match read_acknowledgement_prefix(
                            &service,
                            &context,
                            &begun,
                            &mut prepared,
                            checkpoint,
                            highest,
                        )
                        .await
                        {
                            Ok(Some(prefix)) if prefix.selected().event_id() == highest => {
                                Some(prefix)
                            }
                            Ok(_) if protected => break 'inspection policy_changed(prefix_after),
                            Ok(_) => {
                                let failure = invalid_consumer_request();
                                return Err(
                                    finish_failure(&service, &context, &begun, failure).await
                                );
                            }
                            Err(failure) => {
                                return Err(
                                    finish_failure(&service, &context, &begun, failure).await
                                );
                            }
                        }
                    }
                };
                let selected_prefix = prefix
                    .as_ref()
                    .map_or_else(Vec::new, ReactiveAcknowledgementPrefix::event_ids);
                if above
                    .iter()
                    .any(|event_id| selected_prefix.binary_search(event_id).is_err())
                {
                    if protected {
                        break 'inspection policy_changed(prefix_after);
                    }
                    let failure = invalid_consumer_request();
                    return Err(finish_failure(&service, &context, &begun, failure).await);
                }
                let entities = match prefix.as_ref().filter(|_| protected) {
                    None => Vec::new(),
                    Some(prefix) => {
                        let anchored = prefix
                            .identities()
                            .map(|identity| (identity.event_type_id(), identity.policy_anchor()))
                            .collect::<Vec<_>>();
                        match validate_event_policy_anchors(
                            &service, &context, &prepared, &anchored,
                        )
                        .await
                        {
                            Ok(entities) => entities,
                            Err(failure) => {
                                return Err(
                                    finish_failure(&service, &context, &begun, failure).await
                                );
                            }
                        }
                    }
                };
                (
                    Present,
                    prefix_after,
                    selected_prefix,
                    entities,
                    stored_leases,
                    rank_observations,
                )
            }
            Err(failure) => return Err(finish_failure(&service, &context, &begun, failure).await),
        }
    };
    let observed_at = match service
        .providers
        .consumer_clock
        .as_ref()
        .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))
        .and_then(|clock| {
            clock
                .now()
                .map_err(|_| PublicError::storage_unavailable().into())
        }) {
        Ok(observed_at) => observed_at,
        Err(failure) => return Err(finish_failure(&service, &context, &begun, failure).await),
    };
    let response = submit_consumer_acknowledgement_batch(
        &service,
        &context,
        &begun,
        &mut prepared,
        observation,
        protected.then_some(entities.as_slice()),
        stored_leases,
        history_incarnation,
        observed_at,
        prefix_after,
        selected_prefix,
        rank_observations,
    )
    .await;
    match response {
        Ok(EventConsumerPortResponse::Acknowledged(results)) if results.len() == leases.len() => {
            begun
                .confirm_compound_success(ServiceAuditLinkV1::None)
                .map_err(|_| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
            answer(results)
        }
        Ok(_) => {
            begun.settle_pre_admission_rejection();
            Err(service.internal_failure(operation, InternalDefect::ProofMismatch))
        }
        Err(failure) => Err(finish_failure(&service, &context, &begun, failure).await),
    }
}

/// Submits one batched acknowledgement after a fresh authorization check
/// immediately before writer admission; a protected consumer carries its
/// current row-policy authority into the storage fence.
#[allow(clippy::too_many_arguments)]
async fn submit_consumer_acknowledgement_batch(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    prepared: &mut PreparedConsumer,
    observation: EventConsumerAcknowledgementObservation,
    protected_entities: Option<&[EntityTypeId]>,
    leases: Vec<EventLeaseEvidence>,
    history_incarnation: u64,
    observed_at: Timestamp,
    prefix_after: EventConsumerCheckpoint,
    selected_prefix: Vec<EventId>,
    rank_observations: Option<EventRankHiddenObservations>,
) -> ServiceResult<EventConsumerPortResponse> {
    let operation = begun.initial_authorization().operation();
    let port = service
        .providers
        .event_consumers
        .as_ref()
        .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
    let permit = match wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        port.reserve_event_consumer(context.control()),
    )
    .await
    .map_err(controlled_failure)
    .and_then(|res| res.map_err(map_admission))
    {
        Ok(permit) => permit,
        Err(failure) => {
            if matches!(
                failure.public_error().map(PublicError::kind),
                Some(
                    riffdb_errors::PublicErrorKind::Overloaded
                        | riffdb_errors::PublicErrorKind::StorageCapacityExhausted
                )
            ) && begun.is_deferred_start_pending()
            {
                begun.settle_pre_admission_rejection();
            }
            return Err(failure);
        }
    };
    refresh_consumer_catalog(service, context, prepared).await?;
    let authorization = begun.reauthorize(service, context).await?;
    ensure_consumer_authorization(service, &authorization, operation, prepared)?;
    let identity = prepared.port_identity_for(context, &authorization);
    if identity.principal.is_some() != protected_entities.is_some() {
        return Err(PublicError::authorization_denied().into());
    }
    let policy = match protected_entities
        .filter(|_| observation == EventConsumerAcknowledgementObservation::Present)
    {
        None => None,
        Some(entities) => Some(
            resolve_authorized_event_row_policy_context(
                &authorization,
                prepared.pinned_bundle.bundle(),
                entities,
            )
            .map_err(|error| service.row_policy_resolution_failure(operation, error))?
            .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?,
        ),
    };
    let started_audit = Box::new(
        begun
            .compound_started_input(context)
            .map_err(|_| service.internal_failure(operation, InternalDefect::ProofMismatch))?,
    );
    let succeeded_audit = Box::new(
        begun
            .compound_succeeded_input(context)
            .map_err(|_| service.internal_failure(operation, InternalDefect::ProofMismatch))?,
    );
    let receipt = permit
        .submit(EventConsumerPortRequest::AcknowledgeBatch {
            identity,
            observation,
            leases,
            history_incarnation,
            observed_at,
            prefix_after,
            selected_prefix,
            rank_observations,
            policy,
            started_audit,
            succeeded_audit,
        })
        .map_err(map_admission)?;
    match receipt.completion().await {
        Ok(Ok(response)) => Ok(response),
        Ok(Err(EventConsumerPortError::RequestConflict)) => {
            begun.settle_pre_admission_rejection();
            Err(crate::orchestration::reused_request_id_refusal().into())
        }
        Ok(Err(EventConsumerPortError::HiddenWorkCeiling)) => {
            begun.settle_pre_admission_rejection();
            Err(
                PublicError::execution_resource_limit(ExecutionLimitResource::HiddenWorkCeiling)
                    .into(),
            )
        }
        Ok(Err(EventConsumerPortError::OutcomeUnknown)) | Err(PortDriverStopped) => {
            begun.settle_pre_admission_rejection();
            Err(PublicError::outcome_unknown().into())
        }
        Ok(Err(EventConsumerPortError::StorageCapacity(reason))) => {
            begun.settle_pre_admission_rejection();
            Err(service.storage_capacity_refusal(reason).into())
        }
        Ok(Err(EventConsumerPortError::Unavailable)) => {
            Err(PublicError::storage_unavailable().into())
        }
        Ok(Err(EventConsumerPortError::Integrity)) => {
            Err(service.internal_failure(operation, InternalDefect::ProofMismatch))
        }
    }
}

async fn seek(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    request: SeekEventStreamConsumerRequest,
) -> ServiceResult<EventConsumerMutationResult> {
    const OPERATION: ServiceOperationV1 = ServiceOperationV1::SeekEventStreamConsumer;
    let target = request.target();
    let mut prepared =
        prepare_consumer(&service, &context, request.selection().clone(), OPERATION).await?;
    let begun = begin_consumer(
        &service,
        &context,
        &prepared,
        policy_request(&prepared, OPERATION, 1)?,
    )
    .await?;
    let protected = begun
        .initial_authorization()
        .internal_row_policy_authority()
        .is_some();
    let checkpoint = match (protected, target) {
        (true, EventConsumerSeekTarget::Exact(EventConsumerCheckpoint::After(position))) => {
            match map_visible_consumer_positions(
                &service,
                &context,
                &begun,
                &mut prepared,
                vec![position],
            )
            .await
            {
                Ok((Some(mapped), _)) => match mapped.as_slice() {
                    [event_id] => EventConsumerCheckpoint::After(*event_id),
                    _ => {
                        let failure =
                            service.internal_failure(OPERATION, InternalDefect::ProofMismatch);
                        return Err(finish_failure(&service, &context, &begun, failure).await);
                    }
                },
                Ok((None, _)) => {
                    let failure = invalid_consumer_request();
                    return Err(finish_failure(&service, &context, &begun, failure).await);
                }
                Err(failure) => {
                    return Err(finish_failure(&service, &context, &begun, failure).await);
                }
            }
        }
        (false, EventConsumerSeekTarget::Exact(checkpoint)) => checkpoint,
        (true, EventConsumerSeekTarget::Protected(cursor)) => {
            let lookup = prepared
                .progress_cursor_lookup(&service, &context, begun.initial_authorization())
                .ok_or_else(|| {
                    service.internal_failure(OPERATION, InternalDefect::ProofMismatch)
                })?;
            match service.cursors.resolve_event_consumer_progress(
                cursor.token(),
                context.principal().principal_id(),
                &lookup,
            ) {
                Ok(state) => state.checkpoint().map_or(
                    EventConsumerCheckpoint::BeforeFirst,
                    EventConsumerCheckpoint::After,
                ),
                Err(CursorAccessError::InvalidCursor) => {
                    return Err(finish_failure(
                        &service,
                        &context,
                        &begun,
                        invalid_consumer_cursor(),
                    )
                    .await);
                }
                Err(CursorAccessError::Unavailable) => {
                    return Err(finish_failure(
                        &service,
                        &context,
                        &begun,
                        PublicError::storage_unavailable().into(),
                    )
                    .await);
                }
            }
        }
        _ => {
            return Err(
                finish_failure(&service, &context, &begun, invalid_consumer_cursor()).await,
            );
        }
    };
    if let EventConsumerCheckpoint::After(event_id) = checkpoint {
        let after = event_predecessor(event_id);
        let window = match read_window(
            &service,
            &context,
            &begun,
            &mut prepared,
            after,
            MAX_CONSUMER_EVENT_WINDOW_ITEMS,
        )
        .await
        {
            Ok(window) => window,
            Err(failure) => return Err(finish_failure(&service, &context, &begun, failure).await),
        };
        if window.events().first().map(SymbolicEventEnvelope::event_id) != Some(event_id) {
            let failure = invalid_consumer_request();
            return Err(finish_failure(&service, &context, &begun, failure).await);
        }
    }
    let identity = prepared.port_identity_for(&context, begun.initial_authorization());
    let response = submit_consumer_mutation(
        &service,
        &context,
        &begun,
        &mut prepared,
        EventConsumerPortRequest::Seek {
            identity,
            checkpoint,
        },
    )
    .await;
    finish_mutation_response(&service, &context, &begun, response).await
}

async fn retire(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    selection: EventConsumerSelection,
) -> ServiceResult<EventConsumerMutationResult> {
    const OPERATION: ServiceOperationV1 = ServiceOperationV1::RetireEventStreamConsumer;
    let mut prepared = prepare_consumer(&service, &context, selection, OPERATION).await?;
    let begun = begin_consumer(
        &service,
        &context,
        &prepared,
        policy_request(&prepared, OPERATION, 1)?,
    )
    .await?;
    let identity = prepared.port_identity_for(&context, begun.initial_authorization());
    let response = submit_consumer_mutation(
        &service,
        &context,
        &begun,
        &mut prepared,
        EventConsumerPortRequest::Retire { identity },
    )
    .await;
    finish_mutation_response(&service, &context, &begun, response).await
}

async fn status(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    selection: EventConsumerSelection,
    operation: ServiceOperationV1,
) -> ServiceResult<Option<EventConsumerPublicStatus>> {
    let mut prepared = prepare_consumer(&service, &context, selection, operation).await?;
    let begun = begin_consumer(
        &service,
        &context,
        &prepared,
        policy_request(&prepared, operation, 1)?,
    )
    .await?;
    let result = inspect_consumer(&service, &context, &begun, &mut prepared).await;
    match result {
        Ok(None) => {
            finish_success(&service, &context, &begun).await?;
            Ok(None)
        }
        Ok(Some(status))
            if begun
                .initial_authorization()
                .internal_row_policy_authority()
                .is_some() =>
        {
            let lookup = prepared
                .progress_cursor_lookup(&service, &context, begun.initial_authorization())
                .ok_or_else(|| {
                    service.internal_failure(operation, InternalDefect::ProofMismatch)
                })?;
            if let Err(failure) = refresh_consumer_catalog(&service, &context, &mut prepared).await
            {
                return Err(finish_failure(&service, &context, &begun, failure).await);
            }
            let authorization = begun.reauthorize(&service, &context).await?;
            ensure_consumer_authorization(&service, &authorization, operation, &prepared)?;
            if prepared
                .progress_cursor_lookup(&service, &context, &authorization)
                .as_ref()
                != Some(&lookup)
            {
                return Err(finish_failure(
                    &service,
                    &context,
                    &begun,
                    PublicError::authorization_denied().into(),
                )
                .await);
            }
            let guard = service
                .cursors
                .register_event_consumer_progress_unpublished(
                    context.principal().principal_id(),
                    lookup,
                    EventConsumerProgressCursorState::new(
                        status.revision(),
                        prepared.checkpoint_after(Some(&status)),
                    ),
                )
                .map_err(|_| PublicError::storage_unavailable())?;
            let public = EventConsumerPublicStatus::Protected(ProtectedEventConsumerStatus::new(
                status.history_incarnation(),
                EventConsumerProgressCursor(guard.token()),
            ));
            finish_success(&service, &context, &begun).await?;
            guard.publish();
            Ok(Some(public))
        }
        Ok(Some(status)) => {
            finish_success(&service, &context, &begun).await?;
            Ok(Some(EventConsumerPublicStatus::Exact(status)))
        }
        Err(failure) => Err(finish_failure(&service, &context, &begun, failure).await),
    }
}

async fn finish_mutation_response(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    response: ServiceResult<EventConsumerPortResponse>,
) -> ServiceResult<EventConsumerMutationResult> {
    match response {
        Ok(EventConsumerPortResponse::Mutated(result)) => {
            finish_success(service, context, begun).await?;
            Ok(result)
        }
        Ok(_) => {
            let failure = service.internal_failure(
                begun.initial_authorization().operation(),
                InternalDefect::ProofMismatch,
            );
            Err(finish_failure(service, context, begun, failure).await)
        }
        Err(failure) => Err(finish_failure(service, context, begun, failure).await),
    }
}

fn ensure_consumer_authorization(
    service: &RiffDbServiceInner,
    authorization: &AuthorizedOperation,
    operation: ServiceOperationV1,
    prepared: &PreparedConsumer,
) -> ServiceResult<()> {
    let obligations = authorization.obligations();
    let expected_audit = match operation {
        ServiceOperationV1::ConsumeEventStream
        | ServiceOperationV1::GetEventStreamConsumerStatus
        | ServiceOperationV1::ConsumeContextualSubscription
        | ServiceOperationV1::GetContextualSubscriptionStatus => AuditClass::AdministrativeRead,
        ServiceOperationV1::AcknowledgeEventStream
        | ServiceOperationV1::NegativeAcknowledgeEventStream
        | ServiceOperationV1::SeekEventStreamConsumer
        | ServiceOperationV1::RetireEventStreamConsumer
        | ServiceOperationV1::AcknowledgeContextualSubscription
        | ServiceOperationV1::NegativeAcknowledgeContextualSubscription
        | ServiceOperationV1::ExecuteContextualReaction => AuditClass::ControlPlaneMutation,
        _ => return Err(service.internal_failure(operation, InternalDefect::ProofMismatch)),
    };
    let expected_output = if matches!(
        operation,
        ServiceOperationV1::ConsumeEventStream
            | ServiceOperationV1::ConsumeContextualSubscription
            | ServiceOperationV1::ExecuteContextualReaction
    ) {
        OutputClassification::PolicyFilteredApplicationData
    } else {
        OutputClassification::AdministrativeRedactedData
    };
    let exact_partition = matches!(
        obligations.partition_constraint(),
        Some(PartitionConstraint::Exact(partition))
            if partition.lineage() == prepared.catalog.pointer().lineage()
                && partition.partition_key() == &prepared.partition
    );
    if authorization.database_id() != service.identity.database_id()
        || authorization.environment() != service.identity.environment()
        || authorization.operation() != operation
        || obligations.effective_tenant_scope() != &TenantScope::Global
        || !exact_partition
        || obligations.audit_class() != Some(expected_audit)
        || obligations.output_classification() != expected_output
        || obligations.field_mask().is_some()
    {
        return Err(service.internal_failure(operation, InternalDefect::ProofMismatch));
    }
    Ok(())
}

async fn finish_success(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
) -> ServiceResult<()> {
    if let Err(audit_failure) = begun
        .finish(
            service,
            context,
            ServiceAuditPhaseV1::Succeeded,
            ServiceAuditLinkV1::None,
        )
        .await
    {
        service.note_audit_failure_with_cause(
            begun.initial_authorization().operation(),
            audit_failure.cause(),
        );
        return Err(PublicError::storage_unavailable().into());
    }
    Ok(())
}

async fn finish_failure(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    failure: ServiceFailure,
) -> ServiceFailure {
    if begun.is_terminal_settled() {
        return failure;
    }
    let terminal_phase = match &failure {
        ServiceFailure::Cancelled | ServiceFailure::DeadlineExceeded => {
            ServiceAuditPhaseV1::Cancelled
        }
        ServiceFailure::Public(error)
            if error.kind() == riffdb_errors::PublicErrorKind::AuthorizationDenied =>
        {
            ServiceAuditPhaseV1::Denied
        }
        _ => ServiceAuditPhaseV1::Failed,
    };
    if let Err(audit_failure) = begun
        .finish(service, context, terminal_phase, ServiceAuditLinkV1::None)
        .await
    {
        if audit_failure.cause() == crate::orchestration::AuditFailureCause::RequestConflict
            && begun.is_deferred_start_pending()
        {
            begun.settle_pre_admission_rejection();
            return crate::orchestration::reused_request_id_refusal().into();
        }
        service.note_audit_failure_with_cause(
            begun.initial_authorization().operation(),
            audit_failure.cause(),
        );
        if let crate::orchestration::AuditFailureCause::StorageCapacity(reason) =
            audit_failure.cause()
        {
            return service.storage_capacity_refusal(reason).into();
        }
        return PublicError::storage_unavailable().into();
    }
    failure
}

async fn finish_controlled(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    error: ControlledWaitError,
) -> ServiceFailure {
    let failure = controlled_failure(error);
    if let Err(audit_failure) = begun
        .finish(
            service,
            context,
            ServiceAuditPhaseV1::Cancelled,
            ServiceAuditLinkV1::None,
        )
        .await
    {
        service.note_audit_failure_with_cause(
            begun.initial_authorization().operation(),
            audit_failure.cause(),
        );
        return PublicError::storage_unavailable().into();
    }
    failure
}

fn add_duration(timestamp: Timestamp, duration: Duration) -> Option<Timestamp> {
    let seconds = i64::try_from(duration.as_secs()).ok()?;
    let nanos = timestamp
        .nanoseconds()
        .checked_add(duration.subsec_nanos())?;
    let carry = i64::from(nanos >= 1_000_000_000);
    Timestamp::new(
        timestamp
            .seconds()
            .checked_add(seconds)?
            .checked_add(carry)?,
        nanos % 1_000_000_000,
    )
    .ok()
}

fn event_predecessor(event_id: EventId) -> Option<EventId> {
    let bytes = event_id.to_be_bytes();
    let mut sequence = [0_u8; 8];
    sequence.copy_from_slice(&bytes[..8]);
    let mut ordinal = [0_u8; 4];
    ordinal.copy_from_slice(&bytes[8..]);
    let sequence = u64::from_be_bytes(sequence);
    let ordinal = u32::from_be_bytes(ordinal);
    if ordinal > 0 {
        EventId::new(riffdb_types::CommitSequence::new(sequence)?, ordinal - 1).into()
    } else if sequence > 1 {
        EventId::new(riffdb_types::CommitSequence::new(sequence - 1)?, u32::MAX).into()
    } else {
        None
    }
}

pub(crate) fn invalid_consumer_request() -> ServiceFailure {
    PublicError::validation(
        riffdb_errors::ValidationIssues::new(vec![riffdb_errors::ValidationIssue::new(
            riffdb_errors::ValidationCode::InvalidValue,
            riffdb_errors::ValidationPath::root(),
        )])
        .expect("one fixed validation issue is valid"),
    )
    .into()
}

fn invalid_consumer_cursor() -> ServiceFailure {
    PublicError::validation(riffdb_errors::ValidationIssues::one(
        riffdb_errors::ValidationIssue::new(
            ValidationCode::InvalidValue,
            riffdb_errors::ValidationPath::root(),
        ),
    ))
    .with_application_code_hint(ApplicationErrorCode::CursorInvalid)
    .expect("cursor invalid is compatible with root invalid-value validation")
    .into()
}

fn controlled_failure(error: ControlledWaitError) -> ServiceFailure {
    match error {
        ControlledWaitError::Cancelled => ServiceFailure::Cancelled,
        ControlledWaitError::DeadlineExceeded => ServiceFailure::DeadlineExceeded,
    }
}

fn map_admission(error: PortAdmissionError) -> ServiceFailure {
    match error {
        PortAdmissionError::Cancelled => ServiceFailure::Cancelled,
        PortAdmissionError::DeadlineExceeded => ServiceFailure::DeadlineExceeded,
        PortAdmissionError::Unavailable | PortAdmissionError::Stopped => {
            PublicError::storage_unavailable().into()
        }
    }
}

/// Lower checked request for one frozen catalog-resolved event-stream window.
pub struct AuthoritativeReactiveEventWindowRequest {
    stream: ResolvedReactiveEventStream,
    after: Option<EventId>,
    limit: u16,
    history_incarnation: u64,
}

impl AuthoritativeReactiveEventWindowRequest {
    /// Constructs one bounded request after the selected consumer checkpoint.
    pub fn new(
        stream: ResolvedReactiveEventStream,
        after: Option<EventId>,
        limit: u16,
        history_incarnation: u64,
    ) -> Option<Self> {
        (limit > 0 && limit <= MAX_PROTECTED_CONSUMER_WINDOW_ITEMS && history_incarnation > 0)
            .then_some(Self {
                stream,
                after,
                limit,
                history_incarnation,
            })
    }

    /// Decomposes this move-only request for a blocking authoritative adapter.
    #[must_use]
    pub fn into_parts(self) -> (ResolvedReactiveEventStream, Option<EventId>, u16, u64) {
        (
            self.stream,
            self.after,
            self.limit,
            self.history_incarnation,
        )
    }
}

impl std::fmt::Debug for AuthoritativeReactiveEventWindowRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("AuthoritativeReactiveEventWindowRequest([CHECKED])")
    }
}

/// Lower checked request for the selected prefix one acknowledgement proves:
/// the consumer stream from its checkpoint through the acknowledged event,
/// bounded by the same window the pull reads.
pub struct AuthoritativeReactiveAcknowledgementPrefixRequest {
    stream: ResolvedReactiveEventStream,
    after: Option<EventId>,
    event_id: EventId,
    history_incarnation: u64,
    protected: bool,
}

impl AuthoritativeReactiveAcknowledgementPrefixRequest {
    /// Constructs one request after the selected consumer checkpoint.
    pub fn new(
        stream: ResolvedReactiveEventStream,
        after: Option<EventId>,
        event_id: EventId,
        history_incarnation: u64,
    ) -> Option<Self> {
        (history_incarnation > 0).then_some(Self {
            stream,
            after,
            event_id,
            history_incarnation,
            protected: false,
        })
    }

    /// Records that the service will apply separate visible and hidden work limits.
    #[must_use]
    pub const fn with_protection(mut self, protected: bool) -> Self {
        self.protected = protected;
        self
    }

    /// Decomposes this move-only request for a blocking authoritative
    /// adapter: the stream, the checkpoint, the acknowledged event, and the
    /// history incarnation.
    #[must_use]
    pub fn into_parts(
        self,
    ) -> (
        ResolvedReactiveEventStream,
        Option<EventId>,
        EventId,
        u64,
        bool,
    ) {
        (
            self.stream,
            self.after,
            self.event_id,
            self.history_incarnation,
            self.protected,
        )
    }
}

impl std::fmt::Debug for AuthoritativeReactiveAcknowledgementPrefixRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("AuthoritativeReactiveAcknowledgementPrefixRequest([CHECKED])")
    }
}

/// One bounded selected-event window from a single frozen route scan.
pub struct AuthoritativeReactiveEventWindow {
    events: Vec<SymbolicEventEnvelope>,
    observed_upper: Option<EventId>,
}

impl AuthoritativeReactiveEventWindow {
    /// Retains a checked selected-event window and its frozen physical frontier.
    pub fn new(
        events: Vec<SymbolicEventEnvelope>,
        observed_upper: Option<EventId>,
    ) -> Option<Self> {
        (events.len() <= usize::from(MAX_PROTECTED_CONSUMER_WINDOW_ITEMS)
            && events
                .windows(2)
                .all(|pair| pair[0].event_id() < pair[1].event_id()))
        .then_some(Self {
            events,
            observed_upper,
        })
    }

    /// Borrows selected events in authoritative stream order.
    #[must_use]
    pub fn events(&self) -> &[SymbolicEventEnvelope] {
        &self.events
    }

    /// Returns the frozen physical partition-route frontier.
    #[must_use]
    pub const fn observed_upper(&self) -> Option<EventId> {
        self.observed_upper
    }

    /// Consumes the window into selected events.
    #[must_use]
    pub fn into_events(self) -> Vec<SymbolicEventEnvelope> {
        self.events
    }
}

impl std::fmt::Debug for AuthoritativeReactiveEventWindow {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AuthoritativeReactiveEventWindow")
            .field("items", &self.events.len())
            .field("payload", &"[REDACTED]")
            .finish()
    }
}
