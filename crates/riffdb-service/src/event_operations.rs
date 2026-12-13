//! Symbolic event description, replay, and bounded tail orchestration.

use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use riffdb_catalog::{
    EventMaterializationErrorKind, EventReplayErrorKind, EventReplayPosition, ResolvedEventReplay,
    SymbolicEventDescriptor, SymbolicEventEnvelope,
};
use riffdb_errors::{
    PublicError, ValidationCode, ValidationIssue, ValidationIssues, ValidationPath,
};
use riffdb_policy::{
    AuditClass, AuthorizedOperation, OperationRequest, OutputClassification, PartitionConstraint,
    PolicyScopedView, resolve_event_replay_row_authorities,
};
use riffdb_types::{
    ActorKind, CanonicalValue, ContractBundleHash, ContractLineage, ContractVersion,
    EVENT_HIDDEN_WORK_CEILING, EventId, PartitionScopeV1, PlanHash, ProvenanceId, RequestId,
    ServiceAuditLinkV1, ServiceAuditPhaseV1, ServiceOperationV1, TenantScope, Timestamp,
};

use crate::orchestration::{AuditScope, BegunInvocation};
use crate::wait::{ControlledWaitError, wait_with_control};
use crate::{
    AuthoritativeCommitNotification, AuthoritativeCommitSubscriptionRequest,
    AuthoritativeReadError, CommitNotificationSource, CursorAccessError, EventReplayCursorLookup,
    EventReplayCursorState, EventReplayPolicyBinding, EventServiceApplication, InternalDefect,
    PageLimit, PageRequest, PortAdmissionError, PortDriverStopped, RequestContext, RiffDbService,
    RiffDbServiceInner, ServiceAuditTargetMap, ServiceFailure, ServiceFuture, ServiceResult,
    ensure_response_budget,
};

/// Maximum partition components accepted by a symbolic event request.
pub const MAX_EVENT_PARTITION_COMPONENTS: usize = 32;
/// Maximum selected fields accepted by a symbolic event request.
pub const MAX_EVENT_SELECTED_FIELDS: usize = 256;
/// Maximum wait for one unary tail request.
pub const MAX_EVENT_TAIL_WAIT: Duration = Duration::from_secs(30);
const MAX_EVENT_SYMBOL_BYTES: usize = 256;
const MAX_EVENT_TAIL_ROUTE_PAGES: u16 = 256;

/// One exact symbolic partition component.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventPartitionComponent {
    name: String,
    value: CanonicalValue,
}

impl EventPartitionComponent {
    /// Checks and retains one symbolic partition component.
    pub fn new(name: String, value: CanonicalValue) -> Result<Self, EventRequestError> {
        check_symbol(&name)?;
        Ok(Self { name, value })
    }

    /// Borrows the exact contract field name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Borrows the canonical typed value.
    #[must_use]
    pub const fn value(&self) -> &CanonicalValue {
        &self.value
    }
}

/// One explicit event type, exact partition, and payload-field selection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventSelection {
    event_name: String,
    partition: Vec<EventPartitionComponent>,
    selected_fields: Vec<String>,
}

impl EventSelection {
    /// Checks all public bounds and rejects duplicate symbolic names.
    pub fn new(
        event_name: String,
        partition: Vec<EventPartitionComponent>,
        selected_fields: Vec<String>,
    ) -> Result<Self, EventRequestError> {
        check_symbol(&event_name)?;
        if partition.is_empty()
            || partition.len() > MAX_EVENT_PARTITION_COMPONENTS
            || selected_fields.is_empty()
            || selected_fields.len() > MAX_EVENT_SELECTED_FIELDS
        {
            return Err(EventRequestError);
        }
        for (index, component) in partition.iter().enumerate() {
            if partition[..index]
                .iter()
                .any(|prior| prior.name == component.name)
            {
                return Err(EventRequestError);
            }
        }
        for (index, field) in selected_fields.iter().enumerate() {
            check_symbol(field)?;
            if selected_fields[..index].contains(field) {
                return Err(EventRequestError);
            }
        }
        Ok(Self {
            event_name,
            partition,
            selected_fields,
        })
    }

    /// Borrows the exact event symbol.
    #[must_use]
    pub fn event_name(&self) -> &str {
        &self.event_name
    }

    /// Borrows the ordered partition tuple.
    #[must_use]
    pub fn partition(&self) -> &[EventPartitionComponent] {
        &self.partition
    }

    /// Borrows the explicit selected fields.
    #[must_use]
    pub fn selected_fields(&self) -> &[String] {
        &self.selected_fields
    }
}

/// A symbolic event request was empty, duplicated, or exceeded a fixed bound.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EventRequestError;

fn check_symbol(value: &str) -> Result<(), EventRequestError> {
    if value.is_empty() || value.len() > MAX_EVENT_SYMBOL_BYTES {
        Err(EventRequestError)
    } else {
        Ok(())
    }
}

/// Exact active-event description request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DescribeEventRequest(String);

impl DescribeEventRequest {
    /// Checks and retains one event symbol.
    pub fn new(event_name: String) -> Result<Self, EventRequestError> {
        check_symbol(&event_name)?;
        Ok(Self(event_name))
    }

    /// Borrows the event symbol.
    #[must_use]
    pub fn event_name(&self) -> &str {
        &self.0
    }
}

/// One symbolic field descriptor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventFieldDescriptor {
    name: String,
    value_type: String,
}

impl EventFieldDescriptor {
    fn from_catalog(value: &riffdb_catalog::SymbolicEventFieldDescriptor) -> Self {
        Self {
            name: value.name().to_owned(),
            value_type: value.value_type().to_owned(),
        }
    }

    /// Borrows the field name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
    /// Borrows the canonical contract type spelling.
    #[must_use]
    pub fn value_type(&self) -> &str {
        &self.value_type
    }
}

/// Active symbolic event catalog descriptor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventDescriptor {
    lineage: ContractLineage,
    version: ContractVersion,
    bundle_hash: ContractBundleHash,
    event_name: String,
    application_streamable: bool,
    partition_fields: Vec<EventFieldDescriptor>,
    payload_fields: Vec<EventFieldDescriptor>,
}

impl EventDescriptor {
    fn from_catalog(
        lineage: ContractLineage,
        version: ContractVersion,
        bundle_hash: ContractBundleHash,
        descriptor: SymbolicEventDescriptor,
    ) -> Self {
        Self {
            lineage,
            version,
            bundle_hash,
            event_name: descriptor.event_name().to_owned(),
            application_streamable: descriptor.application_streamable(),
            partition_fields: descriptor
                .partition_fields()
                .iter()
                .map(EventFieldDescriptor::from_catalog)
                .collect(),
            payload_fields: descriptor
                .payload_fields()
                .iter()
                .map(EventFieldDescriptor::from_catalog)
                .collect(),
        }
    }

    /// Borrows the active lineage.
    #[must_use]
    pub const fn lineage(&self) -> &ContractLineage {
        &self.lineage
    }
    /// Returns the active contract version.
    #[must_use]
    pub const fn version(&self) -> ContractVersion {
        self.version
    }
    /// Returns the active bundle hash.
    #[must_use]
    pub const fn bundle_hash(&self) -> ContractBundleHash {
        self.bundle_hash
    }
    /// Borrows the event name.
    #[must_use]
    pub fn event_name(&self) -> &str {
        &self.event_name
    }
    /// Returns whether application replay is available.
    #[must_use]
    pub const fn application_streamable(&self) -> bool {
        self.application_streamable
    }
    /// Borrows the ordered partition fields.
    #[must_use]
    pub fn partition_fields(&self) -> &[EventFieldDescriptor] {
        &self.partition_fields
    }
    /// Borrows all payload fields.
    #[must_use]
    pub fn payload_fields(&self) -> &[EventFieldDescriptor] {
        &self.payload_fields
    }
}

/// Exact event-description result.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DescribeEventResult {
    /// No active event has the requested name.
    NotFound,
    /// Active checked descriptor.
    Found(EventDescriptor),
}

/// Public bounded event replay request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplayEventsRequest {
    selection: EventSelection,
    after: Option<EventId>,
    page: PageRequest,
    observed_history_incarnation: Option<u64>,
}

impl ReplayEventsRequest {
    /// Creates one exact replay request.
    pub fn new(
        selection: EventSelection,
        after: Option<EventId>,
        page: PageRequest,
    ) -> Result<Self, EventRequestError> {
        if after.is_some() && page.cursor().is_some() {
            return Err(EventRequestError);
        }
        Ok(Self {
            selection,
            after,
            page,
            observed_history_incarnation: None,
        })
    }
    /// Attaches the caller-observed restore fence.
    #[must_use]
    pub const fn with_observed_history_incarnation(mut self, observed: Option<u64>) -> Self {
        self.observed_history_incarnation = observed;
        self
    }
    /// Borrows the selection.
    #[must_use]
    pub const fn selection(&self) -> &EventSelection {
        &self.selection
    }
    /// Returns the exclusive starting event.
    #[must_use]
    pub const fn after(&self) -> Option<EventId> {
        self.after
    }
    /// Returns page controls.
    #[must_use]
    pub const fn page(&self) -> PageRequest {
        self.page
    }
    /// Returns the optional restore fence.
    #[must_use]
    pub const fn observed_history_incarnation(&self) -> Option<u64> {
        self.observed_history_incarnation
    }
}

/// Public bounded event tail request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TailEventsRequest {
    replay: ReplayEventsRequest,
    maximum_wait: Duration,
}

impl TailEventsRequest {
    /// Creates one unary long-poll request.
    pub fn new(
        replay: ReplayEventsRequest,
        maximum_wait: Duration,
    ) -> Result<Self, EventRequestError> {
        if maximum_wait.is_zero()
            || maximum_wait > MAX_EVENT_TAIL_WAIT
            || replay.page.cursor().is_some()
        {
            return Err(EventRequestError);
        }
        Ok(Self {
            replay,
            maximum_wait,
        })
    }
    /// Borrows replay selection and starting position.
    #[must_use]
    pub const fn replay(&self) -> &ReplayEventsRequest {
        &self.replay
    }
    /// Returns the maximum long-poll wait.
    #[must_use]
    pub const fn maximum_wait(&self) -> Duration {
        self.maximum_wait
    }
}

/// One selected symbolic field value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SymbolicEventField {
    name: String,
    value: CanonicalValue,
}

impl SymbolicEventField {
    fn from_catalog(value: &riffdb_catalog::SymbolicEventField) -> Self {
        Self {
            name: value.name().to_owned(),
            value: value.value().clone(),
        }
    }
    /// Borrows the field name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
    /// Borrows the canonical value.
    #[must_use]
    pub const fn value(&self) -> &CanonicalValue {
        &self.value
    }
}

/// Safe symbolic event envelope released to application protocols.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SymbolicEvent {
    event_id: EventId,
    event_name: String,
    writer_contract_version: ContractVersion,
    writer_plan_hash: PlanHash,
    command_name: String,
    request_id: RequestId,
    root_request_id: RequestId,
    causing_event_id: Option<EventId>,
    occurred_at: Timestamp,
    actor_kind: ActorKind,
    provenance_id: ProvenanceId,
    history_incarnation: u64,
    fields: Vec<SymbolicEventField>,
    enum_variant_names: riffdb_catalog::ContractEnumVariantNames,
}

impl SymbolicEvent {
    pub(crate) fn from_catalog(value: &SymbolicEventEnvelope) -> Self {
        Self {
            event_id: value.event_id(),
            event_name: value.event_name().to_owned(),
            writer_contract_version: value.writer_contract_version(),
            writer_plan_hash: value.writer_plan_hash(),
            command_name: value.command_name().to_owned(),
            request_id: value.request_id(),
            root_request_id: value.root_request_id(),
            causing_event_id: value.causing_event_id(),
            occurred_at: value.occurred_at(),
            actor_kind: value.actor_kind(),
            provenance_id: value.provenance_id(),
            history_incarnation: value.history_incarnation(),
            fields: value
                .fields()
                .iter()
                .map(SymbolicEventField::from_catalog)
                .collect(),
            enum_variant_names: value.enum_variant_names().clone(),
        }
    }
    pub(crate) const fn with_released_positions(
        mut self,
        event_id: EventId,
        causing_event_id: Option<EventId>,
    ) -> Self {
        self.event_id = event_id;
        self.causing_event_id = causing_event_id;
        self
    }

    /// Returns authoritative event identity.
    #[must_use]
    pub const fn event_id(&self) -> EventId {
        self.event_id
    }
    /// Borrows the event name.
    #[must_use]
    pub fn event_name(&self) -> &str {
        &self.event_name
    }
    /// Returns writer contract version.
    #[must_use]
    pub const fn writer_contract_version(&self) -> ContractVersion {
        self.writer_contract_version
    }
    /// Returns writer plan hash.
    #[must_use]
    pub const fn writer_plan_hash(&self) -> PlanHash {
        self.writer_plan_hash
    }
    /// Borrows originating command name.
    #[must_use]
    pub fn command_name(&self) -> &str {
        &self.command_name
    }
    /// Returns originating request identity.
    #[must_use]
    pub const fn request_id(&self) -> RequestId {
        self.request_id
    }
    /// Returns root correlation identity.
    #[must_use]
    pub const fn root_request_id(&self) -> RequestId {
        self.root_request_id
    }
    /// Returns optional causing event.
    #[must_use]
    pub const fn causing_event_id(&self) -> Option<EventId> {
        self.causing_event_id
    }
    /// Returns deterministic occurrence time.
    #[must_use]
    pub const fn occurred_at(&self) -> Timestamp {
        self.occurred_at
    }
    /// Returns non-identifying actor class.
    #[must_use]
    pub const fn actor_kind(&self) -> ActorKind {
        self.actor_kind
    }
    /// Returns opaque provenance identity.
    #[must_use]
    pub const fn provenance_id(&self) -> ProvenanceId {
        self.provenance_id
    }
    /// Returns restore fence.
    #[must_use]
    pub const fn history_incarnation(&self) -> u64 {
        self.history_incarnation
    }
    /// Borrows only explicitly selected payload fields.
    #[must_use]
    pub fn fields(&self) -> &[SymbolicEventField] {
        &self.fields
    }

    /// Resolves one canonical enum identity through the event's active schema.
    #[must_use]
    pub fn enum_variant_name(&self, type_id: u32, variant_id: u32) -> Option<&str> {
        self.enum_variant_names
            .get(&(type_id, variant_id))
            .map(String::as_str)
    }
}

/// One upper-fenced replay page.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventPage {
    items: Vec<SymbolicEvent>,
    next_cursor: Option<crate::CursorToken>,
    observed_upper: Option<EventId>,
    history_incarnation: u64,
    disposition: EventPageDisposition,
}

/// Closed result class for bounded symbolic event replay.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventPageDisposition {
    /// The visible limit or frozen route end produced an ordinary page.
    Page,
    /// Hidden/irrelevant candidate work reached its fixed ceiling.
    BoundedProgress,
}

impl EventPage {
    /// Borrows selected events in exact partition order.
    #[must_use]
    pub fn items(&self) -> &[SymbolicEvent] {
        &self.items
    }
    /// Returns the opaque continuation.
    #[must_use]
    pub const fn next_cursor(&self) -> Option<crate::CursorToken> {
        self.next_cursor
    }
    /// Returns the captured inclusive route frontier.
    #[must_use]
    pub const fn observed_upper(&self) -> Option<EventId> {
        self.observed_upper
    }
    /// Returns the restore fence.
    #[must_use]
    pub const fn history_incarnation(&self) -> u64 {
        self.history_incarnation
    }
    /// Returns the inference-safe bounded-work class.
    #[must_use]
    pub const fn disposition(&self) -> EventPageDisposition {
        self.disposition
    }
}

/// Successful replay result.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplayEventsResult(EventPage);
impl ReplayEventsResult {
    /// Borrows the complete page.
    #[must_use]
    pub const fn page(&self) -> &EventPage {
        &self.0
    }
}

/// Successful unary tail result.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TailEventsResult {
    page: EventPage,
    wait_timed_out: bool,
}
impl TailEventsResult {
    /// Borrows the complete page.
    #[must_use]
    pub const fn page(&self) -> &EventPage {
        &self.page
    }
    /// Reports whether the wait elapsed without a matching event.
    #[must_use]
    pub const fn wait_timed_out(&self) -> bool {
        self.wait_timed_out
    }
}

/// Lower checked replay request including the catalog-owned partition proof.
pub struct AuthoritativeEventReplayRequest {
    replay: ResolvedEventReplay,
    position: EventReplayPosition,
    limit: PageLimit,
    history_incarnation: u64,
    policy: PolicyScopedView,
    protected_work: Option<ProtectedEventReplayWorkParams>,
}

/// Request-local budget and timestamp parameters for a policy-filtered replay.
pub struct ProtectedEventReplayWorkParams {
    observed_at: Timestamp,
    remaining_hidden: u16,
    seek: Option<EventId>,
}

impl ProtectedEventReplayWorkParams {
    /// Decomposes the protected replay budget and seek parameters.
    #[must_use]
    pub const fn into_parts(self) -> (Timestamp, u16, Option<EventId>) {
        (self.observed_at, self.remaining_hidden, self.seek)
    }
}

/// Closed lower replay work disposition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AuthoritativeEventReplayDisposition {
    /// Visible limit or frozen exact end was reached.
    Page,
    /// Candidate work ceiling was reached; caller may resume opaquely.
    BoundedProgress,
}

/// Positions safe to report to the protected replay caller.
pub struct ReleasedReplayEventPositions {
    /// Rank of this event in its commit.
    pub event_id: EventId,
    /// Rank of the causal event when current policy permits it.
    pub causing_event_id: Option<EventId>,
}

/// One lower symbolic page or a transaction-current authority change.
pub enum AuthoritativeEventReplayPage {
    /// Checked page plus its inference-safe work class.
    Page {
        /// Symbolic events already filtered inside the authoritative snapshot.
        page: riffdb_catalog::SymbolicEventReplayPage,
        /// Whether the fixed candidate-work ceiling stopped the scan.
        disposition: AuthoritativeEventReplayDisposition,
        /// Checked release IDs in the same order as the protected page's items.
        released_ids: Option<Vec<ReleasedReplayEventPositions>>,
        /// Actual work consumed in this server-side request.
        hidden_work: u16,
    },
    /// The storage safe point found stale or revoked authority.
    AuthorizationChanged,
}

impl AuthoritativeEventReplayPage {
    /// Creates an unrestricted lower page.
    #[must_use]
    pub const fn unrestricted(page: riffdb_catalog::SymbolicEventReplayPage) -> Self {
        Self::Page {
            page,
            disposition: AuthoritativeEventReplayDisposition::Page,
            released_ids: None,
            hidden_work: 0,
        }
    }

    /// Creates a protected lower page.
    #[must_use]
    pub const fn protected(
        page: riffdb_catalog::SymbolicEventReplayPage,
        disposition: AuthoritativeEventReplayDisposition,
        released_ids: Vec<ReleasedReplayEventPositions>,
        hidden_work: u16,
    ) -> Self {
        Self::Page {
            page,
            disposition,
            released_ids: Some(released_ids),
            hidden_work,
        }
    }

    /// Consumes the lower response.
    #[must_use]
    pub fn into_parts(
        self,
    ) -> Option<(
        riffdb_catalog::SymbolicEventReplayPage,
        AuthoritativeEventReplayDisposition,
        Option<Vec<ReleasedReplayEventPositions>>,
        u16,
    )> {
        match self {
            Self::Page {
                page,
                disposition,
                released_ids,
                hidden_work,
            } => Some((page, disposition, released_ids, hidden_work)),
            Self::AuthorizationChanged => None,
        }
    }
}

impl AuthoritativeEventReplayRequest {
    /// Creates one replay request governed by a resolved [`PolicyScopedView`].
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub const fn new(
        replay: ResolvedEventReplay,
        position: EventReplayPosition,
        limit: PageLimit,
        history_incarnation: u64,
        policy: PolicyScopedView,
        protected_work: Option<(Timestamp, u16, Option<EventId>)>,
    ) -> Self {
        let protected_work = match protected_work {
            Some((observed_at, remaining_hidden, seek)) => Some(ProtectedEventReplayWorkParams {
                observed_at,
                remaining_hidden,
                seek,
            }),
            None => None,
        };
        Self {
            replay,
            position,
            limit,
            history_incarnation,
            policy,
            protected_work,
        }
    }

    /// Decomposes the move-only request for one blocking storage call.
    #[must_use]
    pub fn into_parts(
        self,
    ) -> (
        ResolvedEventReplay,
        EventReplayPosition,
        PageLimit,
        u64,
        PolicyScopedView,
        Option<ProtectedEventReplayWorkParams>,
    ) {
        (
            self.replay,
            self.position,
            self.limit,
            self.history_incarnation,
            self.policy,
            self.protected_work,
        )
    }
}

impl std::fmt::Debug for AuthoritativeEventReplayRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("AuthoritativeEventReplayRequest([CHECKED])")
    }
}

impl EventServiceApplication for RiffDbService {
    fn describe_event(
        &self,
        context: RequestContext,
        request: DescribeEventRequest,
    ) -> ServiceFuture<'_, DescribeEventResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::DescribeEvent,
            ingress,
            async move { describe_event(service, context, request).await },
        )
    }

    fn replay_events(
        &self,
        context: RequestContext,
        request: ReplayEventsRequest,
    ) -> ServiceFuture<'_, ReplayEventsResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::ReplayEvents,
            ingress,
            async move { replay_events(service, context, request).await },
        )
    }

    fn tail_events(
        &self,
        context: RequestContext,
        request: TailEventsRequest,
    ) -> ServiceFuture<'_, TailEventsResult> {
        let service = Arc::clone(&self.inner);
        let ingress = context.ingress();
        self.spawn_operation(
            context.control().fork(),
            ServiceOperationV1::TailEvents,
            ingress,
            async move { tail_events(service, context, request).await },
        )
    }
}

async fn prepare_catalog(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    operation: ServiceOperationV1,
) -> ServiceResult<riffdb_catalog::ActiveCatalogSnapshot> {
    match wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        service
            .providers
            .catalog
            .prepare_active_catalog(context.control()),
    )
    .await
    {
        Ok(Ok(Some(catalog))) => Ok(catalog),
        Ok(Ok(None)) => Err(PublicError::storage_unavailable().into()),
        Ok(Err(error)) if error.kind() == riffdb_catalog::CatalogErrorKind::Storage => {
            Err(PublicError::storage_unavailable().into())
        }
        Ok(Err(_)) => Err(service.internal_failure(operation, InternalDefect::ProofMismatch)),
        Err(ControlledWaitError::Cancelled) => Err(ServiceFailure::Cancelled),
        Err(ControlledWaitError::DeadlineExceeded) => Err(ServiceFailure::DeadlineExceeded),
    }
}

type ProtectedEventBinding = (
    (riffdb_types::CapabilityId, std::num::NonZeroU64),
    riffdb_types::CapabilityRowPolicyGrantV1,
);

type ObservedCatalogIdentity = (
    riffdb_types::ContractLineage,
    riffdb_types::ContractVersion,
    riffdb_types::ContractBundleHash,
);

fn catalog_identity(catalog: &riffdb_catalog::ActiveCatalogSnapshot) -> ObservedCatalogIdentity {
    let pointer = catalog.pointer();
    (
        pointer.lineage().clone(),
        pointer.contract_version(),
        pointer.bundle_hash(),
    )
}

fn extract_protected_event_binding(
    authorization: &AuthorizedOperation,
) -> Option<ProtectedEventBinding> {
    authorization
        .internal_row_policy_authority()
        .map(|authority| {
            (
                authorization.internal_capability_identity(),
                authority.internal_grant().clone(),
            )
        })
}

fn event_read_policy_request(
    service: &RiffDbServiceInner,
    operation: ServiceOperationV1,
    catalog: &riffdb_catalog::ActiveCatalogSnapshot,
    requested_limit: std::num::NonZeroU16,
) -> ServiceResult<OperationRequest> {
    let pointer = catalog.pointer();
    match operation {
        ServiceOperationV1::ReplayEvents => Ok(OperationRequest::replay_events(
            pointer.lineage().clone(),
            pointer.contract_version(),
            requested_limit,
        )),
        ServiceOperationV1::TailEvents => Ok(OperationRequest::tail_events(
            pointer.lineage().clone(),
            pointer.contract_version(),
            requested_limit,
        )),
        _ => Err(service.internal_failure(operation, InternalDefect::ProofMismatch)),
    }
}

async fn prepare_catalog_for_active_invocation(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    operation: ServiceOperationV1,
    initial_identity: &ObservedCatalogIdentity,
    protected: bool,
) -> ServiceResult<riffdb_catalog::ActiveCatalogSnapshot> {
    let catalog = match prepare_catalog(service, context, operation).await {
        Ok(catalog) => catalog,
        Err(ServiceFailure::Cancelled) => {
            return Err(
                finish_controlled(service, context, begun, ControlledWaitError::Cancelled).await,
            );
        }
        Err(ServiceFailure::DeadlineExceeded) => {
            return Err(finish_controlled(
                service,
                context,
                begun,
                ControlledWaitError::DeadlineExceeded,
            )
            .await);
        }
        Err(failure) => return Err(finish_failure(service, context, begun, failure).await),
    };
    let (initial_lineage, initial_version, initial_hash) = initial_identity;
    if catalog.pointer().lineage() != initial_lineage
        || (protected
            && catalog
                .serving_window_exact_bundle(*initial_version, *initial_hash)
                .is_none())
    {
        let failure = PublicError::contract_mismatch(catalog.pointer().contract_version()).into();
        return Err(finish_failure(service, context, begun, failure).await);
    }
    Ok(catalog)
}

async fn describe_event(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    request: DescribeEventRequest,
) -> ServiceResult<DescribeEventResult> {
    const OPERATION: ServiceOperationV1 = ServiceOperationV1::DescribeEvent;
    let catalog = prepare_catalog(&service, &context, OPERATION).await?;
    let pointer = catalog.pointer();
    let begun = service
        .begin_invocation(
            &context,
            OperationRequest::describe_event(pointer.lineage().clone(), pointer.contract_version()),
            ServiceAuditTargetMap::symbolic_query(
                pointer.lineage().clone(),
                pointer.contract_version(),
            )
            .map_err(|_| service.internal_failure(OPERATION, InternalDefect::ProofMismatch))?,
            AuditScope::StandardRead,
        )
        .await?;
    let authorization = begun.reauthorize(&service, &context).await?;
    if !valid_event_authorization(&service, &authorization, OPERATION, false) {
        let failure = service.internal_failure(OPERATION, InternalDefect::ProofMismatch);
        return Err(finish_failure(&service, &context, &begun, failure).await);
    }
    let result = catalog.describe_event(request.event_name()).map_or(
        DescribeEventResult::NotFound,
        |descriptor| {
            DescribeEventResult::Found(EventDescriptor::from_catalog(
                pointer.lineage().clone(),
                pointer.contract_version(),
                pointer.bundle_hash(),
                descriptor,
            ))
        },
    );
    if let Err(failure) = ensure_response_budget(&result) {
        return Err(finish_failure(&service, &context, &begun, failure).await);
    }
    finish_success(&service, &context, &begun).await?;
    Ok(result)
}

async fn replay_events(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    request: ReplayEventsRequest,
) -> ServiceResult<ReplayEventsResult> {
    execute_event_read(service, context, request, None)
        .await
        .map(|(page, _)| ReplayEventsResult(page))
}

async fn tail_events(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    request: TailEventsRequest,
) -> ServiceResult<TailEventsResult> {
    let maximum_wait = request.maximum_wait();
    let (page, wait_timed_out) =
        execute_event_read(service, context, request.replay, Some(maximum_wait)).await?;
    Ok(TailEventsResult {
        page,
        wait_timed_out,
    })
}

async fn execute_event_read(
    service: Arc<RiffDbServiceInner>,
    context: RequestContext,
    request: ReplayEventsRequest,
    tail_wait: Option<Duration>,
) -> ServiceResult<(EventPage, bool)> {
    let operation = if tail_wait.is_some() {
        ServiceOperationV1::TailEvents
    } else {
        ServiceOperationV1::ReplayEvents
    };
    check_incarnation(&service, request.observed_history_incarnation())?;
    let mut catalog = prepare_catalog(&service, &context, operation).await?;
    let initial_identity = catalog_identity(&catalog);
    let requested_limit = request.page().limit().get();
    let policy_request = event_read_policy_request(&service, operation, &catalog, requested_limit)?;
    let begun = service
        .begin_invocation(
            &context,
            policy_request,
            ServiceAuditTargetMap::symbolic_query(initial_identity.0.clone(), initial_identity.1)
                .map_err(|_| service.internal_failure(operation, InternalDefect::ProofMismatch))?,
            AuditScope::Intrinsic,
        )
        .await?;
    if !valid_event_authorization(&service, begun.initial_authorization(), operation, true) {
        let failure = service.internal_failure(operation, InternalDefect::ProofMismatch);
        return Err(finish_failure(&service, &context, &begun, failure).await);
    }

    let initial_protected_binding = extract_protected_event_binding(begun.initial_authorization());
    let replay_policy_binding =
        initial_protected_binding
            .as_ref()
            .map(|((capability_id, revision), grant)| {
                EventReplayPolicyBinding::new(
                    *capability_id,
                    *revision,
                    grant.application_role_hash(),
                )
            });
    let protected = replay_policy_binding.is_some();
    let lookup = EventReplayCursorLookup::new(
        initial_identity.0.clone(),
        initial_identity.1,
        initial_identity.2,
        request.selection().clone(),
        request.page().limit(),
        replay_policy_binding.clone(),
    );
    let cursor_state = match request.page().cursor() {
        Some(token) => match service.cursors.resolve_event_replay(
            token,
            context.principal().principal_id(),
            &lookup,
        ) {
            Ok(state) => Some(state),
            Err(CursorAccessError::InvalidCursor) => {
                return Err(finish_failure(&service, &context, &begun, invalid_cursor()).await);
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
        },
        None => None,
    };
    let authorized_limit =
        effective_limit(request.page().limit(), begun.initial_authorization())
            .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
    let initial_limit = cursor_state.as_ref().map_or(authorized_limit, |state| {
        min_page_limit(authorized_limit, state.effective_limit())
    });
    let mut position = cursor_state.as_ref().map_or(
        EventReplayPosition::Initial {
            after: request.after(),
        },
        |state| state.position(),
    );
    // ADR-0116, last released position: a protected page reports the last
    // event it releases, or else the position this caller resumed from, and
    // never a position reached by scanning past events the caller cannot see.
    let resumed_upper = cursor_state
        .as_ref()
        .map_or(request.after(), |state| state.reported_upper());

    let _subscriber_lease = match tail_wait {
        Some(_) => match service.reserve_commit_subscriber() {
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
        },
        None => None,
    };
    let mut tail_source = match tail_wait {
        Some(_) => Some(
            establish_tail_source(
                &service,
                &context,
                &begun,
                request.after().map(EventId::commit_sequence),
            )
            .await?,
        ),
        None => None,
    };
    let tail_deadline =
        match tail_wait {
            Some(wait) => Some(Instant::now().checked_add(wait).ok_or_else(|| {
                service.internal_failure(operation, InternalDefect::ProofMismatch)
            })?),
            None => None,
        };
    let mut route_pages = 0_u16;
    #[cfg(feature = "test-fixtures")]
    let mut remaining_hidden =
        riffdb_policy::ceiling_fixture::effective_event_hidden_ceiling(EVENT_HIDDEN_WORK_CEILING);
    #[cfg(not(feature = "test-fixtures"))]
    let mut remaining_hidden = EVENT_HIDDEN_WORK_CEILING;
    let mut pending_seek = if protected && cursor_state.is_none() {
        request.after()
    } else {
        None
    };

    loop {
        route_pages += 1;
        let (lower_page, return_limit, disposition, released_ids, hidden_work) = read_event_page(
            &service,
            &context,
            &begun,
            &mut catalog,
            &initial_identity,
            initial_protected_binding.as_ref(),
            requested_limit,
            request.selection(),
            position,
            initial_limit,
            remaining_hidden,
            pending_seek,
            operation,
        )
        .await?;
        remaining_hidden = remaining_hidden
            .checked_sub(hidden_work)
            .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
        let mut items = lower_page
            .items()
            .iter()
            .map(SymbolicEvent::from_catalog)
            .collect::<Vec<_>>();
        if let Some(released_ids) = released_ids {
            if !protected || released_ids.len() != items.len() {
                let failure = service.internal_failure(operation, InternalDefect::ProofMismatch);
                return Err(finish_failure(&service, &context, &begun, failure).await);
            }
            for (item, released) in items.iter_mut().zip(released_ids) {
                if released.event_id.commit_sequence() != item.event_id.commit_sequence()
                    || released.event_id.event_ordinal() > item.event_id.event_ordinal()
                {
                    let failure =
                        service.internal_failure(operation, InternalDefect::ProofMismatch);
                    return Err(finish_failure(&service, &context, &begun, failure).await);
                }
                item.event_id = released.event_id;
                item.causing_event_id = released.causing_event_id;
            }
        } else if protected {
            let failure = service.internal_failure(operation, InternalDefect::ProofMismatch);
            return Err(finish_failure(&service, &context, &begun, failure).await);
        }
        if items.len() > usize::from(return_limit.get().get()) {
            let failure = service.internal_failure(operation, InternalDefect::ProofMismatch);
            return Err(finish_failure(&service, &context, &begun, failure).await);
        }

        let reached_tail_limit = tail_source.is_some() && route_pages == MAX_EVENT_TAIL_ROUTE_PAGES;
        if !items.is_empty()
            || tail_source.is_none()
            || disposition == AuthoritativeEventReplayDisposition::BoundedProgress
            || reached_tail_limit
        {
            // For protected replay only the lower scan can certify hidden
            // progress and supply its continuation. Ordinary wakeups cannot.
            let disposition = if !protected && reached_tail_limit && items.is_empty() {
                AuthoritativeEventReplayDisposition::BoundedProgress
            } else {
                disposition
            };
            let observed_upper = if protected {
                #[cfg(feature = "test-fixtures")]
                let leak_upper = riffdb_policy::leak_fixture::is_armed(
                    context.principal().principal_id(),
                    riffdb_policy::leak_fixture::LeakClassFixtureV1::ReplayObservedUpper,
                );
                #[cfg(not(feature = "test-fixtures"))]
                let leak_upper = false;
                if leak_upper {
                    lower_page.observed_upper()
                } else {
                    items.last().map(SymbolicEvent::event_id).or(resumed_upper)
                }
            } else {
                lower_page.observed_upper()
            };
            let publish_pointer = catalog.pointer();
            let publish_lookup = EventReplayCursorLookup::new(
                publish_pointer.lineage().clone(),
                publish_pointer.contract_version(),
                publish_pointer.bundle_hash(),
                request.selection().clone(),
                request.page().limit(),
                replay_policy_binding,
            );
            let page = publish_event_page(
                &service,
                &context,
                &begun,
                publish_lookup,
                lower_page,
                items,
                observed_upper,
                return_limit,
                disposition,
            )
            .await?;
            return Ok((page, false));
        }

        if let Some(continuation) = lower_page.continuation() {
            position = EventReplayPosition::Continue(continuation);
            pending_seek = None;
            continue;
        }

        let observed_upper = lower_page.observed_upper();
        if pending_seek.is_some_and(|seek| {
            observed_upper.is_some_and(|upper| upper.commit_sequence() >= seek.commit_sequence())
        }) {
            pending_seek = None;
        }
        let deadline = tail_deadline
            .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
        let source = tail_source
            .as_mut()
            .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
        match wait_for_tail_notification(
            context.control(),
            service.providers.deadline_scheduler.as_ref(),
            deadline,
            source.next(),
        )
        .await
        {
            Ok(Ok(AuthoritativeCommitNotification::Advanced(_))) => {
                catalog = prepare_catalog_for_active_invocation(
                    &service,
                    &context,
                    &begun,
                    operation,
                    &initial_identity,
                    protected,
                )
                .await?;
                position = EventReplayPosition::Initial {
                    after: observed_upper,
                };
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
            Ok(Ok(AuthoritativeCommitNotification::CutoverDrain))
            | Err(TailWaitError::MaximumWait) => {
                catalog = prepare_catalog_for_active_invocation(
                    &service,
                    &context,
                    &begun,
                    operation,
                    &initial_identity,
                    protected,
                )
                .await?;
                let current_policy_request =
                    match event_read_policy_request(&service, operation, &catalog, requested_limit)
                    {
                        Ok(req) => req,
                        Err(failure) => {
                            return Err(finish_failure(&service, &context, &begun, failure).await);
                        }
                    };
                let authorization = begun
                    .reauthorize_request(&service, &context, current_policy_request)
                    .await?;
                if !valid_event_authorization(&service, &authorization, operation, true) {
                    return Err(begun.finish_authorization_denial(&service, &context).await);
                }
                if extract_protected_event_binding(&authorization).as_ref()
                    != initial_protected_binding.as_ref()
                {
                    return Err(begun.finish_authorization_denial(&service, &context).await);
                }
                let page = EventPage {
                    items: Vec::new(),
                    next_cursor: None,
                    observed_upper: if protected {
                        #[cfg(feature = "test-fixtures")]
                        let leak_upper = riffdb_policy::leak_fixture::is_armed(
                            context.principal().principal_id(),
                            riffdb_policy::leak_fixture::LeakClassFixtureV1::ReplayObservedUpper,
                        );
                        #[cfg(not(feature = "test-fixtures"))]
                        let leak_upper = false;
                        if leak_upper {
                            observed_upper
                        } else {
                            resumed_upper
                        }
                    } else {
                        observed_upper
                    },
                    history_incarnation: service.identity.history_incarnation(),
                    disposition: EventPageDisposition::Page,
                };
                if let Err(failure) = ensure_response_budget(&page) {
                    return Err(finish_failure(&service, &context, &begun, failure).await);
                }
                finish_success(&service, &context, &begun).await?;
                return Ok((page, true));
            }
        }
    }
}

async fn establish_tail_source(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    after: Option<riffdb_types::CommitSequence>,
) -> ServiceResult<Box<dyn CommitNotificationSource>> {
    let permit = match wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        service
            .providers
            .authoritative
            .reserve_subscribe_to_commits(context.control()),
    )
    .await
    {
        Ok(Ok(permit)) => permit,
        Ok(Err(error)) => {
            return Err(finish_admission(service, context, begun, error).await);
        }
        Err(error) => {
            return Err(finish_controlled(service, context, begun, error).await);
        }
    };
    let authorization = begun.reauthorize(service, context).await?;
    if !valid_event_authorization(
        service,
        &authorization,
        ServiceOperationV1::TailEvents,
        true,
    ) {
        let failure = service.internal_failure(
            ServiceOperationV1::TailEvents,
            InternalDefect::ProofMismatch,
        );
        return Err(finish_failure(service, context, begun, failure).await);
    }
    let lower_request = AuthoritativeCommitSubscriptionRequest::new(after, PageLimit::default())
        .map_err(|_| {
            service.internal_failure(
                ServiceOperationV1::TailEvents,
                InternalDefect::ProofMismatch,
            )
        })?;
    let receipt = match permit.submit(lower_request) {
        Ok(receipt) => receipt,
        Err(error) => {
            return Err(finish_admission(service, context, begun, error).await);
        }
    };
    let source = match wait_with_control(
        context.control(),
        service.providers.deadline_scheduler.as_ref(),
        receipt,
    )
    .await
    {
        Ok(Ok(Ok(source))) => source,
        Ok(Ok(Err(error))) => {
            let failure = map_authoritative(service, ServiceOperationV1::TailEvents, error);
            return Err(finish_failure(service, context, begun, failure).await);
        }
        Ok(Err(PortDriverStopped)) => {
            let failure = service.internal_failure(
                ServiceOperationV1::TailEvents,
                InternalDefect::ProofMismatch,
            );
            return Err(finish_failure(service, context, begun, failure).await);
        }
        Err(error) => {
            return Err(finish_controlled(service, context, begun, error).await);
        }
    };
    Ok(source)
}

#[allow(clippy::too_many_arguments)]
async fn read_event_page(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    catalog: &mut riffdb_catalog::ActiveCatalogSnapshot,
    initial_identity: &ObservedCatalogIdentity,
    initial_protected_binding: Option<&ProtectedEventBinding>,
    requested_limit: std::num::NonZeroU16,
    selection: &EventSelection,
    position: EventReplayPosition,
    maximum_limit: PageLimit,
    remaining_hidden: u16,
    seek: Option<EventId>,
    operation: ServiceOperationV1,
) -> ServiceResult<(
    riffdb_catalog::SymbolicEventReplayPage,
    PageLimit,
    AuthoritativeEventReplayDisposition,
    Option<Vec<ReleasedReplayEventPositions>>,
    u16,
)> {
    const MAX_CATALOG_REBIND_RETRIES: u8 = 4;
    for attempt in 0..=MAX_CATALOG_REBIND_RETRIES {
        let prior_identity = catalog_identity(catalog);
        let resolved = match catalog.resolve_event_replay(
            selection.event_name(),
            selection
                .partition()
                .iter()
                .map(|component| (component.name(), component.value().clone())),
            selection.selected_fields().iter().map(String::as_str),
        ) {
            Ok(resolved) => resolved,
            Err(error) => {
                return Err(
                    finish_failure(service, context, begun, map_event_selection(error)).await,
                );
            }
        };
        let permit = match wait_with_control(
            context.control(),
            service.providers.deadline_scheduler.as_ref(),
            service
                .providers
                .authoritative
                .reserve_replay_events(context.control()),
        )
        .await
        {
            Ok(Ok(permit)) => permit,
            Ok(Err(error)) => return Err(finish_admission(service, context, begun, error).await),
            Err(error) => return Err(finish_controlled(service, context, begun, error).await),
        };
        let current_policy_request =
            match event_read_policy_request(service, operation, catalog, requested_limit) {
                Ok(req) => req,
                Err(failure) => return Err(finish_failure(service, context, begun, failure).await),
            };
        let authorization = begun
            .reauthorize_request(service, context, current_policy_request.clone())
            .await?;
        if !valid_event_authorization(service, &authorization, operation, true) {
            let failure = service.internal_failure(operation, InternalDefect::ProofMismatch);
            return Err(finish_failure(service, context, begun, failure).await);
        }
        let current_limit = effective_limit(maximum_limit, &authorization)
            .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
        let protected_binding = extract_protected_event_binding(&authorization);
        if protected_binding.as_ref() != initial_protected_binding {
            return Err(begun.finish_authorization_denial(service, context).await);
        }
        let entities = match replay_policy_entities(catalog, selection.event_name()) {
            Ok(entities) => entities,
            Err(failure) => {
                return Err(finish_failure(service, context, begun, failure).await);
            }
        };
        let (authorities, token) = match resolve_event_replay_row_authorities(
            &authorization,
            catalog.bundle().bundle(),
            &entities,
        ) {
            Ok(resolved) => resolved,
            Err(error) => {
                let failure = service.row_policy_resolution_failure(operation, error);
                return Err(finish_failure(service, context, begun, failure).await);
            }
        };
        let policy = PolicyScopedView::new(authorities, token)
            .with_lineage_materialization(catalog.active_lineage_materialization());
        let protected_work = if protected_binding.is_some() {
            if !policy.has_row_policy_grant() {
                let failure = service.internal_failure(operation, InternalDefect::ProofMismatch);
                return Err(finish_failure(service, context, begun, failure).await);
            }
            let observed_at = match service.providers.consumer_clock.as_ref() {
                Some(clock) => match clock.now() {
                    Ok(now) => now,
                    Err(_) => {
                        return Err(finish_failure(
                            service,
                            context,
                            begun,
                            PublicError::storage_unavailable().into(),
                        )
                        .await);
                    }
                },
                None => {
                    let failure =
                        service.internal_failure(operation, InternalDefect::ProofMismatch);
                    return Err(finish_failure(service, context, begun, failure).await);
                }
            };
            Some((observed_at, remaining_hidden, seek))
        } else {
            if policy.has_row_policy_grant() {
                let failure = service.internal_failure(operation, InternalDefect::ProofMismatch);
                return Err(finish_failure(service, context, begun, failure).await);
            }
            None
        };
        let lower_request = AuthoritativeEventReplayRequest::new(
            resolved,
            position,
            current_limit,
            service.identity.history_incarnation(),
            policy,
            protected_work,
        );
        let receipt = match permit.submit(lower_request) {
            Ok(receipt) => receipt,
            Err(error) => return Err(finish_admission(service, context, begun, error).await),
        };
        let lower = match wait_with_control(
            context.control(),
            service.providers.deadline_scheduler.as_ref(),
            receipt,
        )
        .await
        {
            Ok(Ok(Ok(page))) => page,
            Ok(Ok(Err(AuthoritativeReadError::Integrity)))
                if attempt < MAX_CATALOG_REBIND_RETRIES =>
            {
                let fresh = prepare_catalog_for_active_invocation(
                    service,
                    context,
                    begun,
                    operation,
                    initial_identity,
                    initial_protected_binding.is_some(),
                )
                .await?;
                if catalog_identity(&fresh) != prior_identity {
                    *catalog = fresh;
                    continue;
                }
                let failure =
                    map_authoritative(service, operation, AuthoritativeReadError::Integrity);
                return Err(finish_failure(service, context, begun, failure).await);
            }
            Ok(Ok(Err(error))) => {
                let failure = map_authoritative(service, operation, error);
                return Err(finish_failure(service, context, begun, failure).await);
            }
            Ok(Err(PortDriverStopped)) => {
                let failure = service.internal_failure(operation, InternalDefect::ProofMismatch);
                return Err(finish_failure(service, context, begun, failure).await);
            }
            Err(error) => return Err(finish_controlled(service, context, begun, error).await),
        };
        let return_authorization = begun
            .reauthorize_request(service, context, current_policy_request)
            .await?;
        if !valid_event_authorization(service, &return_authorization, operation, true) {
            return Err(begun.finish_authorization_denial(service, context).await);
        }
        let return_binding = extract_protected_event_binding(&return_authorization);
        if protected_binding != return_binding {
            return Err(begun.finish_authorization_denial(service, context).await);
        }
        let return_limit = effective_limit(current_limit, &return_authorization)
            .ok_or_else(|| service.internal_failure(operation, InternalDefect::ProofMismatch))?;
        let Some((lower_page, disposition, released_ids, hidden_work)) = lower.into_parts() else {
            return Err(begun.finish_authorization_denial(service, context).await);
        };
        return Ok((
            lower_page,
            return_limit,
            disposition,
            released_ids,
            hidden_work,
        ));
    }
    let failure = PublicError::storage_unavailable().into();
    Err(finish_failure(service, context, begun, failure).await)
}

fn replay_policy_entities(
    catalog: &riffdb_catalog::ActiveCatalogSnapshot,
    event_name: &str,
) -> ServiceResult<Vec<riffdb_types::EntityTypeId>> {
    let event = catalog
        .bundle()
        .bundle()
        .schema()
        .events()
        .iter()
        .find(|event| event.name() == event_name)
        .ok_or_else(PublicError::storage_unavailable)?;
    Ok(event
        .policy_anchor()
        .map(|anchor| vec![anchor.source_entity()])
        .unwrap_or_default())
}

#[allow(clippy::too_many_arguments)]
async fn publish_event_page(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    lookup: EventReplayCursorLookup,
    lower_page: riffdb_catalog::SymbolicEventReplayPage,
    items: Vec<SymbolicEvent>,
    observed_upper: Option<EventId>,
    return_limit: PageLimit,
    disposition: AuthoritativeEventReplayDisposition,
) -> ServiceResult<EventPage> {
    let cursor_guard = match lower_page.continuation() {
        Some(continuation) => {
            let guard = match service.cursors.register_event_replay_unpublished(
                context.principal().principal_id(),
                lookup,
                EventReplayCursorState::new(
                    EventReplayPosition::Continue(continuation),
                    return_limit,
                )
                .reporting(observed_upper),
            ) {
                Ok(guard) => guard,
                Err(_) => {
                    return Err(finish_failure(
                        service,
                        context,
                        begun,
                        PublicError::storage_unavailable().into(),
                    )
                    .await);
                }
            };
            Some(guard)
        }
        None => None,
    };
    let page = EventPage {
        items,
        next_cursor: cursor_guard
            .as_ref()
            .map(crate::CursorPublicationGuard::token),
        observed_upper,
        history_incarnation: service.identity.history_incarnation(),
        disposition: match disposition {
            AuthoritativeEventReplayDisposition::Page => EventPageDisposition::Page,
            AuthoritativeEventReplayDisposition::BoundedProgress => {
                EventPageDisposition::BoundedProgress
            }
        },
    };
    if let Err(failure) = ensure_response_budget(&page) {
        return Err(finish_failure(service, context, begun, failure).await);
    }
    finish_success(service, context, begun).await?;
    if let Some(guard) = cursor_guard {
        guard.publish();
    }
    Ok(page)
}

fn min_page_limit(left: PageLimit, right: PageLimit) -> PageLimit {
    if left <= right { left } else { right }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TailWaitError {
    Cancelled,
    RequestDeadline,
    MaximumWait,
}

pub(crate) async fn wait_for_tail_notification<F>(
    control: &crate::RequestControl,
    deadline_scheduler: &dyn crate::RequestDeadlineScheduler,
    maximum_wait_deadline: Instant,
    future: F,
) -> Result<F::Output, TailWaitError>
where
    F: Future,
{
    let mut future = Box::pin(future);
    let mut cancelled = Box::pin(control.cancelled());
    let mut request_deadline = deadline_scheduler.wait_until(control.deadline());
    let mut maximum_wait = deadline_scheduler.wait_until(maximum_wait_deadline);

    poll_fn(|context| {
        if control.is_cancelled() || Pin::as_mut(&mut cancelled).poll(context).is_ready() {
            return Poll::Ready(Err(TailWaitError::Cancelled));
        }
        if control.is_deadline_exceeded()
            || Pin::as_mut(&mut request_deadline).poll(context).is_ready()
        {
            return Poll::Ready(Err(TailWaitError::RequestDeadline));
        }
        if Instant::now() >= maximum_wait_deadline
            || Pin::as_mut(&mut maximum_wait).poll(context).is_ready()
        {
            return Poll::Ready(Err(TailWaitError::MaximumWait));
        }
        Pin::as_mut(&mut future).poll(context).map(Ok)
    })
    .await
}

fn check_incarnation(service: &RiffDbServiceInner, observed: Option<u64>) -> ServiceResult<()> {
    if observed.is_some_and(|value| value != service.identity.history_incarnation()) {
        Err(PublicError::history_incarnation_mismatch().into())
    } else {
        Ok(())
    }
}

fn map_event_selection(error: riffdb_catalog::EventReplayError) -> ServiceFailure {
    match error.kind() {
        EventReplayErrorKind::Materialization(
            EventMaterializationErrorKind::UnknownSymbol
            | EventMaterializationErrorKind::NotStreamable
            | EventMaterializationErrorKind::HardLimit,
        ) => invalid_selection(),
        EventReplayErrorKind::Materialization(
            EventMaterializationErrorKind::ContractMismatch {
                active_contract_version,
            },
        ) => PublicError::contract_mismatch(active_contract_version).into(),
        EventReplayErrorKind::Materialization(EventMaterializationErrorKind::Integrity)
        | EventReplayErrorKind::Integrity => PublicError::storage_unavailable().into(),
        EventReplayErrorKind::Storage(_) => PublicError::storage_unavailable().into(),
    }
}

fn invalid_selection() -> ServiceFailure {
    PublicError::validation(ValidationIssues::one(ValidationIssue::new(
        ValidationCode::InvalidValue,
        ValidationPath::root(),
    )))
    .into()
}

fn invalid_cursor() -> ServiceFailure {
    invalid_selection()
}

fn effective_limit(requested: PageLimit, authorization: &AuthorizedOperation) -> Option<PageLimit> {
    let requested = requested.get().get();
    let effective = authorization
        .obligations()
        .row_limit()
        .map_or(requested, |limit| requested.min(limit.get()));
    PageLimit::new(effective).ok()
}

fn valid_event_authorization(
    service: &RiffDbServiceInner,
    authorization: &AuthorizedOperation,
    operation: ServiceOperationV1,
    permits_limit: bool,
) -> bool {
    let obligations = authorization.obligations();
    let obligations_are_valid = match operation {
        ServiceOperationV1::DescribeEvent => {
            obligations.audit_class().is_none()
                && obligations.output_classification() == OutputClassification::PublicMetadata
                && obligations.partition_constraint().is_none()
                && obligations.field_mask().is_none()
                && obligations.row_limit().is_none()
        }
        ServiceOperationV1::ReplayEvents | ServiceOperationV1::TailEvents => {
            obligations.audit_class() == Some(AuditClass::AdministrativeRead)
                && obligations.output_classification()
                    == OutputClassification::AdministrativeRedactedData
                && obligations.effective_tenant_scope() == &TenantScope::Global
                && obligations.partition_constraint()
                    == Some(&PartitionConstraint::Filter(PartitionScopeV1::All))
                && obligations.field_mask().is_none()
                && (permits_limit || obligations.row_limit().is_none())
        }
        _ => false,
    };
    authorization.database_id() == service.identity.database_id()
        && authorization.environment() == service.identity.environment()
        && authorization.operation() == operation
        && obligations_are_valid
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
    if let Err(audit_failure) = begun
        .finish(
            service,
            context,
            ServiceAuditPhaseV1::Failed,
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

async fn finish_controlled(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    error: ControlledWaitError,
) -> ServiceFailure {
    let failure = match error {
        ControlledWaitError::Cancelled => ServiceFailure::Cancelled,
        ControlledWaitError::DeadlineExceeded => ServiceFailure::DeadlineExceeded,
    };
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

async fn finish_admission(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    begun: &BegunInvocation,
    error: PortAdmissionError,
) -> ServiceFailure {
    match error {
        PortAdmissionError::Cancelled => {
            finish_controlled(service, context, begun, ControlledWaitError::Cancelled).await
        }
        PortAdmissionError::DeadlineExceeded => {
            finish_controlled(
                service,
                context,
                begun,
                ControlledWaitError::DeadlineExceeded,
            )
            .await
        }
        PortAdmissionError::Unavailable | PortAdmissionError::Stopped => {
            finish_failure(
                service,
                context,
                begun,
                PublicError::storage_unavailable().into(),
            )
            .await
        }
    }
}

fn map_authoritative(
    service: &RiffDbServiceInner,
    operation: ServiceOperationV1,
    error: AuthoritativeReadError,
) -> ServiceFailure {
    match error {
        AuthoritativeReadError::Unavailable => PublicError::storage_unavailable().into(),
        AuthoritativeReadError::Cancelled => ServiceFailure::Cancelled,
        AuthoritativeReadError::DeadlineExceeded => ServiceFailure::DeadlineExceeded,
        AuthoritativeReadError::HistoryPruned => PublicError::history_pruned().into(),
        AuthoritativeReadError::ContractMismatch {
            active_contract_version,
        } => PublicError::contract_mismatch(active_contract_version).into(),
        AuthoritativeReadError::InvalidInput | AuthoritativeReadError::InvalidContinuation => {
            crate::validation_failure(ValidationCode::InvalidValue)
        }
        // A lower request defect or policy/plan defect answers only this
        // request as InternalDefect and never fails readiness (ADR-0428 decision 5).
        AuthoritativeReadError::RequestDefect | AuthoritativeReadError::Integrity => {
            service.internal_failure(operation, InternalDefect::ProofMismatch)
        }
        AuthoritativeReadError::StorageCorruption(cause) => {
            service.storage_corruption_failure(operation, cause)
        }
    }
}
