//! API-neutral administrative replication. Storage sources cannot authorize
//! releases, and transport adapters cannot bypass the fresh current-policy check.

use crate::{CurrentPolicyPort, RequestContext, RiffDbService, RiffDbServiceInner};
#[path = "replication_audit.rs"]
mod audit;
pub(crate) use audit::from_service_failure;
use riffdb_auth::AuthenticatedPrincipal;
use riffdb_policy::ReplicationDecision;
use std::{future::Future, pin::Pin, sync::Arc};

pub use riffdb_errors::ReplicationStreamErrorV3;
use riffdb_types::{DatabaseId, DualFrontier};
#[path = "replication_cutover.rs"]
mod cutover;
#[path = "replication_progress.rs"]
mod progress;
#[path = "replication_request.rs"]
mod request;
pub use cutover::{
    CutoverAttemptV1, CutoverPrepareRefusalClassV1, CutoverPrepareRefusalV1,
    CutoverStreamReportsV1, REPLICATION_PROTOCOL_REVISION,
};
pub use progress::{ReplicationFrame, ReplicationSourceHead};
#[path = "replication_statistics.rs"]
mod statistics;
pub use riffdb_auth::{
    ChangelogHistoryPointV3, HeldCutoverV1, PrimaryFenceRequestV1, PrimaryFenceSourceEvidenceV1,
    PrimaryFenceSourceEvidenceV2,
};
pub use statistics::{ReplicationRole, ReplicationStatistics};

/// API-neutral negotiation input. These caller-supplied values are not a
/// validated storage handshake, source pin, or authorization proof.
#[derive(Clone)]
pub struct ReplicationRequest {
    /// Requested database, checked against current policy before source access.
    pub database_id: DatabaseId,
    /// Selected phase; all bytes remain untrusted until the storage adapter checks them.
    pub phase: ReplicationPhase,
    /// Requested nonzero history incarnation.
    pub history_incarnation: u64,
    /// Requested nonzero leadership epoch.
    pub leadership_epoch: u64,
    /// Exact acknowledged nonzero receipt sequence.
    pub after_sequence: u64,
    /// Exact receipt history hash, never diagnostic text.
    pub after_hash: [u8; 32],
    /// Both frontiers at the requested receipt position.
    pub after_frontier: DualFrontier,
    /// Peer-readable format, bounded to 128 bytes before source admission.
    pub readable_format: String,
    /// Peer catalog identity; the storage adapter owns exact negotiation.
    pub catalog_digest: [u8; 32],
    /// Peer maximum frame bytes; never overrides the production ceiling.
    pub maximum_frame_bytes: u64,
    /// Peer maximum transitions; never overrides the production ceiling.
    pub maximum_transitions: u64,
    /// Contract cutover reports (`ADR-0380` decisions 2 and 8), admissible
    /// only on a registered follower's acknowledged open.
    pub cutover_reports: CutoverStreamReportsV1,
    /// The peer's replication protocol revision (`ADR-0380` decision 18).
    /// A source refuses any revision but [`REPLICATION_PROTOCOL_REVISION`]
    /// as an unsupported format after authorization and before any lineage
    /// read (`REP-010`, `ADR-0410` Amendment 6 decision 2).
    pub replication_protocol: u32,
}

/// The sender's current lineage, stated with a bootstrap manifest on every
/// bootstrap stream, at begin and at each resume (`ADR-0410` Amendment 6
/// decision 1). It is the lineage of the published snapshot the source read
/// when it emitted the manifest, holds for one stream and is never
/// persisted. It comes from the source's own state, never from a request.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct ReplicationSenderLineage {
    /// The source's database.
    pub database_id: DatabaseId,
    /// The source's current nonzero history incarnation.
    pub history_incarnation: u64,
    /// The source's current nonzero leadership epoch.
    pub leadership_epoch: u64,
    /// The source's catalog digest.
    pub catalog_digest: [u8; 32],
}
impl std::fmt::Debug for ReplicationSenderLineage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReplicationSenderLineage([redacted])")
    }
}

/// API-neutral phase selection. Manifest bytes use the accepted external V1
/// encoding; this DTO is not a second semantic manifest or a durability proof.
#[derive(Clone)]
pub enum ReplicationPhase {
    /// Read one exact retained source-fence observation, without changing custody.
    FenceEvidence {
        /// Selected fence and follower generation. The outer position is applied.
        request: PrimaryFenceRequestV1,
    },
    /// Read successors of the exact acknowledged position.
    Tail,
    /// Resume after a durable acknowledgement for an already registered follower.
    Follower {
        /// Existing follower hold ID; this cannot create or release a hold.
        hold_id: [u8; 16],
    },
    /// New held snapshot or exact immutable artifact resume.
    Bootstrap {
        /// Nonzero source-local hold ID, never a capability or filesystem path.
        hold_id: [u8; 16],
        /// Empty for a new artifact; otherwise the exact prior source manifest.
        resume_manifest: Vec<u8>,
        /// Last page the receiver durably staged; zero for a new artifact.
        after_page: u32,
    },
    /// Local receiver publication and acknowledgement completed at this manifest.
    Attach {
        /// Exact prior source manifest. Position fields carry the durable ack.
        manifest: Vec<u8>,
    },
}

/// One bounded item in the existing stream. Payloads are deliberately redacted
/// from Debug and must not reach diagnostics or ordinary application surfaces.
#[derive(Clone, Eq, PartialEq)]
pub enum ReplicationItem {
    /// One checked observation. This is not authenticated promotion proof.
    FenceEvidence(Box<PrimaryFenceSourceEvidenceV2>),
    /// Complete checksummed V3 tail frame.
    Frame(ReplicationFrame),
    /// Exact checksummed V1 bootstrap manifest, with the sender's current
    /// lineage (`ADR-0410` Amendment 6 decision 1).
    BootstrapManifest {
        /// The manifest bytes; a resume echoes them exactly.
        manifest: Vec<u8>,
        /// The sender's current lineage, stated for this stream only.
        sender: ReplicationSenderLineage,
    },
    /// Complete bounded bootstrap page.
    BootstrapPage(Vec<u8>),
    /// The source holds this cutover and is activating it (`ADR-0380`
    /// decision 10); no frame follows on the stream.
    CutoverHeld(CutoverAttemptV1),
}
impl std::fmt::Debug for ReplicationItem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReplicationItem([redacted])")
    }
}
impl ReplicationItem {
    fn bounded(&self) -> bool {
        if let Self::FenceEvidence(evidence) = self {
            // The existing fence envelope is bounded; four fixed-width positions
            // plus the optional held-cutover envelope fit the 2048-byte item.
            return evidence
                .evidence()
                .encode_fence_record()
                .is_ok_and(|bytes| bytes.len() <= 1536)
                && evidence
                    .encode_held_cutover_envelope()
                    .is_ok_and(|bytes| bytes.len() <= 256);
        }
        let (bytes, limit) = match self {
            Self::FenceEvidence(_) => return false,
            Self::CutoverHeld(_) => return true,
            Self::Frame(bytes) => (bytes.as_ref(), 32 * 1024 * 1024),
            Self::BootstrapManifest { manifest, .. } => (manifest.as_slice(), 512),
            Self::BootstrapPage(bytes) => (bytes.as_slice(), 32 * 1024 * 1024 + 512),
        };
        !bytes.is_empty() && bytes.len() <= limit
    }
}

impl std::fmt::Debug for ReplicationRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReplicationRequest([redacted])")
    }
}

/// Safe terminal classification, with no credential, key, value, or digest text.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplicationFailure {
    /// Current capability does not authorize this release.
    AuthorizationDenied,
    /// Current policy or the bounded source is unavailable.
    Unavailable,
    /// Under a control plane, the stream names a member's registration hold
    /// but is not bound to that member's leaf on the cluster listener, or it
    /// is on the cluster listener and names no member's hold (ADR-0393
    /// decision 8, CPC-024).
    NotMember,
    /// Under a control plane, the member answering a bound stream on its
    /// cluster listener is not the designated primary its plane applied
    /// (ADR-0414 Amendment 3). It names the node id of the designee that
    /// member's applied latest designation names (ADR-0410 Amendment 7): a
    /// hint that orders a joiner's opens and gates its stale verdict, and
    /// grants nothing. A member with a store ignores it and re-reads its
    /// applied designation.
    NotDesignee(std::num::NonZeroU64),
    /// A bootstrap for an attached registration that has acknowledged a point
    /// past the history's anchor (ADR-0410 Amendment 3 decision 6): the
    /// member is never bootstrapped again, does not retry, and is removed and
    /// added again.
    BootstrapNotPermitted,
    /// A ready `Fork` designee's answer to a tail or follower open of the
    /// predecessor lineage its minting inheritance fact names, below that
    /// fact's predecessor tail (ADR-0410 Amendment 5 decision 2): the member
    /// is a prefix of the designee's history; it does not retry the open,
    /// and rebuilds from the designee.
    BehindForkAnchor,
    /// A ready `Fork` designee's answer, given only after its suffix receipt
    /// is durable, to a member's follower open of that predecessor lineage
    /// past the fork point (ADR-0410 Amendment 8 decisions 2 to 4): the
    /// member discards exactly the receipt's range, the fork point through
    /// its own tail, and re-attaches. It names no node, hold or position.
    TruncateSuffix,
    /// A ready `Fork` designee's answer to any other open past the fork
    /// point, or at the fork point's sequence with another hash (ADR-0410
    /// Amendment 8 decisions 1 and 2): the member keeps its data, neither
    /// crosses nor rebuilds, and reopens with bounded backoff.
    HistoryDiverged,
    /// Exact source negotiation or history refusal.
    Source(ReplicationStreamErrorV3),
}

/// Bounded asynchronous administrative operation.
pub type ReplicationFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, ReplicationFailure>> + Send + 'a>>;

/// Least-authority factory supplied by production composition, below the
/// application boundary. A source owns published snapshot and bounded source-retention
/// control capabilities; only this service may authorize release to a peer.
pub trait ReplicationSourcePort: Send + Sync {
    /// Checks an exact candidate against a retained source fence. Evidence is
    /// not authenticated peer proof; unsupported sources fail closed.
    fn primary_fence_source_evidence(
        &self,
        _request: PrimaryFenceRequestV1,
        _applied: ChangelogHistoryPointV3,
    ) -> ReplicationFuture<'_, PrimaryFenceSourceEvidenceV2> {
        Box::pin(async { Err(ReplicationFailure::Unavailable) })
    }

    /// Opens the selected phase under bounded source admission. Attachments and
    /// follower acknowledgements may update only source retention control; they
    /// never authorize application writes.
    fn open(
        &self,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>>;
}

/// Internal item custody. Implementations bound waits and retain at most one
/// frame or bootstrap page under backpressure. Drop cancels waits; in-flight
/// blocking work retains its capacity until completion.
pub trait ReplicationItemSource: Send {
    /// Returns one whole item, or the end of this bounded connection lifetime.
    ///
    /// A changelog frame stream (the `Tail`, `Follower` and `Attach`
    /// phases) MUST be cancel-safe: dropping a pending call, at any await,
    /// loses no item and reorders none, and the next call returns the next
    /// item. A follower relies on it to take frames already delivered
    /// without waiting (ADR-0415 decision 1). A bootstrap or fence-evidence
    /// stream may instead end at a dropped call.
    fn next_item(&mut self) -> ReplicationFuture<'_, Option<ReplicationItem>>;

    /// Takes this stream's acknowledgement half (ADR-0413 decision 2). Only a
    /// stream opened on the `Follower` or `Attach` phase has one, and it can
    /// acknowledge only the hold and lineage the stream opened with. `None`
    /// means acknowledgements cannot be carried on this stream. Required, so
    /// that a wrapper cannot silently drop its inner stream's half.
    fn take_acknowledgements(&mut self) -> Option<Box<dyn ReplicationAcknowledgementSink>>;
}

/// The follower-to-source half of one open stream (ADR-0413 decision 2).
/// Each call names one durable point on the stream's lineage and covers every
/// frame up to it. It never re-establishes the stream and appends no audit.
pub trait ReplicationAcknowledgementSink: Send {
    /// Applies, or hands off for application, one acknowledgement. A refusal
    /// is the typed outcome an acknowledging open with that point receives,
    /// and closes the stream.
    fn acknowledge(&mut self, point: ChangelogHistoryPointV3) -> ReplicationFuture<'_, ()>;

    /// Takes, once, the acknowledgement the stream's open carried, which is
    /// the stream's first pending acknowledgement (`ADR-0416` decision 2):
    /// the transport applies it through [`Self::acknowledge`] while frames
    /// flow, before any later one. `None` when the open carried none, as for
    /// an `Attach` open, which attaches before it serves. Required, so that a
    /// wrapping sink cannot silently drop the open's acknowledgement.
    fn take_pending(&mut self) -> Option<ChangelogHistoryPointV3>;
}

/// Administrative application surface shared by transport adapters.
pub trait ReplicationApplication: Send + Sync {
    /// Releases source evidence under current administrative replication
    /// authority. The adapter must require the existing confidential peer path;
    /// this observation alone cannot authorize promotion.
    fn primary_fence_source_evidence(
        &self,
        _context: RequestContext,
        _request: PrimaryFenceRequestV1,
        _applied: ChangelogHistoryPointV3,
    ) -> ReplicationFuture<'_, PrimaryFenceSourceEvidenceV2> {
        Box::pin(async { Err(ReplicationFailure::Unavailable) })
    }

    /// Opens an authenticated stream. The transport must establish a confidential
    /// connection before calling; all data authority is checked in this service.
    fn stream_changelog(
        &self,
        context: RequestContext,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, ReplicationSubscription>;

    /// Opens a member stream: one the transport bound to a recorded member
    /// under ADR-0393 decision 8 before calling, in any phase but fence
    /// evidence. It is authorized exactly as [`Self::stream_changelog`] and
    /// appends no service audit (ADR-0387 Amendment 8 item 1). Refused by
    /// default, so an adapter without member streams never opens one.
    fn stream_member_changelog(
        &self,
        _context: RequestContext,
        _request: ReplicationRequest,
    ) -> ReplicationFuture<'_, ReplicationSubscription> {
        Box::pin(async { Err(ReplicationFailure::Unavailable) })
    }
}

/// Service-owned composition of current policy and the published source.
pub struct ReplicationService {
    owner: RiffDbService,
    source: Arc<dyn ReplicationSourcePort>,
}

impl ReplicationService {
    /// Retains the ordinary service owner, including its sole audit coordinator.
    #[must_use]
    pub fn new(owner: RiffDbService, source: Arc<dyn ReplicationSourcePort>) -> Self {
        Self { owner, source }
    }
}

impl ReplicationApplication for ReplicationService {
    fn primary_fence_source_evidence(
        &self,
        context: RequestContext,
        request: PrimaryFenceRequestV1,
        applied: ChangelogHistoryPointV3,
    ) -> ReplicationFuture<'_, PrimaryFenceSourceEvidenceV2> {
        let service = self.owner.inner.clone();
        let source = self.source.clone();
        audit::submit(
            &self.owner,
            context.control().fork(),
            context.ingress(),
            audit::StreamAudit::Audited,
            async move { audit::observe_fence(service, source, context, request, applied).await },
        )
    }

    fn stream_changelog(
        &self,
        context: RequestContext,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, ReplicationSubscription> {
        let service = self.owner.inner.clone();
        let source = self.source.clone();
        audit::submit(
            &self.owner,
            context.control().fork(),
            context.ingress(),
            audit::StreamAudit::Audited,
            async move {
                audit::establish(
                    service,
                    source,
                    context,
                    request,
                    audit::StreamAudit::Audited,
                )
                .await
            },
        )
    }

    fn stream_member_changelog(
        &self,
        context: RequestContext,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, ReplicationSubscription> {
        if matches!(request.phase, ReplicationPhase::FenceEvidence { .. }) {
            return Box::pin(async { Err(ReplicationFailure::Unavailable) });
        }
        let service = self.owner.inner.clone();
        let source = self.source.clone();
        audit::submit(
            &self.owner,
            context.control().fork(),
            context.ingress(),
            audit::StreamAudit::MemberStream,
            async move {
                audit::establish(
                    service,
                    source,
                    context,
                    request,
                    audit::StreamAudit::MemberStream,
                )
                .await
            },
        )
    }
}

/// Move-only subscriber. No item is released without rechecking current
/// capability state after framing and any wait. Failure permanently closes it.
pub struct ReplicationSubscription {
    service: Arc<RiffDbServiceInner>,
    context: Arc<RequestContext>,
    database_id: DatabaseId,
    source: Option<ItemCustody>,
    emission: Emission,
    finished: bool,
    acknowledgements: Option<ReplicationAcknowledgements>,
}

/// The acknowledgement half of one established stream (ADR-0413). Each
/// acknowledgement passes the stream's fresh current-policy check first; a
/// denial closes the stream with bounded telemetry and no audit row. Any
/// refusal closes this half permanently; the transport then closes the
/// stream with that typed refusal.
pub struct ReplicationAcknowledgements {
    service: Arc<RiffDbServiceInner>,
    context: Arc<RequestContext>,
    database_id: DatabaseId,
    /// `None` when the source offers no acknowledgement half, or once closed.
    sink: Option<Box<dyn ReplicationAcknowledgementSink>>,
    /// Only the `Follower` and `Attach` phases accept acknowledgements.
    accepts: bool,
}

impl ReplicationAcknowledgements {
    /// Takes, once, the acknowledgement the stream's open carried: the first
    /// one the transport applies (`ADR-0416` decision 2). The stream is
    /// served while it is applied, and its refusal closes the stream as any
    /// acknowledgement's does.
    pub fn take_pending(&mut self) -> Option<ChangelogHistoryPointV3> {
        if !self.accepts {
            return None;
        }
        self.sink.as_mut()?.take_pending()
    }

    /// Applies one acknowledgement. The caller keeps at most one in flight.
    pub async fn acknowledge(
        &mut self,
        point: ChangelogHistoryPointV3,
    ) -> Result<(), ReplicationFailure> {
        if !self.accepts {
            self.sink = None;
            return Err(ReplicationFailure::Source(
                ReplicationStreamErrorV3::InvalidPosition,
            ));
        }
        let Some(mut sink) = self.sink.take() else {
            return Err(ReplicationFailure::Unavailable);
        };
        let result = crate::catch_continuation_panic(async {
            authorize_context(&self.service, &self.context, self.database_id)?;
            if self.context.control().is_cancelled() {
                return Err(ReplicationFailure::Unavailable);
            }
            until_cancelled(self.context.control(), sink.acknowledge(point))
                .await
                .map_err(|()| ReplicationFailure::Unavailable)?
        })
        .await
        .unwrap_or(Err(ReplicationFailure::Source(
            ReplicationStreamErrorV3::CorruptHistory,
        )));
        match result {
            Ok(()) => {
                self.sink = Some(sink);
                Ok(())
            }
            Err(error) => {
                record_closure(&self.service, error);
                Err(error)
            }
        }
    }

    /// Moves this half through one acknowledgement, for a transport that
    /// keeps one in flight while it reads the next.
    pub async fn acknowledge_owned(
        mut self,
        point: ChangelogHistoryPointV3,
    ) -> (Self, Result<(), ReplicationFailure>) {
        let result = self.acknowledge(point).await;
        (self, result)
    }
}

impl std::fmt::Debug for ReplicationAcknowledgements {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReplicationAcknowledgements([redacted])")
    }
}

/// Waits for `future` unless the request is cancelled first. An established
/// stream's waits are not bounded by the request deadline, which bounded
/// only its establishment (`REP-003`); the source bounds them.
async fn until_cancelled<F: Future>(
    control: &crate::RequestControl,
    future: F,
) -> Result<F::Output, ()> {
    let mut future = std::pin::pin!(future);
    let mut cancelled = std::pin::pin!(control.cancelled());
    std::future::poll_fn(|context| {
        if control.is_cancelled() || cancelled.as_mut().poll(context).is_ready() {
            return std::task::Poll::Ready(Err(()));
        }
        future.as_mut().poll(context).map(Ok)
    })
    .await
}

fn record_closure(service: &RiffDbServiceInner, error: ReplicationFailure) {
    let event = match error {
        ReplicationFailure::AuthorizationDenied => {
            crate::ServiceTelemetryEvent::StreamClosedByPolicy
        }
        ReplicationFailure::Source(ReplicationStreamErrorV3::CorruptHistory) => {
            crate::ServiceTelemetryEvent::InternalIntegrity {
                operation: riffdb_types::ServiceOperationV1::StreamChangelog,
            }
        }
        _ => crate::ServiceTelemetryEvent::CursorUnavailable,
    };
    service.providers.telemetry.record(event);
}

struct ItemCustody(Option<Box<dyn ReplicationItemSource>>);
impl ItemCustody {
    fn new(source: Box<dyn ReplicationItemSource>) -> Self {
        Self(Some(source))
    }
    fn next_item(&mut self) -> ReplicationFuture<'_, Option<ReplicationItem>> {
        match self.0.as_mut() {
            Some(source) => source.next_item(),
            None => Box::pin(async { Err(ReplicationFailure::Unavailable) }),
        }
    }
}
impl Drop for ItemCustody {
    fn drop(&mut self) {
        let source = self.0.take();
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(source)));
    }
}

enum Emission {
    FenceEvidence(PrimaryFenceRequestV1, ChangelogHistoryPointV3),
    FenceEnd,
    Tail,
    /// A held notice was emitted; only the end of the stream follows.
    HeldEnd,
    Manifest,
    Pages(u32),
}
impl Emission {
    fn observe(&mut self, item: Option<&ReplicationItem>) -> bool {
        match (&self, item) {
            (
                Self::FenceEvidence(request, applied),
                Some(ReplicationItem::FenceEvidence(evidence)),
            ) if evidence.evidence().fence().target() == request.target()
                && evidence.evidence().fence().operation_id() == request.operation_id()
                && evidence.evidence().fence().generation() == request.generation()
                && evidence.evidence().applied() == *applied =>
            {
                *self = Self::FenceEnd;
                true
            }
            (Self::FenceEnd, None) => true,
            (Self::Tail, None | Some(ReplicationItem::Frame(_))) => true,
            (Self::Tail, Some(ReplicationItem::CutoverHeld(_))) => {
                *self = Self::HeldEnd;
                true
            }
            (Self::HeldEnd, None) => true,
            (Self::Manifest, Some(ReplicationItem::BootstrapManifest { .. })) => {
                *self = Self::Pages(0);
                true
            }
            (Self::Pages(_), None) => true,
            (Self::Pages(count), Some(ReplicationItem::BootstrapPage(_))) if *count < 1_048_576 => {
                *self = Self::Pages(*count + 1);
                true
            }
            _ => false,
        }
    }
}

impl ReplicationSubscription {
    /// Takes the stream's acknowledgement half once. On a phase other than
    /// `Follower` or `Attach` the half refuses every acknowledgement.
    pub fn take_acknowledgements(&mut self) -> Option<ReplicationAcknowledgements> {
        self.acknowledgements.take()
    }

    /// Pulls one item under fresh authority; emission never acknowledges remote
    /// durability or releases a source retention hold. The request deadline
    /// bounded only the stream's establishment (`REP-003`): a pull waits
    /// for the source, which ends the stream at its idle or lifetime limit,
    /// or for cancellation.
    pub async fn next_item(&mut self) -> Result<Option<ReplicationItem>, ReplicationFailure> {
        if self.finished {
            return Ok(None);
        }
        // Local custody releases the source even if this pull future is dropped.
        let Some(mut source) = self.source.take() else {
            return Ok(None);
        };
        self.finished = true;
        let result = crate::catch_continuation_panic(async {
            authorize_context(&self.service, &self.context, self.database_id)?;
            if self.context.control().is_cancelled() {
                return Err(ReplicationFailure::Unavailable);
            }
            let frame = until_cancelled(self.context.control(), source.next_item())
                .await
                .map_err(|()| ReplicationFailure::Unavailable)??;
            if frame.as_ref().is_some_and(|item| !item.bounded())
                || !self.emission.observe(frame.as_ref())
            {
                return Err(ReplicationFailure::Source(
                    ReplicationStreamErrorV3::CorruptHistory,
                ));
            }
            authorize_context(&self.service, &self.context, self.database_id)?;
            if self.context.control().is_cancelled() {
                return Err(ReplicationFailure::Unavailable);
            }
            Ok(frame)
        })
        .await
        .unwrap_or_else(|()| {
            self.service.providers.telemetry.record(
                crate::ServiceTelemetryEvent::InternalIntegrity {
                    operation: riffdb_types::ServiceOperationV1::StreamChangelog,
                },
            );
            Err(ReplicationFailure::Unavailable)
        });
        self.finished = !matches!(result, Ok(Some(_)));
        if !self.finished {
            self.source = Some(source);
        }
        if let Err(error) = result {
            record_closure(&self.service, error);
        }
        result
    }
}

fn authorize(
    policy: &dyn CurrentPolicyPort,
    principal: &AuthenticatedPrincipal,
    database_id: DatabaseId,
) -> Result<(), ReplicationFailure> {
    match policy.authorize_replication(principal) {
        Ok(ReplicationDecision::Allow(proof)) if proof.database_id() == database_id => Ok(()),
        Ok(_) => Err(ReplicationFailure::AuthorizationDenied),
        Err(_) => Err(ReplicationFailure::Unavailable),
    }
}

pub(crate) fn authorize_context(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    database: DatabaseId,
) -> Result<(), ReplicationFailure> {
    if context.ingress().is_hosted_http() || database != service.identity.database_id() {
        return Err(ReplicationFailure::AuthorizationDenied);
    }
    authorize(
        service.providers.policy.as_ref(),
        context.principal(),
        database,
    )
}
