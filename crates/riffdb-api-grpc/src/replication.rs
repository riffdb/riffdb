//! Transport-only administrative replication framing and confidentiality gate.

use super::*;
use crate::generated::replication_service_server::{ReplicationService, ReplicationServiceServer};
use riffdb_service::{
    ReplicationFailure, ReplicationItem, ReplicationPhase, ReplicationRequest,
    ReplicationStreamErrorV3,
};
use riffdb_types::{AdministrationSequence, CommitSequence, DatabaseId, DualFrontier};

/// Bounded pull stream: one complete frame or one terminal typed refusal.
pub type ReplicationResponseStream =
    Pin<Box<dyn futures_util::Stream<Item = Result<v1::StreamChangelogResponse, Status>> + Send>>;

impl GrpcApplication {
    /// Builds the one administrative stream with its accepted V3 byte ceiling.
    #[must_use]
    pub fn replication_server(&self) -> GrpcInboundService<ReplicationServiceServer<Self>> {
        GrpcInboundService::new(
            self.clone(),
            ReplicationServiceServer::new(self.clone())
                .max_decoding_message_size(1024)
                .max_encoding_message_size(32 * 1024 * 1024 + 1024),
        )
    }
}

#[tonic::async_trait]
impl ReplicationService for GrpcApplication {
    type StreamChangelogStream = ReplicationResponseStream;

    async fn stream_changelog(
        &self,
        request: Request<tonic::Streaming<v1::ReplicationStreamRequest>>,
    ) -> Result<Response<Self::StreamChangelogStream>, Status> {
        self.refuse_unconfidential_replication()?;
        // Only the cluster listener's handshake verifies a member leaf; an
        // application listener's client certificate never binds a member.
        let peer = (self.member_streams == MemberStreams::ClusterListener)
            .then(|| {
                request
                    .extensions()
                    .get::<VerifiedPeerCertificate>()
                    .cloned()
            })
            .flatten();
        let (metadata, _, mut inbound) = split_request(request);
        // REP-003: the request deadline bounds only establishment. The
        // established stream lives until the source's idle or lifetime
        // limit, or the end of the caller's own `grpc-timeout`.
        let lifetime = requested_stream_lifetime(&metadata)?.map(tokio::time::Instant::from_std);
        let lifecycle = self.select_lifecycle(&metadata)?;
        // ADR-0414 Amendment 3: on the cluster listener, a member whose plane
        // applied another member's designation answers `NOT_DESIGNEE` once
        // the stream is bound to the member, whatever its own lifecycle
        // admits. One still starting, or with no applied designation, stays
        // unavailable.
        // A member whose designation view is not current answers neither
        // designee nor not-designee: `UNAVAILABLE`, whatever its own
        // lifecycle admits (Raft's known-leader rule). One read decides both.
        let standing = self.cluster_designee_standing(lifecycle.as_ref());
        if standing == Some(DesigneeStanding::Unsettled) {
            return Err(service_not_ready());
        }
        let not_designee = match standing {
            Some(DesigneeStanding::NotDesignee(designee)) => Some(designee),
            _ => None,
        };
        let service = lifecycle.admit_replication();
        if service.is_none() && not_designee.is_none() {
            return Err(service_not_ready());
        }
        let security = lifecycle.security_context().ok_or_else(service_not_ready)?;
        // ADR-0391 decisions 1 and 4: authenticate and admit first, then
        // reject a structurally invalid request with the one fixed error.
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        // ADR-0413 decision 2: the first request is exactly one open.
        let first =
            tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), inbound.message())
                .await
                .map_err(|_| crate::error::structural_validation_status())??
                // The checked codec's own status, as for any other request: an
                // oversized first request is `OutOfRange`.
                .ok_or_else(crate::error::structural_validation_status)?;
        riffdb_proto::validate_public_message(&first)
            .map_err(|_| crate::error::structural_validation_status())?;
        let Some(v1::replication_stream_request::Request::Open(message)) = first.request else {
            return Err(crate::error::structural_validation_status());
        };
        let request_id = riffdb_types::RequestId::from_bytes(
            message
                .request_id
                .as_slice()
                .try_into()
                .map_err(|_| crate::error::structural_validation_status())?,
        )
        .map_err(|_| crate::error::structural_validation_status())?;
        let handshake = match handshake(message) {
            Ok(handshake) => handshake,
            Err(error) => return Ok(Response::new(terminal(error))),
        };
        // ADR-0393 decision 8: a stream naming a member's hold is served only
        // bound to that member, before the source sees it.
        let member = match self.bind_member_stream(&lifecycle, &principal, &handshake, peer) {
            Ok(member) => member,
            Err(error) => return Ok(Response::new(terminal(error))),
        };
        if let Some(designee) = not_designee {
            return Ok(Response::new(terminal(ReplicationFailure::NotDesignee(
                designee,
            ))));
        }
        let service = service.ok_or_else(service_not_ready)?;
        // ADR-0387 Amendment 8 item 1: a stream bound to a recorded member
        // is a member stream, in every phase but fence evidence.
        let bound = member_stream_phase(&handshake.phase).and_then(|phase| {
            member
                .as_ref()
                .filter(|guard| guard.member().is_some())
                .map(|guard| (Arc::clone(guard), phase))
        });
        let (context, cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        // The request deadline: it bounds the open, through to the item
        // source returned, and nothing after it.
        let deadline = tokio::time::Instant::from_std(context.control().deadline());
        let opening = match &bound {
            Some(_) => service.stream_member_changelog(context, handshake),
            None => service.stream_changelog(context, handshake),
        };
        let mut subscription = match tokio::time::timeout_at(deadline, opening).await {
            Ok(Ok(subscription)) => subscription,
            Ok(Err(error)) => return Ok(Response::new(terminal(error))),
            Err(_) => return Ok(Response::new(terminal(ReplicationFailure::Unavailable))),
        };
        let ending = bound.as_ref().map(|(guard, phase)| {
            guard.established(*phase);
            MemberStreamEnding(Some(Arc::clone(guard)))
        });
        let closed = match &bound {
            Some((guard, _)) => guard.source_closed(),
            None => Box::pin(std::future::pending()),
        };
        let accepted: Box<dyn Fn(u64) + Send> = match &bound {
            Some((guard, _)) => {
                let guard = Arc::clone(guard);
                Box::new(move |sequence| guard.acknowledged(sequence))
            }
            None => Box::new(|_| {}),
        };
        // ADR-0413 decision 2: later requests are acknowledgements, applied
        // one at a time beside the frame pull. A refusal closes the stream.
        let (refused, refusals) = tokio::sync::oneshot::channel();
        // The request half stays read for the stream's life: dropping it
        // would cancel the whole call.
        let acknowledgements = AbortOnDrop(
            tokio::spawn(apply_acknowledgements(
                inbound,
                subscription.take_acknowledgements(),
                {
                    let lifecycle = Arc::clone(&lifecycle);
                    let service = Arc::clone(&service);
                    move || {
                        if !lifecycle
                            .admit_replication()
                            .is_some_and(|current| Arc::ptr_eq(&current, &service))
                        {
                            return Err(ReplicationFailure::Unavailable);
                        }
                        // CPC-024: at each acknowledgement, the member leaf is
                        // still in its validity period and still bound.
                        match &member {
                            Some(member) if !member.still_bound() => {
                                Err(ReplicationFailure::NotMember)
                            }
                            _ => Ok(()),
                        }
                    }
                },
                refused,
                accepted,
            ))
            .abort_handle(),
        );
        let stream = futures_util::stream::unfold(
            Some((
                subscription,
                lifecycle,
                service,
                cancellation,
                Some(refusals),
                acknowledgements,
                ending,
                closed,
            )),
            move |state| async move {
                let (
                    mut subscription,
                    lifecycle,
                    service,
                    cancellation,
                    mut refusals,
                    acknowledgements,
                    ending,
                    mut closed,
                ) = state?;
                let admitted = || {
                    lifecycle
                        .admit_replication()
                        .is_some_and(|current| Arc::ptr_eq(&current, &service))
                };
                let refused = |ending: Option<MemberStreamEnding>, error| {
                    MemberStreamEnding::end(ending, MemberStreamEnd::Refused(error));
                    Some((Ok(refusal(error)), None))
                };
                if !admitted() {
                    return refused(ending, ReplicationFailure::Unavailable);
                }
                // One pull per item, never restarted: only a refusal drops it.
                // No request deadline bounds it; the caller's lifetime does.
                let next = {
                    let pull = async {
                        match lifetime {
                            Some(lifetime) => {
                                tokio::time::timeout_at(lifetime, subscription.next_item()).await
                            }
                            None => Ok(subscription.next_item().await),
                        }
                    };
                    tokio::pin!(pull);
                    loop {
                        match refusals.as_mut() {
                            Some(refusing) => tokio::select! {
                                biased;
                                error = refusing => match error {
                                    // The pending pull is dropped: this stream ends.
                                    Ok(error) => return refused(ending, error),
                                    // The acknowledgement half ended without a refusal.
                                    Err(_) => refusals = None,
                                },
                                () = &mut closed => {
                                    MemberStreamEnding::end(ending, MemberStreamEnd::SourceClosed);
                                    return None;
                                }
                                next = &mut pull => break next,
                            },
                            None => tokio::select! {
                                biased;
                                () = &mut closed => {
                                    MemberStreamEnding::end(ending, MemberStreamEnd::SourceClosed);
                                    return None;
                                }
                                next = &mut pull => break next,
                            },
                        }
                    }
                };
                if !admitted() {
                    return refused(ending, ReplicationFailure::Unavailable);
                }
                match next {
                    Ok(Ok(Some(frame))) => match encode_item(frame) {
                        Ok(item) => Some((
                            Ok(item),
                            Some((
                                subscription,
                                lifecycle,
                                service,
                                cancellation,
                                refusals,
                                acknowledgements,
                                ending,
                                closed,
                            )),
                        )),
                        Err(error) => refused(ending, error),
                    },
                    Ok(Ok(None)) => {
                        MemberStreamEnding::end(ending, MemberStreamEnd::SourceEnded);
                        None
                    }
                    Ok(Err(error)) => refused(ending, error),
                    // The caller's lifetime ended: the stream ends there, as
                    // it does at the source's own lifetime limit.
                    Err(_) => {
                        MemberStreamEnding::end(ending, MemberStreamEnd::Lifetime);
                        None
                    }
                }
            },
        );
        Ok(Response::new(Box::pin(stream)))
    }
}

/// The phase of a stream that is a member stream when bound to a member:
/// every phase but fence evidence (ADR-0387 Amendment 8 item 1).
fn member_stream_phase(phase: &ReplicationPhase) -> Option<MemberStreamPhase> {
    match phase {
        ReplicationPhase::Follower { .. } => Some(MemberStreamPhase::Follower),
        ReplicationPhase::Bootstrap { .. } => Some(MemberStreamPhase::Bootstrap),
        ReplicationPhase::Attach { .. } => Some(MemberStreamPhase::Attach),
        ReplicationPhase::Tail => Some(MemberStreamPhase::Tail),
        ReplicationPhase::FenceEvidence { .. } => None,
    }
}

/// An established member stream's guard, told once how the stream ended; a
/// stream dropped first ended for its transport.
struct MemberStreamEnding(Option<Arc<dyn MemberStreamGuard>>);

impl MemberStreamEnding {
    fn end(ending: Option<Self>, end: MemberStreamEnd) {
        if let Some(guard) = ending.and_then(|mut ending| ending.0.take()) {
            guard.ended(end);
        }
    }
}

impl Drop for MemberStreamEnding {
    fn drop(&mut self) {
        if let Some(guard) = self.0.take() {
            guard.ended(MemberStreamEnd::Transport);
        }
    }
}

/// An application-listener stream naming a hold no member records: it stays
/// served only while that remains so (ADR-0393 decision 8).
struct UnboundHold {
    handler: Arc<dyn ControlPlaneRpcHandler>,
    principal: AuthenticatedPrincipal,
    hold: [u8; 16],
}

impl MemberStreamGuard for UnboundHold {
    fn still_bound(&self) -> bool {
        matches!(
            self.handler
                .bind_member_stream(&self.principal, Some(self.hold), None),
            MemberStreamBinding::NoMember
        )
    }
}

impl GrpcApplication {
    /// Whether this is the cluster listener of a member whose plane applied
    /// another member's designation (ADR-0414 Amendment 3): it answers a
    /// bound member stream `NOT_DESIGNEE`, whatever its lifecycle admits.
    pub(crate) fn answers_not_designee(&self, lifecycle: &dyn GrpcLifecycleRoute) -> bool {
        matches!(
            self.cluster_designee_standing(lifecycle),
            Some(DesigneeStanding::NotDesignee(_))
        )
    }

    /// This member's designee standing, read once, on the cluster listener
    /// of a node with a control plane; `None` anywhere else.
    fn cluster_designee_standing(
        &self,
        lifecycle: &dyn GrpcLifecycleRoute,
    ) -> Option<DesigneeStanding> {
        if self.member_streams != MemberStreams::ClusterListener {
            return None;
        }
        lifecycle
            .admit_control_plane()
            .map(|handler| handler.designee_standing())
    }

    /// Binds a stream to the member whose hold it names (ADR-0393 decisions
    /// 4 and 8, CPC-024). Without a control plane nothing is bound. On an
    /// application listener a stream naming a member's hold is refused as
    /// not a member; on the cluster listener a stream naming no member's hold
    /// is, unless it is a tail under a leaf bound to exactly one member: a
    /// member's read-only stream, as a follower behind a continued primary's
    /// epoch step opens (ADR-0403 decision 6). A node whose control plane is
    /// configured but not serving refuses
    /// either as unavailable, since it cannot tell. The guard returned is
    /// rechecked at each acknowledgement.
    fn bind_member_stream(
        &self,
        lifecycle: &Arc<dyn GrpcLifecycleRoute>,
        principal: &AuthenticatedPrincipal,
        request: &ReplicationRequest,
        peer: Option<VerifiedPeerCertificate>,
    ) -> Result<Option<Arc<dyn MemberStreamGuard>>, ReplicationFailure> {
        let cluster = match self.member_streams {
            MemberStreams::Unconfigured => return Ok(None),
            MemberStreams::ApplicationListener => false,
            MemberStreams::ClusterListener => true,
        };
        let hold = request.named_hold().map(|hold| *hold.as_bytes());
        // A stream naming no hold keeps its rules on the application
        // listener; on the cluster listener it is a member's tail.
        let Some(member_hold) = hold else {
            if !cluster {
                return Ok(None);
            }
            let handler = lifecycle
                .admit_control_plane()
                .ok_or(ReplicationFailure::Unavailable)?;
            return match handler.bind_member_stream(principal, None, peer.as_ref()) {
                MemberStreamBinding::Bound(guard) => Ok(Some(guard)),
                MemberStreamBinding::AuthorizationDenied => {
                    Err(ReplicationFailure::AuthorizationDenied)
                }
                MemberStreamBinding::Unavailable => Err(ReplicationFailure::Unavailable),
                MemberStreamBinding::NoMember | MemberStreamBinding::NotMember => {
                    Err(ReplicationFailure::NotMember)
                }
            };
        };
        let handler = lifecycle
            .admit_control_plane()
            .ok_or(ReplicationFailure::Unavailable)?;
        match handler.bind_member_stream(principal, Some(member_hold), peer.as_ref()) {
            MemberStreamBinding::NoMember if cluster => Err(ReplicationFailure::NotMember),
            // Rechecked at each acknowledgement: should the hold come to be
            // a member's, an unbound stream must not acknowledge for it.
            MemberStreamBinding::NoMember => Ok(Some(Arc::new(UnboundHold {
                handler,
                principal: principal.clone(),
                hold: member_hold,
            }))),
            MemberStreamBinding::Bound(guard) if cluster => Ok(Some(guard)),
            MemberStreamBinding::Bound(_) | MemberStreamBinding::NotMember => {
                Err(ReplicationFailure::NotMember)
            }
            MemberStreamBinding::AuthorizationDenied => {
                Err(ReplicationFailure::AuthorizationDenied)
            }
            MemberStreamBinding::Unavailable => Err(ReplicationFailure::Unavailable),
        }
    }

    /// Refuses replication on a connection that is not confidential, before
    /// any credential is read.
    pub(crate) fn refuse_unconfidential_replication(&self) -> Result<(), Status> {
        if self.replication_confidential {
            Ok(())
        } else {
            Err(Status::permission_denied(
                "replication requires a confidential connection",
            ))
        }
    }
}

/// Ends the acknowledgement task when the response stream ends.
struct AbortOnDrop(tokio::task::AbortHandle);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

type AcknowledgementTurn = Pin<
    Box<
        dyn std::future::Future<
                Output = (
                    riffdb_service::ReplicationAcknowledgements,
                    Result<(), ReplicationFailure>,
                ),
            > + Send,
    >,
>;

/// Reads every later request as one acknowledgement. At most one is applied
/// at a time; those that arrive meanwhile coalesce into the latest, which the
/// next turn applies (ADR-0413 decision 2). The acknowledgement the open
/// carried is the first, applied while frames flow (ADR-0416 decision 2).
/// A client that half-closes only
/// stops acknowledging. Any refusal is sent once and ends this task. A
/// stream with no acknowledgement half (a bootstrap or fence-evidence
/// stream) refuses any acknowledgement as an invalid position. Each turn is
/// admitted as an acknowledging open is: once the lifecycle no longer admits
/// this replication service, the stream closes `Unavailable`, and once a
/// member stream's leaf is no longer bound, it closes `NotMember`.
async fn apply_acknowledgements(
    mut inbound: tonic::Streaming<v1::ReplicationStreamRequest>,
    mut half: Option<riffdb_service::ReplicationAcknowledgements>,
    admitted: impl Fn() -> Result<(), ReplicationFailure> + Send + 'static,
    refused: tokio::sync::oneshot::Sender<ReplicationFailure>,
    accepted: Box<dyn Fn(u64) + Send>,
) {
    let accepts = half.is_some();
    let mut pending = half
        .as_mut()
        .and_then(riffdb_service::ReplicationAcknowledgements::take_pending);
    let mut idle = half;
    let mut turn: Option<AcknowledgementTurn> = None;
    let mut turn_sequence = 0;
    let mut reading = true;
    loop {
        if pending.is_some() && !accepts {
            let _ = refused.send(ReplicationFailure::Source(
                ReplicationStreamErrorV3::InvalidPosition,
            ));
            return;
        }
        if turn.is_none()
            && pending.is_some()
            && let Err(error) = admitted()
        {
            let _ = refused.send(error);
            return;
        }
        if turn.is_none()
            && let Some(point) = pending.take()
            && let Some(half) = idle.take()
        {
            turn_sequence = point.sequence().get();
            turn = Some(Box::pin(half.acknowledge_owned(point)));
        }
        if !reading && turn.is_none() {
            return;
        }
        tokio::select! {
            message = inbound.message(), if reading => match message {
                Ok(Some(message)) => match acknowledgement(&message) {
                    Ok(point) => pending = Some(point),
                    Err(error) => {
                        let _ = refused.send(error);
                        return;
                    }
                },
                Ok(None) => reading = false,
                Err(_) => {
                    let _ = refused.send(ReplicationFailure::Unavailable);
                    return;
                }
            },
            completed = async {
                match turn.as_mut() {
                    Some(turn) => turn.await,
                    None => std::future::pending().await,
                }
            }, if turn.is_some() => {
                turn = None;
                let (half, result) = completed;
                if let Err(error) = result {
                    let _ = refused.send(error);
                    return;
                }
                accepted(turn_sequence);
                idle = Some(half);
            },
        }
    }
}

/// Decodes one later request. Only an acknowledgement is accepted.
fn acknowledgement(
    message: &v1::ReplicationStreamRequest,
) -> Result<riffdb_service::ChangelogHistoryPointV3, ReplicationFailure> {
    let invalid = || ReplicationFailure::Source(ReplicationStreamErrorV3::InvalidPosition);
    riffdb_proto::validate_public_message(message).map_err(|_| invalid())?;
    let Some(v1::replication_stream_request::Request::Acknowledgement(acknowledgement)) =
        &message.request
    else {
        return Err(invalid());
    };
    let (sequence, hash, frontier) =
        position_fields(acknowledgement.acknowledged.clone().ok_or_else(invalid)?)?;
    Ok(riffdb_service::ChangelogHistoryPointV3::new(
        riffdb_auth::ChangelogTransactionSequence::new(sequence).ok_or_else(invalid)?,
        hash,
        frontier,
    ))
}

fn handshake(
    message: v1::StreamChangelogRequest,
) -> Result<ReplicationRequest, ReplicationFailure> {
    let invalid = || ReplicationFailure::Source(ReplicationStreamErrorV3::InvalidPosition);
    let database_id = DatabaseId::from_bytes(
        message
            .database_id
            .as_slice()
            .try_into()
            .map_err(|_| invalid())?,
    )
    .map_err(|_| invalid())?;
    let cutover_reports = crate::replication_cutover::decode_reports(&message)?;
    // The service refuses another revision after authorization (REP-010).
    let replication_protocol = message.replication_protocol;
    let (phase, position) = match (
        message.after,
        message.bootstrap,
        message.attachment,
        message.fence_evidence,
    ) {
        (Some(position), None, None, None) => {
            let phase = if message.follower_hold_id.is_empty() {
                ReplicationPhase::Tail
            } else {
                ReplicationPhase::Follower {
                    hold_id: message
                        .follower_hold_id
                        .as_slice()
                        .try_into()
                        .map_err(|_| invalid())?,
                }
            };
            (phase, Some(position))
        }
        (None, Some(bootstrap), None, None) => (
            ReplicationPhase::Bootstrap {
                hold_id: bootstrap
                    .hold_id
                    .as_slice()
                    .try_into()
                    .map_err(|_| invalid())?,
                resume_manifest: bootstrap.resume_manifest,
                after_page: bootstrap.after_page,
            },
            None,
        ),
        (None, None, Some(attachment), None) => (
            ReplicationPhase::Attach {
                manifest: attachment.manifest,
            },
            Some(attachment.acknowledged.ok_or_else(invalid)?),
        ),
        (None, None, None, Some(fence)) => {
            let selected = crate::replication_fence::selection(
                &message.request_id,
                database_id,
                message.history_incarnation,
                message.leadership_epoch,
                &fence,
            )?;
            (
                ReplicationPhase::FenceEvidence { request: selected },
                Some(fence.applied.ok_or_else(invalid)?),
            )
        }
        _ => return Err(invalid()),
    };
    let (after_sequence, after_hash, after_frontier) = position
        .map(position_fields)
        .transpose()?
        .unwrap_or((0, [0; 32], DualFrontier::INITIAL));
    Ok(ReplicationRequest {
        cutover_reports,
        replication_protocol,
        database_id,
        history_incarnation: message.history_incarnation,
        leadership_epoch: message.leadership_epoch,
        phase,
        after_sequence,
        after_hash,
        after_frontier,
        readable_format: message.readable_format,
        catalog_digest: message
            .catalog_digest
            .as_slice()
            .try_into()
            .map_err(|_| invalid())?,
        maximum_frame_bytes: message.maximum_frame_bytes,
        maximum_transitions: message.maximum_transitions,
    })
}

fn position_fields(
    position: v1::ReplicationPosition,
) -> Result<(u64, [u8; 32], DualFrontier), ReplicationFailure> {
    let invalid = || ReplicationFailure::Source(ReplicationStreamErrorV3::InvalidPosition);
    Ok((
        position.transaction_sequence,
        position
            .history_hash
            .as_slice()
            .try_into()
            .map_err(|_| invalid())?,
        DualFrontier::new(
            frontier(position.application_frontier)
                .map_err(|_| invalid())?
                .map(|sequence| CommitSequence::new(sequence).ok_or_else(invalid))
                .transpose()?,
            frontier(position.administration_frontier)
                .map_err(|_| invalid())?
                .map(|sequence| AdministrationSequence::new(sequence).ok_or_else(invalid))
                .transpose()?,
        ),
    ))
}

fn frontier(frontier: Option<v1::FrontierPosition>) -> Result<Option<u64>, ()> {
    match frontier.and_then(|frontier| frontier.position) {
        Some(v1::frontier_position::Position::BeforeFirst(_)) => Ok(None),
        Some(v1::frontier_position::Position::AppliedThrough(sequence)) if sequence > 0 => {
            Ok(Some(sequence))
        }
        _ => Err(()),
    }
}

fn terminal(error: ReplicationFailure) -> ReplicationResponseStream {
    Box::pin(futures_util::stream::once(
        async move { Ok(refusal(error)) },
    ))
}

fn encode_item(item: ReplicationItem) -> Result<v1::StreamChangelogResponse, ReplicationFailure> {
    use v1::stream_changelog_response::Item;
    let mut sender_lineage = None;
    let (item, source_head) = match item {
        ReplicationItem::FenceEvidence(evidence) => (
            Item::FenceEvidence(crate::replication_fence::encode(&evidence)?),
            None,
        ),
        ReplicationItem::Frame(frame) => {
            let (bytes, head) = frame.into_parts();
            (
                Item::Frame(bytes),
                head.map(crate::replication_progress::encode),
            )
        }
        ReplicationItem::BootstrapManifest { manifest, sender } => {
            // ADR-0410 Amendment 6 decision 1: on the manifest item only.
            sender_lineage = Some(v1::ReplicationSenderLineage {
                database_id: sender.database_id.into_bytes().to_vec(),
                history_incarnation: sender.history_incarnation,
                leadership_epoch: sender.leadership_epoch,
                catalog_digest: sender.catalog_digest.to_vec(),
            });
            (Item::BootstrapManifest(manifest), None)
        }
        ReplicationItem::BootstrapPage(bytes) => (Item::BootstrapPage(bytes), None),
        ReplicationItem::CutoverHeld(attempt) => (
            Item::CutoverHeld(crate::replication_cutover::encode_attempt(attempt)),
            None,
        ),
    };
    Ok(v1::StreamChangelogResponse {
        replication_protocol: riffdb_service::REPLICATION_PROTOCOL_REVISION,
        item: Some(item),
        source_head,
        sender_lineage,
        designee_node_id: 0,
    })
}

fn refusal(error: ReplicationFailure) -> v1::StreamChangelogResponse {
    use ReplicationStreamErrorV3 as S;
    use v1::ReplicationRefusal as R;
    // ADR-0410 Amendment 7 decision 1: the designee hint, on NOT_DESIGNEE
    // alone.
    let designee_node_id = match error {
        ReplicationFailure::NotDesignee(designee) => designee.get(),
        _ => 0,
    };
    let code = match error {
        ReplicationFailure::AuthorizationDenied => R::AuthorizationDenied,
        ReplicationFailure::Unavailable => R::Unavailable,
        ReplicationFailure::NotMember => R::NotMember,
        ReplicationFailure::NotDesignee(_) => R::NotDesignee,
        ReplicationFailure::BootstrapNotPermitted => R::BootstrapNotPermitted,
        ReplicationFailure::BehindForkAnchor => R::BehindForkAnchor,
        ReplicationFailure::TruncateSuffix => R::TruncateSuffix,
        ReplicationFailure::HistoryDiverged => R::HistoryDiverged,
        ReplicationFailure::Source(source) => match source {
            S::ForeignLineage => R::ForeignLineage,
            S::StaleEpoch => R::StaleEpoch,
            S::HistoryPruned => R::HistoryPruned,
            S::UnsupportedFormat => R::UnsupportedFormat,
            S::UnsupportedCatalog => R::UnsupportedCatalog,
            S::UnsupportedBounds => R::UnsupportedBounds,
            S::InvalidPosition => R::InvalidPosition,
            S::CorruptHistory => R::CorruptHistory,
            S::Unavailable => R::Unavailable,
        },
    };
    v1::StreamChangelogResponse {
        replication_protocol: riffdb_service::REPLICATION_PROTOCOL_REVISION,
        item: Some(v1::stream_changelog_response::Item::Refusal(code.into())),
        source_head: None,
        sender_lineage: None,
        designee_node_id,
    }
}
