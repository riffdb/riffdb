//! Bounded outbound wire conversion; channel trust belongs to server composition.
use riffdb_proto::{generated::replication_service_client::ReplicationServiceClient, v1};
use riffdb_service::{
    ChangelogHistoryPointV3 as Point, ReplicationAcknowledgementSink,
    ReplicationFailure as Failure, ReplicationFuture, ReplicationItem as Item,
    ReplicationItemSource, ReplicationPhase, ReplicationRequest,
};
use riffdb_types::{DatabaseAlias, DualFrontier, RequestId};
use std::time::Duration;
use tokio::time::Instant;
use tonic::{
    metadata::{Ascii, MetadataValue},
    transport::Channel,
};
const LIFETIME: Duration = Duration::from_secs(15 * 60);
const MAX_RESPONSE_BYTES: usize = 32 * 1024 * 1024 + 1024;

/// Wire-only replication client. Construction does not certify transport trust
/// or grant data authority; server composition owns those decisions.
pub struct ReplicationWireClient {
    client: ReplicationServiceClient<Channel>,
}
impl ReplicationWireClient {
    /// Wraps a composition-owned channel with the exact public codec limits.
    #[must_use]
    pub fn new(channel: Channel) -> Self {
        Self {
            client: ReplicationServiceClient::new(channel)
                .max_encoding_message_size(1024)
                .max_decoding_message_size(MAX_RESPONSE_BYTES),
        }
    }

    /// Lowers one API-neutral request and maps only bounded, typed responses.
    /// The caller must establish confidential transport before handing off the
    /// already checked credential metadata. Raw remote status text is discarded.
    pub async fn open(
        &self,
        input: ReplicationRequest,
        request_id: RequestId,
        mut authorization: MetadataValue<Ascii>,
        database: &DatabaseAlias,
    ) -> Result<Box<dyn ReplicationItemSource>, Failure> {
        let deadline = Instant::now() + LIFETIME;
        let acknowledging = matches!(
            input.phase,
            ReplicationPhase::Follower { .. } | ReplicationPhase::Attach { .. }
        );
        let follower_hold_id = match &input.phase {
            ReplicationPhase::Follower { hold_id } => hold_id.to_vec(),
            _ => Vec::new(),
        };
        let position =
            || wire_position(input.after_sequence, input.after_hash, input.after_frontier);
        let (after, bootstrap, attachment, fence_evidence) = match input.phase {
            ReplicationPhase::Tail | ReplicationPhase::Follower { .. } => {
                (Some(position()), None, None, None)
            }
            ReplicationPhase::Bootstrap {
                hold_id,
                resume_manifest,
                after_page,
            } => {
                if input.after_sequence != 0
                    || input.after_hash != [0; 32]
                    || input.after_frontier != DualFrontier::INITIAL
                {
                    return Err(Failure::Source(
                        riffdb_errors::ReplicationStreamErrorV3::InvalidPosition,
                    ));
                }
                (
                    None,
                    Some(v1::ReplicationBootstrapRequest {
                        hold_id: hold_id.to_vec(),
                        resume_manifest,
                        after_page,
                    }),
                    None,
                    None,
                )
            }
            ReplicationPhase::Attach { manifest } => (
                None,
                None,
                Some(v1::ReplicationBootstrapAttachment {
                    manifest,
                    acknowledged: Some(position()),
                }),
                None,
            ),
            ReplicationPhase::FenceEvidence { request } => {
                let target = request.target();
                if target.database_id() != input.database_id
                    || target.history_incarnation() != input.history_incarnation
                    || target.leadership_epoch().get() != input.leadership_epoch
                {
                    return Err(Failure::Source(
                        riffdb_errors::ReplicationStreamErrorV3::InvalidPosition,
                    ));
                }
                (
                    None,
                    None,
                    None,
                    Some(v1::ReplicationFenceEvidenceRequest {
                        operation_id: request.operation_id().as_bytes().to_vec(),
                        hold_id: target.hold_id().as_bytes().to_vec(),
                        registration_generation: request.generation().get(),
                        applied: Some(position()),
                    }),
                )
            }
        };
        let mut open = v1::StreamChangelogRequest {
            request_id: request_id.into_bytes().to_vec(),
            database_id: input.database_id.into_bytes().to_vec(),
            history_incarnation: input.history_incarnation,
            leadership_epoch: input.leadership_epoch,
            readable_format: input.readable_format,
            catalog_digest: input.catalog_digest.to_vec(),
            maximum_frame_bytes: input.maximum_frame_bytes,
            maximum_transitions: input.maximum_transitions,
            after,
            bootstrap,
            attachment,
            follower_hold_id,
            fence_evidence,
            ..Default::default()
        };
        // ADR-0380 decisions 2 and 8: the cutover reports ride on the open.
        crate::replication_cutover::encode_reports(&input.cutover_reports, &mut open);
        // The open states the request's protocol revision, which a source
        // refuses unless it is its own (REP-010).
        open.replication_protocol = input.replication_protocol;
        // ADR-0413 decision 2: the open, then the latest acknowledgement each
        // time the transport takes one. A watch keeps at most one waiting and
        // coalesces the rest; dropping the sender half-closes the stream.
        let (acknowledgements, latest) = tokio::sync::watch::channel(None);
        let requests =
            futures_util::stream::unfold((Some(open), latest), |(open, mut latest)| async move {
                if let Some(open) = open {
                    let request = v1::ReplicationStreamRequest {
                        request: Some(v1::replication_stream_request::Request::Open(open)),
                    };
                    return Some((request, (None, latest)));
                }
                loop {
                    latest.changed().await.ok()?;
                    let point: Option<Point> = *latest.borrow_and_update();
                    if let Some(point) = point {
                        let request = v1::ReplicationStreamRequest {
                            request: Some(
                                v1::replication_stream_request::Request::Acknowledgement(
                                    v1::ReplicationAcknowledgement {
                                        acknowledged: Some(wire_position(
                                            point.sequence().get(),
                                            point.history_hash(),
                                            point.frontier(),
                                        )),
                                    },
                                ),
                            ),
                        };
                        return Some((request, (None, latest)));
                    }
                }
            });
        let mut request = tonic::Request::new(requests);

        authorization.set_sensitive(true);
        request
            .metadata_mut()
            .insert("authorization", authorization);
        request.metadata_mut().insert(
            riffdb_proto::DATABASE_METADATA_KEY,
            database.as_str().parse().map_err(|_| unavailable())?,
        );
        request.set_timeout(LIFETIME);
        let response =
            tokio::time::timeout_at(deadline, self.client.clone().stream_changelog(request))
                .await
                .map_err(|_| unavailable())?
                .map_err(transport_failure)?;
        Ok(Box::new(WireItems {
            stream: Some(response.into_inner()),
            deadline,
            acknowledgements: acknowledging.then_some(acknowledgements),
        }))
    }
}
struct WireItems {
    stream: Option<tonic::Streaming<v1::StreamChangelogResponse>>,
    deadline: Instant,
    acknowledgements: Option<tokio::sync::watch::Sender<Option<Point>>>,
}
/// Hands each acknowledgement to the open stream's request half. Delivery and
/// application are the source's; a refusal arrives as the stream's terminal
/// item.
struct WireAcknowledgements(tokio::sync::watch::Sender<Option<Point>>);
impl ReplicationAcknowledgementSink for WireAcknowledgements {
    /// The open's point travelled on the open request; the source applies it.
    fn take_pending(&mut self) -> Option<Point> {
        None
    }

    fn acknowledge(&mut self, point: Point) -> ReplicationFuture<'_, ()> {
        Box::pin(async move {
            if self.0.is_closed() {
                return Err(unavailable());
            }
            self.0.send_replace(Some(point));
            Ok(())
        })
    }
}
impl ReplicationItemSource for WireItems {
    fn take_acknowledgements(&mut self) -> Option<Box<dyn ReplicationAcknowledgementSink>> {
        self.acknowledgements.take().map(|sender| {
            Box::new(WireAcknowledgements(sender)) as Box<dyn ReplicationAcknowledgementSink>
        })
    }

    fn next_item(&mut self) -> ReplicationFuture<'_, Option<Item>> {
        Box::pin(async move {
            // Cancel-safe: the stream stays in place while its next message
            // is awaited, and is fused on every terminal outcome.
            let Some(stream) = self.stream.as_mut() else {
                return Ok(None);
            };
            if Instant::now() >= self.deadline {
                self.stream = None;
                return Err(unavailable());
            }
            let message = tokio::time::timeout_at(self.deadline, stream.message()).await;
            let stream = self.stream.take().ok_or_else(unavailable)?;
            let message = message
                .map_err(|_| unavailable())?
                .map_err(transport_failure)?;
            if Instant::now() >= self.deadline {
                return Err(unavailable());
            }
            let Some(message) = message else {
                return Ok(None);
            };
            // REP-010, ADR-0410 Amendment 6 decision 2: a response of
            // another protocol revision, a refusal included, is an
            // unsupported format, whatever it carries. No shim reads it.
            if message.replication_protocol != riffdb_service::REPLICATION_PROTOCOL_REVISION {
                return Err(Failure::Source(
                    riffdb_errors::ReplicationStreamErrorV3::UnsupportedFormat,
                ));
            }
            riffdb_proto::validate_public_message(&message).map_err(|_| {
                Failure::Source(riffdb_errors::ReplicationStreamErrorV3::CorruptHistory)
            })?;
            use v1::stream_changelog_response::Item as Wire;
            // The sender's lineage rides only on a manifest (validated
            // above); a manifest without it is another format.
            if (message.sender_lineage.is_some()
                && !matches!(message.item, Some(Wire::BootstrapManifest(_))))
                || (message.designee_node_id != 0
                    && message.item
                        != Some(Wire::Refusal(v1::ReplicationRefusal::NotDesignee as i32)))
            {
                return Err(Failure::Source(
                    riffdb_errors::ReplicationStreamErrorV3::CorruptHistory,
                ));
            }
            if message.source_head.is_some() && !matches!(message.item, Some(Wire::Frame(_))) {
                return Err(Failure::Source(
                    riffdb_errors::ReplicationStreamErrorV3::CorruptHistory,
                ));
            }
            let head = message
                .source_head
                .map(crate::replication_progress::decode)
                .transpose()?;
            let item = match message.item {
                Some(Wire::FenceEvidence(value)) => {
                    Item::FenceEvidence(Box::new(crate::replication_fence::decode(value)?))
                }
                Some(Wire::Frame(bytes)) => {
                    Item::Frame(riffdb_service::ReplicationFrame::new(bytes, head))
                }
                Some(Wire::BootstrapManifest(manifest)) => Item::BootstrapManifest {
                    manifest,
                    sender: sender_lineage(message.sender_lineage)?,
                },
                Some(Wire::BootstrapPage(bytes)) => Item::BootstrapPage(bytes),
                Some(Wire::CutoverHeld(attempt)) => {
                    Item::CutoverHeld(crate::replication_cutover::decode_attempt(&attempt)?)
                }
                Some(Wire::Refusal(code)) => {
                    return Err(match refusal(code) {
                        // ADR-0410 Amendment 7 decision 2: NOT_DESIGNEE names
                        // the designee; without it, it is another format.
                        Failure::NotDesignee(_) => {
                            std::num::NonZeroU64::new(message.designee_node_id).map_or(
                                Failure::Source(
                                    riffdb_errors::ReplicationStreamErrorV3::UnsupportedFormat,
                                ),
                                Failure::NotDesignee,
                            )
                        }
                        other => other,
                    });
                }
                None => {
                    return Err(Failure::Source(
                        riffdb_errors::ReplicationStreamErrorV3::CorruptHistory,
                    ));
                }
            };
            self.stream = Some(stream);
            Ok(Some(item))
        })
    }
}
fn wire_position(sequence: u64, hash: [u8; 32], frontier: DualFrontier) -> v1::ReplicationPosition {
    fn position(value: Option<u64>) -> Option<v1::FrontierPosition> {
        Some(v1::FrontierPosition {
            position: Some(match value {
                None => v1::frontier_position::Position::BeforeFirst(v1::Unit {}),
                Some(value) => v1::frontier_position::Position::AppliedThrough(value),
            }),
        })
    }
    v1::ReplicationPosition {
        transaction_sequence: sequence,
        history_hash: hash.to_vec(),
        application_frontier: position(frontier.application().map(|v| v.get())),
        administration_frontier: position(frontier.administration().map(|v| v.get())),
    }
}
/// The sender's lineage a manifest item states (ADR-0410 Amendment 6
/// decision 1). Its absence is an unsupported format (decision 2); its
/// bounds were checked by public validation.
fn sender_lineage(
    sender: Option<v1::ReplicationSenderLineage>,
) -> Result<riffdb_service::ReplicationSenderLineage, Failure> {
    let corrupt = || Failure::Source(riffdb_errors::ReplicationStreamErrorV3::CorruptHistory);
    let sender = sender.ok_or(Failure::Source(
        riffdb_errors::ReplicationStreamErrorV3::UnsupportedFormat,
    ))?;
    Ok(riffdb_service::ReplicationSenderLineage {
        database_id: riffdb_types::DatabaseId::from_bytes(
            sender
                .database_id
                .as_slice()
                .try_into()
                .map_err(|_| corrupt())?,
        )
        .map_err(|_| corrupt())?,
        history_incarnation: sender.history_incarnation,
        leadership_epoch: sender.leadership_epoch,
        catalog_digest: sender
            .catalog_digest
            .as_slice()
            .try_into()
            .map_err(|_| corrupt())?,
    })
}
fn refusal(code: i32) -> Failure {
    use riffdb_errors::ReplicationStreamErrorV3 as E;
    use v1::ReplicationRefusal as R;
    let error = match R::try_from(code) {
        Ok(R::AuthorizationDenied) => return Failure::AuthorizationDenied,
        Ok(R::NotMember) => return Failure::NotMember,
        // The hint is read from the response by the caller.
        Ok(R::NotDesignee) => return Failure::NotDesignee(std::num::NonZeroU64::MIN),
        Ok(R::BootstrapNotPermitted) => return Failure::BootstrapNotPermitted,
        Ok(R::BehindForkAnchor) => return Failure::BehindForkAnchor,
        // ADR-0410 Amendment 8 decision 4; typed by the service once it
        // carries the refusals. Until then each fails closed as a lineage the
        // member neither crosses nor rebuilds from, keeping its data.
        Ok(R::ForeignLineage | R::TruncateSuffix | R::HistoryDiverged) => E::ForeignLineage,
        Ok(R::StaleEpoch) => E::StaleEpoch,
        Ok(R::HistoryPruned) => E::HistoryPruned,
        Ok(R::UnsupportedFormat) => E::UnsupportedFormat,
        Ok(R::UnsupportedCatalog) => E::UnsupportedCatalog,
        Ok(R::UnsupportedBounds) => E::UnsupportedBounds,
        Ok(R::InvalidPosition) => E::InvalidPosition,
        Ok(R::Unavailable) => E::Unavailable,
        // Exhaustive: a new refusal must be decoded before this compiles.
        // An unspecified or unknown one fails closed as corrupt history.
        Ok(R::CorruptHistory | R::Unspecified) | Err(_) => E::CorruptHistory,
    };
    Failure::Source(error)
}
fn unavailable() -> Failure {
    Failure::Unavailable
}

fn transport_failure(status: tonic::Status) -> Failure {
    match status.code() {
        tonic::Code::Unauthenticated | tonic::Code::PermissionDenied => {
            Failure::AuthorizationDenied
        }
        // The source itself answered that it cannot serve replication yet
        // (its checked public error, as before its first deploy): the same
        // retried refusal as an in-band UNAVAILABLE, so the follower can
        // name it apart from a source it cannot reach.
        tonic::Code::Unavailable if source_not_ready(&status) => {
            Failure::Source(riffdb_errors::ReplicationStreamErrorV3::Unavailable)
        }
        _ => unavailable(),
    }
}

/// Whether `status` carries the source's checked storage-unavailable
/// public error rather than a transport failure.
fn source_not_ready(status: &tonic::Status) -> bool {
    riffdb_proto::decode_public_error(status.details())
        .is_ok_and(|error| error.kind() == riffdb_errors::PublicErrorKind::StorageUnavailable)
}
