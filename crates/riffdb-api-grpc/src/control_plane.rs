//! Transport-only framing of the control-plane RPCs (ADR-0387 decisions 2, 6b
//! and 8) on the cluster listener (ADR-0393).
//!
//! Each `riffdb.control.v1.ControlPlaneService` method is unary and carries
//! its request and response as opaque bytes bounded by the method's own
//! limit; the server composition decodes them strictly, binds them to the
//! recorded membership and answers every refusal in band. This adapter owns
//! the first checks of ADR-0393 decision 4 as Amendment 1 decision 3 orders
//! them: (a) a confidential connection whose client certificate the
//! handshake verified, (b) the deadline, and (c) a leaf within its validity
//! period now; each failure is refused with a status before the handler is
//! reached. The endpoint is the one the process holds for the database the
//! request's metadata names, never a lifecycle route's. No control RPC reads
//! a bearer credential or the capability store: the handler binds the leaf
//! to the member the request claims to come from (e), and a presented
//! credential changes nothing.

use super::*;
#[cfg(feature = "client")]
use riffdb_proto::control::{CONTROL_APPEND_BATCH_PATH_V1, MAX_CONTROL_APPEND_BATCH_BYTES_V1};
use riffdb_proto::control::{
    CONTROL_PLANE_SERVICE_V1, ControlAppendBatchReplyItemV1, ControlAppendBatchReplyStatusV1,
    ControlAppendBatchRequestV1, ControlAppendBatchResponseV1, ControlRpcMethodV1,
    ControlRpcRouteV1,
};

/// The DER leaf certificate a connection's TLS client presented, carried
/// as a request extension. The listener inserts one only after the TLS
/// handshake verified the chain against its configured client CA; the value
/// grants nothing until a handler checks it against a recorded identity.
#[derive(Clone)]
pub struct VerifiedPeerCertificate(Arc<[u8]>);

impl VerifiedPeerCertificate {
    /// Wraps the leaf of a chain the listener's handshake verified.
    #[must_use]
    pub fn new(der: &[u8]) -> Self {
        Self(Arc::from(der))
    }

    /// The leaf's DER bytes.
    #[must_use]
    pub fn der(&self) -> &[u8] {
        &self.0
    }
}

impl std::fmt::Debug for VerifiedPeerCertificate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("VerifiedPeerCertificate([redacted])")
    }
}

/// Server-owned control-plane endpoint of one database (`ADR-0387`).
pub trait ControlPlaneRpcHandler: Send + Sync {
    /// Serves one control RPC from a caller whose leaf is within its
    /// validity period and returns the encoded response, a typed in-band
    /// refusal included. The handler checks only that `peer` is valid for
    /// the recorded identity of the member the request claims to come from
    /// (ADR-0393 Amendment 1 decision 2); no credential reaches it.
    fn handle_control_rpc(
        &self,
        peer: VerifiedPeerCertificate,
        method: ControlRpcMethodV1,
        request: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Vec<u8>> + Send + '_>>;

    /// Whether the current time lies within `peer`'s validity period. A leaf
    /// that expired after its connection's handshake is refused as
    /// unauthenticated before the handler is reached.
    fn peer_valid_now(&self, peer: &VerifiedPeerCertificate) -> bool;

    /// Binds a replication stream that names `hold` to the member whose
    /// registration hold it is (ADR-0393 decisions 4 and 8, CPC-024): first
    /// the administrative replication permission of `principal`, then, when
    /// `hold` is a member's under applied membership, that `peer` is present
    /// (only the cluster listener passes one), within its validity period and
    /// valid for that member's identity and no other member's. A stream that
    /// names no hold, a member's read-only tail, is bound to the one member
    /// `peer` is valid for, and never acknowledges.
    fn bind_member_stream(
        &self,
        principal: &AuthenticatedPrincipal,
        hold: Option<[u8; 16]>,
        peer: Option<&VerifiedPeerCertificate>,
    ) -> MemberStreamBinding;

    /// Whether this node is the designated primary its plane applied
    /// (ADR-0414 Amendment 3). A member that is not answers a bound stream
    /// on its cluster listener as `NOT_DESIGNEE`.
    fn designee_standing(&self) -> DesigneeStanding;
}

/// Where this node stands against its plane's applied designation (ADR-0414
/// Amendment 3).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DesigneeStanding {
    /// The plane has applied no designation yet.
    NoDesignation,
    /// The applied designation names this node.
    Designee,
    /// The applied designation names another member: this node id (ADR-0410
    /// Amendment 7 decision 1), from the same read as the known-leader check.
    NotDesignee(std::num::NonZeroU64),
    /// This node's view is not current by the Raft known-leader rule: it
    /// knows no leader of its vote's term, or its applied latest designation
    /// was not made in that term. It says neither who is the designee nor
    /// that it is not, and answers a member stream `UNAVAILABLE`, which a
    /// joiner retries.
    Unsettled,
}

/// How a replication stream that names a hold stands against the applied
/// membership (ADR-0393 decision 8).
pub enum MemberStreamBinding {
    /// The hold is no member's: off the cluster listener the stream keeps
    /// its existing rules, and its acknowledgements never count.
    NoMember,
    /// Bound to the member whose hold it names; rechecked at each
    /// acknowledgement.
    Bound(Arc<dyn MemberStreamGuard>),
    /// The hold is a member's and the stream is not bound to that member.
    NotMember,
    /// The caller lacks the administrative replication permission.
    AuthorizationDenied,
    /// The membership or policy cannot be read now.
    Unavailable,
}

impl std::fmt::Debug for MemberStreamBinding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NoMember => "NoMember",
            Self::Bound(_) => "Bound",
            Self::NotMember => "NotMember",
            Self::AuthorizationDenied => "AuthorizationDenied",
            Self::Unavailable => "Unavailable",
        })
    }
}

/// The phase a member stream opened in (ADR-0387 Amendment 8 item 2).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemberStreamPhase {
    /// A resume on the member's registration hold.
    Follower,
    /// A held snapshot for a learner or a rebuilt member.
    Bootstrap,
    /// An attachment at a staged manifest.
    Attach,
    /// A read-only tail under a leaf that names a member.
    Tail,
}

/// Why an established member stream ended (ADR-0387 Amendment 8 item 2).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemberStreamEnd {
    /// The source ended it: its idle limit, its lifetime limit or its close.
    SourceEnded,
    /// The caller's own lifetime for the stream elapsed.
    Lifetime,
    /// The primary closed it (a test fixture's hook).
    SourceClosed,
    /// It was refused or denied mid-stream with this typed refusal.
    Refused(riffdb_service::ReplicationFailure),
    /// The peer cancelled it or its connection failed.
    Transport,
}

/// A member stream's binding, rechecked at each acknowledgement.
pub trait MemberStreamGuard: Send + Sync {
    /// Whether the stream's leaf is within its validity period now and still
    /// valid, under applied membership, for the member whose hold the stream
    /// names and for no other member. The stream closes when it is not.
    fn still_bound(&self) -> bool;

    /// The node id of the recorded member this stream is bound to under
    /// ADR-0393 decision 8, or `None` when it names no member (a hold no
    /// member records). Only a bound member's stream is a member stream,
    /// which appends no service audit (ADR-0387 Amendment 8 item 1).
    fn member(&self) -> Option<std::num::NonZeroU64> {
        None
    }

    /// The stream was established in `phase`. Its open is the member's
    /// first acknowledgement on it (ADR-0387 Amendment 9 item 1).
    fn established(&self, _phase: MemberStreamPhase) {}

    /// The established stream ended for `end`. A stream dropped without
    /// this call ended for its transport.
    fn ended(&self, _end: MemberStreamEnd) {}

    /// Completes when the primary closes this stream; never by default.
    fn source_closed(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        Box::pin(std::future::pending())
    }
}

/// Tonic unary service adapter for `riffdb.control.v1.ControlPlaneService`.
#[derive(Clone)]
pub struct ControlPlaneServiceServer {
    application: GrpcApplication,
}

impl std::fmt::Debug for ControlPlaneServiceServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ControlPlaneServiceServer([redacted])")
    }
}

impl GrpcApplication {
    /// Builds the confidential control-plane service (`ADR-0387`).
    #[must_use]
    pub fn control_plane_server(&self) -> GrpcInboundService<ControlPlaneServiceServer> {
        GrpcInboundService::new(
            self.clone(),
            ControlPlaneServiceServer {
                application: self.clone(),
            },
        )
    }
}

/// Opaque bytes bounded by one method's request and response limits.
#[derive(Clone, Copy)]
pub(crate) struct BoundedBytesCodec {
    decode_limit: usize,
    encode_limit: usize,
}

impl BoundedBytesCodec {
    pub(crate) const fn new(decode_limit: usize, encode_limit: usize) -> Self {
        Self {
            decode_limit,
            encode_limit,
        }
    }
}

pub(crate) struct BoundedBytesEncoder(usize);

impl tonic::codec::Encoder for BoundedBytesEncoder {
    type Item = Vec<u8>;
    type Error = Status;

    fn encode(
        &mut self,
        item: Self::Item,
        dst: &mut tonic::codec::EncodeBuf<'_>,
    ) -> Result<(), Self::Error> {
        use tonic_prost::prost::bytes::BufMut as _;
        if item.len() > self.0 || dst.remaining_mut() < item.len() {
            return Err(Status::internal(crate::EMERGENCY_INTERNAL_MESSAGE));
        }
        dst.put_slice(&item);
        Ok(())
    }
}

pub(crate) struct BoundedBytesDecoder(usize);

impl tonic::codec::Decoder for BoundedBytesDecoder {
    type Item = Vec<u8>;
    type Error = Status;

    fn decode(
        &mut self,
        src: &mut tonic::codec::DecodeBuf<'_>,
    ) -> Result<Option<Self::Item>, Self::Error> {
        use tonic_prost::prost::bytes::Buf as _;
        let remaining = src.remaining();
        if remaining > self.0 {
            src.advance(remaining);
            return Err(Status::invalid_argument("invalid control request"));
        }
        let mut bytes = vec![0_u8; remaining];
        src.copy_to_slice(&mut bytes);
        Ok(Some(bytes))
    }
}

impl tonic::codec::Codec for BoundedBytesCodec {
    type Encode = Vec<u8>;
    type Decode = Vec<u8>;
    type Encoder = BoundedBytesEncoder;
    type Decoder = BoundedBytesDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        BoundedBytesEncoder(self.encode_limit)
    }

    fn decoder(&mut self) -> Self::Decoder {
        BoundedBytesDecoder(self.decode_limit)
    }
}

impl tonic::server::NamedService for ControlPlaneServiceServer {
    const NAME: &'static str = CONTROL_PLANE_SERVICE_V1;
}

impl<B> tonic::codegen::Service<tonic::codegen::http::Request<B>> for ControlPlaneServiceServer
where
    B: tonic::codegen::Body + Send + 'static,
    B::Error: Into<tonic::codegen::StdError> + Send + 'static,
{
    type Response = tonic::codegen::http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: tonic::codegen::http::Request<B>) -> Self::Future {
        let Some(route) = ControlRpcRouteV1::from_path(req.uri().path()) else {
            return Box::pin(async move {
                let mut response =
                    tonic::codegen::http::Response::new(tonic::body::Body::default());
                let headers = response.headers_mut();
                headers.insert(
                    tonic::Status::GRPC_STATUS,
                    (tonic::Code::Unimplemented as i32).into(),
                );
                headers.insert(
                    tonic::codegen::http::header::CONTENT_TYPE,
                    tonic::metadata::GRPC_CONTENT_TYPE,
                );
                Ok(response)
            });
        };
        match route {
            ControlRpcRouteV1::Single(method) => {
                struct ControlSvc(ControlRpcMethodV1, Option<ControlAdmission>);
                impl tonic::server::UnaryService<Vec<u8>> for ControlSvc {
                    type Response = Vec<u8>;
                    type Future =
                        tonic::codegen::BoxFuture<tonic::Response<Self::Response>, tonic::Status>;

                    fn call(&mut self, request: tonic::Request<Vec<u8>>) -> Self::Future {
                        let (method, admission) = (self.0, self.1.take());
                        Box::pin(async move {
                            // A unary service is called once per request.
                            let admission = admission.ok_or_else(|| {
                                Status::internal(crate::EMERGENCY_INTERNAL_MESSAGE)
                            })?;
                            admission.serve(method, request).await
                        })
                    }
                }
                // Every check of ADR-0393 decision 4 up to the member binding runs
                // on the request head, before its body is read: a request past its
                // deadline, or under a leaf outside its validity period, costs no
                // decoding.
                let admitted = self.application.control_preflight(method, &req);
                Box::pin(async move {
                    let admission = match admitted {
                        Ok(admission) => admission,
                        Err(status) => return Ok(status.into_http()),
                    };
                    let request_limit = method.max_request_bytes();
                    let response_limit = method.max_response_bytes();
                    let mut grpc = tonic::server::Grpc::new(BoundedBytesCodec::new(
                        request_limit,
                        response_limit,
                    ))
                    .apply_max_message_size_config(Some(request_limit), Some(response_limit));
                    Ok(grpc.unary(ControlSvc(method, Some(admission)), req).await)
                })
            }
            ControlRpcRouteV1::AppendBatch => {
                struct BatchControlSvc(Option<ControlBatchAdmission>);
                impl tonic::server::UnaryService<Vec<u8>> for BatchControlSvc {
                    type Response = Vec<u8>;
                    type Future =
                        tonic::codegen::BoxFuture<tonic::Response<Self::Response>, tonic::Status>;

                    fn call(&mut self, request: tonic::Request<Vec<u8>>) -> Self::Future {
                        let admission = self.0.take();
                        Box::pin(async move {
                            let admission = admission.ok_or_else(|| {
                                Status::internal(crate::EMERGENCY_INTERNAL_MESSAGE)
                            })?;
                            admission.serve_batch(request).await
                        })
                    }
                }
                let admitted = self.application.control_batch_preflight(&req);
                Box::pin(async move {
                    let admission = match admitted {
                        Ok(admission) => admission,
                        Err(status) => return Ok(status.into_http()),
                    };
                    let request_limit = route.max_request_bytes();
                    let response_limit = route.max_response_bytes();
                    let mut grpc = tonic::server::Grpc::new(BoundedBytesCodec::new(
                        request_limit,
                        response_limit,
                    ))
                    .apply_max_message_size_config(Some(request_limit), Some(response_limit));
                    Ok(grpc.unary(BatchControlSvc(Some(admission)), req).await)
                })
            }
        }
    }
}

/// A control request that passed (a) to (c) of ADR-0393 decision 4 on its
/// head: its deadline, the process-held handler, and the leaf the handler
/// binds to a member.
struct ControlAdmission {
    deadline: Instant,
    handler: Arc<dyn ControlPlaneRpcHandler>,
    peer: VerifiedPeerCertificate,
}

impl ControlAdmission {
    async fn serve(
        self,
        method: ControlRpcMethodV1,
        request: Request<Vec<u8>>,
    ) -> Result<Response<Vec<u8>>, Status> {
        let message = request.into_inner();
        let response = tokio::time::timeout_at(
            tokio::time::Instant::from_std(self.deadline),
            self.handler.handle_control_rpc(self.peer, method, message),
        )
        .await
        .map_err(|_| control_deadline_exceeded())?;
        Ok(Response::new(response))
    }
}

/// A coalesced `AppendBatch` request that passed (a) to (c) of ADR-0393
/// decision 4 once per batch (`ADR-0444` Decision 3).
struct ControlBatchAdmission {
    deadline: Instant,
    application: GrpcApplication,
    peer: VerifiedPeerCertificate,
}

impl ControlBatchAdmission {
    async fn serve_batch(self, request: Request<Vec<u8>>) -> Result<Response<Vec<u8>>, Status> {
        let decoded = ControlAppendBatchRequestV1::decode(&request.into_inner())
            .map_err(|_| Status::invalid_argument("invalid control append batch"))?;
        let deadline = tokio::time::Instant::from_std(self.deadline);
        let futs = decoded.items.into_iter().map(|item| {
            let application = self.application.clone();
            let peer = self.peer.clone();
            async move {
                let Some(handler) = application.control_endpoint_by_alias(&item.database) else {
                    return ControlAppendBatchReplyItemV1 {
                        status: ControlAppendBatchReplyStatusV1::DatabaseUnavailable,
                        payload: Vec::new(),
                    };
                };
                match tokio::time::timeout_at(
                    deadline,
                    handler.handle_control_rpc(peer, ControlRpcMethodV1::Append, item.payload),
                )
                .await
                {
                    Ok(payload) => ControlAppendBatchReplyItemV1 {
                        status: ControlAppendBatchReplyStatusV1::Ok,
                        payload,
                    },
                    Err(_) => ControlAppendBatchReplyItemV1 {
                        status: ControlAppendBatchReplyStatusV1::Timeout,
                        payload: Vec::new(),
                    },
                }
            }
        });
        let items = futures_util::future::join_all(futs).await;
        let encoded = ControlAppendBatchResponseV1 { items }
            .encode()
            .map_err(|_| Status::internal(crate::EMERGENCY_INTERNAL_MESSAGE))?;
        Ok(Response::new(encoded))
    }
}

impl GrpcApplication {
    /// Checks ADR-0393 decision 4 on a coalesced `AppendBatch` head once per
    /// batch: (a) confidential connection with verified leaf, (b) deadline,
    /// and (c) leaf validity against the shared node TLS clock (`ADR-0444`).
    fn control_batch_preflight<B>(
        &self,
        request: &tonic::codegen::http::Request<B>,
    ) -> Result<ControlBatchAdmission, Status> {
        let unauthenticated = || {
            riffdb_observability::record_control_rpc_refusal(
                riffdb_observability::ControlRpcRefusalKind::Unauthenticated,
                riffdb_observability::ControlRpcMethodLabel::AppendBatch,
            );
            unauthenticated()
        };
        if !self.replication_confidential {
            return Err(Status::permission_denied(
                "replication requires a confidential connection",
            ));
        }
        let peer = request
            .extensions()
            .get::<VerifiedPeerCertificate>()
            .cloned()
            .ok_or_else(unauthenticated)?;
        let metadata = MetadataMap::from_headers(request.headers().clone());
        let deadline = self.limits.deadline(&metadata)?;
        if deadline <= Instant::now() {
            return Err(control_deadline_exceeded());
        }
        let handler = self.any_control_endpoint()?;
        if !handler.peer_valid_now(&peer) {
            return Err(unauthenticated());
        }
        Ok(ControlBatchAdmission {
            deadline,
            application: self.clone(),
            peer,
        })
    }
    /// Checks ADR-0393 decision 4 on a request head, in Amendment 1 decision
    /// 3's order: (a) a confidential connection with a verified leaf, (b) the
    /// deadline, then the process-held endpoint the database metadata selects
    /// (retryable `UNAVAILABLE` with none), and (c) the leaf within its
    /// validity period now. No credential is read; the handler checks (e).
    fn control_preflight<B>(
        &self,
        method: ControlRpcMethodV1,
        request: &tonic::codegen::http::Request<B>,
    ) -> Result<ControlAdmission, Status> {
        // Each `UNAUTHENTICATED` is counted by method alone (ADR-0393
        // Amendment 1): no identity, leaf or name reaches telemetry.
        let unauthenticated = || {
            riffdb_observability::record_control_rpc_refusal(
                riffdb_observability::ControlRpcRefusalKind::Unauthenticated,
                control_rpc_method_label(method),
            );
            unauthenticated()
        };
        if !self.replication_confidential {
            return Err(Status::permission_denied(
                "replication requires a confidential connection",
            ));
        }
        // (a) A control RPC is bound to a member's certificate: a connection
        // without a verified leaf is refused before anything else is read.
        let peer = request
            .extensions()
            .get::<VerifiedPeerCertificate>()
            .cloned()
            .ok_or_else(unauthenticated)?;
        // (b) The deadline: the earlier of the caller's and the server's
        // bound (the bound alone if none is sent). A request already past it
        // is refused before any lookup or authentication.
        let metadata = MetadataMap::from_headers(request.headers().clone());
        let deadline = self.limits.deadline(&metadata)?;
        if deadline <= Instant::now() {
            return Err(control_deadline_exceeded());
        }
        let handler = self.select_control_endpoint(&metadata)?;
        // (c) The leaf within its validity period now.
        if !handler.peer_valid_now(&peer) {
            return Err(unauthenticated());
        }
        Ok(ControlAdmission {
            deadline,
            handler,
            peer,
        })
    }
}

/// The closed telemetry label of a control RPC method.
#[must_use]
pub fn control_rpc_method_label(
    method: ControlRpcMethodV1,
) -> riffdb_observability::ControlRpcMethodLabel {
    use riffdb_observability::ControlRpcMethodLabel as Label;
    match method {
        ControlRpcMethodV1::Append => Label::Append,
        ControlRpcMethodV1::Vote => Label::Vote,
        ControlRpcMethodV1::PreVote => Label::PreVote,
        ControlRpcMethodV1::InstallSnapshot => Label::InstallSnapshot,
        ControlRpcMethodV1::TransferLeader => Label::TransferLeader,
        ControlRpcMethodV1::FrontierReport => Label::FrontierReport,
        ControlRpcMethodV1::RollbackCheck => Label::RollbackCheck,
    }
}

/// The closed telemetry label of any control RPC route (single method or batch).
#[must_use]
pub(crate) fn control_rpc_route_label(
    route: ControlRpcRouteV1,
) -> riffdb_observability::ControlRpcMethodLabel {
    match route {
        ControlRpcRouteV1::Single(method) => control_rpc_method_label(method),
        ControlRpcRouteV1::AppendBatch => riffdb_observability::ControlRpcMethodLabel::AppendBatch,
    }
}

fn control_deadline_exceeded() -> Status {
    Status::deadline_exceeded(crate::error::DEADLINE_EXCEEDED_MESSAGE)
}

/// Wire-only control-plane client. Construction does not certify transport
/// trust or grant data authority; the server composition owns the channel's
/// verified TLS identity and the member leaf it presents.
#[cfg(feature = "client")]
#[derive(Clone)]
pub struct ControlPlaneWireClient {
    channel: tonic::transport::Channel,
}

#[cfg(feature = "client")]
impl std::fmt::Debug for ControlPlaneWireClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ControlPlaneWireClient([redacted])")
    }
}

/// Why a control RPC produced no response bytes.
#[cfg(feature = "client")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlPlaneWireError {
    /// The peer could not be reached or failed in transport.
    Unreachable,
    /// No response before the deadline.
    Timeout,
    /// The peer did not authenticate this node's leaf.
    Unauthenticated,
    /// The peer refused at the transport: not confidential, not ready, or
    /// another status.
    Refused,
    /// The peer does not implement this additive RPC method (`UNIMPLEMENTED`),
    /// allowing mixed-version callers to fall back cleanly (`ADR-0444`).
    Unimplemented,
}

#[cfg(feature = "client")]
impl ControlPlaneWireClient {
    /// Wraps a composition-owned channel.
    #[must_use]
    pub const fn new(channel: tonic::transport::Channel) -> Self {
        Self { channel }
    }

    /// Sends one encoded control request and returns the encoded response,
    /// each bounded by the method's limits. No credential is sent: the
    /// channel's member leaf alone authorises the request (ADR-0393
    /// Amendment 1 decision 2). Raw remote status text is discarded.
    pub async fn call(
        &self,
        method: ControlRpcMethodV1,
        request: Vec<u8>,
        database: &str,
        timeout: Duration,
    ) -> Result<Vec<u8>, ControlPlaneWireError> {
        let request_limit = method.max_request_bytes();
        let response_limit = method.max_response_bytes();
        if request.len() > request_limit {
            return Err(ControlPlaneWireError::Refused);
        }
        let mut grpc = tonic::client::Grpc::new(self.channel.clone())
            .max_encoding_message_size(request_limit)
            .max_decoding_message_size(response_limit);
        grpc.ready()
            .await
            .map_err(|_| ControlPlaneWireError::Unreachable)?;
        let mut call = tonic::Request::new(request);
        call.metadata_mut().insert(
            riffdb_proto::DATABASE_METADATA_KEY,
            database
                .parse()
                .map_err(|_| ControlPlaneWireError::Refused)?,
        );
        call.set_timeout(timeout);
        let path = method.path();
        call.extensions_mut().insert(tonic::GrpcMethod::new(
            CONTROL_PLANE_SERVICE_V1,
            path.rsplit('/').next().unwrap_or_default(),
        ));
        let path = tonic::codegen::http::uri::PathAndQuery::from_static(path);
        let response = grpc
            .unary(
                call,
                path,
                BoundedBytesCodec::new(response_limit, request_limit),
            )
            .await
            .map_err(|status| match status.code() {
                tonic::Code::Unauthenticated => ControlPlaneWireError::Unauthenticated,
                tonic::Code::DeadlineExceeded => ControlPlaneWireError::Timeout,
                tonic::Code::Unimplemented => ControlPlaneWireError::Unimplemented,
                tonic::Code::Unavailable | tonic::Code::Unknown => {
                    ControlPlaneWireError::Unreachable
                }
                _ => ControlPlaneWireError::Refused,
            })?;
        Ok(response.into_inner())
    }

    /// Sends one canonical `ControlAppendBatchRequestV1` frame and returns the
    /// encoded `ControlAppendBatchResponseV1` frame (`ADR-0444` Decision 3).
    /// Returns [`ControlPlaneWireError::Unimplemented`] when talking to an
    /// older peer that does not serve `AppendBatch`.
    pub async fn call_append_batch(
        &self,
        request: Vec<u8>,
        timeout: Duration,
    ) -> Result<Vec<u8>, ControlPlaneWireError> {
        let limit = MAX_CONTROL_APPEND_BATCH_BYTES_V1;
        if request.len() > limit {
            return Err(ControlPlaneWireError::Refused);
        }
        let mut grpc = tonic::client::Grpc::new(self.channel.clone())
            .max_encoding_message_size(limit)
            .max_decoding_message_size(limit);
        grpc.ready()
            .await
            .map_err(|_| ControlPlaneWireError::Unreachable)?;
        let mut call = tonic::Request::new(request);
        call.set_timeout(timeout);
        call.extensions_mut().insert(tonic::GrpcMethod::new(
            CONTROL_PLANE_SERVICE_V1,
            "AppendBatch",
        ));
        let path =
            tonic::codegen::http::uri::PathAndQuery::from_static(CONTROL_APPEND_BATCH_PATH_V1);
        let response = grpc
            .unary(call, path, BoundedBytesCodec::new(limit, limit))
            .await
            .map_err(|status| match status.code() {
                tonic::Code::Unauthenticated => ControlPlaneWireError::Unauthenticated,
                tonic::Code::DeadlineExceeded => ControlPlaneWireError::Timeout,
                tonic::Code::Unimplemented => ControlPlaneWireError::Unimplemented,
                tonic::Code::Unavailable | tonic::Code::Unknown => {
                    ControlPlaneWireError::Unreachable
                }
                _ => ControlPlaneWireError::Refused,
            })?;
        Ok(response.into_inner())
    }
}
