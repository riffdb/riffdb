//! Deterministic loopback gRPC conformance proving:
//! - standby command failover never discards transport uncertainty (`OutcomeUnknown`) in favor
//!   of an earlier `PrimaryFenced` refusal across symbolic and generated commands;
//! - `ApplicationSession` mid-flight stream loss returns `OutcomeUnknown`, never `ConnectionFailure`;
//! - client-side Tonic timeout expiration returns `OutcomeUnknown`, never a protocol failure;
//! - concurrent failovers preserve exact topology membership without duplicating standbys or
//!   promoting standbys that returned errors (`DRV-019`, `REP-011`, `POC-005`).

// req: DRV-019, REP-011, POC-005

use std::collections::{BTreeMap, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use riffdb_api_grpc::generated::application_session_service_server::{
    ApplicationSessionService, ApplicationSessionServiceServer,
};
use riffdb_api_grpc::generated::command_service_server::{CommandService, CommandServiceServer};
use riffdb_api_grpc::generated::contract_service_server::{ContractService, ContractServiceServer};
use riffdb_api_grpc::generated::event_service_server::{EventService, EventServiceServer};
use riffdb_api_grpc::{get_active_contract_result_to_proto, status_from_public_error};
use riffdb_client_rust::generated::legal_spend::{
    Amount, CONTRACT_LINEAGE as LEGAL_SPEND_LINEAGE, CONTRACT_VERSION as LEGAL_SPEND_VERSION,
    CREATE_BUDGET_PLAN_HASH, CreateBudget, CreateBudgetOutcome,
};
use riffdb_client_rust::{
    ApplicationClientError, ApplicationCommand, ApplicationSessionIdentity, ApplicationValue,
    AttemptBudget, CallMetadata, ClientError, GeneratedBatchOptions, GeneratedExecutionError,
    ProtocolFailureKind, StableApplicationClient, v1,
};
use riffdb_errors::PublicError;
use riffdb_service::ContractDescriptor;
use riffdb_types::{
    ContractBundleHash, ContractLineage, ContractPlanRootHash, ContractVersion, SourceHash,
};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, oneshot};
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status, Streaming};

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProbeRole {
    FencedPrimary,
    /// Loses the connection on execute and on every recovery call.
    UncertainStandby,
    /// Loses the connection on execute after storing the outcome, and
    /// answers the recovery call as the server does: the stored outcome for
    /// the stored input, the key-reuse error for any other input.
    RecoverableStandby,
    /// Loses the connection on execute and answers the recovery call with
    /// "not found".
    ForgetfulStandby,
    /// Loses the connection on execute while the admission is still pending,
    /// so the recovery call reports the outcome unknown.
    PendingStandby,
    /// Loses the connection on execute and has no recovery call at all: a
    /// server from before the call existed.
    PredatesRecovery,
    FollowerStandby,
    PromotedStandby,
    DeniedStandby,
    HungPrimary,
}

struct FailoverProbeNode {
    role: Mutex<ProbeRole>,
    lineage: &'static str,
    version: u64,
    bundle_hash: [u8; 32],
    execute_calls: AtomicUsize,
    batch_calls: AtomicUsize,
    /// Key-only lookups. SDK recovery never issues one.
    get_outcome_calls: AtomicUsize,
    recover_outcome_calls: AtomicUsize,
    observed_requests: Mutex<Vec<v1::ExecuteCommandRequest>>,
    observed_recovery_requests: Mutex<Vec<v1::ExecuteCommandRequest>>,
    stored_outcome: Mutex<Option<v1::ExecuteCommandResponse>>,
    /// The input the stored outcome was committed for. `None` means the
    /// stored outcome belongs to whatever input this node receives.
    stored_input: Mutex<Option<v1::Value>>,
    sever_socket: Notify,
    barrier: Option<Arc<tokio::sync::Barrier>>,
    /// Scripted answers to successive contextual reaction dispatches.
    reaction_answers: Mutex<VecDeque<ReactionAnswer>>,
    reaction_calls: AtomicUsize,
    observed_reactions: Mutex<Vec<v1::ExecuteContextualReactionRequest>>,
}

/// One scripted answer to a contextual reaction dispatch.
#[derive(Clone, Copy, Debug)]
enum ReactionAnswer {
    /// The node committed the reaction and the reply was lost in transit.
    CommitAndLoseReply,
    /// The node was demoted after the commit: it now refuses as a follower.
    FollowerMode,
    /// The node refuses the dispatch for authorization.
    AuthorizationDenied,
    /// The node replays the stored outcome of the committed reaction.
    ReplayStoredOutcome,
}

impl FailoverProbeNode {
    fn new(
        role: ProbeRole,
        lineage: &'static str,
        version: u64,
        bundle_hash: [u8; 32],
        barrier: Option<Arc<tokio::sync::Barrier>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            role: Mutex::new(role),
            lineage,
            version,
            bundle_hash,
            execute_calls: AtomicUsize::new(0),
            batch_calls: AtomicUsize::new(0),
            get_outcome_calls: AtomicUsize::new(0),
            recover_outcome_calls: AtomicUsize::new(0),
            observed_requests: Mutex::new(Vec::new()),
            observed_recovery_requests: Mutex::new(Vec::new()),
            stored_outcome: Mutex::new(None),
            stored_input: Mutex::new(None),
            sever_socket: Notify::new(),
            barrier,
            reaction_answers: Mutex::new(VecDeque::new()),
            reaction_calls: AtomicUsize::new(0),
            observed_reactions: Mutex::new(Vec::new()),
        })
    }
}

#[derive(Clone)]
struct FailoverProbeSvc(Arc<FailoverProbeNode>);

#[tonic::async_trait]
impl CommandService for FailoverProbeSvc {
    async fn execute(
        &self,
        request: Request<v1::ExecuteCommandRequest>,
    ) -> Result<Response<v1::ExecuteCommandResponse>, Status> {
        self.0.execute_calls.fetch_add(1, Ordering::SeqCst);
        self.0
            .observed_requests
            .lock()
            .expect("lock requests")
            .push(request.into_inner());
        if let Some(barrier) = &self.0.barrier {
            barrier.wait().await;
        }
        let role = *self.0.role.lock().expect("lock role");
        match role {
            ProbeRole::FencedPrimary => {
                Err(status_from_public_error(&PublicError::primary_fenced()))
            }
            ProbeRole::UncertainStandby
            | ProbeRole::RecoverableStandby
            | ProbeRole::ForgetfulStandby
            | ProbeRole::PendingStandby
            | ProbeRole::PredatesRecovery => {
                self.0.sever_socket.notify_waiters();
                std::future::pending().await
            }
            ProbeRole::FollowerStandby => {
                Err(status_from_public_error(&PublicError::follower_mode()))
            }
            ProbeRole::PromotedStandby => Ok(Response::new(v1::ExecuteCommandResponse {
                status: v1::execute_command_response::CompletionStatus::ExecutedReadOnly as i32,
                commit_sequence: 0,
                contract_version: self.0.version,
                plan_hash: vec![0x44; 32],
                outcome_type: "Created".to_owned(),
                outcome: Some(v1::Value {
                    kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord {
                        fields: Vec::new(),
                    })),
                }),
                provenance_uri: String::new(),
                durability_mode: String::new(),
                outcome_uri: None,
                history_incarnation: 2,
            })),
            ProbeRole::DeniedStandby => Err(status_from_public_error(
                &PublicError::authorization_denied(),
            )),
            ProbeRole::HungPrimary => std::future::pending().await,
        }
    }

    async fn execute_batch(
        &self,
        _request: Request<v1::ExecuteCommandBatchRequest>,
    ) -> Result<Response<v1::ExecuteCommandBatchResponse>, Status> {
        self.0.batch_calls.fetch_add(1, Ordering::SeqCst);
        let role = *self.0.role.lock().expect("lock role");
        if role == ProbeRole::RecoverableStandby {
            // The whole batch reply is lost after the server took it.
            self.0.sever_socket.notify_waiters();
            return std::future::pending().await;
        }
        Err(Status::unimplemented("unused in failover probe"))
    }

    async fn get_outcome(
        &self,
        _request: Request<v1::GetOutcomeRequest>,
    ) -> Result<Response<v1::GetOutcomeResponse>, Status> {
        // The key-only form answers for whatever input the key holds, so SDK
        // recovery must never issue it. Every test asserts this stays zero.
        self.0.get_outcome_calls.fetch_add(1, Ordering::SeqCst);
        Err(Status::unimplemented("unused in failover probe"))
    }

    async fn recover_outcome(
        &self,
        request: Request<v1::ExecuteCommandRequest>,
    ) -> Result<Response<v1::GetOutcomeResponse>, Status> {
        self.0.recover_outcome_calls.fetch_add(1, Ordering::SeqCst);
        let request = request.into_inner();
        self.0
            .observed_recovery_requests
            .lock()
            .expect("lock recovery requests")
            .push(request.clone());
        let role = *self.0.role.lock().expect("lock role");
        match role {
            ProbeRole::HungPrimary => std::future::pending().await,
            ProbeRole::RecoverableStandby => {
                let stored_input = self.0.stored_input.lock().expect("lock stored input");
                if stored_input
                    .as_ref()
                    .is_some_and(|stored| Some(stored) != request.input.as_ref())
                {
                    return Err(status_from_public_error(
                        &PublicError::idempotency_key_reuse(),
                    ));
                }
                Ok(Response::new(v1::GetOutcomeResponse {
                    result: Some(v1::get_outcome_response::Result::Found(
                        self.0
                            .stored_outcome
                            .lock()
                            .expect("lock stored outcome")
                            .clone()
                            .expect("recoverable standby stores an outcome"),
                    )),
                }))
            }
            ProbeRole::ForgetfulStandby => Ok(Response::new(v1::GetOutcomeResponse {
                result: Some(v1::get_outcome_response::Result::NotFound(v1::Unit {})),
            })),
            ProbeRole::PendingStandby => {
                Err(status_from_public_error(&PublicError::outcome_unknown()))
            }
            // What a server without the method answers.
            ProbeRole::PredatesRecovery => Err(Status::unimplemented("")),
            _ => {
                self.0.sever_socket.notify_waiters();
                std::future::pending().await
            }
        }
    }
}

#[tonic::async_trait]
impl ApplicationSessionService for FailoverProbeSvc {
    type OpenStream = Pin<
        Box<dyn futures_util::Stream<Item = Result<v1::ApplicationSessionResponse, Status>> + Send>,
    >;

    async fn open(
        &self,
        request: Request<Streaming<v1::ApplicationSessionRequest>>,
    ) -> Result<Response<Self::OpenStream>, Status> {
        let mut inbound = request.into_inner();
        let first = inbound
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("missing open"))?;
        let Some(v1::application_session_request::Request::Open(open)) = first.request else {
            return Err(Status::invalid_argument("expected Open"));
        };
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tx.send(Ok(v1::ApplicationSessionResponse {
            correlation_id: first.correlation_id,
            response: Some(v1::application_session_response::Response::Opened(
                v1::ApplicationSessionOpened {
                    protocol_version: open.protocol_version,
                    contract: open.contract,
                    query_module_hashes: open.query_module_hashes,
                    application_lock_hash: open.application_lock_hash,
                    maximum_in_flight: open.requested_max_in_flight,
                },
            )),
        }))
        .await
        .map_err(|_| Status::unavailable("closed"))?;

        let node = Arc::clone(&self.0);
        tokio::spawn(async move {
            while let Ok(Some(msg)) = inbound.message().await {
                if let Some(v1::application_session_request::Request::Command(cmd)) = msg.request {
                    node.execute_calls.fetch_add(1, Ordering::SeqCst);
                    node.observed_requests
                        .lock()
                        .expect("lock requests")
                        .push(cmd);
                    node.sever_socket.notify_waiters();
                    // Drop `tx` so the response stream ends mid-flight!
                    drop(tx);
                    return;
                }
            }
        });

        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        Ok(Response::new(Box::pin(stream)))
    }
}

#[tonic::async_trait]
impl ContractService for FailoverProbeSvc {
    async fn validate_contract(
        &self,
        _request: Request<v1::ValidateContractRequest>,
    ) -> Result<Response<v1::ValidateContractResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn explain_command(
        &self,
        _request: Request<v1::ExplainCommandRequest>,
    ) -> Result<Response<v1::ExplainCommandResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn deploy_contract(
        &self,
        _request: Request<v1::DeployContractRequest>,
    ) -> Result<Response<v1::DeployContractResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn get_active_contract(
        &self,
        _request: Request<v1::GetActiveContractRequest>,
    ) -> Result<Response<v1::GetActiveContractResponse>, Status> {
        let descriptor = ContractDescriptor::genesis(
            ContractLineage::new(self.0.lineage).expect("valid lineage"),
            ContractVersion::new(self.0.version).expect("valid version"),
            ContractBundleHash::from_bytes(self.0.bundle_hash),
            SourceHash::from_bytes([0x22; 32]),
            ContractPlanRootHash::from_bytes([0x33; 32]),
        );
        let mut response = get_active_contract_result_to_proto(
            &riffdb_service::GetActiveContractResult::Present(descriptor),
        );
        response.database_alias = "default".to_owned();
        Ok(Response::new(response))
    }

    async fn get_contract_version(
        &self,
        _request: Request<v1::GetContractVersionRequest>,
    ) -> Result<Response<v1::GetContractVersionResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn discover_command_tools(
        &self,
        _request: Request<v1::DiscoverCommandToolsRequest>,
    ) -> Result<Response<v1::DiscoverCommandToolsResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn discover_resources(
        &self,
        _request: Request<v1::DiscoverResourcesRequest>,
    ) -> Result<Response<v1::DiscoverResourcesResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn get_reactive_wakeup(
        &self,
        _request: Request<v1::GetReactiveWakeupRequest>,
    ) -> Result<Response<v1::GetReactiveWakeupResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
}

#[tonic::async_trait]
impl EventService for FailoverProbeSvc {
    type StreamEventConsumerStream = Pin<
        Box<dyn futures_util::Stream<Item = Result<v1::ConsumeEventStreamResponse, Status>> + Send>,
    >;

    async fn describe_event(
        &self,
        _request: Request<v1::DescribeEventRequest>,
    ) -> Result<Response<v1::DescribeEventResponse>, Status> {
        Err(Status::unimplemented("unused in reaction probe"))
    }

    async fn replay_events(
        &self,
        _request: Request<v1::ReplayEventsRequest>,
    ) -> Result<Response<v1::ReplayEventsResponse>, Status> {
        Err(Status::unimplemented("unused in reaction probe"))
    }

    async fn tail_events(
        &self,
        _request: Request<v1::TailEventsRequest>,
    ) -> Result<Response<v1::TailEventsResponse>, Status> {
        Err(Status::unimplemented("unused in reaction probe"))
    }

    async fn consume_event_stream(
        &self,
        _request: Request<v1::ConsumeEventStreamRequest>,
    ) -> Result<Response<v1::ConsumeEventStreamResponse>, Status> {
        Err(Status::unimplemented("unused in reaction probe"))
    }

    async fn stream_event_consumer(
        &self,
        _request: Request<v1::ConsumeEventStreamRequest>,
    ) -> Result<Response<Self::StreamEventConsumerStream>, Status> {
        Err(Status::unimplemented("unused in reaction probe"))
    }

    async fn acknowledge_event_stream(
        &self,
        _request: Request<v1::AcknowledgeEventStreamRequest>,
    ) -> Result<Response<v1::AcknowledgeEventStreamResponse>, Status> {
        Err(Status::unimplemented("unused in reaction probe"))
    }

    async fn negative_acknowledge_event_stream(
        &self,
        _request: Request<v1::NegativeAcknowledgeEventStreamRequest>,
    ) -> Result<Response<v1::EventConsumerMutationResponse>, Status> {
        Err(Status::unimplemented("unused in reaction probe"))
    }

    async fn seek_event_stream_consumer(
        &self,
        _request: Request<v1::SeekEventStreamConsumerRequest>,
    ) -> Result<Response<v1::EventConsumerMutationResponse>, Status> {
        Err(Status::unimplemented("unused in reaction probe"))
    }

    async fn retire_event_stream_consumer(
        &self,
        _request: Request<v1::RetireEventStreamConsumerRequest>,
    ) -> Result<Response<v1::EventConsumerMutationResponse>, Status> {
        Err(Status::unimplemented("unused in reaction probe"))
    }

    async fn get_event_stream_consumer_status(
        &self,
        _request: Request<v1::GetEventStreamConsumerStatusRequest>,
    ) -> Result<Response<v1::GetEventStreamConsumerStatusResponse>, Status> {
        Err(Status::unimplemented("unused in reaction probe"))
    }

    async fn consume_contextual_subscription(
        &self,
        _request: Request<v1::ConsumeContextualSubscriptionRequest>,
    ) -> Result<Response<v1::ConsumeContextualSubscriptionResponse>, Status> {
        Err(Status::unimplemented("unused in reaction probe"))
    }

    async fn acknowledge_contextual_subscription(
        &self,
        _request: Request<v1::AcknowledgeContextualSubscriptionRequest>,
    ) -> Result<Response<v1::EventConsumerMutationResponse>, Status> {
        Err(Status::unimplemented("unused in reaction probe"))
    }

    async fn negative_acknowledge_contextual_subscription(
        &self,
        _request: Request<v1::NegativeAcknowledgeContextualSubscriptionRequest>,
    ) -> Result<Response<v1::EventConsumerMutationResponse>, Status> {
        Err(Status::unimplemented("unused in reaction probe"))
    }

    async fn get_contextual_subscription_status(
        &self,
        _request: Request<v1::GetContextualSubscriptionStatusRequest>,
    ) -> Result<Response<v1::GetEventStreamConsumerStatusResponse>, Status> {
        Err(Status::unimplemented("unused in reaction probe"))
    }

    async fn execute_contextual_reaction(
        &self,
        request: Request<v1::ExecuteContextualReactionRequest>,
    ) -> Result<Response<v1::ExecuteCommandResponse>, Status> {
        self.0.reaction_calls.fetch_add(1, Ordering::SeqCst);
        self.0
            .observed_reactions
            .lock()
            .expect("lock reactions")
            .push(request.into_inner());
        let answer = self
            .0
            .reaction_answers
            .lock()
            .expect("lock reaction answers")
            .pop_front()
            .expect("a scripted reaction answer");
        match answer {
            ReactionAnswer::CommitAndLoseReply => {
                self.0.sever_socket.notify_waiters();
                std::future::pending().await
            }
            ReactionAnswer::FollowerMode => {
                Err(status_from_public_error(&PublicError::follower_mode()))
            }
            ReactionAnswer::AuthorizationDenied => Err(status_from_public_error(
                &PublicError::authorization_denied(),
            )),
            ReactionAnswer::ReplayStoredOutcome => Ok(Response::new(stored_outcome(
                1,
                [0x44; 32],
                "CommentAdded",
                Vec::new(),
            ))),
        }
    }
}

struct RunningProbe {
    node: Arc<FailoverProbeNode>,
    addr: std::net::SocketAddr,
    client: StableApplicationClient,
    shutdown: Option<oneshot::Sender<()>>,
    proxy_task: Option<tokio::task::JoinHandle<()>>,
    join: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

impl RunningProbe {
    async fn spawn(
        role: ProbeRole,
        lineage: &'static str,
        version: u64,
        bundle_hash: [u8; 32],
    ) -> Self {
        Self::spawn_with_options(role, lineage, version, bundle_hash, None, None).await
    }

    async fn spawn_with_options(
        role: ProbeRole,
        lineage: &'static str,
        version: u64,
        bundle_hash: [u8; 32],
        barrier: Option<Arc<tokio::sync::Barrier>>,
        rpc_timeout: Option<Duration>,
    ) -> Self {
        let node = FailoverProbeNode::new(role, lineage, version, bundle_hash, barrier);
        let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("loopback")).expect("bind");
        let backend_addr = incoming.local_addr().expect("local_addr");
        let (tx, rx) = oneshot::channel();
        let svc_cmd = FailoverProbeSvc(Arc::clone(&node));
        let svc_contract = FailoverProbeSvc(Arc::clone(&node));
        let svc_session = FailoverProbeSvc(Arc::clone(&node));
        let svc_event = FailoverProbeSvc(Arc::clone(&node));
        let join = tokio::spawn(
            Server::builder()
                .add_service(CommandServiceServer::new(svc_cmd))
                .add_service(ContractServiceServer::new(svc_contract))
                .add_service(ApplicationSessionServiceServer::new(svc_session))
                .add_service(EventServiceServer::new(svc_event))
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = rx.await;
                }),
        );

        let (connect_addr, proxy_task) = if matches!(
            role,
            ProbeRole::UncertainStandby
                | ProbeRole::RecoverableStandby
                | ProbeRole::ForgetfulStandby
                | ProbeRole::PendingStandby
                | ProbeRole::PredatesRecovery
        ) {
            let proxy_listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind severable tcp proxy");
            let proxy_addr = proxy_listener.local_addr().expect("proxy addr");
            let proxy_node = Arc::clone(&node);
            let handle = tokio::spawn(async move {
                while let Ok((mut client_stream, _)) = proxy_listener.accept().await {
                    let Ok(mut server_stream) = TcpStream::connect(backend_addr).await else {
                        return;
                    };
                    let sever = Arc::clone(&proxy_node);
                    tokio::spawn(async move {
                        let severed = sever.sever_socket.notified();
                        tokio::select! {
                            _ = tokio::io::copy_bidirectional(&mut client_stream, &mut server_stream) => {}
                            () = severed => {}
                        }
                    });
                }
            });
            (proxy_addr, Some(handle))
        } else {
            (backend_addr, None)
        };

        let mut endpoint: tonic::transport::Endpoint =
            format!("http://{connect_addr}").parse().expect("uri");
        if let Some(timeout) = rpc_timeout {
            endpoint = endpoint.timeout(timeout);
        }
        let client = StableApplicationClient::connect(endpoint)
            .await
            .expect("connect probe client");
        Self {
            node,
            addr: connect_addr,
            client,
            shutdown: Some(tx),
            proxy_task,
            join,
        }
    }

    async fn stop(mut self) {
        if let Some(proxy) = self.proxy_task.take() {
            proxy.abort();
        }
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        self.join
            .await
            .expect("probe server join")
            .expect("probe server clean shutdown");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn symbolic_command_failover_preserves_outcome_unknown_after_primary_fenced() {
    let bundle_hash = [0x42; 32];
    let primary = RunningProbe::spawn(ProbeRole::FencedPrimary, "TicketDesk", 1, bundle_hash).await;
    let standby_uncertain =
        RunningProbe::spawn(ProbeRole::UncertainStandby, "TicketDesk", 1, bundle_hash).await;
    let standby_follower =
        RunningProbe::spawn(ProbeRole::FollowerStandby, "TicketDesk", 1, bundle_hash).await;

    let mut client = primary
        .client
        .clone()
        .with_standby_clients(vec![
            standby_uncertain.client.clone(),
            standby_follower.client.clone(),
        ])
        .expect("attach standbys");
    let metadata = CallMetadata::default();
    client
        .verify_active_contract("default", "TicketDesk", 1, bundle_hash, &metadata)
        .await
        .expect("verify active contract");

    let command = ApplicationCommand::new(
        "CreateTicket",
        Some(1),
        BTreeMap::from([
            (
                "idempotency_key".to_owned(),
                ApplicationValue::String("idem-symbolic-uncertain-1".to_owned()),
            ),
            (
                "title".to_owned(),
                ApplicationValue::String("Failover uncertainty safety".to_owned()),
            ),
        ]),
    )
    .expect("symbolic command");

    let err = client
        .execute_command(
            command,
            AttemptBudget::new(1).expect("single submission budget"),
            &metadata,
        )
        .await
        .expect_err("uncertain standby submission must return an error");

    assert!(
        matches!(
            err,
            ApplicationClientError::Client(ClientError::OutcomeUnknown(_))
        ),
        "standby transport uncertainty after PrimaryFenced MUST surface OutcomeUnknown (never PrimaryFenced), got: {err:?}"
    );
    assert_eq!(primary.node.execute_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        standby_uncertain.node.execute_calls.load(Ordering::SeqCst),
        1,
        "uncertain standby must receive exactly 1 submission within AttemptBudget(1)"
    );
    assert_eq!(
        standby_follower.node.execute_calls.load(Ordering::SeqCst),
        0,
        "trailing follower standby must not be probed after uncertain standby submission"
    );
    assert_eq!(
        primary.node.observed_requests.lock().unwrap()[0].input,
        standby_uncertain.node.observed_requests.lock().unwrap()[0].input,
        "standby submission must preserve the exact command input and idempotency key"
    );

    primary.stop().await;
    standby_uncertain.stop().await;
    standby_follower.stop().await;
}

/// A durable outcome as the server stores it for a later lookup.
fn stored_outcome(
    version: u64,
    plan_hash: [u8; 32],
    outcome_type: &str,
    fields: Vec<v1::ValueField>,
) -> v1::ExecuteCommandResponse {
    v1::ExecuteCommandResponse {
        status: v1::execute_command_response::CompletionStatus::Replayed as i32,
        commit_sequence: 7,
        contract_version: version,
        plan_hash: plan_hash.to_vec(),
        outcome_type: outcome_type.to_owned(),
        outcome: Some(v1::Value {
            kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord { fields })),
        }),
        provenance_uri: "riffdb://provenance/019bf6aa-a640-7de6-89c9-8a7f70bbbd23".to_owned(),
        durability_mode: "sync".to_owned(),
        outcome_uri: None,
        history_incarnation: 2,
    }
}

fn symbolic_create_ticket(key: &str) -> ApplicationCommand {
    ApplicationCommand::new(
        "CreateTicket",
        Some(1),
        BTreeMap::from([
            (
                "idempotency_key".to_owned(),
                ApplicationValue::String(key.to_owned()),
            ),
            (
                "title".to_owned(),
                ApplicationValue::String("Recovered after an uncertain submission".to_owned()),
            ),
        ]),
    )
    .expect("symbolic command")
}

fn generated_create_budget(key: &str) -> CreateBudget {
    CreateBudget {
        idempotency_key: key.to_owned(),
        organization_id: [0x11; 16],
        fiscal_year: 2026,
        approved_amount: Amount::from_minor_units(500_000).expect("amount"),
    }
}

/// The recovery every surface issues: the exact request it submitted, input
/// included, offered once to the input-bound recovery call. The command was
/// submitted exactly once and the key-only lookup was never used.
fn assert_one_exact_lookup(probe: &RunningProbe, command: &str) {
    assert_eq!(
        probe.node.execute_calls.load(Ordering::SeqCst),
        1,
        "recovery must never resubmit the command"
    );
    assert_eq!(
        probe.node.get_outcome_calls.load(Ordering::SeqCst),
        0,
        "SDK recovery never issues the key-only lookup"
    );
    let submitted = probe.node.observed_requests.lock().unwrap();
    let recoveries = probe.node.observed_recovery_requests.lock().unwrap();
    assert_eq!(
        recoveries.len(),
        1,
        "exactly one recovery call reaches the server"
    );
    assert_eq!(recoveries[0].command_name, command);
    assert_eq!(recoveries[0].command_name, submitted[0].command_name);
    assert_eq!(
        recoveries[0].expected_contract_version,
        submitted[0].expected_contract_version
    );
    assert_eq!(
        recoveries[0].input, submitted[0].input,
        "recovery carries the submitted input, so the server answers for this request only"
    );
    assert_ne!(recoveries[0].request_id, submitted[0].request_id);
}

/// The wire input of a symbolic `CreateTicket` with this key and title.
fn create_ticket_input(key: &str, title: &str) -> v1::Value {
    v1::Value {
        kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord {
            fields: vec![
                v1::ValueField {
                    field_id: None,
                    name: "idempotency_key".to_owned(),
                    value: Some(v1::Value {
                        kind: Some(v1::value::Kind::StringValue(key.to_owned())),
                    }),
                },
                v1::ValueField {
                    field_id: None,
                    name: "title".to_owned(),
                    value: Some(v1::Value {
                        kind: Some(v1::value::Kind::StringValue(title.to_owned())),
                    }),
                },
            ],
        })),
    }
}

// The blocker this suite exists for: the key already holds an outcome for
// input A, the caller submits input B under that key, and the connection is
// lost. The lookup must not hand A's outcome to B's caller as success.
// req: DRV-001, DRV-012, OUT-002
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn symbolic_command_never_receives_another_inputs_outcome_under_the_same_key() {
    let bundle_hash = [0x55; 32];
    let probe =
        RunningProbe::spawn(ProbeRole::RecoverableStandby, "TicketDesk", 1, bundle_hash).await;
    *probe.node.stored_outcome.lock().unwrap() =
        Some(stored_outcome(1, [0x44; 32], "Created", Vec::new()));
    *probe.node.stored_input.lock().unwrap() = Some(create_ticket_input(
        "idem-symbolic-reused-1",
        "Input A, committed earlier under this key",
    ));
    let mut client = probe.client.clone();
    let metadata = CallMetadata::default();

    let error = client
        .execute_command(
            symbolic_create_ticket("idem-symbolic-reused-1"),
            AttemptBudget::new(1).expect("single submission budget"),
            &metadata,
        )
        .await
        .expect_err("input B must never be told it succeeded with input A's outcome");

    assert!(
        matches!(
            &error,
            ApplicationClientError::Client(error)
                if error.public_error().is_some_and(|error| {
                    error.kind() == riffdb_errors::PublicErrorKind::IdempotencyKeyReuse
                }) || error.application_error().is_some_and(|error| {
                    error.code() == riffdb_errors::ApplicationErrorCode::IdempotencyKeyReuse
                })
        ),
        "got: {error:?}"
    );
    assert_one_exact_lookup(&probe, "CreateTicket");
    probe.stop().await;
}

// req: DRV-001, DRV-012, OUT-002
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_command_never_receives_another_inputs_outcome_under_the_same_key() {
    let bundle_hash = [0x56; 32];
    let probe = RunningProbe::spawn(
        ProbeRole::RecoverableStandby,
        LEGAL_SPEND_LINEAGE,
        LEGAL_SPEND_VERSION,
        bundle_hash,
    )
    .await;
    *probe.node.stored_outcome.lock().unwrap() = Some(stored_outcome(
        LEGAL_SPEND_VERSION,
        CREATE_BUDGET_PLAN_HASH,
        "BudgetAlreadyExists",
        Vec::new(),
    ));
    // Any input but the one about to be submitted.
    *probe.node.stored_input.lock().unwrap() =
        Some(create_ticket_input("idem-generated-reused-1", "Input A"));
    let mut client = probe.client.clone();
    let metadata = CallMetadata::default();

    let error = client
        .execute_generated_command(
            &generated_create_budget("idem-generated-reused-1"),
            AttemptBudget::new(1).expect("single submission budget"),
            &metadata,
        )
        .await
        .expect_err("input B must never be told it succeeded with input A's outcome");

    assert!(
        matches!(
            &error,
            GeneratedExecutionError::Client(error)
                if error.public_error().is_some_and(|error| {
                    error.kind() == riffdb_errors::PublicErrorKind::IdempotencyKeyReuse
                }) || error.application_error().is_some_and(|error| {
                    error.code() == riffdb_errors::ApplicationErrorCode::IdempotencyKeyReuse
                })
        ),
        "got: {error:?}"
    );
    assert_one_exact_lookup(&probe, "CreateBudget");
    probe.stop().await;
}

// A pending admission answers the recovery call with OutcomeUnknown, and the
// caller's same-key retry is one more submission of the same request, which
// the server deduplicates by that key.
// req: DRV-001, OUT-002
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pending_outcome_stays_unknown_and_the_same_key_retry_resubmits_the_same_request() {
    let bundle_hash = [0x57; 32];
    let probe = RunningProbe::spawn(ProbeRole::PendingStandby, "TicketDesk", 1, bundle_hash).await;
    let mut client = probe.client.clone();
    let metadata = CallMetadata::default();

    let error = client
        .execute_command(
            symbolic_create_ticket("idem-symbolic-pending-1"),
            AttemptBudget::new(1).expect("single submission budget"),
            &metadata,
        )
        .await
        .expect_err("a pending admission leaves the outcome unknown");
    assert!(
        matches!(
            error,
            ApplicationClientError::Client(ClientError::OutcomeUnknown(_))
        ),
        "got: {error:?}"
    );
    assert_one_exact_lookup(&probe, "CreateTicket");

    // The admission completes; the caller retries under the same key.
    *probe.node.role.lock().unwrap() = ProbeRole::PromotedStandby;
    let mut retry = probe.client.clone();
    retry
        .execute_command(
            symbolic_create_ticket("idem-symbolic-pending-1"),
            AttemptBudget::new(1).expect("single submission budget"),
            &metadata,
        )
        .await
        .expect("the same-key retry is answered");
    {
        let submitted = probe.node.observed_requests.lock().unwrap();
        assert_eq!(submitted.len(), 2);
        assert_eq!(
            submitted[0].input, submitted[1].input,
            "the retry carries the same key and input, which is what the server deduplicates"
        );
    }
    assert_eq!(probe.node.recover_outcome_calls.load(Ordering::SeqCst), 1);
    probe.stop().await;
}

// A server from before the recovery call cannot answer for this request.
// The client names the upgrade; it does not fall back to the key-only lookup
// and does not report a plain unknown outcome.
// req: DRV-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_without_the_recovery_call_is_refused_by_naming_the_upgrade() {
    let bundle_hash = [0x58; 32];
    let probe =
        RunningProbe::spawn(ProbeRole::PredatesRecovery, "TicketDesk", 1, bundle_hash).await;
    let mut client = probe.client.clone();
    let metadata = CallMetadata::default();

    let error = client
        .execute_command(
            symbolic_create_ticket("idem-symbolic-old-server-1"),
            AttemptBudget::new(1).expect("single submission budget"),
            &metadata,
        )
        .await
        .expect_err("an old server cannot recover the outcome");

    let ApplicationClientError::Client(ClientError::Protocol(failure)) = &error else {
        panic!("expected the typed refusal, got: {error:?}");
    };
    assert_eq!(
        failure.kind(),
        ProtocolFailureKind::OutcomeRecoveryUnsupported
    );
    assert_eq!(
        failure.to_string(),
        "the server does not support outcome recovery; upgrade the server"
    );
    assert_one_exact_lookup(&probe, "CreateTicket");
    probe.stop().await;
}

// Failover combined with recovery: the primary loses the connection and
// cannot answer its recovery call, so the same request fails over to the
// standby under the same key. The standby loses it too, but answers its own
// input-bound recovery call with the stored outcome.
// req: DRV-001, DRV-019, REP-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failover_after_an_uncertain_primary_recovers_by_the_input_bound_call_on_the_standby() {
    let bundle_hash = [0x59; 32];
    let primary =
        RunningProbe::spawn(ProbeRole::UncertainStandby, "TicketDesk", 1, bundle_hash).await;
    let standby =
        RunningProbe::spawn(ProbeRole::RecoverableStandby, "TicketDesk", 1, bundle_hash).await;
    *standby.node.stored_outcome.lock().unwrap() =
        Some(stored_outcome(1, [0x44; 32], "Created", Vec::new()));
    let mut client = primary
        .client
        .clone()
        .with_standby_clients(vec![standby.client.clone()])
        .expect("attach standby");
    let metadata = CallMetadata::default();
    client
        .verify_active_contract("default", "TicketDesk", 1, bundle_hash, &metadata)
        .await
        .expect("verify active contract");

    let result = client
        .execute_command(
            symbolic_create_ticket("idem-symbolic-failover-1"),
            AttemptBudget::new(1).expect("single submission budget"),
            &metadata,
        )
        .await
        .expect("the standby's stored outcome is the command's result");

    assert_eq!(result.commit_sequence, Some(7));
    assert!(result.replayed);
    // Each peer saw one submission and one recovery call for it; the standby
    // received the primary's exact request.
    assert_eq!(primary.node.execute_calls.load(Ordering::SeqCst), 1);
    assert_eq!(primary.node.recover_outcome_calls.load(Ordering::SeqCst), 1);
    assert_eq!(primary.node.get_outcome_calls.load(Ordering::SeqCst), 0);
    assert_one_exact_lookup(&standby, "CreateTicket");
    assert_eq!(
        primary.node.observed_requests.lock().unwrap()[0].input,
        standby.node.observed_recovery_requests.lock().unwrap()[0].input,
        "the standby's recovery call is bound to the input the primary was sent"
    );

    primary.stop().await;
    standby.stop().await;
}

// req: DRV-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn symbolic_command_returns_the_stored_outcome_after_an_uncertain_submission() {
    let bundle_hash = [0x51; 32];
    let probe =
        RunningProbe::spawn(ProbeRole::RecoverableStandby, "TicketDesk", 1, bundle_hash).await;
    *probe.node.stored_outcome.lock().unwrap() =
        Some(stored_outcome(1, [0x44; 32], "Created", Vec::new()));
    let mut client = probe.client.clone();
    let metadata = CallMetadata::default();

    let result = client
        .execute_command(
            symbolic_create_ticket("idem-symbolic-stored-1"),
            AttemptBudget::new(1).expect("single submission budget"),
            &metadata,
        )
        .await
        .expect("a stored outcome is the command's result");

    assert_eq!(result.outcome.as_deref(), Some("Created"));
    assert_eq!(result.commit_sequence, Some(7));
    assert!(result.replayed);
    assert_one_exact_lookup(&probe, "CreateTicket");
    probe.stop().await;
}

// req: DRV-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn symbolic_command_reports_outcome_unknown_when_no_outcome_is_stored() {
    let bundle_hash = [0x52; 32];
    let probe =
        RunningProbe::spawn(ProbeRole::ForgetfulStandby, "TicketDesk", 1, bundle_hash).await;
    let mut client = probe.client.clone();
    let metadata = CallMetadata::default();

    let error = client
        .execute_command(
            symbolic_create_ticket("idem-symbolic-forgotten-1"),
            AttemptBudget::new(1).expect("single submission budget"),
            &metadata,
        )
        .await
        .expect_err("no stored outcome leaves the outcome unknown");

    assert!(
        matches!(
            error,
            ApplicationClientError::Client(ClientError::OutcomeUnknown(_))
        ),
        "got: {error:?}"
    );
    assert_one_exact_lookup(&probe, "CreateTicket");
    probe.stop().await;
}

// req: DRV-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_command_returns_the_stored_outcome_after_an_uncertain_submission() {
    let bundle_hash = [0x53; 32];
    let probe = RunningProbe::spawn(
        ProbeRole::RecoverableStandby,
        LEGAL_SPEND_LINEAGE,
        LEGAL_SPEND_VERSION,
        bundle_hash,
    )
    .await;
    *probe.node.stored_outcome.lock().unwrap() = Some(stored_outcome(
        LEGAL_SPEND_VERSION,
        CREATE_BUDGET_PLAN_HASH,
        "BudgetAlreadyExists",
        vec![
            v1::ValueField {
                field_id: Some(1),
                name: String::new(),
                value: Some(v1::Value {
                    kind: Some(v1::value::Kind::I64Value(2026)),
                }),
            },
            v1::ValueField {
                field_id: Some(2),
                name: String::new(),
                value: Some(v1::Value {
                    kind: Some(v1::value::Kind::UuidValue(vec![0x11; 16])),
                }),
            },
        ],
    ));
    let mut client = probe.client.clone();
    let metadata = CallMetadata::default();

    let execution = client
        .execute_generated_command(
            &generated_create_budget("idem-generated-stored-1"),
            AttemptBudget::new(1).expect("single submission budget"),
            &metadata,
        )
        .await
        .expect("a stored outcome is the command's result");

    assert!(matches!(
        execution.outcome,
        CreateBudgetOutcome::BudgetAlreadyExists {
            organization_id,
            fiscal_year: 2026,
        } if organization_id == [0x11; 16]
    ));
    assert_one_exact_lookup(&probe, "CreateBudget");
    probe.stop().await;
}

// A batch whose reply is lost re-enters each item alone under its own key.
// When that re-entry is uncertain too, the item is offered to the same
// input-bound recovery call as a single command, and the stored outcome is
// the item's result.
// req: DRV-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_item_returns_the_stored_outcome_after_an_uncertain_batch() {
    let bundle_hash = [0x57; 32];
    let probe = RunningProbe::spawn(
        ProbeRole::RecoverableStandby,
        LEGAL_SPEND_LINEAGE,
        LEGAL_SPEND_VERSION,
        bundle_hash,
    )
    .await;
    *probe.node.stored_outcome.lock().unwrap() = Some(stored_outcome(
        LEGAL_SPEND_VERSION,
        CREATE_BUDGET_PLAN_HASH,
        "BudgetAlreadyExists",
        vec![
            v1::ValueField {
                field_id: Some(1),
                name: String::new(),
                value: Some(v1::Value {
                    kind: Some(v1::value::Kind::I64Value(2026)),
                }),
            },
            v1::ValueField {
                field_id: Some(2),
                name: String::new(),
                value: Some(v1::Value {
                    kind: Some(v1::value::Kind::UuidValue(vec![0x11; 16])),
                }),
            },
        ],
    ));
    let metadata = CallMetadata::default();

    let batch = probe
        .client
        .execute_generated_command_batch(
            vec![generated_create_budget("idem-batch-stored-1")],
            GeneratedBatchOptions::new(1).expect("batch options"),
            AttemptBudget::new(1).expect("single submission budget"),
            &metadata,
        )
        .await
        .expect("the batch is admitted locally");

    assert_eq!(batch.items.len(), 1);
    let item = batch.items[0]
        .result
        .as_ref()
        .expect("a stored outcome is the item's result");
    assert!(item.replayed);
    assert!(matches!(
        item.outcome,
        CreateBudgetOutcome::BudgetAlreadyExists {
            organization_id,
            fiscal_year: 2026,
        } if organization_id == [0x11; 16]
    ));
    assert_eq!(probe.node.batch_calls.load(Ordering::SeqCst), 1);
    assert_one_exact_lookup(&probe, "CreateBudget");
    probe.stop().await;
}

// req: DRV-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_command_reports_outcome_unknown_when_no_outcome_is_stored() {
    let bundle_hash = [0x54; 32];
    let probe = RunningProbe::spawn(
        ProbeRole::ForgetfulStandby,
        LEGAL_SPEND_LINEAGE,
        LEGAL_SPEND_VERSION,
        bundle_hash,
    )
    .await;
    let mut client = probe.client.clone();
    let metadata = CallMetadata::default();

    let error = client
        .execute_generated_command(
            &generated_create_budget("idem-generated-forgotten-1"),
            AttemptBudget::new(1).expect("single submission budget"),
            &metadata,
        )
        .await
        .expect_err("no stored outcome leaves the outcome unknown");

    assert!(
        matches!(
            error,
            GeneratedExecutionError::Client(ClientError::OutcomeUnknown(_))
        ),
        "got: {error:?}"
    );
    assert_one_exact_lookup(&probe, "CreateBudget");
    probe.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_command_failover_preserves_outcome_unknown_after_primary_fenced() {
    let bundle_hash = [0x77; 32];
    let primary = RunningProbe::spawn(
        ProbeRole::FencedPrimary,
        LEGAL_SPEND_LINEAGE,
        LEGAL_SPEND_VERSION,
        bundle_hash,
    )
    .await;
    let standby_follower = RunningProbe::spawn(
        ProbeRole::FollowerStandby,
        LEGAL_SPEND_LINEAGE,
        LEGAL_SPEND_VERSION,
        bundle_hash,
    )
    .await;
    let standby_uncertain = RunningProbe::spawn(
        ProbeRole::UncertainStandby,
        LEGAL_SPEND_LINEAGE,
        LEGAL_SPEND_VERSION,
        bundle_hash,
    )
    .await;

    let mut client = primary
        .client
        .clone()
        .with_standby_clients(vec![
            standby_follower.client.clone(),
            standby_uncertain.client.clone(),
        ])
        .expect("attach standbys");
    let metadata = CallMetadata::default();
    client
        .verify_active_contract(
            "default",
            LEGAL_SPEND_LINEAGE,
            LEGAL_SPEND_VERSION,
            bundle_hash,
            &metadata,
        )
        .await
        .expect("verify active contract");

    let command = CreateBudget {
        idempotency_key: "idem-generated-uncertain-1".to_owned(),
        organization_id: [0x11; 16],
        fiscal_year: 2026,
        approved_amount: Amount::from_minor_units(500_000).expect("amount"),
    };

    let err = client
        .execute_generated_command(
            &command,
            AttemptBudget::new(1).expect("single submission budget"),
            &metadata,
        )
        .await
        .expect_err("uncertain standby submission must return an error");

    assert!(
        matches!(
            err,
            GeneratedExecutionError::Client(ClientError::OutcomeUnknown(_))
        ),
        "generated standby transport uncertainty after PrimaryFenced MUST surface OutcomeUnknown (never PrimaryFenced), got: {err:?}"
    );
    assert_eq!(primary.node.execute_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        standby_follower.node.execute_calls.load(Ordering::SeqCst),
        1
    );
    assert_eq!(
        standby_uncertain.node.execute_calls.load(Ordering::SeqCst),
        1
    );
    assert_eq!(
        standby_uncertain
            .node
            .recover_outcome_calls
            .load(Ordering::SeqCst),
        1,
        "generated recovery must offer the request to the recovery call on the uncertain standby before returning OutcomeUnknown"
    );
    assert_eq!(
        primary.node.observed_requests.lock().unwrap()[0].input,
        standby_uncertain.node.observed_requests.lock().unwrap()[0].input,
        "generated standby submission must preserve the exact command input and idempotency key"
    );

    primary.stop().await;
    standby_follower.stop().await;
    standby_uncertain.stop().await;
}

// F-14(a): ApplicationSession stream loss after command dispatch MUST return OutcomeUnknown,
// never ConnectionFailure (`OUT-002`, `DRV-001`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn application_session_stream_loss_mid_command_surfaces_outcome_unknown() {
    let bundle_hash = [0x51; 32];
    let server = RunningProbe::spawn(
        ProbeRole::UncertainStandby,
        LEGAL_SPEND_LINEAGE,
        LEGAL_SPEND_VERSION,
        bundle_hash,
    )
    .await;
    let metadata = CallMetadata::default();
    let mut client = server.client.clone();
    let identity = ApplicationSessionIdentity::new(
        LEGAL_SPEND_LINEAGE.to_owned(),
        LEGAL_SPEND_VERSION,
        bundle_hash,
        Vec::new(),
        [0x61; 32],
        4,
    )
    .expect("session identity");
    client
        .open_bounded_session(identity, &metadata)
        .await
        .expect("open bounded session");

    let command = ApplicationCommand::new(
        "CreateBudget",
        Some(1),
        BTreeMap::from([(
            "idempotency_key".to_owned(),
            ApplicationValue::String("idem-session-loss-1".to_owned()),
        )]),
    )
    .expect("command");
    let err = client
        .execute_command(
            command,
            AttemptBudget::new(1).expect("single attempt"),
            &metadata,
        )
        .await
        .expect_err("mid-command session stream loss must return an error");
    assert!(
        matches!(
            err,
            ApplicationClientError::Client(ClientError::OutcomeUnknown(_))
        ),
        "ApplicationSession stream loss after sending command MUST return OutcomeUnknown (never ConnectionFailure), got: {err:?}"
    );
    assert_eq!(server.node.execute_calls.load(Ordering::SeqCst), 1);
    let _ = server.addr;
    server.stop().await;
}

// F-14(b): Client-side Tonic timeout expiration mid-command MUST map to OutcomeUnknown,
// never MissingPublicErrorDetails (`OUT-002`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_timeout_expiration_mid_command_surfaces_outcome_unknown() {
    let bundle_hash = [0x52; 32];
    let server = RunningProbe::spawn_with_options(
        ProbeRole::HungPrimary,
        "TicketDesk",
        1,
        bundle_hash,
        None,
        Some(Duration::from_millis(60)),
    )
    .await;
    let metadata = CallMetadata::default();
    let mut client = server.client.clone();
    let command = ApplicationCommand::new(
        "CreateTicket",
        Some(1),
        BTreeMap::from([
            (
                "idempotency_key".to_owned(),
                ApplicationValue::String("idem-timeout-1".to_owned()),
            ),
            (
                "title".to_owned(),
                ApplicationValue::String("Timeout uncertainty".to_owned()),
            ),
        ]),
    )
    .expect("command");

    let err = client
        .execute_command(
            command,
            AttemptBudget::new(1).expect("single attempt"),
            &metadata,
        )
        .await
        .expect_err("hung command past client timeout must fail");
    assert!(
        matches!(
            err,
            ApplicationClientError::Client(ClientError::OutcomeUnknown(_))
        ),
        "client timeout expiration mid-command MUST surface OutcomeUnknown (never ProtocolFailure), got: {err:?}"
    );
    server.stop().await;
}

// F-14(c) & F-14(d): Concurrent failovers preserve topology without duplicating promoted
// standby, and terminal/uncertain standby errors do not promote the failing standby.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_failovers_and_failing_standbys_preserve_topology_invariants() {
    let bundle_hash = [0x53; 32];
    let primary = RunningProbe::spawn(ProbeRole::FencedPrimary, "TicketDesk", 1, bundle_hash).await;
    let denied_standby =
        RunningProbe::spawn(ProbeRole::DeniedStandby, "TicketDesk", 1, bundle_hash).await;
    let metadata = CallMetadata::default();

    // Part 1 (F-14d): A standby returning a terminal error (`AuthorizationDenied`) MUST NOT
    // be promoted to active!
    let mut denied_client = primary
        .client
        .clone()
        .with_standby_clients(vec![denied_standby.client.clone()])
        .expect("attach denied standby");
    denied_client
        .verify_active_contract("default", "TicketDesk", 1, bundle_hash, &metadata)
        .await
        .expect("verify contract");
    let cmd_denied = ApplicationCommand::new(
        "CreateTicket",
        Some(1),
        BTreeMap::from([(
            "idempotency_key".to_owned(),
            ApplicationValue::String("idem-denied-standby-1".to_owned()),
        )]),
    )
    .expect("cmd");
    let _ = denied_client
        .execute_command(cmd_denied, AttemptBudget::new(1).unwrap(), &metadata)
        .await;
    // Follow-up call must still hit `primary` first (`execute_calls: 1 -> 2`), proving
    // `denied_standby` was NOT promoted to active!
    let cmd_denied_2 = ApplicationCommand::new(
        "CreateTicket",
        Some(1),
        BTreeMap::from([(
            "idempotency_key".to_owned(),
            ApplicationValue::String("idem-denied-standby-2".to_owned()),
        )]),
    )
    .expect("cmd 2");
    let _ = denied_client
        .execute_command(cmd_denied_2, AttemptBudget::new(1).unwrap(), &metadata)
        .await;
    assert_eq!(
        primary.node.execute_calls.load(Ordering::SeqCst),
        2,
        "standby returning AuthorizationDenied must not be promoted to active!"
    );

    // Part 2 (F-14c): Two cloned clients failing over concurrently to the SAME promoted
    // standby must NOT corrupt topology (neither losing `primary` nor duplicating `promoted`)!
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let promoted = RunningProbe::spawn_with_options(
        ProbeRole::PromotedStandby,
        "TicketDesk",
        1,
        bundle_hash,
        Some(Arc::clone(&barrier)),
        None,
    )
    .await;
    let mut shared = primary
        .client
        .clone()
        .with_standby_clients(vec![promoted.client.clone()])
        .expect("attach promoted standby");
    shared
        .verify_active_contract("default", "TicketDesk", 1, bundle_hash, &metadata)
        .await
        .expect("verify shared contract");
    let mut c1 = shared.clone();
    let mut c2 = shared.clone();
    let m1 = metadata.clone();
    let m2 = metadata.clone();
    let h1 = tokio::spawn(async move {
        let cmd = ApplicationCommand::new(
            "CreateTicket",
            Some(1),
            BTreeMap::from([(
                "idempotency_key".to_owned(),
                ApplicationValue::String("idem-concurrent-1".to_owned()),
            )]),
        )
        .expect("cmd 1");
        c1.execute_command(cmd, AttemptBudget::new(1).unwrap(), &m1)
            .await
    });
    let h2 = tokio::spawn(async move {
        let cmd = ApplicationCommand::new(
            "CreateTicket",
            Some(1),
            BTreeMap::from([(
                "idempotency_key".to_owned(),
                ApplicationValue::String("idem-concurrent-2".to_owned()),
            )]),
        )
        .expect("cmd 2");
        c2.execute_command(cmd, AttemptBudget::new(1).unwrap(), &m2)
            .await
    });
    assert!(h1.await.unwrap().is_ok());
    assert!(h2.await.unwrap().is_ok());

    // Now simulate a reverse switchover (`promoted` becomes fenced, `primary` becomes promoted
    // without barrier): if concurrent promotion corrupted `standby` by removing `primary`,
    // `c3` will fail instead of failing over back to `primary`!
    let no_barrier_promoted =
        RunningProbe::spawn(ProbeRole::FencedPrimary, "TicketDesk", 1, bundle_hash).await;
    let _ = no_barrier_promoted.addr;
    *promoted.node.role.lock().unwrap() = ProbeRole::FencedPrimary;
    *primary.node.role.lock().unwrap() = ProbeRole::PromotedStandby;
    // Release a companion waiter whenever `promoted` enters its 2-party barrier on the single reverse probe.
    let barrier_partner = Arc::clone(&barrier);
    let release_partner = tokio::spawn(async move {
        barrier_partner.wait().await;
    });

    let mut c3 = shared.clone();
    assert_eq!(c3.standby_client_count(), 1);
    let cmd3 = ApplicationCommand::new(
        "CreateTicket",
        Some(1),
        BTreeMap::from([(
            "idempotency_key".to_owned(),
            ApplicationValue::String("idem-concurrent-reverse-3".to_owned()),
        )]),
    )
    .expect("cmd 3");
    c3.execute_command(cmd3, AttemptBudget::new(1).unwrap(), &metadata)
        .await
        .expect(
            "reverse switchover must succeed because original primary was retained in standby list",
        );
    release_partner.await.unwrap();
    no_barrier_promoted.stop().await;

    primary.stop().await;
    denied_standby.stop().await;
    promoted.stop().await;
}

/// Dispatches one contextual reaction whose first dispatch commits on a node
/// that loses the reply, with the node's later answers scripted.
async fn reaction_after_a_lost_reply(
    later: &[ReactionAnswer],
) -> (
    Result<riffdb_client_rust::ApplicationCommandResult, ApplicationClientError>,
    RunningProbe,
) {
    let probe = RunningProbe::spawn(ProbeRole::UncertainStandby, "TicketDesk", 1, [0x5a; 32]).await;
    {
        let mut answers = probe.node.reaction_answers.lock().unwrap();
        answers.push_back(ReactionAnswer::CommitAndLoseReply);
        answers.extend(later.iter().copied());
    }
    let consumer = riffdb_client_rust::ApplicationEventConsumer::new(
        riffdb_client_rust::ApplicationReactiveOperation::new(
            [0x61; 32],
            "TicketComments",
            BTreeMap::new(),
        )
        .expect("operation"),
        "reaction-probe",
    )
    .expect("consumer");
    let reaction = riffdb_client_rust::ApplicationContextualReaction::checked(
        "acknowledge",
        "AddComment",
        3,
        vec![0x7c; 64],
    )
    .expect("reaction");
    let command = ApplicationCommand::new(
        "AddComment",
        Some(1),
        BTreeMap::from([(
            "comment".to_owned(),
            ApplicationValue::String("seen".to_owned()),
        )]),
    )
    .expect("command");
    let mut client = probe.client.clone();
    let result = client
        .execute_contextual_reaction(&consumer, &reaction, command, &CallMetadata::default())
        .await;
    (result, probe)
}

fn assert_outcome_unknown(
    result: &Result<riffdb_client_rust::ApplicationCommandResult, ApplicationClientError>,
    after: &str,
) {
    assert!(
        matches!(
            result,
            Err(ApplicationClientError::Client(ClientError::OutcomeUnknown(
                _
            )))
        ),
        "a re-execution answered {after} says nothing about the committed first \
         dispatch, so the reaction's outcome is unknown, got {result:?}"
    );
}

// A reaction committed on a node that lost the reply and was then demoted
// (or whose capability state changed) is re-executed under the same token.
// The re-execution's answer is returned only when it is definite about the
// first dispatch, a replayed outcome; a follower or authorization refusal
// reports the outcome unknown, never itself (ADR-0382 decision 5).
// req: CTX-005, DRV-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reaction_failed_over_after_commit_with_a_lost_reply_is_replayed_or_unknown_never_refused()
 {
    for refusal in [
        ReactionAnswer::FollowerMode,
        ReactionAnswer::AuthorizationDenied,
    ] {
        let (result, probe) = reaction_after_a_lost_reply(&[refusal]).await;
        assert_outcome_unknown(&result, &format!("{refusal:?}"));
        assert_eq!(probe.node.reaction_calls.load(Ordering::SeqCst), 2);
        probe.stop().await;
    }

    let (result, probe) = reaction_after_a_lost_reply(&[ReactionAnswer::ReplayStoredOutcome]).await;
    let result = result.expect("the replayed outcome is the reaction's result");
    assert!(result.replayed);
    assert_eq!(result.commit_sequence, Some(7));
    assert_eq!(result.outcome.as_deref(), Some("CommentAdded"));
    let observed = probe.node.observed_reactions.lock().unwrap().clone();
    assert_eq!(observed.len(), 2);
    assert_eq!(
        observed[0].causation_token, observed[1].causation_token,
        "the re-execution carries the same causation token"
    );
    assert_ne!(
        observed[0].request_id, observed[1].request_id,
        "each dispatch has its own request id"
    );
    probe.stop().await;
}
