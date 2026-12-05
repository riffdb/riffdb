//! Deterministic loopback gRPC conformance proving `EventService::stream_event_consumer`
//! acquires `CutoverInFlightGuard` before capturing the generation service and retains
//! the permit through `consume_event_stream` across every pull (`ADR-0352`, `MIG-022`).

// req: MIG-022, REC-001

use super::*;
use riffdb_api_grpc::generated::event_service_client::EventServiceClient;
use riffdb_api_grpc::{CutoverInFlightGuard, CutoverPermitAttempt};
use std::collections::VecDeque;

struct DeterministicCutoverGate {
    state: Mutex<GateInner>,
    parked_notify: tokio::sync::Notify,
    drained_notify: tokio::sync::Notify,
}

struct GateInner {
    holding: bool,
    in_flight: usize,
    waiters: VecDeque<oneshot::Sender<Result<CutoverInFlightGuard, PublicError>>>,
}

impl DeterministicCutoverGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(GateInner {
                holding: false,
                in_flight: 0,
                waiters: VecDeque::new(),
            }),
            parked_notify: tokio::sync::Notify::new(),
            drained_notify: tokio::sync::Notify::new(),
        })
    }

    fn begin_hold(&self) {
        self.state.lock().unwrap().holding = true;
    }

    fn is_holding(&self) -> bool {
        self.state.lock().unwrap().holding
    }

    fn in_flight(&self) -> usize {
        self.state.lock().unwrap().in_flight
    }

    fn waiter_count(&self) -> usize {
        self.state.lock().unwrap().waiters.len()
    }

    fn release_hold(self: &Arc<Self>) {
        let waiters = {
            let mut guard = self.state.lock().unwrap();
            guard.holding = false;
            std::mem::take(&mut guard.waiters)
        };
        for tx in waiters {
            {
                let mut guard = self.state.lock().unwrap();
                guard.in_flight += 1;
            }
            let gate = Arc::clone(self);
            let permit = CutoverInFlightGuard::new(move || {
                gate.decrement_in_flight();
            });
            let _ = tx.send(Ok(permit));
        }
    }

    fn decrement_in_flight(&self) {
        let drained = {
            let mut guard = self.state.lock().unwrap();
            guard.in_flight = guard.in_flight.saturating_sub(1);
            guard.in_flight == 0
        };
        if drained {
            self.drained_notify.notify_waiters();
        }
    }

    fn try_acquire(self: &Arc<Self>) -> CutoverPermitAttempt {
        let rx = {
            let mut guard = self.state.lock().unwrap();
            if !guard.holding {
                guard.in_flight += 1;
                drop(guard);
                let gate = Arc::clone(self);
                return CutoverPermitAttempt::Immediate(CutoverInFlightGuard::new(move || {
                    gate.decrement_in_flight();
                }));
            }
            let (tx, rx) = oneshot::channel();
            guard.waiters.push_back(tx);
            rx
        };
        self.parked_notify.notify_waiters();
        CutoverPermitAttempt::Parked(Box::pin(async move {
            rx.await
                .unwrap_or_else(|_| Err(PublicError::storage_unavailable()))
        }))
    }
}

struct ActiveGenerationSlot {
    service: Arc<dyn ApplicationService>,
    security: CheckedGrpcSecurityContext,
    generation: [u8; 16],
    incarnation: u64,
}

struct SwappableEventRoute {
    active: Mutex<Option<ActiveGenerationSlot>>,
    gate: Arc<DeterministicCutoverGate>,
}

impl SwappableEventRoute {
    fn new(
        service: Arc<dyn ApplicationService>,
        security: CheckedGrpcSecurityContext,
        gate: Arc<DeterministicCutoverGate>,
    ) -> Arc<Self> {
        Arc::new(Self {
            active: Mutex::new(Some(ActiveGenerationSlot {
                service,
                security,
                generation: SERVER_GENERATION,
                incarnation: 1,
            })),
            gate,
        })
    }

    fn clear_active_for_swap(&self) {
        *self.active.lock().unwrap() = None;
    }

    fn install_active(
        &self,
        service: Arc<dyn ApplicationService>,
        security: CheckedGrpcSecurityContext,
        generation: [u8; 16],
    ) {
        *self.active.lock().unwrap() = Some(ActiveGenerationSlot {
            service,
            security,
            generation,
            incarnation: 1,
        });
    }
}

impl GrpcLifecycleRoute for SwappableEventRoute {
    fn serving_security_context(&self) -> Option<CheckedGrpcSecurityContext> {
        self.security_context()
    }

    fn admit_authenticated(
        &self,
        _operation: ServiceOperationV1,
    ) -> Option<Arc<dyn ApplicationService>> {
        self.active
            .lock()
            .unwrap()
            .as_ref()
            .map(|slot| Arc::clone(&slot.service))
    }

    fn admit_offline_maintenance(
        &self,
        _operation: GrpcOfflineMaintenanceOperation,
    ) -> Option<Arc<dyn ApplicationService>> {
        None
    }

    fn offline_maintenance_refusal(&self) -> Option<PublicError> {
        None
    }

    fn admit_restore_retry(
        &self,
        _operation_id: OfflineMaintenanceOperationId,
        _input_hash: OfflineMaintenanceInputHash,
    ) -> Option<Arc<dyn RestoreRetryOfflineMaintenanceApplication>> {
        None
    }

    fn admit_recovery_restore(
        &self,
        _operation_id: OfflineMaintenanceOperationId,
        _input_hash: OfflineMaintenanceInputHash,
    ) -> Option<Arc<dyn RecoveryOfflineMaintenanceApplication>> {
        None
    }

    fn security_context(&self) -> Option<CheckedGrpcSecurityContext> {
        self.active
            .lock()
            .unwrap()
            .as_ref()
            .map(|slot| slot.security.clone())
    }

    fn restore_retry_security_context(&self) -> Option<CheckedGrpcRestoreRetrySecurityContext> {
        None
    }

    fn server_generation(&self) -> Option<[u8; 16]> {
        self.active
            .lock()
            .unwrap()
            .as_ref()
            .map(|slot| slot.generation)
    }

    fn history_incarnation(&self) -> Option<u64> {
        self.active
            .lock()
            .unwrap()
            .as_ref()
            .map(|slot| slot.incarnation)
    }

    fn restricted_health(
        &self,
        _request: HealthRequest,
    ) -> Option<ServiceFuture<'_, HealthResult>> {
        None
    }

    fn bootstrap_available(&self) -> bool {
        false
    }

    fn begin_bootstrap(&self) -> Option<Arc<dyn ApplicationService>> {
        None
    }

    fn finish_bootstrap(&self, _completion: GrpcBootstrapCompletion) {}

    fn finish_deployment(&self, _completion: GrpcDeploymentCompletion) {}

    fn try_acquire_cutover_permit(
        &self,
        class: riffdb_types::CutoverHoldClassV1,
    ) -> Option<CutoverPermitAttempt> {
        let _ = class;
        Some(self.gate.try_acquire())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct PullObservation {
    generation: usize,
    holding_on_entry: bool,
    in_flight_on_entry: usize,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_event_consumer_acquires_cutover_permit_before_service_capture_and_retains_it_across_every_pull()
 {
    let database_id = DatabaseId::from_unix_milliseconds_and_random(41, [0x41; 10]).unwrap();
    let environment = Environment::new("grpc-cutover").unwrap();
    let audience = Audience::new("grpc-loopback").unwrap();
    let authenticator = Arc::new(CountingAcceptingAuthenticator {
        principal: authenticated_principal(database_id, environment.clone(), audience.clone()),
        calls: AtomicUsize::new(0),
    });
    let security = CheckedGrpcSecurityContext::new(
        authenticator,
        AuthenticationContext::new(database_id, environment, audience),
        Arc::new(
            CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS).expect("capability keys"),
        ),
    );

    let gate = DeterministicCutoverGate::new();
    let observations: Arc<Mutex<Vec<PullObservation>>> = Arc::new(Mutex::new(Vec::new()));
    let (pull2_entered_tx, pull2_entered_rx) = oneshot::channel::<()>();
    let (pull2_release_tx, pull2_release_rx) = oneshot::channel::<()>();
    let pull2_hooks = Arc::new(Mutex::new(Some((pull2_entered_tx, pull2_release_rx))));
    let (pull4_entered_tx, pull4_entered_rx) = oneshot::channel::<()>();
    let pull4_hook = Arc::new(Mutex::new(Some(pull4_entered_tx)));

    let make_generation = |generation: usize| -> Arc<dyn ApplicationService> {
        let gate_ref = Arc::clone(&gate);
        let obs_ref = Arc::clone(&observations);
        let hooks_ref = Arc::clone(&pull2_hooks);
        let pull4_ref = Arc::clone(&pull4_hook);
        let mut svc = ProjectionService::new();
        svc.event_stream_handler = Some(Arc::new(move || {
            let gate_inner = Arc::clone(&gate_ref);
            let obs_inner = Arc::clone(&obs_ref);
            let hooks_inner = Arc::clone(&hooks_ref);
            let pull4_inner = Arc::clone(&pull4_ref);
            Box::pin(async move {
                let pull_index = {
                    let mut log = obs_inner.lock().unwrap();
                    log.push(PullObservation {
                        generation,
                        holding_on_entry: gate_inner.is_holding(),
                        in_flight_on_entry: gate_inner.in_flight(),
                    });
                    log.len()
                };
                if pull_index == 2 {
                    let hook = hooks_inner.lock().unwrap().take();
                    if let Some((entered_tx, release_rx)) = hook {
                        let _ = entered_tx.send(());
                        let _ = release_rx.await;
                    }
                } else if pull_index >= 4 {
                    let entered_tx = pull4_inner.lock().unwrap().take();
                    if let Some(tx) = entered_tx {
                        let _ = tx.send(());
                    }
                    std::future::pending::<()>().await;
                }
                Ok(riffdb_service::ConsumeEventStreamResult::empty_wait_timed_out_for_test(1))
            })
        }));
        Arc::new(svc)
    };

    let gen_1 = make_generation(1);
    let gen_2 = make_generation(2);
    let gen_3 = make_generation(3);

    // Begin holding BEFORE opening `StreamEventConsumer` so pull #1 arrives while holding=true, in_flight=0.
    gate.begin_hold();
    let route = SwappableEventRoute::new(gen_1, security.clone(), Arc::clone(&gate));

    let application = GrpcApplication::new(
        Arc::clone(&route) as Arc<dyn GrpcLifecycleRoute>,
        GrpcRequestLimits::new(Duration::from_secs(30)).unwrap(),
    );
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = incoming.local_addr().unwrap();
    let (shutdown_sender, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.event_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_receiver.await;
            }),
    );

    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = EventServiceClient::new(channel);

    let parked_wait = gate.parked_notify.notified();
    let mut req = Request::new(v1::ConsumeEventStreamRequest {
        request_id: request_id(0x51).into_bytes().to_vec(),
        selection: Some(v1::EventConsumerSelection {
            reactive_module_hash: vec![0x77; 32],
            operation_name: "OrdersStream".to_owned(),
            parameters: Vec::new(),
            consumer_name: "worker_a".to_owned(),
        }),
        batch_limit: 4,
        in_flight_limit: 4,
        lease_seconds: 30,
        maximum_wait_nanos: 50_000_000,
        progress_cursor: Vec::new(),
    });
    authorize(&mut req);

    let stream_task = tokio::spawn(async move {
        let mut stream = client
            .stream_event_consumer(req)
            .await
            .expect("open event consumer stream")
            .into_inner();
        let first = stream
            .message()
            .await
            .expect("pull #1 ok")
            .expect("pull #1 item");
        assert!(first.wait_timed_out);
        stream
    });

    // Wait for pull #1 to park on the cutover gate, and assert gen_1 was NOT invoked while holding!
    tokio::time::timeout(Duration::from_secs(2), parked_wait)
        .await
        .expect(
            "initial StreamEventConsumer pull must park on CutoverHoldGate instead of bypassing it",
        );
    assert_eq!(gate.waiter_count(), 1);
    assert_eq!(gate.in_flight(), 0);
    assert!(
        observations.lock().unwrap().is_empty(),
        "retiring gen_1 must not be invoked while holding=true and in_flight=0"
    );

    // Swap active generation `gen_1 -> gen_2` and release hold: pull #1 must run on `gen_2` with `in_flight == 1`!
    route.install_active(gen_2, security.clone(), SERVER_GENERATION);
    gate.release_hold();

    let mut stream = tokio::time::timeout(Duration::from_secs(2), stream_task)
        .await
        .expect("pull #1 completes after cutover release")
        .expect("stream task join");

    // Pull #2 begins immediately on the server stream once pull #1 flushes; wait for it to enter
    // `consume_event_stream` and verify both pull #1 and pull #2 bound `gen_2` with `in_flight == 1`!
    tokio::time::timeout(Duration::from_secs(2), pull2_entered_rx)
        .await
        .expect("pull #2 entered consume_event_stream")
        .expect("pull #2 hook");
    assert_eq!(
        observations.lock().unwrap().as_slice(),
        &[
            PullObservation {
                generation: 2,
                holding_on_entry: false,
                in_flight_on_entry: 1,
            },
            PullObservation {
                generation: 2,
                holding_on_entry: false,
                in_flight_on_entry: 1,
            },
        ],
        "pull #1 and pull #2 must bind gen_2 after cutover release and retain in_flight=1 during consume_event_stream"
    );
    assert_eq!(
        gate.in_flight(),
        1,
        "subsequent StreamEventConsumer pull must retain CutoverInFlightGuard throughout consume_event_stream"
    );

    // Start second cutover hold while pull #2 is mid-consumption: drain MUST wait until pull #2 finishes!
    let drained_wait = gate.drained_notify.notified();
    let parked_wait_3 = gate.parked_notify.notified();
    gate.begin_hold();
    assert_eq!(gate.in_flight(), 1);

    // Release pull #2 from `consume_event_stream`: `in_flight` drops to `0` (`drained_wait`), client
    // reads pull #2, and eager pull #3 immediately parks on the second cutover hold!
    let _ = pull2_release_tx.send(());
    tokio::time::timeout(Duration::from_secs(2), drained_wait)
        .await
        .expect("gate drains once in-flight pull #2 finishes");
    let second = tokio::time::timeout(Duration::from_secs(2), stream.message())
        .await
        .expect("pull #2 returns")
        .expect("pull #2 ok")
        .expect("pull #2 item");
    assert!(second.wait_timed_out);

    tokio::time::timeout(Duration::from_secs(2), parked_wait_3)
        .await
        .expect("pull #3 parks on second cutover hold");
    assert_eq!(gate.in_flight(), 0);
    assert_eq!(observations.lock().unwrap().len(), 2);

    // Swap active generation `gen_2 -> gen_3` and release hold: pull #3 runs on `gen_3` with `in_flight == 1`!
    route.install_active(gen_3, security, SERVER_GENERATION);
    gate.release_hold();

    let third = tokio::time::timeout(Duration::from_secs(2), stream.message())
        .await
        .expect("pull #3 completes after second cutover release")
        .expect("pull #3 ok")
        .expect("pull #3 item");
    assert!(third.wait_timed_out);

    // Wait for eager pull #4 to enter long-poll (`in_flight == 1`), then drop client stream and prove
    // stream cancellation releases `CutoverInFlightGuard` (`in_flight -> 0`) cleanly!
    tokio::time::timeout(Duration::from_secs(2), pull4_entered_rx)
        .await
        .expect("pull #4 entered long-poll")
        .expect("pull #4 hook");
    assert_eq!(gate.in_flight(), 1);
    let cancel_drain = gate.drained_notify.notified();
    drop(stream);
    tokio::time::timeout(Duration::from_secs(2), cancel_drain)
        .await
        .expect(
            "client stream cancellation must drop CutoverInFlightGuard and return in_flight to 0",
        );
    assert_eq!(gate.in_flight(), 0);
    assert_eq!(
        observations.lock().unwrap().as_slice(),
        &[
            PullObservation {
                generation: 2,
                holding_on_entry: false,
                in_flight_on_entry: 1,
            },
            PullObservation {
                generation: 2,
                holding_on_entry: false,
                in_flight_on_entry: 1,
            },
            PullObservation {
                generation: 3,
                holding_on_entry: false,
                in_flight_on_entry: 1,
            },
            PullObservation {
                generation: 3,
                holding_on_entry: false,
                in_flight_on_entry: 1,
            },
        ]
    );

    shutdown_sender.send(()).expect("server running");
    server.await.expect("server task").expect("clean shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opening_streams_while_cutover_route_is_cleared_for_swap_parks_instead_of_returning_storage_unavailable()
 {
    use riffdb_api_grpc::generated::application_session_service_client::ApplicationSessionServiceClient;
    use riffdb_api_grpc::generated::commit_service_client::CommitServiceClient;
    use riffdb_api_grpc::generated::query_service_client::QueryServiceClient;
    use riffdb_proto::app::v1 as app_v1;

    let database_id = DatabaseId::from_unix_milliseconds_and_random(42, [0x42; 10]).unwrap();
    let environment = Environment::new("grpc-cutover-swap").unwrap();
    let audience = Audience::new("grpc-loopback").unwrap();
    let authenticator_v1 = Arc::new(CountingAcceptingAuthenticator {
        principal: authenticated_principal(database_id, environment.clone(), audience.clone()),
        calls: AtomicUsize::new(0),
    });
    let security_v1 = CheckedGrpcSecurityContext::new(
        authenticator_v1,
        AuthenticationContext::new(database_id, environment.clone(), audience.clone()),
        Arc::new(
            CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS).expect("capability keys"),
        ),
    );
    let authenticator_v2 = Arc::new(CountingAcceptingAuthenticator {
        principal: authenticated_principal(database_id, environment.clone(), audience.clone()),
        calls: AtomicUsize::new(0),
    });
    let security_v2 = CheckedGrpcSecurityContext::new(
        Arc::clone(&authenticator_v2) as Arc<dyn CredentialAuthenticator>,
        AuthenticationContext::new(database_id, environment, audience),
        Arc::new(
            CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS).expect("capability keys"),
        ),
    );

    let gate = DeterministicCutoverGate::new();
    let observed_generations = Arc::new(Mutex::new(Vec::<usize>::new()));

    let make_generation = |generation: usize| -> Arc<dyn ApplicationService> {
        let obs = Arc::clone(&observed_generations);
        let mut svc = ProjectionService::new();
        svc.event_stream_handler = Some(Arc::new(move || {
            let obs_inner = Arc::clone(&obs);
            Box::pin(async move {
                obs_inner.lock().unwrap().push(generation);
                Ok(riffdb_service::ConsumeEventStreamResult::empty_wait_timed_out_for_test(1))
            })
        }));
        Arc::new(svc)
    };

    let gen_1 = make_generation(1);
    let gen_2 = make_generation(2);
    let route = SwappableEventRoute::new(gen_1, security_v1, Arc::clone(&gate));

    // Simulate the exact online cutover swap window (`daemon_online_migration.rs:141..174`):
    // `begin_hold()` activates the gate AND `clear_active_for_swap()` sets the active route to `None`.
    gate.begin_hold();
    route.clear_active_for_swap();

    let application = GrpcApplication::new(
        Arc::clone(&route) as Arc<dyn GrpcLifecycleRoute>,
        GrpcRequestLimits::new(Duration::from_secs(30)).unwrap(),
    );
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = incoming.local_addr().unwrap();
    let (shutdown_sender, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.event_server())
            .add_service(application.query_server())
            .add_service(application.commit_server())
            .add_service(application.application_session_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_receiver.await;
            }),
    );

    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();

    // 1. Open `StreamEventConsumer` while active route is `None` during cutover swap.
    let mut event_client = EventServiceClient::new(channel.clone());
    let mut event_req = Request::new(v1::ConsumeEventStreamRequest {
        request_id: request_id(0x61).into_bytes().to_vec(),
        selection: Some(v1::EventConsumerSelection {
            reactive_module_hash: vec![0x77; 32],
            operation_name: "OrdersStream".to_owned(),
            parameters: Vec::new(),
            consumer_name: "swap_worker".to_owned(),
        }),
        batch_limit: 4,
        in_flight_limit: 4,
        lease_seconds: 30,
        maximum_wait_nanos: 50_000_000,
        progress_cursor: Vec::new(),
    });
    authorize(&mut event_req);
    let event_task = tokio::spawn(async move {
        let mut stream = event_client
            .stream_event_consumer(event_req)
            .await
            .expect("StreamEventConsumer must park across cleared route swap instead of failing with StorageUnavailable")
            .into_inner();
        let first = stream
            .message()
            .await
            .expect("pull #1 status ok")
            .expect("pull #1 frame");
        assert!(first.wait_timed_out);
    });

    // 2. Open `WatchNamedQuery` while active route is `None` during cutover swap.
    let mut query_client = QueryServiceClient::new(channel.clone());
    let mut watch_req = Request::new(v1::WatchNamedQueryRequest {
        request_id: request_id(0x62).into_bytes().to_vec(),
        reactive_module_hash: vec![0x88; 32],
        operation_name: "WatchOrders".to_owned(),
        parameters: Vec::new(),
        cursor: None,
    });
    authorize(&mut watch_req);
    let watch_task = tokio::spawn(async move {
        let mut stream = query_client
            .watch_named_query(watch_req)
            .await
            .expect("WatchNamedQuery must park across cleared route swap instead of failing with StorageUnavailable")
            .into_inner();
        let update = stream
            .message()
            .await
            .expect("WatchNamedQuery frame ok")
            .expect("WatchNamedQuery terminal fixture frame");
        assert!(update.update.is_some());
    });

    // 3. Open `SubscribeCommits` while active route is `None` during cutover swap.
    // (`ProjectionService::subscribe_to_commits` returns `PermissionDenied`, proving it parked and
    // reached `gen_2` instead of failing pre-admission with `Unavailable` / `StorageUnavailable`.)
    let mut commit_client = CommitServiceClient::new(channel.clone());
    let mut sub_req = Request::new(v1::SubscribeCommitsRequest {
        request_id: request_id(0x63).into_bytes().to_vec(),
        after_sequence: None,
        observed_history_incarnation: Some(1),
        maximum_lifetime_nanos: 5_000_000_000,
    });
    authorize(&mut sub_req);
    let sub_task = tokio::spawn(async move { commit_client.subscribe_commits(sub_req).await });

    // 4. Open `ApplicationSessionService/Open` while active route is `None` during cutover swap.
    // (`ProjectionService::get_application_catalog` returns `PermissionDenied`, proving it parked and
    // reached `gen_2` instead of failing pre-admission with `Unavailable` / `StorageUnavailable`.)
    let mut session_client = ApplicationSessionServiceClient::new(channel);
    let open_msg = v1::ApplicationSessionRequest {
        correlation_id: 1,
        request: Some(v1::application_session_request::Request::Open(
            v1::ApplicationSessionOpen {
                protocol_version: 1,
                contract: Some(app_v1::ContractSelector {
                    lineage: "Orders".to_owned(),
                    version: 2,
                    bundle_hash: vec![0x99; 32],
                }),
                query_module_hashes: Vec::new(),
                application_lock_hash: vec![0xaa; 32],
                requested_max_in_flight: 4,
                request_id: request_id(0x64).into_bytes().to_vec(),
            },
        )),
    };
    let mut open_req = Request::new(futures_util::stream::iter(vec![open_msg]));
    authorize(&mut open_req);
    let session_task = tokio::spawn(async move { session_client.open(open_req).await });

    // Wait deterministically until all 4 streaming RPCs are parked on `CutoverHoldGate`.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while gate.waiter_count() < 4 {
        let notified = gate.parked_notify.notified();
        if gate.waiter_count() >= 4 {
            break;
        }
        tokio::time::timeout_at(deadline, notified)
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "expected all 4 streaming RPCs to park on CutoverHoldGate while active route is None, got waiter_count={}",
                    gate.waiter_count()
                )
            });
    }
    assert_eq!(gate.in_flight(), 0);

    // Install `gen_2` with a distinct `SERVER_GENERATION` and `authenticator_v2`, then release the hold.
    let gen2_server_generation = [0x22; 16];
    route.install_active(gen_2, security_v2, gen2_server_generation);
    gate.release_hold();

    tokio::time::timeout(Duration::from_secs(2), event_task)
        .await
        .expect("StreamEventConsumer completed")
        .expect("StreamEventConsumer join");
    tokio::time::timeout(Duration::from_secs(2), watch_task)
        .await
        .expect("WatchNamedQuery completed")
        .expect("WatchNamedQuery join");
    let sub_status = tokio::time::timeout(Duration::from_secs(2), sub_task)
        .await
        .expect("SubscribeCommits completed")
        .expect("SubscribeCommits join")
        .expect_err("ProjectionService denies subscribe_to_commits after reaching gen_2");
    assert_eq!(
        sub_status.code(),
        tonic::Code::PermissionDenied,
        "SubscribeCommits must reach gen_2 instead of failing with Unavailable: {sub_status:?}"
    );
    let session_status = tokio::time::timeout(Duration::from_secs(2), session_task)
        .await
        .expect("ApplicationSession/Open completed")
        .expect("ApplicationSession/Open join")
        .expect_err("ProjectionService denies get_application_catalog after reaching gen_2");
    assert_eq!(
        session_status.code(),
        tonic::Code::PermissionDenied,
        "ApplicationSession/Open must reach gen_2 instead of failing with Unavailable: {session_status:?}"
    );

    let obs = observed_generations.lock().unwrap().clone();
    assert!(
        !obs.is_empty() && obs.iter().all(|&g| g == 2),
        "StreamEventConsumer pulls must run exclusively on gen_2 after waking from cleared-route swap, got {obs:?}"
    );
    assert!(
        authenticator_v2.calls.load(Ordering::SeqCst) >= 4,
        "all 4 parked streams must authenticate against gen_2 after waking"
    );
    let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while gate.in_flight() > 0 {
        let notified = gate.drained_notify.notified();
        if gate.in_flight() == 0 {
            break;
        }
        tokio::time::timeout_at(drain_deadline, notified)
            .await
            .expect("all setup and completed pull guards must release cleanly");
    }

    shutdown_sender.send(()).expect("server running");
    server.await.expect("server task").expect("clean shutdown");
}

/// A loopback event server over `route`, with its address and shutdown.
async fn serve_events(
    route: Arc<SwappableEventRoute>,
) -> (
    EventServiceClient<tonic::transport::Channel>,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
) {
    let application = GrpcApplication::new(
        route as Arc<dyn GrpcLifecycleRoute>,
        GrpcRequestLimits::new(Duration::from_secs(30)).unwrap(),
    );
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = incoming.local_addr().unwrap();
    let (shutdown_sender, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.event_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_receiver.await;
            }),
    );
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    (EventServiceClient::new(channel), shutdown_sender, server)
}

fn consume_request(id: u8, deadline: Duration) -> Request<v1::ConsumeEventStreamRequest> {
    let mut request = Request::new(v1::ConsumeEventStreamRequest {
        request_id: request_id(id).into_bytes().to_vec(),
        selection: Some(v1::EventConsumerSelection {
            reactive_module_hash: vec![0x77; 32],
            operation_name: "OrdersStream".to_owned(),
            parameters: Vec::new(),
            consumer_name: "deadline_worker".to_owned(),
        }),
        batch_limit: 4,
        in_flight_limit: 4,
        lease_seconds: 30,
        maximum_wait_nanos: 50_000_000,
        progress_cursor: Vec::new(),
    });
    request.set_timeout(deadline);
    authorize(&mut request);
    request
}

fn deadline_security(seed: u8) -> CheckedGrpcSecurityContext {
    let database_id =
        DatabaseId::from_unix_milliseconds_and_random(u64::from(seed), [seed; 10]).unwrap();
    let environment = Environment::new("grpc-cutover-deadline").unwrap();
    let audience = Audience::new("grpc-loopback").unwrap();
    CheckedGrpcSecurityContext::new(
        Arc::new(CountingAcceptingAuthenticator {
            principal: authenticated_principal(database_id, environment.clone(), audience.clone()),
            calls: AtomicUsize::new(0),
        }),
        AuthenticationContext::new(database_id, environment, audience),
        Arc::new(
            CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS).expect("capability keys"),
        ),
    )
}

// A unary request parked behind a cutover gate keeps the deadline it arrived
// with (`ADR-0380` Amendment 3 item 3): released one second into its two,
// it reaches the service with about one second left, not a fresh two from
// its `grpc-timeout`, so a request released near its deadline gets the
// deadline outcome rather than the transport's cancellation.
// req: MIG-022
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_unary_request_released_from_a_park_keeps_its_arrival_deadline() {
    const PARKED_FOR: Duration = Duration::from_secs(1);
    let gate = DeterministicCutoverGate::new();
    let mut service = ProjectionService::new();
    service.event_stream_handler = Some(Arc::new(|| {
        Box::pin(async {
            Ok(riffdb_service::ConsumeEventStreamResult::empty_wait_timed_out_for_test(1))
        })
    }));
    let service = Arc::new(service);
    gate.begin_hold();
    let route = SwappableEventRoute::new(
        Arc::clone(&service) as Arc<dyn ApplicationService>,
        deadline_security(0x71),
        Arc::clone(&gate),
    );
    let (mut client, shutdown, server) = serve_events(route).await;
    let parked = gate.parked_notify.notified();
    let call = tokio::spawn(async move {
        client
            .consume_event_stream(consume_request(0x71, Duration::from_secs(2)))
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), parked)
        .await
        .expect("the request parks on the cutover gate");
    // The time the request spends parked, measured, not a synchronization.
    tokio::time::sleep(PARKED_FOR).await;
    gate.release_hold();
    let response = call.await.expect("call task");
    assert!(
        response.is_ok(),
        "released with time left, the request is served: {response:?}"
    );
    let remaining = service.remaining_deadlines();
    assert_eq!(remaining.len(), 1, "{remaining:?}");
    assert!(
        remaining[0] < Duration::from_millis(1_100),
        "the service got what was left of the arrival deadline, not a fresh one: {remaining:?}"
    );
    shutdown.send(()).expect("server running");
    server.await.expect("server task").expect("clean shutdown");
}

// A stream pull parked behind a cutover gate never waits past the stream's
// own deadline, taken on its arrival (`ADR-0380` Amendment 3 item 3): with
// one second to live and its first pull taking 300 ms, the second pull,
// parked behind a hold that never releases, ends with the deadline outcome
// at the stream's deadline, not a fresh second after it began.
// req: MIG-022
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parked_stream_pull_ends_at_the_streams_own_deadline() {
    /// The first pull's work, measured, not a synchronization.
    const FIRST_PULL: Duration = Duration::from_millis(300);
    let gate = DeterministicCutoverGate::new();
    let mut service = ProjectionService::new();
    let hold = Arc::clone(&gate);
    service.event_stream_handler = Some(Arc::new(move || {
        let hold = Arc::clone(&hold);
        Box::pin(async move {
            tokio::time::sleep(FIRST_PULL).await;
            // The next pull finds the gate holding.
            hold.begin_hold();
            Ok(riffdb_service::ConsumeEventStreamResult::empty_wait_timed_out_for_test(1))
        })
    }));
    let route = SwappableEventRoute::new(
        Arc::new(service) as Arc<dyn ApplicationService>,
        deadline_security(0x72),
        Arc::clone(&gate),
    );
    let (mut client, shutdown, server) = serve_events(route).await;
    let started = Instant::now();
    let mut stream = client
        .stream_event_consumer(consume_request(0x72, Duration::from_secs(1)))
        .await
        .expect("open the stream")
        .into_inner();
    let first = stream
        .message()
        .await
        .expect("pull #1")
        .expect("pull #1 item");
    assert!(first.wait_timed_out);
    let second = stream.message().await;
    let took = started.elapsed();
    match second {
        Err(status) => assert_eq!(
            status.code(),
            tonic::Code::DeadlineExceeded,
            "the parked pull gets the deadline outcome: {status:?}"
        ),
        Ok(other) => panic!("the parked pull was answered: {other:?}"),
    }
    assert!(
        took < Duration::from_millis(1_150),
        "the parked pull ended at the stream's own deadline, not a fresh one: {took:?}"
    );
    shutdown.send(()).expect("server running");
    server.await.expect("server task").expect("clean shutdown");
}

// A watch opened without `grpc-timeout` that parks behind a cutover gate at
// setup keeps the live query's own 15 minute lifetime once released
// (`ADR-0380` Amendment 3 item 3): the park restates only a timeout the
// caller asked for, and never adds the 30 s request limit as one.
// req: MIG-022
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_watch_without_a_timeout_parked_at_setup_keeps_its_own_lifetime() {
    use riffdb_api_grpc::generated::query_service_client::QueryServiceClient;
    let gate = DeterministicCutoverGate::new();
    let service = Arc::new(ProjectionService::new());
    gate.begin_hold();
    let route = SwappableEventRoute::new(
        Arc::clone(&service) as Arc<dyn ApplicationService>,
        deadline_security(0x73),
        Arc::clone(&gate),
    );
    let application = GrpcApplication::new(
        route as Arc<dyn GrpcLifecycleRoute>,
        GrpcRequestLimits::new(Duration::from_secs(30)).unwrap(),
    );
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = incoming.local_addr().unwrap();
    let (shutdown, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.query_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_receiver.await;
            }),
    );
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = QueryServiceClient::new(channel);
    let mut request = Request::new(v1::WatchNamedQueryRequest {
        request_id: request_id(0x73).into_bytes().to_vec(),
        reactive_module_hash: vec![0x88; 32],
        operation_name: "WatchOrders".to_owned(),
        parameters: Vec::new(),
        cursor: None,
    });
    authorize(&mut request);
    let parked = gate.parked_notify.notified();
    let watch = tokio::spawn(async move { client.watch_named_query(request).await.map(|_| ()) });
    tokio::time::timeout(Duration::from_secs(2), parked)
        .await
        .expect("the watch parks on the cutover gate at setup");
    gate.release_hold();
    let opened = watch.await.expect("watch task");
    assert!(opened.is_ok(), "the released watch opens: {opened:?}");
    let remaining = service.remaining_deadlines();
    assert_eq!(remaining.len(), 1, "{remaining:?}");
    assert!(
        remaining[0] > Duration::from_secs(14 * 60),
        "the watch keeps the live query's own lifetime, not the 30 s request limit: \
         {remaining:?}"
    );
    shutdown.send(()).expect("server running");
    server.await.expect("server task").expect("clean shutdown");
}
