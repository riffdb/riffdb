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
    installed_notify: tokio::sync::Notify,
    route_waiters: AtomicUsize,
    route_waiters_notify: tokio::sync::Notify,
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
            installed_notify: tokio::sync::Notify::new(),
            route_waiters: AtomicUsize::new(0),
            route_waiters_notify: tokio::sync::Notify::new(),
        })
    }

    fn clear_active_for_swap(&self) {
        *self.active.lock().unwrap() = None;
    }

    fn route_waiter_count(&self) -> usize {
        self.route_waiters.load(Ordering::Acquire)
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
        self.installed_notify.notify_waiters();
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

    fn awaiting_successor_routes(&self) -> bool {
        self.active.lock().unwrap().is_none()
    }

    fn wait_for_successor_routes(
        &self,
        until: Instant,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + '_>> {
        Box::pin(async move {
            struct RouteWaiterGuard<'a>(&'a AtomicUsize);
            impl Drop for RouteWaiterGuard<'_> {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::AcqRel);
                }
            }
            let _guard = RouteWaiterGuard(&self.route_waiters);
            self.route_waiters.fetch_add(1, Ordering::AcqRel);
            self.route_waiters_notify.notify_waiters();
            loop {
                let notified = self.installed_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.active.lock().unwrap().is_some() {
                    return true;
                }
                if tokio::time::timeout_at(tokio::time::Instant::from_std(until), notified)
                    .await
                    .is_err()
                {
                    return self.active.lock().unwrap().is_some();
                }
            }
        })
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

    // Wait deterministically until all 4 streaming RPCs are waiting for
    // successor routes (`ADR-0380` Amendment 4 item 2: slot-free swap wait).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while route.route_waiter_count() < 4 {
        let notified = route.route_waiters_notify.notified();
        if route.route_waiter_count() >= 4 {
            break;
        }
        tokio::time::timeout_at(deadline, notified)
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "expected all 4 streaming RPCs to wait for successor routes while active route is None, got route_waiters={}",
                    route.route_waiter_count()
                )
            });
    }
    assert_eq!(
        gate.waiter_count(),
        0,
        "requests waiting for successor routes hold no CutoverHoldGate waiter slot"
    );
    assert_eq!(gate.in_flight(), 0);

    // Install `gen_2` with a distinct `SERVER_GENERATION` and `authenticator_v2`, then release the hold.
    let gen2_server_generation = [0x22; 16];
    gate.release_hold();
    route.install_active(gen_2, security_v2, gen2_server_generation);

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

struct SwitchableAuthenticator {
    principal: AuthenticatedPrincipal,
    rejection: Mutex<Option<AuthenticationFailure>>,
    calls: AtomicUsize,
}

impl SwitchableAuthenticator {
    fn new(seed: u8) -> Arc<Self> {
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(u64::from(seed), [seed; 10]).unwrap();
        let environment = Environment::new("grpc-cutover-switchable").unwrap();
        let audience = Audience::new("grpc-loopback").unwrap();
        Arc::new(Self {
            principal: authenticated_principal(database_id, environment, audience),
            rejection: Mutex::new(None),
            calls: AtomicUsize::new(0),
        })
    }

    fn set_rejection(&self, failure: Option<AuthenticationFailure>) {
        *self.rejection.lock().unwrap() = failure;
    }

    fn security(self: &Arc<Self>, seed: u8) -> CheckedGrpcSecurityContext {
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(u64::from(seed), [seed; 10]).unwrap();
        let environment = Environment::new("grpc-cutover-switchable").unwrap();
        let audience = Audience::new("grpc-loopback").unwrap();
        CheckedGrpcSecurityContext::new(
            Arc::clone(self) as Arc<dyn CredentialAuthenticator>,
            AuthenticationContext::new(database_id, environment, audience),
            Arc::new(
                CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS)
                    .expect("capability keys"),
            ),
        )
    }
}

impl CredentialAuthenticator for SwitchableAuthenticator {
    fn authenticate(
        &self,
        _credential: OpaqueCredential<'_>,
        _context: &AuthenticationContext,
    ) -> Result<AuthenticatedPrincipal, AuthenticationFailure> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(failure) = *self.rejection.lock().unwrap() {
            return Err(failure);
        }
        Ok(self.principal.clone())
    }
}

// ADR-0380 Amendment 4 items 1 and 2, NET-008: unauthenticated liveness Health
// skips the committed swap wait and takes no inbound permit; credentialed
// Health takes no CutoverHoldGate permit; and unauthenticated or unissued calls
// to Health, RestoreOfflineBackup, RestoreArchivedBackup, CreateCapability and
// unimplemented paths neither acquire inbound permits while withholding
// END_STREAM nor see Overloaded when authenticated callers hold every inbound
// permit.
// req: MIG-022, NET-008
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unauthenticated_and_unissued_routes_take_no_inbound_permit_and_liveness_skips_swap() {
    use riffdb_api_grpc::generated::admin_service_client::AdminServiceClient;

    let gate = DeterministicCutoverGate::new();
    let mut service = ProjectionService::new();
    service.event_stream_handler = Some(Arc::new(|| {
        Box::pin(async {
            Ok(riffdb_service::ConsumeEventStreamResult::empty_wait_timed_out_for_test(1))
        })
    }));
    let service = Arc::new(service);
    let auth = SwitchableAuthenticator::new(0x81);
    let route = SwappableEventRoute::new(
        Arc::clone(&service) as Arc<dyn ApplicationService>,
        auth.security(0x81),
        Arc::clone(&gate),
    );
    let limits = GrpcRequestLimits::new(Duration::from_secs(30))
        .unwrap()
        .with_max_concurrent_requests(2)
        .unwrap();
    let application =
        GrpcApplication::new(Arc::clone(&route) as Arc<dyn GrpcLifecycleRoute>, limits);
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = incoming.local_addr().unwrap();
    let (shutdown, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.admin_server())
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
    let mut admin = AdminServiceClient::new(channel.clone());
    let mut events = EventServiceClient::new(channel.clone());

    // 1. Committed swap active on a single-DB adapter: unauthenticated liveness
    // Health answers immediately without entering `wait_for_successor_routes`,
    // and unauthenticated Health with `request_id` answers Unauthenticated.
    gate.begin_hold();
    route.clear_active_for_swap();
    let liveness = tokio::time::timeout(
        Duration::from_millis(500),
        admin.health(Request::new(v1::HealthRequest { request_id: None })),
    )
    .await
    .expect("liveness Health must not stall behind a committed swap")
    .expect("liveness Health succeeds")
    .into_inner();
    assert!(matches!(
        liveness.result,
        Some(v1::health_response::Result::PreBootstrap(ref r)) if r.liveness && !r.readiness
    ));
    let unauth_with_id = tokio::time::timeout(
        Duration::from_millis(500),
        admin.health(Request::new(v1::HealthRequest {
            request_id: Some(request_id(0x81).into_bytes().to_vec()),
        })),
    )
    .await
    .expect("unauthenticated Health with request_id must not stall behind a committed swap")
    .expect_err("Health with request_id and no authorization must be refused");
    assert_eq!(unauth_with_id.code(), tonic::Code::Unauthenticated);
    assert_eq!(route.route_waiter_count(), 0);

    // 2. Active routes installed while gate holds: credentialed Health takes no
    // CutoverHoldGate permit (reaches ProjectionService::health immediately).
    route.install_active(
        Arc::clone(&service) as Arc<dyn ApplicationService>,
        auth.security(0x81),
        SERVER_GENERATION,
    );
    let mut cred_health = Request::new(v1::HealthRequest {
        request_id: Some(request_id(0x82).into_bytes().to_vec()),
    });
    authorize(&mut cred_health);
    let health_status = tokio::time::timeout(Duration::from_millis(500), admin.health(cred_health))
        .await
        .expect("credentialed Health must not park in CutoverHoldGate")
        .expect_err("ProjectionService denies health once reached");
    assert_eq!(health_status.code(), tonic::Code::PermissionDenied);
    assert_eq!(gate.waiter_count(), 0);

    // 3. Park 2 authenticated requests to saturate all 2 `inbound_permits`.
    let mut parked_calls = Vec::new();
    for id in [0x83_u8, 0x84_u8] {
        let mut c = events.clone();
        let notified = gate.parked_notify.notified();
        parked_calls.push(tokio::spawn(async move {
            c.consume_event_stream(consume_request(id, Duration::from_secs(10)))
                .await
        }));
        tokio::time::timeout(Duration::from_secs(2), notified)
            .await
            .expect("authenticated request parks");
    }
    assert_eq!(gate.waiter_count(), 2);

    // While all inbound permits are legitimately held:
    // - unauthenticated liveness Health still succeeds (never Overloaded);
    let liveness_under_load = admin
        .health(Request::new(v1::HealthRequest { request_id: None }))
        .await
        .expect("liveness Health succeeds even when inbound permits are full");
    assert!(liveness_under_load.into_inner().result.is_some());

    // - missing-credential calls get Unauthenticated, never Overloaded (sent
    // via raw ProstCodec so client-side StrictProstEncoder does not reject the
    // empty default message before the transport receives it);
    for path in [
        "/riffdb.v1.AdminService/RestoreOfflineBackup",
        "/riffdb.v1.AdminService/RestoreArchivedBackup",
        "/riffdb.v1.AdminService/CreateCapability",
    ] {
        let mut raw = tonic::client::Grpc::new(channel.clone());
        raw.ready().await.unwrap();
        let status = raw
            .unary(
                Request::new(v1::HealthRequest::default()),
                tonic::codegen::http::uri::PathAndQuery::from_static(path),
                tonic_prost::ProstCodec::<v1::HealthRequest, v1::HealthResponse>::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(
            status.code(),
            tonic::Code::Unauthenticated,
            "{path}: {status:?}"
        );
    }

    // - unissued-bearer calls get Unauthenticated, never Overloaded;
    auth.set_rejection(Some(AuthenticationFailure::Unauthenticated));
    let mut unissued_health = Request::new(v1::HealthRequest {
        request_id: Some(request_id(0x85).into_bytes().to_vec()),
    });
    authorize(&mut unissued_health);
    assert_eq!(
        admin.health(unissued_health).await.unwrap_err().code(),
        tonic::Code::Unauthenticated
    );
    let op_id = OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(5, [0x85; 10])
        .unwrap()
        .into_bytes()
        .to_vec();
    let mut unissued_restore = Request::new(v1::RestoreOfflineBackupRequest {
        request_id: request_id(0x86).into_bytes().to_vec(),
        operation_id: op_id,
        backup_name: "nightly".to_owned(),
        replacement_confirmation:
            v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget as i32,
    });
    authorize(&mut unissued_restore);
    assert_eq!(
        admin
            .restore_offline_backup(unissued_restore)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    let mut raw_create = tonic::client::Grpc::new(channel.clone());
    raw_create.ready().await.unwrap();
    let mut unissued_create = Request::new(v1::HealthRequest::default());
    authorize(&mut unissued_create);
    assert_eq!(
        raw_create
            .unary(
                unissued_create,
                tonic::codegen::http::uri::PathAndQuery::from_static(
                    "/riffdb.v1.AdminService/CreateCapability",
                ),
                tonic_prost::ProstCodec::<v1::HealthRequest, v1::HealthResponse>::default(),
            )
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );

    // - unknown method path gets Unimplemented, never Overloaded.
    let mut raw = tonic::client::Grpc::new(channel.clone());
    raw.ready().await.unwrap();
    let unknown_status = raw
        .unary(
            Request::new(v1::HealthRequest::default()),
            tonic::codegen::http::uri::PathAndQuery::from_static(
                "/riffdb.v1.AdminService/NoSuchMethod",
            ),
            tonic_prost::ProstCodec::<v1::HealthRequest, v1::HealthResponse>::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(unknown_status.code(), tonic::Code::Unimplemented);

    // Release gate and drain the 2 parked calls.
    auth.set_rejection(None);
    gate.release_hold();
    for call in parked_calls {
        call.await
            .unwrap()
            .expect("parked call succeeds on release");
    }

    // 4. Open 8 half-open HTTP/2 streams withholding END_STREAM across Health,
    // RestoreOfflineBackup, CreateCapability and NoSuchMethod (4x the 2-permit
    // cap): an authenticated request must still succeed with no Overloaded.
    struct SignalingPendingStream(Option<oneshot::Sender<()>>);
    impl futures_util::Stream for SignalingPendingStream {
        type Item = v1::HealthRequest;
        fn poll_next(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
            std::task::Poll::Pending
        }
    }

    auth.set_rejection(Some(AuthenticationFailure::Unauthenticated));
    let mut stalled = Vec::new();
    let mut stream_opened_rxs = Vec::new();
    for path in [
        "/riffdb.v1.AdminService/Health",
        "/riffdb.v1.AdminService/RestoreOfflineBackup",
        "/riffdb.v1.AdminService/CreateCapability",
        "/riffdb.v1.AdminService/NoSuchMethod",
    ] {
        for _ in 0..2 {
            let ch = channel.clone();
            let (tx, rx) = oneshot::channel();
            stream_opened_rxs.push(rx);
            stalled.push(tokio::spawn(async move {
                let mut client = tonic::client::Grpc::new(ch);
                client.ready().await.unwrap();
                let mut req = Request::new(SignalingPendingStream(Some(tx)));
                if path == "/riffdb.v1.AdminService/RestoreOfflineBackup" {
                    authorize(&mut req);
                }
                let _ = client
                    .streaming(
                        req,
                        tonic::codegen::http::uri::PathAndQuery::from_static(path),
                        tonic_prost::ProstCodec::<v1::HealthRequest, v1::HealthResponse>::default(),
                    )
                    .await;
            }));
        }
    }
    for rx in stream_opened_rxs {
        tokio::time::timeout(Duration::from_secs(2), rx)
            .await
            .expect("half-open stream queued HEADERS")
            .expect("signaling stream polled");
    }
    // Fence on the same HTTP/2 connection: once this subsequent stream returns,
    // all 8 earlier HEADERS frames have reached `GrpcInboundService::call`.
    admin
        .health(Request::new(v1::HealthRequest { request_id: None }))
        .await
        .expect("liveness Health fence after half-open streams");
    auth.set_rejection(None);
    events
        .consume_event_stream(consume_request(0x87, Duration::from_secs(5)))
        .await
        .expect("half-open unauthenticated streams must hold zero inbound permits");
    for task in stalled {
        task.abort();
    }

    shutdown.send(()).expect("server running");
    server.await.expect("server task").expect("clean shutdown");
}

// ADR-0380 Amendment 4 item 2: a request that waits out a committed swap and
// then parks behind a held gate has its swap wait subtracted from
// `grpc-timeout` once, not twice; and on an already-authenticated connection
// (`PreAuthenticationAnswerDeadline` absent), a committed swap that outwaits
// the server's `maximum_request_duration` cap while the caller's own deadline
// has not passed answers retryable `StorageUnavailable`, not `DeadlineExceeded`.
// req: MIG-022
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn swap_wait_followed_by_gate_park_subtracts_swap_elapsed_once_and_server_cap_answers_storage_unavailable()
 {
    // Part 1: 1.6 s swap wait + 0.3 s gate park under a 3.0 s grpc-timeout.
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
        deadline_security(0x88),
        Arc::clone(&gate),
    );
    route.clear_active_for_swap();
    let (mut client, shutdown, server) = serve_events(Arc::clone(&route)).await;

    let route_wait = route.route_waiters_notify.notified();
    let call = tokio::spawn(async move {
        client
            .consume_event_stream(consume_request(0x88, Duration::from_secs(3)))
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), route_wait)
        .await
        .expect("request enters wait_for_successor_routes");
    tokio::time::sleep(Duration::from_millis(1_600)).await;
    let gate_park = gate.parked_notify.notified();
    route.install_active(
        Arc::clone(&service) as Arc<dyn ApplicationService>,
        deadline_security(0x88),
        [0x88; 16],
    );
    tokio::time::timeout(Duration::from_secs(2), gate_park)
        .await
        .expect("request parks on gate after swap");
    tokio::time::sleep(Duration::from_millis(300)).await;
    gate.release_hold();
    let outcome = call.await.expect("call task");
    assert!(
        outcome.is_ok(),
        "1.6s swap + 0.3s park within 3s timeout must succeed without double subtraction: {outcome:?}"
    );
    let remaining = service.remaining_deadlines();
    assert_eq!(remaining.len(), 1);
    assert!(
        remaining[0] > Duration::from_millis(800) && remaining[0] < Duration::from_millis(1_300),
        "remaining deadline reflects 1.9s total wait once: {remaining:?}"
    );
    shutdown.send(()).expect("server running");
    server.await.expect("server task").expect("clean shutdown");

    // Part 2: Server cap (500 ms) outwaited on an already-authenticated
    // connection where caller sent no grpc-timeout (and 5 s grpc-timeout).
    let gate2 = DeterministicCutoverGate::new();
    let route2 = SwappableEventRoute::new(
        Arc::new(ProjectionService::new()) as Arc<dyn ApplicationService>,
        deadline_security(0x89),
        gate2,
    );
    route2.clear_active_for_swap();
    let app2 = GrpcApplication::new(
        route2 as Arc<dyn GrpcLifecycleRoute>,
        GrpcRequestLimits::new(Duration::from_millis(500)).unwrap(),
    );
    let incoming2 = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr2 = incoming2.local_addr().unwrap();
    let (shutdown2, rx2) = oneshot::channel();
    let server2 = tokio::spawn(
        Server::builder()
            .add_service(app2.event_server())
            .serve_with_incoming_shutdown(incoming2, async move {
                let _ = rx2.await;
            }),
    );
    let channel2 = Endpoint::from_shared(format!("http://{addr2}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client2 = EventServiceClient::new(channel2);

    let mut no_timeout = consume_request(0x89, Duration::from_secs(5));
    no_timeout.metadata_mut().remove("grpc-timeout");
    let no_timeout_err = client2.consume_event_stream(no_timeout).await.unwrap_err();
    assert_eq!(
        no_timeout_err.code(),
        tonic::Code::Unavailable,
        "no caller timeout outwaited by server cap must answer StorageUnavailable: {no_timeout_err:?}"
    );
    assert_eq!(
        riffdb_proto::decode_public_error(no_timeout_err.details()),
        Ok(PublicError::storage_unavailable())
    );

    let long_timeout_err = client2
        .consume_event_stream(consume_request(0x8a, Duration::from_secs(5)))
        .await
        .unwrap_err();
    assert_eq!(
        long_timeout_err.code(),
        tonic::Code::Unavailable,
        "5s caller timeout outwaited by 500ms server cap must answer StorageUnavailable: {long_timeout_err:?}"
    );

    let short_timeout_err = client2
        .consume_event_stream(consume_request(0x8b, Duration::from_millis(200)))
        .await
        .unwrap_err();
    assert_eq!(
        short_timeout_err.code(),
        tonic::Code::DeadlineExceeded,
        "200ms caller timeout outwaited by swap must answer DeadlineExceeded: {short_timeout_err:?}"
    );

    shutdown2.send(()).expect("server running");
    server2.await.expect("server task").expect("clean shutdown");
}

// ADR-0380 Amendment 4 items 1 and 2: ongoing `ApplicationSession` operations
// and ongoing `StreamEventConsumer` pulls wait out a committed swap without a
// gate waiter slot or inbound permit, and authenticate against the active
// route before taking an inbound permit or parking in `CutoverHoldGate`.
// req: MIG-022
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ongoing_session_operations_and_consumer_pulls_authenticate_before_parking_and_wait_out_swap_without_a_slot()
 {
    use riffdb_api_grpc::generated::application_session_service_client::ApplicationSessionServiceClient;

    type PullHook = (oneshot::Sender<()>, oneshot::Receiver<()>);
    let gate = DeterministicCutoverGate::new();
    let pull_hooks: Arc<Mutex<VecDeque<PullHook>>> = Arc::new(Mutex::new(VecDeque::new()));
    let hooks_for_s1 = Arc::clone(&pull_hooks);
    let mut service1 = ProjectionService::new();
    service1.event_stream_handler = Some(Arc::new(move || {
        let hook = hooks_for_s1.lock().unwrap().pop_front();
        Box::pin(async move {
            if let Some((entered, release)) = hook {
                let _ = entered.send(());
                let _ = release.await;
            }
            Ok(riffdb_service::ConsumeEventStreamResult::empty_wait_timed_out_for_test(1))
        })
    }));
    let service1 = Arc::new(service1);
    let (s2_done_tx, mut s2_done_rx) = tokio::sync::mpsc::unbounded_channel();
    let mut service2 = ProjectionService::new();
    service2.event_stream_handler = Some(Arc::new(move || {
        let _ = s2_done_tx.send(());
        Box::pin(async {
            futures_util::future::pending::<()>().await;
            unreachable!()
        })
    }));
    let service2 = Arc::new(service2);

    let auth = SwitchableAuthenticator::new(0x91);
    let route = SwappableEventRoute::new(
        Arc::clone(&service1) as Arc<dyn ApplicationService>,
        auth.security(0x91),
        Arc::clone(&gate),
    );
    let app = GrpcApplication::new(
        Arc::clone(&route) as Arc<dyn GrpcLifecycleRoute>,
        GrpcRequestLimits::new(Duration::from_secs(30)).unwrap(),
    );
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = incoming.local_addr().unwrap();
    let (shutdown, rx) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(app.event_server())
            .add_service(app.application_session_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = rx.await;
            }),
    );
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut events = EventServiceClient::new(channel.clone());
    let mut sessions = ApplicationSessionServiceClient::new(channel);

    // 1. StreamEventConsumer: pull #1 enters service1; capability is revoked
    // and gate holds before pull #1 completes -> pull #2 fails
    // PermissionDenied immediately with zero gate waiters.
    let (p1_entered_tx, p1_entered_rx) = oneshot::channel();
    let (p1_release_tx, p1_release_rx) = oneshot::channel();
    pull_hooks
        .lock()
        .unwrap()
        .push_back((p1_entered_tx, p1_release_rx));
    let mut stream = events
        .stream_event_consumer(consume_request(0x91, Duration::from_secs(10)))
        .await
        .expect("open stream")
        .into_inner();
    tokio::time::timeout(Duration::from_secs(2), p1_entered_rx)
        .await
        .expect("pull #1 entered service1")
        .unwrap();
    auth.set_rejection(Some(AuthenticationFailure::CapabilityRevoked));
    gate.begin_hold();
    let _ = p1_release_tx.send(());
    assert!(
        stream
            .message()
            .await
            .expect("pull #1 ok")
            .expect("pull #1 item")
            .wait_timed_out
    );
    let revoked_pull = tokio::time::timeout(Duration::from_millis(500), stream.message())
        .await
        .expect("revoked pull #2 must not park behind held cutover")
        .expect_err("revoked pull #2 must fail");
    assert_eq!(revoked_pull.code(), tonic::Code::PermissionDenied);
    assert_eq!(gate.waiter_count(), 0);
    drop(stream);
    gate.release_hold();
    auth.set_rejection(None);

    // StreamEventConsumer across cleared-route swap before pull #2: waits
    // slot-free (`route_waiter_count == 1`, `gate.waiter_count == 0`) and
    // resumes on gen_2.
    let (p2_entered_tx, p2_entered_rx) = oneshot::channel();
    let (p2_release_tx, p2_release_rx) = oneshot::channel();
    pull_hooks
        .lock()
        .unwrap()
        .push_back((p2_entered_tx, p2_release_rx));
    let mut stream2 = events
        .stream_event_consumer(consume_request(0x92, Duration::from_secs(10)))
        .await
        .expect("open stream 2")
        .into_inner();
    tokio::time::timeout(Duration::from_secs(2), p2_entered_rx)
        .await
        .expect("stream2 pull #1 entered service1")
        .unwrap();
    let route_wait = route.route_waiters_notify.notified();
    route.clear_active_for_swap();
    let _ = p2_release_tx.send(());
    assert!(
        stream2
            .message()
            .await
            .expect("pull #1 ok")
            .expect("pull #1 item")
            .wait_timed_out
    );
    tokio::time::timeout(Duration::from_secs(2), route_wait)
        .await
        .expect("pull #2 waits on wait_for_successor_routes");
    assert_eq!(gate.waiter_count(), 0);
    route.install_active(
        Arc::clone(&service2) as Arc<dyn ApplicationService>,
        auth.security(0x91),
        [0x92; 16],
    );
    tokio::time::timeout(Duration::from_secs(2), s2_done_rx.recv())
        .await
        .expect("pull #2 reaches service2 after successor install")
        .expect("service2 notified");
    drop(stream2);

    // 2. ApplicationSession: open session; revoke capability and hold gate ->
    // in-session command fails PermissionDenied immediately with zero waiters;
    // then with valid auth and cleared routes, in-session command waits
    // slot-free and executes on gen_2.
    let (tx, rx_frames) = tokio::sync::mpsc::channel(4);
    tx.send(v1::ApplicationSessionRequest {
        correlation_id: 1,
        request: Some(v1::application_session_request::Request::Open(
            v1::ApplicationSessionOpen {
                protocol_version: 1,
                contract: Some(riffdb_proto::app::v1::ContractSelector {
                    lineage: "SessionCapacity".to_owned(),
                    version: 1,
                    bundle_hash: vec![0x99; 32],
                }),
                query_module_hashes: Vec::new(),
                application_lock_hash: vec![0xaa; 32],
                requested_max_in_flight: 2,
                request_id: request_id(0x93).into_bytes().to_vec(),
            },
        )),
    })
    .await
    .unwrap();
    let mut open_req = Request::new(futures_util::stream::unfold(
        rx_frames,
        |mut r| async move { r.recv().await.map(|f| (f, r)) },
    ));
    authorize(&mut open_req);
    let mut session = sessions
        .open(open_req)
        .await
        .expect("open session")
        .into_inner();
    assert!(matches!(
        session.message().await.unwrap().and_then(|f| f.response),
        Some(v1::application_session_response::Response::Opened(_))
    ));

    let session_cmd = |corr: u64, req_seed: u8| v1::ApplicationSessionRequest {
        correlation_id: corr,
        request: Some(v1::application_session_request::Request::Command(
            v1::ExecuteCommandRequest {
                request_id: request_id(req_seed).into_bytes().to_vec(),
                command_name: "OkCommandA".to_owned(),
                expected_contract_version: Some(1),
                input: Some(empty_command_input()),
            },
        )),
    };

    auth.set_rejection(Some(AuthenticationFailure::CapabilityRevoked));
    gate.begin_hold();
    tx.send(session_cmd(2, 0x94)).await.unwrap();
    let revoked_resp = tokio::time::timeout(Duration::from_millis(500), session.message())
        .await
        .expect("revoked session command must not park behind held cutover")
        .expect("session stream ok")
        .expect("session response");
    assert_eq!(revoked_resp.correlation_id, 2);
    match revoked_resp.response {
        Some(v1::application_session_response::Response::Failure(f)) => {
            assert_eq!(f.grpc_code, tonic::Code::PermissionDenied as i32);
        }
        other => panic!("expected PermissionDenied session failure, got {other:?}"),
    }
    assert_eq!(gate.waiter_count(), 0);
    gate.release_hold();
    auth.set_rejection(None);

    // Cleared-route swap during open session: in-session command waits
    // slot-free and runs on gen_2 once installed.
    let route_wait2 = route.route_waiters_notify.notified();
    route.clear_active_for_swap();
    tx.send(session_cmd(3, 0x95)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), route_wait2)
        .await
        .expect("session operation waits on wait_for_successor_routes");
    assert_eq!(gate.waiter_count(), 0);
    let service3 = Arc::new(ProjectionService::new());
    route.install_active(
        Arc::clone(&service3) as Arc<dyn ApplicationService>,
        auth.security(0x91),
        [0x93; 16],
    );
    let ok_resp = tokio::time::timeout(Duration::from_secs(2), session.message())
        .await
        .expect("session command finishes after successor install")
        .expect("session stream ok")
        .expect("session response");
    assert_eq!(ok_resp.correlation_id, 3);
    assert!(
        matches!(
            ok_resp.response,
            Some(v1::application_session_response::Response::Command(_))
        ),
        "session command succeeds on successor route: {ok_resp:?}"
    );
    assert_eq!(service3.observed.lock().unwrap().len(), 1);

    drop(tx);
    shutdown.send(()).expect("server running");
    server.await.expect("server task").expect("clean shutdown");
}
