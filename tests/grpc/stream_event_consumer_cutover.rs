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

struct SwappableEventRoute {
    active_service: Mutex<Arc<dyn ApplicationService>>,
    security: CheckedGrpcSecurityContext,
    gate: Arc<DeterministicCutoverGate>,
}

impl GrpcLifecycleRoute for SwappableEventRoute {
    fn admit_authenticated(
        &self,
        _operation: ServiceOperationV1,
    ) -> Option<Arc<dyn ApplicationService>> {
        Some(self.active_service.lock().unwrap().clone())
    }

    fn admit_offline_maintenance(
        &self,
        _operation: GrpcOfflineMaintenanceOperation,
    ) -> Option<Arc<dyn ApplicationService>> {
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
        Some(self.security.clone())
    }

    fn restore_retry_security_context(&self) -> Option<CheckedGrpcRestoreRetrySecurityContext> {
        None
    }

    fn server_generation(&self) -> Option<[u8; 16]> {
        Some(SERVER_GENERATION)
    }

    fn history_incarnation(&self) -> Option<u64> {
        Some(1)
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

    fn try_acquire_cutover_permit(&self) -> Option<CutoverPermitAttempt> {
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
    let route = Arc::new(SwappableEventRoute {
        active_service: Mutex::new(gen_1),
        security,
        gate: Arc::clone(&gate),
    });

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
    *route.active_service.lock().unwrap() = gen_2;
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
    *route.active_service.lock().unwrap() = gen_3;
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
