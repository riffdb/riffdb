// req: WF-002, WF-005, WF-011, WF-012, WF-013, ID-001, ID-002, TXN-001, TEST-001, TEST-003

use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{Duration, Instant};

use riffdb_auth::{
    AuthenticatedPrincipal, AuthenticationContext, CapabilityAuthenticator,
    CapabilityDigestKeyProvider, CredentialAuthenticator, IdempotencyDigestKeyProvider,
    NoopAuthenticationTelemetry, OpaqueCredential, SystemEntropy,
};
use riffdb_catalog::ValidatedContractBundle;
use riffdb_commit::{
    CoordinatorDurability, CoordinatorWorkloadCapacity, RunningCommandCoordinator,
};
use riffdb_conflict::{ConflictManager, ConflictManagerConfig, ShardedConflictManager};
use riffdb_contract_compiler::compile_contract_source;
use riffdb_errors::{IncidentIdSource, PublicErrorKind, ValidationCode};
use riffdb_idempotency::IdempotencyDigestProvider;
use riffdb_observability::{
    AuthoritativeComponent, AuthoritativeCondition, MAX_TRACE_RECORDS, Observability,
};
use riffdb_policy::{
    AdministrativeReadAuthorityV1, AgentSessionAdmissionPolicy, TrustedAudienceCatalog,
    UntrustedInvocationClaims,
};
use riffdb_projection::{ProjectionNotifier, ProjectionSchemaRegistry};
use riffdb_service::{
    AuthoritativeCommitMetadata, AuthoritativeCommitPage, AuthoritativeCommitScanRequest,
    AuthoritativeCommitSnapshot, AuthoritativeCommitSubscriptionRequest,
    AuthoritativeEntityRequest, AuthoritativeEntitySnapshot, AuthoritativeIndexPage,
    AuthoritativeIndexRequest, AuthoritativeOutcomeRequest, AuthoritativeOutcomeSnapshot,
    AuthoritativeProvenanceSnapshot, AuthoritativeReadError, AuthoritativeReadPort,
    AwaitSagaRequest, BoxPortCapacityPermit, BuildInfo, CancelSagaRequest,
    CapabilityRevokeTargetSnapshot, CapabilityTokenIssuer, CatalogReadPort, CommandApplication,
    CommitNotificationSource, CurrentPolicyPort, CursorMonotonicClock, CursorTokenGenerator,
    ExecuteCommandRequest, GetSagaRequest, GetSagaResult, OperationalStatusPort,
    PortAdmissionError, PortFuture, ProjectionQueryPort, RequestContext, RequestControl,
    RequestDeadlineScheduler, ResumeSagaRequest, RiffDbService, SagaApplication,
    ServiceDiagnostics, ServiceExecutors, ServiceHealthHooks, ServiceIdentity, ServiceJobSpawner,
    ServiceProcessMetadata, ServiceProviders, ServiceTelemetry, SourceName, StartSagaDisposition,
    StartSagaRequest, SubmittedField, SubmittedFieldIdentity, SubmittedRecord, SubmittedValue,
};
use riffdb_storage_api::{
    AuditPrincipalV1, AuthoritativePointReader, BootstrapDigestCandidatesV1,
    BootstrapServiceAuditStartV1, CapabilityAdministrationTransactionPort,
    CapabilityBootstrapAdministrationRepository, CapabilityBootstrapIntentV1,
    CapabilityBootstrapResult, CapabilityCreateAwaitingDecision,
    CapabilityCreateCandidateTransaction, CapabilityCreateCandidateV1, CapabilityCreateIntentV1,
    CapabilityCreateResult, CapabilityGrantV1, CapabilityPermissionV1, CapabilityPermissionsV1,
    CapabilityRequestedRecordV1, CatalogActivationIntentV1, CatalogActivationResult,
    CatalogAdministrationRepository, EntityTarget, PartitionScopeV1, ReadableDigestKey,
    ReadableIdempotencyDigestInventory, SagaCoordinationRepository,
};
use riffdb_types::{
    ActorId, ActorKind, Audience, CanonicalRecord, CanonicalValue, CapabilityId,
    CapabilityPermissionKindV1, ContractLineage, EntityKeyBuilder, Environment, FieldId, RequestId,
    SagaCompareExpectedV1, SagaId, SagaLifecycleStatusV1, SagaStepDirectionV1,
    SagaStepEffectDispositionV1, ServiceAuditTargetV1, ServiceAuditTargetsV1, ServiceIngressKindV1,
    StoredSagaInstanceV2, TenantScope, Timestamp, derive_saga_step_idempotency_key,
};

use crate::auth_adapters::{
    ServerCapabilityTokenIssuer, ServerCurrentPolicyPort, ServerIdempotencyDigestProvider,
};
use crate::clocks::ProductionWallClocks;
use crate::columnar_worker::ColumnarWorkerStatus;
use crate::cursor::{ProductionCursorMonotonicClock, ProductionCursorTokenGenerator};
use crate::identifiers::ProductionIdentifierSources;
use crate::notifications::FirstCommitNotificationHub;
use crate::operational_status::{OutboxRecoveryReadiness, ProductionOperationalStatusPort};
use crate::outbox_adapter::{NoDestinationOutboxHealth, ServerCommitNotificationSink};
use crate::port_driver::BlockingPortDriver;
use crate::projection_adapter::ServerProjectionQueryPort;
use crate::projection_worker::ProjectionWorkerStatus;
use crate::read_adapters::{ServerAuthoritativeReadPort, ServerCatalogReadPort};
use crate::real_storage_support::RealStorage;
use crate::runtime_support::{
    ProductionObservabilityDiagnostics, ProductionObservabilityHealthHooks, RuntimeRoutingState,
    SupervisedServiceJobSpawner, TokioRequestDeadlineScheduler,
};
use crate::saga_worker::{RunningSagaWorker, SagaWorkNotification, ServerSagaCoordinator};
use crate::startup::ValidatedAllocatorCapacity;

const ISSUED_SECONDS: i64 = 1_700_000_000;
const CAPABILITY_KEYS_DOC: &[u8] =
    b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEYS_DOC: &[u8] =
    b"riffdb-idempotency-digest-keys-v1\n1:101112131415161718191a1b1c1d1e1f000102030405060708090a0b0c0d0e0f\n";

fn checkout_saga_contract_source() -> &'static str {
    include_str!("../../../tests/grpc/fixtures/checkout_saga.riff")
}

/// Delegating authoritative read port whose exact command-outcome reservation
/// can be made unavailable on demand, so saga recovery is exercised when the
/// outcome lookup cannot be completed, and cancellation is shown not to use it.
struct FaultableOutcomeReadPort {
    inner: Arc<dyn AuthoritativeReadPort>,
    outcome_reads_unavailable: Arc<AtomicBool>,
}

impl AuthoritativeReadPort for FaultableOutcomeReadPort {
    fn reserve_read_entity<'a>(
        &'a self,
        control: &'a RequestControl,
    ) -> PortFuture<
        'a,
        BoxPortCapacityPermit<
            (AuthoritativeEntityRequest, AdministrativeReadAuthorityV1),
            Option<AuthoritativeEntitySnapshot>,
            AuthoritativeReadError,
        >,
        PortAdmissionError,
    > {
        self.inner.reserve_read_entity(control)
    }

    fn reserve_scan_index<'a>(
        &'a self,
        control: &'a RequestControl,
    ) -> PortFuture<
        'a,
        BoxPortCapacityPermit<
            (AuthoritativeIndexRequest, AdministrativeReadAuthorityV1),
            AuthoritativeIndexPage,
            AuthoritativeReadError,
        >,
        PortAdmissionError,
    > {
        self.inner.reserve_scan_index(control)
    }

    fn reserve_read_outcome<'a>(
        &'a self,
        control: &'a RequestControl,
    ) -> PortFuture<
        'a,
        BoxPortCapacityPermit<
            AuthoritativeOutcomeRequest,
            Option<AuthoritativeOutcomeSnapshot>,
            AuthoritativeReadError,
        >,
        PortAdmissionError,
    > {
        if self.outcome_reads_unavailable.load(Ordering::Acquire) {
            return Box::pin(async { Err(PortAdmissionError::Unavailable) });
        }
        self.inner.reserve_read_outcome(control)
    }

    fn reserve_read_commit<'a>(
        &'a self,
        control: &'a RequestControl,
    ) -> PortFuture<
        'a,
        BoxPortCapacityPermit<
            (riffdb_types::CommitSequence, AdministrativeReadAuthorityV1),
            Option<AuthoritativeCommitSnapshot>,
            AuthoritativeReadError,
        >,
        PortAdmissionError,
    > {
        self.inner.reserve_read_commit(control)
    }

    fn reserve_read_commit_metadata<'a>(
        &'a self,
        control: &'a RequestControl,
    ) -> PortFuture<
        'a,
        BoxPortCapacityPermit<
            riffdb_types::CommitSequence,
            Option<AuthoritativeCommitMetadata>,
            AuthoritativeReadError,
        >,
        PortAdmissionError,
    > {
        self.inner.reserve_read_commit_metadata(control)
    }

    fn reserve_scan_commits<'a>(
        &'a self,
        control: &'a RequestControl,
    ) -> PortFuture<
        'a,
        BoxPortCapacityPermit<
            (
                AuthoritativeCommitScanRequest,
                AdministrativeReadAuthorityV1,
            ),
            AuthoritativeCommitPage,
            AuthoritativeReadError,
        >,
        PortAdmissionError,
    > {
        self.inner.reserve_scan_commits(control)
    }

    fn reserve_subscribe_to_commits<'a>(
        &'a self,
        control: &'a RequestControl,
    ) -> PortFuture<
        'a,
        BoxPortCapacityPermit<
            AuthoritativeCommitSubscriptionRequest,
            Box<dyn CommitNotificationSource>,
            AuthoritativeReadError,
        >,
        PortAdmissionError,
    > {
        self.inner.reserve_subscribe_to_commits(control)
    }

    fn reserve_trace_provenance<'a>(
        &'a self,
        control: &'a RequestControl,
    ) -> PortFuture<
        'a,
        BoxPortCapacityPermit<
            (
                riffdb_policy::ProvenanceSelector,
                AdministrativeReadAuthorityV1,
            ),
            Option<AuthoritativeProvenanceSnapshot>,
            AuthoritativeReadError,
        >,
        PortAdmissionError,
    > {
        self.inner.reserve_trace_provenance(control)
    }

    fn read_capability_revoke_target<'a>(
        &'a self,
        control: &'a RequestControl,
        capability_id: CapabilityId,
    ) -> PortFuture<'a, CapabilityRevokeTargetSnapshot, AuthoritativeReadError> {
        self.inner
            .read_capability_revoke_target(control, capability_id)
    }
}

struct SagaTestServer {
    real: RealStorage,
    bundle: ValidatedContractBundle,
    lineage: ContractLineage,
    environment: Environment,
    audience: Audience,
    clock_seconds: Arc<AtomicI64>,
    clocks: ProductionWallClocks,
    capability_keys: Arc<CapabilityDigestKeyProvider>,
    issued_tokens: std::sync::Mutex<std::collections::BTreeMap<CapabilityId, Vec<u8>>>,
    bootstrap_capability_id: CapabilityId,
    service: Arc<RiffDbService>,
    saga_notify: Arc<SagaWorkNotification>,
    outcome_reads_unavailable: Arc<AtomicBool>,
    coordinator: Option<RunningCommandCoordinator>,
    blocking: Option<BlockingPortDriver>,
    spawner: SupervisedServiceJobSpawner,
}

impl SagaTestServer {
    fn new(label: &str) -> Self {
        Self::new_with_durability(label, CoordinatorDurability::Group)
    }

    fn new_with_durability(label: &str, durability: CoordinatorDurability) -> Self {
        let real = RealStorage::open(label);
        let mut storage = real.storage.clone();
        let compiled =
            compile_contract_source(checkout_saga_contract_source()).expect("compile contract");
        let bundle =
            ValidatedContractBundle::from_compiler_bundle(compiled).expect("validate bundle");
        let stored_bundle = bundle.to_stored().expect("encode stored bundle");
        let lineage = bundle.lineage().clone();

        let clock_seconds = Arc::new(AtomicI64::new(ISSUED_SECONDS + 10));
        let clocks = ProductionWallClocks::settable(Arc::clone(&clock_seconds));
        let environment = Environment::new("test").expect("environment");
        let audience = Audience::new("riffdb-test").expect("audience");

        let capability_keys = Arc::new(
            CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS_DOC)
                .expect("capability keys"),
        );
        let idempotency_keys = Arc::new(
            IdempotencyDigestKeyProvider::parse_document(IDEMPOTENCY_KEYS_DOC)
                .expect("idempotency keys"),
        );

        let bootstrap_capability_id =
            CapabilityId::from_unix_milliseconds_and_random(1, [0x11; 10]).expect("capability id");
        let bootstrap_request_id =
            RequestId::from_unix_milliseconds_and_random(1, [0x10; 10]).expect("request id");
        let bootstrap_issued =
            riffdb_auth::issue_capability_token(&SystemEntropy, capability_keys.as_ref())
                .expect("issue bootstrap token");
        let bootstrap_digest = bootstrap_issued.digest();
        let bootstrap_issued_at = Timestamp::new(ISSUED_SECONDS, 0).expect("issued_at");
        let bootstrap_expires_at = Timestamp::new(ISSUED_SECONDS + 86_400, 0).expect("expires_at");
        let bootstrap_grant = CapabilityGrantV1::new(
            TenantScope::Global,
            PartitionScopeV1::All,
            CapabilityPermissionsV1::new(vec![
                CapabilityPermissionV1::unparameterized(
                    CapabilityPermissionKindV1::AdministerCapabilities,
                )
                .expect("administer permission"),
                CapabilityPermissionV1::unparameterized(CapabilityPermissionKindV1::ReadContract)
                    .expect("read contract permission"),
            ])
            .expect("permissions"),
            Vec::new(),
            NonZeroU16::new(100).expect("row limit"),
            Vec::new(),
        )
        .expect("grant");
        let bootstrap_intent = CapabilityBootstrapIntentV1::new(
            bootstrap_capability_id,
            CapabilityRequestedRecordV1::new(
                real.database_id,
                environment.clone(),
                ActorId::new("saga-test-operator").expect("actor"),
                ActorKind::Human,
                NonZeroU32::new(86_400).expect("lifetime"),
                vec![audience.clone()],
                bootstrap_grant,
            )
            .expect("requested record"),
            BootstrapDigestCandidatesV1::new(vec![bootstrap_digest], bootstrap_digest)
                .expect("digest candidates"),
            bootstrap_issued_at,
            bootstrap_expires_at,
            BootstrapServiceAuditStartV1::new(
                bootstrap_request_id,
                bootstrap_issued_at,
                ServiceIngressKindV1::Grpc,
                ServiceAuditTargetsV1::new([ServiceAuditTargetV1::Capability(
                    bootstrap_capability_id,
                )])
                .expect("audit targets"),
                None,
            )
            .expect("bootstrap audit"),
        )
        .expect("bootstrap intent");
        assert!(matches!(
            storage
                .bootstrap_capability(&bootstrap_intent)
                .expect("bootstrap capability"),
            CapabilityBootstrapResult::BootstrapCreated { .. }
        ));

        let audit_principal = AuditPrincipalV1::new(
            ActorId::new("saga-test-operator").expect("actor"),
            ActorKind::Human,
            bootstrap_capability_id,
            NonZeroU64::MIN,
        );
        assert!(matches!(
            storage
                .activate_catalog(&CatalogActivationIntentV1::new(
                    None,
                    stored_bundle,
                    RequestId::from_unix_milliseconds_and_random(1, [0x12; 10])
                        .expect("request id"),
                    audit_principal,
                    Timestamp::new(ISSUED_SECONDS, 0).expect("timestamp"),
                    None,
                ))
                .expect("activate catalog"),
            CatalogActivationResult::Activated { .. }
        ));
        let readable_idempotency_digests = ReadableIdempotencyDigestInventory::new(
            idempotency_keys
                .readable_key_ids()
                .map(ReadableDigestKey::v1)
                .collect(),
        )
        .expect("readable idempotency digests");
        let idempotency_digests: Arc<dyn IdempotencyDigestProvider> =
            Arc::new(ServerIdempotencyDigestProvider::new(idempotency_keys));

        let runtime = tokio::runtime::Handle::current();
        let routing = RuntimeRoutingState::new();
        let blocking =
            BlockingPortDriver::with_limits(routing.clone(), 2, 16).expect("start port driver");
        let notifications = FirstCommitNotificationHub::new(None, routing.clone());
        let outbox_health = NoDestinationOutboxHealth::new(OutboxRecoveryReadiness::Ready);
        let commit_notifications = ServerCommitNotificationSink::new(
            notifications.clone(),
            storage.clone(),
            outbox_health.clone(),
        );

        let identifiers = ProductionIdentifierSources::new();
        let incident_ids: Arc<dyn IncidentIdSource> = Arc::new(identifiers.incident_ids());
        let observability = Arc::new(
            Observability::new(Arc::clone(&incident_ids), MAX_TRACE_RECORDS)
                .expect("observability"),
        );
        for component in [
            AuthoritativeComponent::Storage,
            AuthoritativeComponent::Catalog,
            AuthoritativeComponent::CommitCoordinator,
        ] {
            observability
                .health()
                .set_authoritative(component, AuthoritativeCondition::Healthy);
        }

        let policy: Arc<dyn CurrentPolicyPort> = Arc::new(ServerCurrentPolicyPort::new(
            storage.clone(),
            clocks.authorization(),
            real.database_id,
            environment.clone(),
            TrustedAudienceCatalog::new(vec![audience.clone()]).expect("trusted audience"),
            observability.clone(),
        ));
        let token_issuer: Arc<dyn CapabilityTokenIssuer> = Arc::new(
            ServerCapabilityTokenIssuer::new(Arc::clone(&capability_keys)),
        );
        let catalog_adapter = Arc::new(ServerCatalogReadPort::new(storage.clone(), &blocking));
        let catalog: Arc<dyn CatalogReadPort> = catalog_adapter.clone();
        let outcome_reads_unavailable = Arc::new(AtomicBool::new(false));
        let authoritative: Arc<dyn AuthoritativeReadPort> = Arc::new(FaultableOutcomeReadPort {
            inner: Arc::new(ServerAuthoritativeReadPort::new(
                catalog_adapter.as_ref(),
                Arc::clone(&idempotency_digests),
                readable_idempotency_digests,
                real.database_id,
                environment.clone(),
                notifications.clone(),
                &blocking,
            )),
            outcome_reads_unavailable: Arc::clone(&outcome_reads_unavailable),
        });

        let conflicts: Arc<dyn ConflictManager> = Arc::new(
            ShardedConflictManager::with_observer(
                ConflictManagerConfig::default(),
                observability.clone(),
            )
            .expect("conflict manager"),
        );
        let coordinator = RunningCommandCoordinator::start_with_telemetry(
            CoordinatorWorkloadCapacity::new(64).expect("capacity"),
            durability,
            storage.clone(),
            conflicts,
            Arc::new(clocks.admission()),
            Arc::new(identifiers.service_uuids()),
            Arc::new(clocks.administration()),
            Arc::new(clocks.authorization()),
            Arc::new(identifiers.provenance_ids()),
            Arc::new(commit_notifications),
            observability.clone(),
        )
        .expect("start command coordinator");

        let executors = ServiceExecutors::new(
            coordinator.administration_audit_executor(),
            coordinator.control_plane_executor(),
            coordinator.command_executor(),
            coordinator
                .command_idempotency_inspector(Arc::clone(&idempotency_digests))
                .with_direct_repository(Arc::new(storage.clone())),
        );

        let empty_projection_registry =
            ProjectionSchemaRegistry::new(Vec::new()).expect("empty registry");
        let projection_notifier = ProjectionNotifier::from_registry(&empty_projection_registry);
        let projection: Arc<dyn ProjectionQueryPort> = Arc::new(ServerProjectionQueryPort::new(
            storage.clone(),
            projection_notifier,
            &blocking,
        ));
        let operational: Arc<dyn OperationalStatusPort> =
            Arc::new(ProductionOperationalStatusPort::new_with_vector_storage(
                ValidatedAllocatorCapacity::Available,
                routing.clone(),
                notifications,
                outbox_health,
                ProjectionWorkerStatus::new(),
                ColumnarWorkerStatus::new(),
                storage.clone(),
            ));
        let diagnostics: Arc<dyn ServiceDiagnostics> = Arc::new(
            ProductionObservabilityDiagnostics::new(routing.clone(), observability.clone()),
        );
        let health: Arc<dyn ServiceHealthHooks> = Arc::new(
            ProductionObservabilityHealthHooks::new(routing.clone(), observability.clone()),
        );
        let spawner = SupervisedServiceJobSpawner::with_runtime(runtime, routing);
        let service_spawner: Arc<dyn ServiceJobSpawner> = Arc::new(spawner.clone());
        let deadline_scheduler: Arc<dyn RequestDeadlineScheduler> =
            Arc::new(TokioRequestDeadlineScheduler);
        let cursor_tokens: Arc<dyn CursorTokenGenerator> =
            Arc::new(ProductionCursorTokenGenerator::new());
        let cursor_clock: Arc<dyn CursorMonotonicClock> =
            Arc::new(ProductionCursorMonotonicClock::new());

        let saga_notify = Arc::new(SagaWorkNotification::new());
        let saga_coordinator = Arc::new(ServerSagaCoordinator::new(
            storage.clone(),
            &blocking,
            Arc::clone(&saga_notify),
            crate::saga_worker::SagaStepIdentityResolver {
                database_id: real.database_id,
                environment: environment.clone(),
                digests: Arc::clone(&idempotency_digests),
            },
        ));

        let providers = ServiceProviders::new(
            catalog,
            policy,
            authoritative,
            projection,
            None,
            operational,
            token_issuer,
            incident_ids,
            diagnostics,
            observability as Arc<dyn ServiceTelemetry>,
            health,
            service_spawner,
            deadline_scheduler,
            cursor_tokens,
            cursor_clock,
        )
        .with_saga_coordinator(saga_coordinator);

        let identity = ServiceIdentity::new(
            real.database_id,
            environment.clone(),
            AgentSessionAdmissionPolicy::Discard,
            1,
        );
        let process = ServiceProcessMetadata::new(
            Timestamp::new(ISSUED_SECONDS, 0).expect("started_at"),
            BuildInfo::new(
                "0.1.0-test",
                "saga-worker-test",
                "rustc-test",
                Vec::new(),
                1,
                1,
                "2026-11-05",
            )
            .expect("build info"),
        );
        let service = Arc::new(RiffDbService::new(identity, process, executors, providers));

        Self {
            real,
            bundle,
            lineage,
            environment,
            audience,
            clock_seconds,
            clocks,
            capability_keys,
            issued_tokens: std::sync::Mutex::new(std::collections::BTreeMap::new()),
            bootstrap_capability_id,
            service,
            saga_notify,
            outcome_reads_unavailable,
            coordinator: Some(coordinator),
            blocking: Some(blocking),
            spawner,
        }
    }

    fn issue_principal(
        &self,
        actor_name: &str,
        lifetime_seconds: u32,
        seed: u8,
    ) -> AuthenticatedPrincipal {
        self.issue_principal_with_scope(
            actor_name,
            lifetime_seconds,
            seed,
            PartitionScopeV1::All,
            true,
        )
    }

    fn issue_principal_with_scope(
        &self,
        actor_name: &str,
        lifetime_seconds: u32,
        seed: u8,
        partition_scope: PartitionScopeV1,
        include_commands: bool,
    ) -> AuthenticatedPrincipal {
        self.issue_principal_with_rotation(
            actor_name,
            lifetime_seconds,
            seed,
            partition_scope,
            include_commands,
            None,
        )
    }

    fn issue_principal_with_rotation(
        &self,
        actor_name: &str,
        lifetime_seconds: u32,
        seed: u8,
        partition_scope: PartitionScopeV1,
        include_commands: bool,
        rotates: Option<CapabilityId>,
    ) -> AuthenticatedPrincipal {
        let storage = self.real.storage.clone();
        let issued =
            riffdb_auth::issue_capability_token(&SystemEntropy, self.capability_keys.as_ref())
                .expect("issue token");
        let token_text = issued.text().expose_secret().to_owned();
        let token_digest = issued.digest();

        let capability_id =
            CapabilityId::from_unix_milliseconds_and_random(u64::from(seed) + 10, [seed; 10])
                .expect("capability id");
        let request_id = RequestId::from_unix_milliseconds_and_random(
            u64::from(seed) + 20,
            [seed.wrapping_add(1); 10],
        )
        .expect("request id");

        let mut perms = vec![
            CapabilityPermissionV1::unparameterized(
                CapabilityPermissionKindV1::AdministerCapabilities,
            )
            .expect("administer permission"),
            CapabilityPermissionV1::unparameterized(CapabilityPermissionKindV1::ReadContract)
                .expect("read contract permission"),
        ];
        if include_commands {
            for command in self.bundle.bundle().commands() {
                perms.push(CapabilityPermissionV1::InvokeCommand(
                    self.lineage.clone(),
                    command.command_id(),
                ));
            }
            for saga in self.bundle.bundle().schema().saga_plans() {
                perms.push(CapabilityPermissionV1::ExecuteSaga(
                    self.lineage.clone(),
                    riffdb_types::SagaName::new(saga.name()).expect("saga name"),
                ));
            }
        }
        for entity in self.bundle.bundle().schema().entities() {
            perms.push(CapabilityPermissionV1::ReadEntity(
                self.lineage.clone(),
                entity.id(),
            ));
        }
        let grant = CapabilityGrantV1::new(
            TenantScope::Global,
            partition_scope,
            CapabilityPermissionsV1::new(perms).expect("permissions"),
            Vec::new(),
            NonZeroU16::new(100).expect("row limit"),
            Vec::new(),
        )
        .expect("grant");

        let now_secs = self.clock_seconds.load(Ordering::Acquire);
        let issued_at = Timestamp::new(now_secs, 0).expect("issued_at");
        let expires_at =
            Timestamp::new(now_secs + i64::from(lifetime_seconds), 0).expect("expires_at");
        let requested = CapabilityRequestedRecordV1::new(
            self.real.database_id,
            self.environment.clone(),
            ActorId::new(actor_name).expect("actor id"),
            ActorKind::Service,
            NonZeroU32::new(lifetime_seconds).expect("lifetime"),
            vec![self.audience.clone()],
            grant,
        )
        .expect("requested record");
        let initiator = AuditPrincipalV1::new(
            ActorId::new("saga-test-operator").expect("actor"),
            ActorKind::Human,
            self.bootstrap_capability_id,
            NonZeroU64::MIN,
        );
        let candidate = CapabilityCreateCandidateV1::new(
            capability_id,
            request_id,
            requested.clone(),
            token_digest,
            initiator.clone(),
            None,
        )
        .with_rotates_capability_id(rotates);
        let (awaiting, _current) = storage
            .begin_capability_create(candidate)
            .expect("begin capability create")
            .read_transaction_current()
            .expect("read transaction current");
        let created = awaiting
            .commit_create(
                CapabilityCreateIntentV1::new(
                    capability_id,
                    request_id,
                    requested,
                    token_digest,
                    issued_at,
                    expires_at,
                    initiator,
                    None,
                )
                .expect("create intent")
                .with_rotates_capability_id(rotates),
            )
            .expect("commit capability create");
        assert!(matches!(created, CapabilityCreateResult::Created { .. }));
        self.issued_tokens
            .lock()
            .expect("issued tokens lock")
            .insert(capability_id, token_text.to_vec());

        CapabilityAuthenticator::new(
            &storage,
            self.capability_keys.as_ref(),
            &self.clocks.authentication(),
            &NoopAuthenticationTelemetry,
        )
        .authenticate(
            OpaqueCredential::new(&token_text),
            &AuthenticationContext::new(
                self.real.database_id,
                self.environment.clone(),
                self.audience.clone(),
            ),
        )
        .expect("authenticate principal")
    }

    fn request_context(&self, principal: &AuthenticatedPrincipal, seed: u64) -> RequestContext {
        let (control, _cancel) = RequestControl::new(Instant::now() + Duration::from_secs(15));
        let token_text = self
            .issued_tokens
            .lock()
            .expect("issued tokens lock")
            .get(&principal.capability_id())
            .cloned();
        let authed = token_text
            .and_then(|token_text| {
                CapabilityAuthenticator::new(
                    &self.real.storage,
                    self.capability_keys.as_ref(),
                    &self.clocks.authentication(),
                    &NoopAuthenticationTelemetry,
                )
                .authenticate(
                    OpaqueCredential::new(&token_text),
                    &AuthenticationContext::new(
                        self.real.database_id,
                        self.environment.clone(),
                        self.audience.clone(),
                    ),
                )
                .ok()
            })
            .unwrap_or_else(|| principal.clone());
        RequestContext::new(
            RequestId::from_unix_milliseconds_and_random(seed + 100, [0x33; 10])
                .expect("request id"),
            authed,
            ServiceIngressKindV1::Grpc,
            UntrustedInvocationClaims::new(None, None, None, None, None),
            control,
            None,
        )
    }

    async fn exec_command(
        &self,
        principal: &AuthenticatedPrincipal,
        seed: u64,
        command_name: &str,
        fields: Vec<(&str, SubmittedValue)>,
    ) {
        let submitted = SubmittedRecord::new_command_input(
            fields
                .into_iter()
                .map(|(name, value)| {
                    SubmittedField::new(
                        SubmittedFieldIdentity::Name(SourceName::new(name).expect("field name")),
                        value,
                    )
                })
                .collect(),
        )
        .expect("submitted record");
        let request = ExecuteCommandRequest::new(
            SourceName::new(command_name).expect("command name"),
            None,
            submitted,
        )
        .expect("execute command request");
        let result = self
            .service
            .execute_command(self.request_context(principal, seed), request)
            .await
            .expect("execute command succeeds");
        assert!(matches!(
            result,
            riffdb_service::ExecuteCommandResult::Journaled(_)
        ));
    }

    fn read_entity_u64_field(
        &self,
        entity_name: &str,
        key_u64: u64,
        field_name: &str,
    ) -> Option<u64> {
        let entity_schema = self
            .bundle
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == entity_name)
            .expect("entity schema");
        let mut key_builder = EntityKeyBuilder::new(entity_schema.id());
        key_builder.push_u64(key_u64).expect("entity key u64");
        let entity_key = key_builder.finish().expect("entity key");
        let target = EntityTarget::new(entity_schema.id(), entity_key).expect("entity target");

        let stored = self
            .real
            .storage
            .read_entity(&target)
            .expect("read entity")?;

        let field_id: FieldId = entity_schema
            .record()
            .fields()
            .iter()
            .find(|f| f.name() == field_name)
            .expect("field schema")
            .id();
        match stored
            .fields()
            .fields()
            .iter()
            .find(|(id, _)| *id == field_id)
            .map(|(_, val)| val)
        {
            Some(CanonicalValue::U64(v)) => Some(*v),
            _ => None,
        }
    }

    fn read_entity_string_field(
        &self,
        entity_name: &str,
        key_u64: u64,
        field_name: &str,
    ) -> Option<String> {
        let entity_schema = self
            .bundle
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == entity_name)
            .expect("entity schema");
        let mut key_builder = EntityKeyBuilder::new(entity_schema.id());
        key_builder.push_u64(key_u64).expect("entity key u64");
        let entity_key = key_builder.finish().expect("entity key");
        let target = EntityTarget::new(entity_schema.id(), entity_key).expect("entity target");

        let stored = self
            .real
            .storage
            .read_entity(&target)
            .expect("read entity")?;

        let field_id: FieldId = entity_schema
            .record()
            .fields()
            .iter()
            .find(|f| f.name() == field_name)
            .expect("field schema")
            .id();
        match stored
            .fields()
            .fields()
            .iter()
            .find(|(id, _)| *id == field_id)
            .map(|(_, val)| val)
        {
            Some(CanonicalValue::String(s)) => Some(s.as_str().to_owned()),
            _ => None,
        }
    }

    fn start_background_worker(&self, worker_id: [u8; 16]) -> RunningSagaWorker {
        RunningSagaWorker::start(
            self.real.storage.clone(),
            Arc::clone(&self.service),
            self.clocks.authorization(),
            worker_id,
            Arc::clone(&self.saga_notify),
            None,
        )
        .expect("test saga worker starts")
    }
}

impl Drop for SagaTestServer {
    fn drop(&mut self) {
        self.saga_notify.stop();
        if let Some(coordinator) = self.coordinator.take() {
            let _ = coordinator.shutdown();
        }
        if let Some(blocking) = self.blocking.take() {
            let _ = blocking.shutdown_and_drain();
        }
    }
}

fn submitted_record(fields: Vec<(&str, SubmittedValue)>) -> SubmittedRecord {
    SubmittedRecord::new_command_input(
        fields
            .into_iter()
            .map(|(name, value)| {
                SubmittedField::new(
                    SubmittedFieldIdentity::Name(SourceName::new(name).expect("field name")),
                    value,
                )
            })
            .collect(),
    )
    .expect("submitted record")
}

fn server_for_mode(label: &str, default_group: bool) -> SagaTestServer {
    if default_group {
        SagaTestServer::new(label)
    } else {
        SagaTestServer::new_with_durability(&format!("{label}-sync"), CoordinatorDurability::Sync)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_partition_checkout_saga_completes_and_replays_idempotently() {
    for default_group in [true, false] {
        run_multi_partition_checkout_saga_completes_and_replays_idempotently(default_group).await;
    }
}

async fn run_multi_partition_checkout_saga_completes_and_replays_idempotently(default_group: bool) {
    let server = server_for_mode("saga-complete-and-replay", default_group);
    let principal = server.issue_principal("checkout-service", 3600, 1);

    server
        .exec_command(
            &principal,
            1,
            "SeedInventory",
            vec![
                (
                    "idempotency_key",
                    SubmittedValue::string("seed-inv-101").unwrap(),
                ),
                ("sku", SubmittedValue::U64(101)),
                ("available", SubmittedValue::U64(10)),
            ],
        )
        .await;
    server
        .exec_command(
            &principal,
            2,
            "SeedWallet",
            vec![
                (
                    "idempotency_key",
                    SubmittedValue::string("seed-wal-202").unwrap(),
                ),
                ("user_id", SubmittedValue::U64(202)),
                ("balance", SubmittedValue::U64(500)),
            ],
        )
        .await;

    let saga_id = SagaId::from_unix_milliseconds_and_random(100, [0x41; 10]).expect("saga id");
    let input = submitted_record(vec![
        (
            "idempotency_key",
            SubmittedValue::string("checkout-req-1").unwrap(),
        ),
        ("order_id", SubmittedValue::U64(303)),
        ("sku", SubmittedValue::U64(101)),
        ("user_id", SubmittedValue::U64(202)),
        ("quantity", SubmittedValue::U64(3)),
        ("amount", SubmittedValue::U64(150)),
        ("reject_order", SubmittedValue::Bool(false)),
    ]);
    let start_req = StartSagaRequest::new(
        saga_id,
        server.lineage.clone(),
        SourceName::new("CheckoutOrder").unwrap(),
        input.clone(),
    )
    .with_await_window(Duration::from_secs(5))
    .expect("await window");

    let started = server
        .service
        .start_saga(server.request_context(&principal, 3), start_req)
        .await
        .expect("start_saga succeeds");
    assert_eq!(started.disposition(), StartSagaDisposition::Admitted);
    assert_eq!(started.instance().saga_id(), saga_id);
    assert_eq!(
        started.instance().lifecycle_status(),
        SagaLifecycleStatusV1::Completed
    );
    assert_eq!(started.instance().step_ledger().len(), 3);
    assert!(started.instance().step_ledger().iter().all(|entry| {
        entry.direction() == SagaStepDirectionV1::Forward
            && entry.effect_disposition() == SagaStepEffectDispositionV1::Effectful
    }));
    let terminal = started
        .instance()
        .terminal_outcome()
        .expect("terminal outcome present");
    assert_eq!(terminal.outcome_name(), "OrderCompleted");

    // Verify authoritative state across all three partitions.
    assert_eq!(
        server.read_entity_u64_field("Inventory", 101, "available"),
        Some(7)
    );
    assert_eq!(
        server.read_entity_u64_field("Wallet", 202, "balance"),
        Some(350)
    );
    assert_eq!(
        server
            .read_entity_string_field("Order", 303, "status")
            .as_deref(),
        Some("CONFIRMED")
    );

    // Idempotent replay with same caller key and identical input returns Replayed.
    let different_candidate_id =
        SagaId::from_unix_milliseconds_and_random(101, [0x42; 10]).expect("saga id");
    let replay_req = StartSagaRequest::new(
        different_candidate_id,
        server.lineage.clone(),
        SourceName::new("CheckoutOrder").unwrap(),
        input,
    );
    let replayed = server
        .service
        .start_saga(server.request_context(&principal, 4), replay_req)
        .await
        .expect("replay start_saga succeeds");
    assert_eq!(replayed.disposition(), StartSagaDisposition::Replayed);
    assert_eq!(replayed.instance().saga_id(), saga_id);
    assert_eq!(
        server.read_entity_u64_field("Inventory", 101, "available"),
        Some(7)
    );

    // Conflicting input under the same idempotency_key fails with IdempotencyKeyReuse.
    let conflicting_input = submitted_record(vec![
        (
            "idempotency_key",
            SubmittedValue::string("checkout-req-1").unwrap(),
        ),
        ("order_id", SubmittedValue::U64(303)),
        ("sku", SubmittedValue::U64(101)),
        ("user_id", SubmittedValue::U64(202)),
        ("quantity", SubmittedValue::U64(3)),
        ("amount", SubmittedValue::U64(999)),
        ("reject_order", SubmittedValue::Bool(false)),
    ]);
    let conflict_err = server
        .service
        .start_saga(
            server.request_context(&principal, 5),
            StartSagaRequest::new(
                different_candidate_id,
                server.lineage.clone(),
                SourceName::new("CheckoutOrder").unwrap(),
                conflicting_input,
            ),
        )
        .await
        .expect_err("conflicting input must reject");
    assert_eq!(
        conflict_err
            .public_error()
            .map(riffdb_errors::PublicError::kind),
        Some(riffdb_errors::PublicErrorKind::IdempotencyKeyReuse)
    );

    server.spawner.wait_for_idle().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_after_step_commit_before_advance_recovers_via_byte_identical_idempotency_identity_without_duplicate_mutation()
 {
    for default_group in [true, false] {
        run_crash_after_step_commit_before_advance_recovers(default_group).await;
    }
}

async fn run_crash_after_step_commit_before_advance_recovers(default_group: bool) {
    let server = server_for_mode("saga-crash-recovery", default_group);
    let principal = server.issue_principal("checkout-service", 3600, 2);

    server
        .exec_command(
            &principal,
            1,
            "SeedInventory",
            vec![
                (
                    "idempotency_key",
                    SubmittedValue::string("seed-inv-101").unwrap(),
                ),
                ("sku", SubmittedValue::U64(101)),
                ("available", SubmittedValue::U64(10)),
            ],
        )
        .await;
    server
        .exec_command(
            &principal,
            2,
            "SeedWallet",
            vec![
                (
                    "idempotency_key",
                    SubmittedValue::string("seed-wal-202").unwrap(),
                ),
                ("user_id", SubmittedValue::U64(202)),
                ("balance", SubmittedValue::U64(500)),
            ],
        )
        .await;

    let saga_id = SagaId::from_unix_milliseconds_and_random(200, [0x51; 10]).expect("saga id");
    let input = submitted_record(vec![
        (
            "idempotency_key",
            SubmittedValue::string("checkout-crash-1").unwrap(),
        ),
        ("order_id", SubmittedValue::U64(404)),
        ("sku", SubmittedValue::U64(101)),
        ("user_id", SubmittedValue::U64(202)),
        ("quantity", SubmittedValue::U64(4)),
        ("amount", SubmittedValue::U64(200)),
        ("reject_order", SubmittedValue::Bool(false)),
    ]);

    // Step 1: Admit the saga without inline await so it remains at step 0 with no pending invocation.
    let started = server
        .service
        .start_saga(
            server.request_context(&principal, 3),
            StartSagaRequest::new(
                saga_id,
                server.lineage.clone(),
                SourceName::new("CheckoutOrder").unwrap(),
                input,
            ),
        )
        .await
        .expect("admit saga");
    assert_eq!(
        started.instance().lifecycle_status(),
        SagaLifecycleStatusV1::RunningForward
    );
    assert_eq!(started.instance().current_step_index(), 0);

    // Step 2: Claim the saga as Worker A and persist PrepareSagaStep for step 0 (`ReserveInventory`).
    let now = Timestamp::new(ISSUED_SECONDS + 10, 0).unwrap();
    let lease_expires_at = Timestamp::new(ISSUED_SECONDS + 40, 0).unwrap();
    let claimed_a = server
        .real
        .storage
        .claim_due_sagas([0xAA; 16], now, lease_expires_at, 8, 0)
        .expect("claim_due_sagas")
        .into_iter()
        .next()
        .expect("one due saga");
    assert_eq!(claimed_a.saga_id(), saga_id);

    let reserve_cmd = server
        .bundle
        .bundle()
        .commands()
        .iter()
        .find(|cmd| cmd.name() == "ReserveInventory")
        .expect("ReserveInventory plan");
    let step_idem_key =
        derive_saga_step_idempotency_key(saga_id, 0, SagaStepDirectionV1::Forward).unwrap();
    let id_field = reserve_cmd
        .input()
        .record()
        .fields()
        .iter()
        .find(|f| f.name() == "idempotency_key")
        .unwrap()
        .id();
    let sku_field = reserve_cmd
        .input()
        .record()
        .fields()
        .iter()
        .find(|f| f.name() == "sku")
        .unwrap()
        .id();
    let qty_field = reserve_cmd
        .input()
        .record()
        .fields()
        .iter()
        .find(|f| f.name() == "quantity")
        .unwrap()
        .id();
    let step_record = CanonicalRecord::new(vec![
        (
            id_field,
            CanonicalValue::string(step_idem_key.expose_secret()).unwrap(),
        ),
        (sku_field, CanonicalValue::U64(101)),
        (qty_field, CanonicalValue::U64(4)),
    ])
    .unwrap();
    let pending_step_0 = riffdb_types::PendingStepInvocationV1::new(
        0,
        SagaStepDirectionV1::Forward,
        reserve_cmd.command_id(),
        server.lineage.clone(),
        claimed_a.contract_version(),
        claimed_a.contract_bundle_hash(),
        reserve_cmd.plan_hash(),
        riffdb_types::encode_canonical_command_input(&step_record).unwrap(),
        claimed_a.tenant_scope().clone(),
        claimed_a.delegated_actor_id().clone(),
        step_idem_key.clone(),
    )
    .unwrap();

    let prepared_a = StoredSagaInstanceV2::new(
        claimed_a.saga_id(),
        claimed_a.database_id(),
        claimed_a.environment().clone(),
        claimed_a.tenant_scope().clone(),
        claimed_a.contract_lineage().clone(),
        claimed_a.contract_version(),
        claimed_a.contract_bundle_hash(),
        claimed_a.saga_plan_hash(),
        claimed_a.saga_name().to_owned(),
        claimed_a.execution_role().to_owned(),
        claimed_a.delegated_actor_id().clone(),
        claimed_a.partition_hash(),
        claimed_a.caller_idempotency_key().clone(),
        claimed_a.retained_authority().clone(),
        claimed_a.revision().checked_next().unwrap(),
        claimed_a.fencing_token(),
        SagaLifecycleStatusV1::RunningForward,
        0,
        false,
        0,
        now,
        claimed_a.lease().copied(),
        claimed_a.saga_input_bytes().to_vec(),
        Some(pending_step_0),
        Vec::new(),
        None,
        None,
        claimed_a.created_at(),
        now,
    )
    .unwrap();
    assert!(matches!(
        server
            .real
            .storage
            .compare_and_swap_saga(
                SagaCompareExpectedV1::fenced(claimed_a.revision(), claimed_a.fencing_token()),
                &prepared_a,
            )
            .unwrap(),
        riffdb_types::SagaCasOutcomeV1::Applied(_)
    ));

    // Step 3: Commit `ReserveInventory` under the exact delegated saga authority, then "crash"
    // before `AdvanceSagaStep` is written!
    server
        .service
        .execute_prepared_saga_step_for_test(prepared_a)
        .await
        .expect("step 0 command commits");
    // Inventory was deducted once (10 - 4 = 6), while the saga is still at step 0 with pending_invocation!
    assert_eq!(
        server.read_entity_u64_field("Inventory", 101, "available"),
        Some(6)
    );

    // Step 4: Advance clock past Worker A's lease expiration and start the background Worker B!
    server
        .clock_seconds
        .store(ISSUED_SECONDS + 60, Ordering::Release);
    let mut worker_b = server.start_background_worker([0xBB; 16]);
    server.saga_notify.notify_work();

    let awaited = server
        .service
        .await_saga(
            server.request_context(&principal, 6),
            AwaitSagaRequest::new(saga_id, Duration::from_secs(5)).unwrap(),
        )
        .await
        .expect("await_saga succeeds");
    let GetSagaResult::Found(view) = awaited else {
        panic!("expected Found saga");
    };
    assert_eq!(view.lifecycle_status(), SagaLifecycleStatusV1::Completed);
    assert_eq!(view.step_ledger().len(), 3);

    // Crucial invariant: Worker B resolved the already-committed step 0 outcome via its byte-identical
    // IdempotencyIdentity and did NOT deduct inventory a second time!
    assert_eq!(
        server.read_entity_u64_field("Inventory", 101, "available"),
        Some(6)
    );
    assert_eq!(
        server.read_entity_u64_field("Wallet", 202, "balance"),
        Some(300)
    );
    assert_eq!(
        server
            .read_entity_string_field("Order", 404, "status")
            .as_deref(),
        Some("CONFIRMED")
    );

    worker_b.shutdown();
    server.spawner.wait_for_idle().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reverse_lifo_compensation_restores_effectful_steps_and_honest_abort_states() {
    for default_group in [true, false] {
        run_reverse_lifo_compensation_restores_effectful_steps_and_honest_abort_states(
            default_group,
        )
        .await;
    }
}

async fn run_reverse_lifo_compensation_restores_effectful_steps_and_honest_abort_states(
    default_group: bool,
) {
    let server = server_for_mode("saga-compensation-lifo", default_group);
    let principal = server.issue_principal("checkout-service", 3600, 3);

    server
        .exec_command(
            &principal,
            1,
            "SeedInventory",
            vec![
                (
                    "idempotency_key",
                    SubmittedValue::string("seed-inv-101").unwrap(),
                ),
                ("sku", SubmittedValue::U64(101)),
                ("available", SubmittedValue::U64(10)),
            ],
        )
        .await;
    server
        .exec_command(
            &principal,
            2,
            "SeedWallet",
            vec![
                (
                    "idempotency_key",
                    SubmittedValue::string("seed-wal-202").unwrap(),
                ),
                ("user_id", SubmittedValue::U64(202)),
                ("balance", SubmittedValue::U64(500)),
            ],
        )
        .await;

    // Case 1: Clean abort on step 0 (`OutOfStock` -> `AbortedClean`) before any effectful mutation.
    let abort_clean_id =
        SagaId::from_unix_milliseconds_and_random(300, [0x61; 10]).expect("saga id");
    let abort_clean = server
        .service
        .start_saga(
            server.request_context(&principal, 3),
            StartSagaRequest::new(
                abort_clean_id,
                server.lineage.clone(),
                SourceName::new("CheckoutOrder").unwrap(),
                submitted_record(vec![
                    (
                        "idempotency_key",
                        SubmittedValue::string("checkout-oos").unwrap(),
                    ),
                    ("order_id", SubmittedValue::U64(501)),
                    ("sku", SubmittedValue::U64(101)),
                    ("user_id", SubmittedValue::U64(202)),
                    ("quantity", SubmittedValue::U64(99)),
                    ("amount", SubmittedValue::U64(100)),
                    ("reject_order", SubmittedValue::Bool(false)),
                ]),
            )
            .with_await_window(Duration::from_secs(5))
            .unwrap(),
        )
        .await
        .expect("start_saga out of stock");
    assert_eq!(
        abort_clean.instance().lifecycle_status(),
        SagaLifecycleStatusV1::AbortedClean
    );
    assert_eq!(abort_clean.instance().step_ledger().len(), 1);
    assert_eq!(
        abort_clean.instance().step_ledger()[0].effect_disposition(),
        SagaStepEffectDispositionV1::NoEffect
    );
    assert_eq!(
        abort_clean
            .instance()
            .terminal_outcome()
            .unwrap()
            .outcome_name(),
        "OrderOutOfStock"
    );
    assert_eq!(
        server.read_entity_u64_field("Inventory", 101, "available"),
        Some(10)
    );

    // Case 2: Step 0 (`ReserveInventory`) and Step 1 (`ChargeWallet`) succeed (`Effectful`),
    // then Step 2 (`ConfirmOrder` with `reject_order = true`) returns `OrderRejected` (`NoEffect`),
    // triggering reverse LIFO compensation: Step 1 (`RefundWallet`) then Step 0 (`ReleaseInventory`).
    let comp_saga_id = SagaId::from_unix_milliseconds_and_random(301, [0x62; 10]).expect("saga id");
    let compensated = server
        .service
        .start_saga(
            server.request_context(&principal, 4),
            StartSagaRequest::new(
                comp_saga_id,
                server.lineage.clone(),
                SourceName::new("CheckoutOrder").unwrap(),
                submitted_record(vec![
                    (
                        "idempotency_key",
                        SubmittedValue::string("checkout-rollback").unwrap(),
                    ),
                    ("order_id", SubmittedValue::U64(502)),
                    ("sku", SubmittedValue::U64(101)),
                    ("user_id", SubmittedValue::U64(202)),
                    ("quantity", SubmittedValue::U64(4)),
                    ("amount", SubmittedValue::U64(200)),
                    ("reject_order", SubmittedValue::Bool(true)),
                ]),
            )
            .with_await_window(Duration::from_secs(5))
            .unwrap(),
        )
        .await
        .expect("start_saga compensated");
    assert_eq!(
        compensated.instance().lifecycle_status(),
        SagaLifecycleStatusV1::Compensated
    );
    assert_eq!(
        compensated
            .instance()
            .terminal_outcome()
            .unwrap()
            .outcome_name(),
        "OrderRolledBack"
    );
    let ledger_steps: Vec<(u16, SagaStepDirectionV1, SagaStepEffectDispositionV1)> = compensated
        .instance()
        .step_ledger()
        .iter()
        .map(|entry| {
            (
                entry.step_index(),
                entry.direction(),
                entry.effect_disposition(),
            )
        })
        .collect();
    assert_eq!(
        ledger_steps,
        vec![
            (
                0,
                SagaStepDirectionV1::Forward,
                SagaStepEffectDispositionV1::Effectful
            ),
            (
                1,
                SagaStepDirectionV1::Forward,
                SagaStepEffectDispositionV1::Effectful
            ),
            (
                2,
                SagaStepDirectionV1::Forward,
                SagaStepEffectDispositionV1::NoEffect
            ),
            (
                1,
                SagaStepDirectionV1::Compensate,
                SagaStepEffectDispositionV1::Effectful
            ),
            (
                0,
                SagaStepDirectionV1::Compensate,
                SagaStepEffectDispositionV1::Effectful
            ),
        ]
    );
    // Both partitions were restored to their pre-saga state!
    assert_eq!(
        server.read_entity_u64_field("Inventory", 101, "available"),
        Some(10)
    );
    assert_eq!(
        server.read_entity_u64_field("Wallet", 202, "balance"),
        Some(500)
    );
    assert_eq!(
        server.read_entity_string_field("Order", 502, "status"),
        None
    );

    // Case 3: Explicit `abort_uncompensated` transitions to `AbortedUncompensated` without compensating.
    let uncomp_id = SagaId::from_unix_milliseconds_and_random(302, [0x63; 10]).expect("saga id");
    let uncomp = server
        .service
        .start_saga(
            server.request_context(&principal, 5),
            StartSagaRequest::new(
                uncomp_id,
                server.lineage.clone(),
                SourceName::new("UncompensatedAuditCheckout").unwrap(),
                submitted_record(vec![
                    (
                        "idempotency_key",
                        SubmittedValue::string("checkout-uncomp").unwrap(),
                    ),
                    ("order_id", SubmittedValue::U64(503)),
                    ("sku", SubmittedValue::U64(101)),
                    ("user_id", SubmittedValue::U64(202)),
                    ("quantity", SubmittedValue::U64(2)),
                    ("amount", SubmittedValue::U64(9999)),
                ]),
            )
            .with_await_window(Duration::from_secs(5))
            .unwrap(),
        )
        .await
        .expect("start_saga uncompensated");
    assert_eq!(
        uncomp.instance().lifecycle_status(),
        SagaLifecycleStatusV1::AbortedUncompensated
    );
    assert_eq!(
        uncomp.instance().terminal_outcome().unwrap().outcome_name(),
        "OrderLeftReserved"
    );
    // Inventory remains reserved (10 - 2 = 8) because abort_uncompensated was explicitly declared.
    assert_eq!(
        server.read_entity_u64_field("Inventory", 101, "available"),
        Some(8)
    );

    // Case 4: Explicit `cancel_saga` before any step executes transitions to `AbortedClean`.
    let cancel_id = SagaId::from_unix_milliseconds_and_random(303, [0x64; 10]).expect("saga id");
    let admitted = server
        .service
        .start_saga(
            server.request_context(&principal, 6),
            StartSagaRequest::new(
                cancel_id,
                server.lineage.clone(),
                SourceName::new("CheckoutOrder").unwrap(),
                submitted_record(vec![
                    (
                        "idempotency_key",
                        SubmittedValue::string("checkout-cancel").unwrap(),
                    ),
                    ("order_id", SubmittedValue::U64(504)),
                    ("sku", SubmittedValue::U64(101)),
                    ("user_id", SubmittedValue::U64(202)),
                    ("quantity", SubmittedValue::U64(1)),
                    ("amount", SubmittedValue::U64(50)),
                    ("reject_order", SubmittedValue::Bool(false)),
                ]),
            ),
        )
        .await
        .expect("admit for cancel");
    assert_eq!(
        admitted.instance().lifecycle_status(),
        SagaLifecycleStatusV1::RunningForward
    );
    let cancelled = server
        .service
        .cancel_saga(
            server.request_context(&principal, 7),
            CancelSagaRequest::new(cancel_id),
        )
        .await
        .expect("cancel_saga succeeds");
    let GetSagaResult::Found(cancelled_view) = cancelled else {
        panic!("expected Found");
    };
    assert!(cancelled_view.cancel_requested());
    assert_eq!(
        cancelled_view.lifecycle_status(),
        SagaLifecycleStatusV1::AbortedClean
    );

    server.spawner.wait_for_idle().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocked_authority_and_compensation_failed_halt_honestly_and_resume_saga_recovers() {
    for default_group in [true, false] {
        run_blocked_authority_and_compensation_failed_halt_honestly_and_resume_saga_recovers(
            default_group,
        )
        .await;
    }
}

async fn run_blocked_authority_and_compensation_failed_halt_honestly_and_resume_saga_recovers(
    default_group: bool,
) {
    let server = server_for_mode("saga-blocked-and-comp-failed", default_group);
    let short_lived_principal = server.issue_principal("short-lived-orchestrator", 60, 4);
    let long_lived_principal = server.issue_principal("long-lived-orchestrator", 3600, 5);

    server
        .exec_command(
            &long_lived_principal,
            1,
            "SeedInventory",
            vec![
                (
                    "idempotency_key",
                    SubmittedValue::string("seed-inv-101").unwrap(),
                ),
                ("sku", SubmittedValue::U64(101)),
                ("available", SubmittedValue::U64(10)),
            ],
        )
        .await;
    server
        .exec_command(
            &long_lived_principal,
            2,
            "SeedWallet",
            vec![
                (
                    "idempotency_key",
                    SubmittedValue::string("seed-wal-202").unwrap(),
                ),
                ("user_id", SubmittedValue::U64(202)),
                ("balance", SubmittedValue::U64(500)),
            ],
        )
        .await;

    // Part A: Start a saga with `short_lived_principal` (no inline wait), then advance clock past
    // its 60-second expiry so step execution fails capability re-evaluation and enters `BlockedAuthority`.
    let blocked_saga_id =
        SagaId::from_unix_milliseconds_and_random(400, [0x71; 10]).expect("saga id");
    server
        .service
        .start_saga(
            server.request_context(&short_lived_principal, 3),
            StartSagaRequest::new(
                blocked_saga_id,
                server.lineage.clone(),
                SourceName::new("CheckoutOrder").unwrap(),
                submitted_record(vec![
                    (
                        "idempotency_key",
                        SubmittedValue::string("checkout-auth-expire").unwrap(),
                    ),
                    ("order_id", SubmittedValue::U64(601)),
                    ("sku", SubmittedValue::U64(101)),
                    ("user_id", SubmittedValue::U64(202)),
                    ("quantity", SubmittedValue::U64(2)),
                    ("amount", SubmittedValue::U64(100)),
                    ("reject_order", SubmittedValue::Bool(false)),
                ]),
            ),
        )
        .await
        .expect("admit saga with short-lived capability");

    // Advance wall clock past the short-lived capability's 60s lifetime!
    server
        .clock_seconds
        .store(ISSUED_SECONDS + 120, Ordering::Release);

    let awaited_blocked = server
        .service
        .await_saga(
            server.request_context(&long_lived_principal, 4),
            AwaitSagaRequest::new(blocked_saga_id, Duration::from_secs(5)).unwrap(),
        )
        .await
        .expect("await_saga returns blocked state");
    let GetSagaResult::Found(blocked_view) = awaited_blocked else {
        panic!("expected Found");
    };
    assert_eq!(
        blocked_view.lifecycle_status(),
        SagaLifecycleStatusV1::BlockedAuthority
    );
    assert!(blocked_view.diagnostic_reason().is_some());
    assert_eq!(
        server.read_entity_u64_field("Inventory", 101, "available"),
        Some(10)
    );

    // Resume the blocked saga with `long_lived_principal` and await completion!
    let resumed = server
        .service
        .resume_saga(
            server.request_context(&long_lived_principal, 5),
            ResumeSagaRequest::new(blocked_saga_id),
        )
        .await
        .expect("resume_saga succeeds");
    let GetSagaResult::Found(resumed_view) = resumed else {
        panic!("expected Found");
    };
    assert_eq!(
        resumed_view.lifecycle_status(),
        SagaLifecycleStatusV1::RunningForward
    );

    let completed_after_resume = server
        .service
        .await_saga(
            server.request_context(&long_lived_principal, 6),
            AwaitSagaRequest::new(blocked_saga_id, Duration::from_secs(5)).unwrap(),
        )
        .await
        .expect("await_saga after resume succeeds");
    let GetSagaResult::Found(completed_view) = completed_after_resume else {
        panic!("expected Found");
    };
    assert_eq!(
        completed_view.lifecycle_status(),
        SagaLifecycleStatusV1::Completed
    );
    assert_eq!(
        server.read_entity_u64_field("Inventory", 101, "available"),
        Some(8)
    );
    assert_eq!(
        server.read_entity_u64_field("Wallet", 202, "balance"),
        Some(400)
    );

    // Part B: `CompensationFailed` when a compensating command returns a non-success business outcome.
    server
        .exec_command(
            &long_lived_principal,
            7,
            "SetInventoryFrozen",
            vec![
                (
                    "idempotency_key",
                    SubmittedValue::string("freeze-inv-101").unwrap(),
                ),
                ("sku", SubmittedValue::U64(101)),
                ("frozen", SubmittedValue::Bool(true)),
            ],
        )
        .await;

    let comp_fail_id = SagaId::from_unix_milliseconds_and_random(401, [0x72; 10]).expect("saga id");
    let comp_failed = server
        .service
        .start_saga(
            server.request_context(&long_lived_principal, 8),
            StartSagaRequest::new(
                comp_fail_id,
                server.lineage.clone(),
                SourceName::new("CheckoutOrder").unwrap(),
                submitted_record(vec![
                    (
                        "idempotency_key",
                        SubmittedValue::string("checkout-comp-fail").unwrap(),
                    ),
                    ("order_id", SubmittedValue::U64(602)),
                    ("sku", SubmittedValue::U64(101)),
                    ("user_id", SubmittedValue::U64(202)),
                    ("quantity", SubmittedValue::U64(3)),
                    ("amount", SubmittedValue::U64(99999)),
                    ("reject_order", SubmittedValue::Bool(false)),
                ]),
            )
            .with_await_window(Duration::from_secs(5))
            .unwrap(),
        )
        .await
        .expect("start_saga with failing compensation");
    assert_eq!(
        comp_failed.instance().lifecycle_status(),
        SagaLifecycleStatusV1::CompensationFailed
    );
    assert!(
        comp_failed
            .instance()
            .diagnostic_reason()
            .is_some_and(|reason| reason.contains("ReleaseFrozen"))
    );

    let fetched = server
        .service
        .get_saga(
            server.request_context(&long_lived_principal, 9),
            GetSagaRequest::new(comp_fail_id),
        )
        .await
        .expect("get_saga succeeds");
    let GetSagaResult::Found(fetched_view) = fetched else {
        panic!("expected Found");
    };
    assert_eq!(
        fetched_view.lifecycle_status(),
        SagaLifecycleStatusV1::CompensationFailed
    );

    server.spawner.wait_for_idle().await;
}

// req: WF-002, WF-005, WF-011, WF-012, WF-013, ID-001, ID-002, TXN-001, TEST-001, TEST-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn command_surface_dispatches_saga_start_get_await_cancel_and_resume_with_bounded_wait() {
    for default_group in [true, false] {
        run_command_surface_dispatches_saga_start_get_await_cancel_and_resume_with_bounded_wait(
            default_group,
        )
        .await;
    }
}

async fn run_command_surface_dispatches_saga_start_get_await_cancel_and_resume_with_bounded_wait(
    default_group: bool,
) {
    let server = server_for_mode("saga-command-surface-dispatch", default_group);
    let principal = server.issue_principal("orchestrator-cmd-surface", 3600, 6);

    server
        .exec_command(
            &principal,
            1,
            "SeedInventory",
            vec![
                (
                    "idempotency_key",
                    SubmittedValue::string("seed-inv-701").unwrap(),
                ),
                ("sku", SubmittedValue::U64(701)),
                ("available", SubmittedValue::U64(10)),
            ],
        )
        .await;
    server
        .exec_command(
            &principal,
            2,
            "SeedWallet",
            vec![
                (
                    "idempotency_key",
                    SubmittedValue::string("seed-wal-802").unwrap(),
                ),
                ("user_id", SubmittedValue::U64(802)),
                ("balance", SubmittedValue::U64(500)),
            ],
        )
        .await;

    // 1. Start and bounded await via direct `CheckoutOrder` command dispatch (MCP / DriverHost / CLI path)
    let saga_id = SagaId::from_unix_milliseconds_and_random(500, [0x81; 10]).expect("saga id");
    let start_result = server
        .service
        .execute_command(
            server.request_context(&principal, 3),
            ExecuteCommandRequest::new(
                SourceName::new("CheckoutOrder").unwrap(),
                None,
                submitted_record(vec![
                    (
                        "idempotency_key",
                        SubmittedValue::string("cmd-saga-start-1").unwrap(),
                    ),
                    (
                        "saga_id",
                        SubmittedValue::string(saga_id.to_string()).unwrap(),
                    ),
                    ("order_id", SubmittedValue::U64(901)),
                    ("sku", SubmittedValue::U64(701)),
                    ("user_id", SubmittedValue::U64(802)),
                    ("quantity", SubmittedValue::U64(2)),
                    ("amount", SubmittedValue::U64(100)),
                    ("reject_order", SubmittedValue::Bool(false)),
                ]),
            )
            .unwrap(),
        )
        .await
        .expect("execute_command CheckoutOrder");
    let riffdb_service::ExecuteCommandResult::ReadOnlyExecuted(read_only) = start_result else {
        panic!("expected ReadOnlyExecuted for saga command result");
    };
    assert_eq!(read_only.outcome().outcome_name().as_str(), "SagaStatus");

    // 2. Inspect via `__saga_get__`
    let get_result = server
        .service
        .execute_command(
            server.request_context(&principal, 4),
            ExecuteCommandRequest::new(
                SourceName::new("__saga_get__").unwrap(),
                None,
                submitted_record(vec![(
                    "saga_id",
                    SubmittedValue::string(saga_id.to_string()).unwrap(),
                )]),
            )
            .unwrap(),
        )
        .await
        .expect("execute_command __saga_get__");
    let riffdb_service::ExecuteCommandResult::ReadOnlyExecuted(get_ro) = get_result else {
        panic!("expected ReadOnlyExecuted");
    };
    assert_eq!(get_ro.outcome().outcome_name().as_str(), "SagaStatus");

    // 3. Start without inline wait via the named saga and `__saga_op`, then
    // explicit by-identity `__saga_cancel__`
    let cancel_saga_id =
        SagaId::from_unix_milliseconds_and_random(501, [0x82; 10]).expect("saga id");
    server
        .service
        .execute_command(
            server.request_context(&principal, 5),
            ExecuteCommandRequest::new(
                SourceName::new("CheckoutOrder").unwrap(),
                None,
                submitted_record(vec![
                    ("__saga_op", SubmittedValue::string("start").unwrap()),
                    (
                        "idempotency_key",
                        SubmittedValue::string("cmd-saga-cancel-1").unwrap(),
                    ),
                    (
                        "saga_id",
                        SubmittedValue::string(cancel_saga_id.to_string()).unwrap(),
                    ),
                    ("order_id", SubmittedValue::U64(902)),
                    ("sku", SubmittedValue::U64(701)),
                    ("user_id", SubmittedValue::U64(802)),
                    ("quantity", SubmittedValue::U64(1)),
                    ("amount", SubmittedValue::U64(50)),
                    ("reject_order", SubmittedValue::Bool(false)),
                ]),
            )
            .unwrap(),
        )
        .await
        .expect("execute_command CheckoutOrder start");

    let cancel_result = server
        .service
        .execute_command(
            server.request_context(&principal, 6),
            ExecuteCommandRequest::new(
                SourceName::new("__saga_cancel__").unwrap(),
                None,
                submitted_record(vec![(
                    "saga_id",
                    SubmittedValue::string(cancel_saga_id.to_string()).unwrap(),
                )]),
            )
            .unwrap(),
        )
        .await
        .expect("execute_command __saga_cancel__");
    let riffdb_service::ExecuteCommandResult::ReadOnlyExecuted(cancel_ro) = cancel_result else {
        panic!("expected ReadOnlyExecuted");
    };
    assert_eq!(cancel_ro.outcome().outcome_name().as_str(), "SagaStatus");

    server.spawner.wait_for_idle().await;
}

fn validation_codes(error: &riffdb_service::ServiceFailure) -> Vec<ValidationCode> {
    let public = error.public_error().expect("a public saga refusal");
    assert_eq!(public.kind(), PublicErrorKind::Validation, "{error:?}");
    match public.details() {
        riffdb_errors::PublicErrorDetails::Validation(issues) => {
            issues.as_slice().iter().map(|issue| issue.code()).collect()
        }
        other => panic!("expected validation details, got {other:?}"),
    }
}

fn assert_invalid_saga_input(error: &riffdb_service::ServiceFailure, expected: ValidationCode) {
    assert_eq!(validation_codes(error), vec![expected], "{error:?}");
}

// ADR-0409 decision 2: each saga hint has one spelling. A named
// `__saga_<op>__<Name>` command, and any `__saga_start__` form, is invalid
// input; the by-identity form with an empty suffix stays the operator path.
// req: DRV-001, GEN-005
#[tokio::test]
async fn a_named_saga_operation_command_form_is_refused_as_invalid_input() {
    let server = SagaTestServer::new("saga-named-operation-form");
    let principal = server.issue_principal("named-form-orchestrator", 3600, 1);
    let saga_id = SagaId::from_unix_milliseconds_and_random(510, [0x8a; 10]).expect("saga id");
    for (ordinal, command) in [
        "__saga_start__CheckoutOrder",
        "__saga_start__",
        "__saga_get__CheckoutOrder",
        "__saga_await__CheckoutOrder",
        "__saga_cancel__CheckoutOrder",
        "__saga_resume__CheckoutOrder",
    ]
    .into_iter()
    .enumerate()
    {
        let error = server
            .service
            .execute_command(
                server.request_context(&principal, 10 + ordinal as u64),
                ExecuteCommandRequest::new(
                    SourceName::new(command).unwrap(),
                    None,
                    submitted_record(vec![(
                        "saga_id",
                        SubmittedValue::string(saga_id.to_string()).unwrap(),
                    )]),
                )
                .unwrap(),
            )
            .await
            .expect_err("a named saga operation form is refused");
        assert_invalid_saga_input(&error, ValidationCode::InvalidValue);
    }
    // The by-identity form with an empty suffix still answers, here with the
    // absent `not_found` view.
    let absent = server
        .service
        .execute_command(
            server.request_context(&principal, 20),
            ExecuteCommandRequest::new(
                SourceName::new("__saga_get__").unwrap(),
                None,
                submitted_record(vec![(
                    "saga_id",
                    SubmittedValue::string(saga_id.to_string()).unwrap(),
                )]),
            )
            .unwrap(),
        )
        .await
        .expect("the by-identity get form is accepted");
    let riffdb_service::ExecuteCommandResult::ReadOnlyExecuted(absent) = absent else {
        panic!("expected ReadOnlyExecuted");
    };
    assert_eq!(absent.outcome().outcome_name().as_str(), "SagaStatus");
    // `__saga_id` is no longer an identity hint: the named get without
    // `saga_id` is missing its identity.
    let error = server
        .service
        .execute_command(
            server.request_context(&principal, 21),
            ExecuteCommandRequest::new(
                SourceName::new("CheckoutOrder").unwrap(),
                None,
                submitted_record(vec![
                    ("__saga_op", SubmittedValue::string("get").unwrap()),
                    (
                        "__saga_id",
                        SubmittedValue::string(saga_id.to_string()).unwrap(),
                    ),
                ]),
            )
            .unwrap(),
        )
        .await
        .expect_err("`__saga_id` is not a saga identity hint");
    assert_invalid_saga_input(&error, ValidationCode::MissingRequiredValue);
}

// ADR-0409 decision 2: `await_millis` is ordinary saga input, never a wait.
// A start that carries it for a saga that does not declare it is refused as
// undeclared input rather than read as a wait, and an `await` reads only
// `__await_millis`, so an over-cap `await_millis` is not range-checked as one.
// req: DRV-001, GEN-005
#[tokio::test]
async fn await_millis_is_saga_input_and_never_a_wait() {
    let server = SagaTestServer::new("saga-await-millis-input");
    let principal = server.issue_principal("await-millis-orchestrator", 3600, 1);
    let saga_id = SagaId::from_unix_milliseconds_and_random(520, [0x8b; 10]).expect("saga id");
    let start_fields = |wait_field: &'static str| {
        vec![
            ("__saga_op", SubmittedValue::string("start").unwrap()),
            (
                "idempotency_key",
                SubmittedValue::string("await-millis-input").unwrap(),
            ),
            (
                "saga_id",
                SubmittedValue::string(saga_id.to_string()).unwrap(),
            ),
            ("order_id", SubmittedValue::U64(951)),
            ("sku", SubmittedValue::U64(751)),
            ("user_id", SubmittedValue::U64(851)),
            ("quantity", SubmittedValue::U64(1)),
            ("amount", SubmittedValue::U64(10)),
            ("reject_order", SubmittedValue::Bool(false)),
            (wait_field, SubmittedValue::U64(30_001)),
        ]
    };
    // As a wait hint 30 001 ms would be out of range; as saga input it is an
    // undeclared field of `CheckoutOrder`.
    let error = server
        .service
        .execute_command(
            server.request_context(&principal, 1),
            ExecuteCommandRequest::new(
                SourceName::new("CheckoutOrder").unwrap(),
                None,
                submitted_record(start_fields("await_millis")),
            )
            .unwrap(),
        )
        .await
        .expect_err("undeclared `await_millis` input is refused");
    assert!(
        !validation_codes(&error).contains(&ValidationCode::OutOfRange),
        "`await_millis` was read as a wait: {error:?}"
    );
    // The same over-cap value under the one wait spelling is a wait, and is
    // refused as out of range.
    let error = server
        .service
        .execute_command(
            server.request_context(&principal, 2),
            ExecuteCommandRequest::new(
                SourceName::new("CheckoutOrder").unwrap(),
                None,
                submitted_record(start_fields("__await_millis")),
            )
            .unwrap(),
        )
        .await
        .expect_err("an over-cap `__await_millis` is refused");
    assert_invalid_saga_input(&error, ValidationCode::OutOfRange);
    // An await that carries an over-cap `await_millis` beside a zero
    // `__await_millis` is not range-checked on `await_millis`.
    let awaited = server
        .service
        .execute_command(
            server.request_context(&principal, 3),
            ExecuteCommandRequest::new(
                SourceName::new("CheckoutOrder").unwrap(),
                None,
                submitted_record(vec![
                    ("__saga_op", SubmittedValue::string("await").unwrap()),
                    (
                        "saga_id",
                        SubmittedValue::string(saga_id.to_string()).unwrap(),
                    ),
                    ("__await_millis", SubmittedValue::U64(0)),
                    ("await_millis", SubmittedValue::U64(30_001)),
                ]),
            )
            .unwrap(),
        )
        .await
        .expect("`await_millis` is not read as the wait");
    let riffdb_service::ExecuteCommandResult::ReadOnlyExecuted(awaited) = awaited else {
        panic!("expected ReadOnlyExecuted");
    };
    assert_eq!(awaited.outcome().outcome_name().as_str(), "SagaStatus");
}

/// One field of a `SagaStatus` result record, by its declared position.
fn saga_status_field(result: &riffdb_service::ExecuteCommandResult, field: u32) -> CanonicalValue {
    let riffdb_service::ExecuteCommandResult::ReadOnlyExecuted(read_only) = result else {
        panic!("expected ReadOnlyExecuted for a saga result");
    };
    assert_eq!(read_only.outcome().outcome_name().as_str(), "SagaStatus");
    let field = FieldId::new(field).expect("field id");
    read_only
        .outcome()
        .value()
        .fields()
        .iter()
        .find(|(id, _)| *id == field)
        .map(|(_, value)| value.clone())
        .expect("SagaStatus field")
}

// ADR-0409 Amendment 1 decision 2: get, await, cancel and resume address an
// existing instance by `saga_id`. A compiled saga name sent as the command
// must be that instance's saga name; another saga's name is invalid input,
// and a refused cancel or resume changes nothing.
// req: DRV-001, GEN-005
#[tokio::test]
async fn a_by_identity_saga_operation_under_another_saga_name_is_refused_as_invalid_input() {
    let server = SagaTestServer::new("saga-by-identity-name-mismatch");
    let principal = server.issue_principal("name-mismatch-orchestrator", 3600, 1);
    let saga_id = SagaId::from_unix_milliseconds_and_random(530, [0x8c; 10]).expect("saga id");
    server
        .service
        .execute_command(
            server.request_context(&principal, 1),
            ExecuteCommandRequest::new(
                SourceName::new("CheckoutOrder").unwrap(),
                None,
                submitted_record(vec![
                    ("__saga_op", SubmittedValue::string("start").unwrap()),
                    (
                        "idempotency_key",
                        SubmittedValue::string("by-identity-name-mismatch").unwrap(),
                    ),
                    (
                        "saga_id",
                        SubmittedValue::string(saga_id.to_string()).unwrap(),
                    ),
                    ("order_id", SubmittedValue::U64(961)),
                    ("sku", SubmittedValue::U64(761)),
                    ("user_id", SubmittedValue::U64(861)),
                    ("quantity", SubmittedValue::U64(1)),
                    ("amount", SubmittedValue::U64(10)),
                    ("reject_order", SubmittedValue::Bool(false)),
                ]),
            )
            .unwrap(),
        )
        .await
        .expect("start CheckoutOrder");
    server.spawner.wait_for_idle().await;
    let read = |seed: u64| {
        server.service.execute_command(
            server.request_context(&principal, seed),
            ExecuteCommandRequest::new(
                SourceName::new("CheckoutOrder").unwrap(),
                None,
                submitted_record(vec![
                    ("__saga_op", SubmittedValue::string("get").unwrap()),
                    (
                        "saga_id",
                        SubmittedValue::string(saga_id.to_string()).unwrap(),
                    ),
                ]),
            )
            .unwrap(),
        )
    };
    let before = read(2).await.expect("get under the instance's saga name");
    for (ordinal, operation) in ["get", "await", "cancel", "resume"].into_iter().enumerate() {
        let mut fields = vec![
            ("__saga_op", SubmittedValue::string(operation).unwrap()),
            (
                "saga_id",
                SubmittedValue::string(saga_id.to_string()).unwrap(),
            ),
        ];
        if operation == "await" {
            fields.push(("__await_millis", SubmittedValue::U64(0)));
        }
        let error = server
            .service
            .execute_command(
                server.request_context(&principal, 10 + ordinal as u64),
                ExecuteCommandRequest::new(
                    SourceName::new("UncompensatedAuditCheckout").unwrap(),
                    None,
                    submitted_record(fields),
                )
                .unwrap(),
            )
            .await
            .expect_err("another saga's name is refused for this instance");
        assert_invalid_saga_input(&error, ValidationCode::InvalidValue);
    }
    // The refused cancel recorded no cancel request on the instance.
    let after = read(20).await.expect("get after the refused operations");
    assert_eq!(saga_status_field(&before, 9), CanonicalValue::Bool(false));
    assert_eq!(
        saga_status_field(&after, 9),
        CanonicalValue::Bool(false),
        "a refused cancel recorded a cancel request"
    );
}

// ADR-0409 Amendment 1 decision 3: get, await, cancel and resume answer with
// the instance's identity. Here the stored saga plan hash differs from the
// active CheckoutOrder plan's, as it does for an instance started under an
// older plan, and every by-identity answer carries the stored hash, in the
// response and in the view, never the active plan's.
// req: DRV-001, GEN-005
#[tokio::test]
async fn by_identity_saga_answers_carry_the_instance_plan_hash_not_the_active_plans() {
    let server = SagaTestServer::new("saga-by-identity-plan-hash");
    let principal = server.issue_principal("plan-hash-orchestrator", 3600, 1);
    seed_inventory_and_wallet(&server, &principal).await;
    let saga_id = SagaId::from_unix_milliseconds_and_random(531, [0x8d; 10]).expect("saga id");
    server
        .service
        .execute_command(
            server.request_context(&principal, 3),
            ExecuteCommandRequest::new(
                SourceName::new("CheckoutOrder").unwrap(),
                None,
                submitted_record(vec![
                    ("__saga_op", SubmittedValue::string("start").unwrap()),
                    (
                        "idempotency_key",
                        SubmittedValue::string("by-identity-plan-hash").unwrap(),
                    ),
                    (
                        "saga_id",
                        SubmittedValue::string(saga_id.to_string()).unwrap(),
                    ),
                    ("__await_millis", SubmittedValue::U64(5_000)),
                    ("order_id", SubmittedValue::U64(962)),
                    ("sku", SubmittedValue::U64(101)),
                    ("user_id", SubmittedValue::U64(202)),
                    ("quantity", SubmittedValue::U64(1)),
                    ("amount", SubmittedValue::U64(10)),
                    ("reject_order", SubmittedValue::Bool(false)),
                ]),
            )
            .unwrap(),
        )
        .await
        .expect("start CheckoutOrder");
    server.spawner.wait_for_idle().await;
    let started = stored_saga(&server, saga_id);
    assert!(
        started.lifecycle_status().is_terminal(),
        "the saga must have settled: {:?}",
        started.lifecycle_status()
    );
    let active_plan_hash = started.saga_plan_hash();
    let instance_plan_hash = riffdb_types::PlanHash::from_bytes([0x5a; 32]);
    assert_ne!(instance_plan_hash, active_plan_hash);
    // A plan hash is immutable on a stored saga, so the instance under the
    // older plan is admitted as its own saga, settled like the one above.
    let saga_id = SagaId::from_unix_milliseconds_and_random(531, [0x8e; 10]).expect("saga id");
    let mut parts = started.to_parts();
    parts.saga_id = saga_id;
    parts.caller_idempotency_key =
        riffdb_types::IdempotencyKey::new("by-identity-older-plan").expect("idempotency key");
    parts.saga_plan_hash = instance_plan_hash;
    parts.revision = riffdb_types::SagaRevision::first();
    parts.fencing_token = riffdb_types::SagaFencingToken::first();
    let older_plan = parts.build().expect("instance under an older plan");
    let admitted = server
        .real
        .storage
        .admit_or_get_saga(&older_plan, riffdb_types::FieldId::new(1).unwrap())
        .expect("admit the instance under an older plan");
    assert!(
        matches!(
            admitted,
            riffdb_types::SagaAdmissionStorageOutcomeV1::Admitted(_)
        ),
        "{admitted:?}"
    );
    for (ordinal, operation) in ["get", "await", "cancel", "resume"].into_iter().enumerate() {
        let mut fields = vec![
            ("__saga_op", SubmittedValue::string(operation).unwrap()),
            (
                "saga_id",
                SubmittedValue::string(saga_id.to_string()).unwrap(),
            ),
        ];
        if operation == "await" {
            fields.push(("__await_millis", SubmittedValue::U64(0)));
        }
        let result = server
            .service
            .execute_command(
                server.request_context(&principal, 10 + ordinal as u64),
                ExecuteCommandRequest::new(
                    SourceName::new("CheckoutOrder").unwrap(),
                    None,
                    submitted_record(fields),
                )
                .unwrap(),
            )
            .await
            .unwrap_or_else(|error| panic!("{operation} by identity: {error:?}"));
        let riffdb_service::ExecuteCommandResult::ReadOnlyExecuted(read_only) = &result else {
            panic!("{operation}: expected ReadOnlyExecuted for a saga result");
        };
        assert_eq!(
            (read_only.contract_version(), read_only.plan_hash()),
            (started.contract_version(), instance_plan_hash),
            "{operation} must answer with the instance's identity"
        );
        let CanonicalValue::String(view_plan_hash) = saga_status_field(&result, 17) else {
            panic!("{operation}: the view's plan_hash must be a string");
        };
        assert_eq!(
            view_plan_hash.as_str(),
            "5a".repeat(32),
            "{operation} view must carry the instance's plan hash"
        );
        assert_eq!(
            saga_status_field(&result, 16),
            CanonicalValue::U64(started.contract_version().get()),
            "{operation} view must carry the instance's contract version"
        );
    }
}

#[tokio::test]
async fn saga_worker_recovers_unexpired_lease_without_external_notification() {
    for default_group in [true, false] {
        run_saga_worker_recovers_unexpired_lease_without_external_notification(default_group).await;
    }
}

async fn run_saga_worker_recovers_unexpired_lease_without_external_notification(
    default_group: bool,
) {
    let server = server_for_mode("saga-unexpired-lease-recovery", default_group);
    let principal = server.issue_principal("orchestrator-unexpired-lease", 3600, 7);

    server
        .exec_command(
            &principal,
            1,
            "SeedInventory",
            vec![
                (
                    "idempotency_key",
                    SubmittedValue::string("seed-inv-unexp-101").unwrap(),
                ),
                ("sku", SubmittedValue::U64(101)),
                ("available", SubmittedValue::U64(10)),
            ],
        )
        .await;
    server
        .exec_command(
            &principal,
            2,
            "SeedWallet",
            vec![
                (
                    "idempotency_key",
                    SubmittedValue::string("seed-wal-unexp-202").unwrap(),
                ),
                ("user_id", SubmittedValue::U64(202)),
                ("balance", SubmittedValue::U64(500)),
            ],
        )
        .await;

    let saga_id = SagaId::from_unix_milliseconds_and_random(600, [0x91; 10]).expect("saga id");
    let input = submitted_record(vec![
        (
            "idempotency_key",
            SubmittedValue::string("checkout-unexp-1").unwrap(),
        ),
        ("order_id", SubmittedValue::U64(606)),
        ("sku", SubmittedValue::U64(101)),
        ("user_id", SubmittedValue::U64(202)),
        ("quantity", SubmittedValue::U64(2)),
        ("amount", SubmittedValue::U64(100)),
        ("reject_order", SubmittedValue::Bool(false)),
    ]);

    server
        .service
        .start_saga(
            server.request_context(&principal, 3),
            StartSagaRequest::new(
                saga_id,
                server.lineage.clone(),
                SourceName::new("CheckoutOrder").unwrap(),
                input,
            ),
        )
        .await
        .expect("admit saga");

    // Claim as Worker A with lease expiring at ISSUED_SECONDS + 40 while clock is ISSUED_SECONDS + 10.
    let now = Timestamp::new(ISSUED_SECONDS + 10, 0).unwrap();
    let lease_expires_at = Timestamp::new(ISSUED_SECONDS + 40, 0).unwrap();
    server
        .clock_seconds
        .store(ISSUED_SECONDS + 10, Ordering::Release);
    let claimed = server
        .real
        .storage
        .claim_due_sagas([0xAA; 16], now, lease_expires_at, 8, 0)
        .expect("claim_due_sagas");
    assert_eq!(claimed.len(), 1);

    // Start Worker B while Worker A's lease is STILL unexpired (`claim_due_sagas` returns empty).
    let mut worker_b = server.start_background_worker([0xBB; 16]);
    tokio::time::timeout(
        Duration::from_secs(5),
        server.saga_notify.wait_for_pass_at_least(1),
    )
    .await
    .expect("worker B completed its initial poll pass");

    // Advance the clock past lease expiration WITHOUT calling `saga_notify.notify_work()`.
    server
        .clock_seconds
        .store(ISSUED_SECONDS + 60, Ordering::Release);

    let awaited = server
        .service
        .await_saga(
            server.request_context(&principal, 4),
            AwaitSagaRequest::new(saga_id, Duration::from_secs(5)).unwrap(),
        )
        .await
        .expect("await_saga succeeds after lease expires without external notify");
    let GetSagaResult::Found(view) = awaited else {
        panic!("expected Found saga");
    };
    assert_eq!(view.lifecycle_status(), SagaLifecycleStatusV1::Completed);
    worker_b.shutdown();
    server.spawner.wait_for_idle().await;
}

#[tokio::test]
async fn partition_scoped_principal_cannot_access_other_principals_saga_and_unauthorized_caller_has_no_oracle()
 {
    let server = SagaTestServer::new("f76-saga-isolation");
    let unscoped = server.issue_principal("unscoped-operator", 300, 1);
    let schema = server.bundle.bundle().schema();
    let order_agg = schema.aggregates()[0].id();
    let mut part_a_builder = riffdb_types::PartitionKeyBuilder::new(order_agg);
    part_a_builder.push_u64(1).expect("part a");
    let part_a = part_a_builder.finish().expect("part a");
    let mut part_b_builder = riffdb_types::PartitionKeyBuilder::new(order_agg);
    part_b_builder.push_u64(2).expect("part b");
    let part_b = part_b_builder.finish().expect("part b");
    let scoped_a = server.issue_principal_with_scope(
        "scoped-a",
        300,
        2,
        PartitionScopeV1::Explicit(vec![riffdb_types::ScopedPartitionV1::new(
            server.lineage.clone(),
            part_a,
        )]),
        true,
    );
    let scoped_b = server.issue_principal_with_scope(
        "scoped-b",
        300,
        3,
        PartitionScopeV1::Explicit(vec![riffdb_types::ScopedPartitionV1::new(
            server.lineage.clone(),
            part_b,
        )]),
        true,
    );
    let unprivileged = server.issue_principal_with_scope(
        "unprivileged-no-commands",
        300,
        4,
        PartitionScopeV1::All,
        false,
    );

    let saga_id = SagaId::from_unix_milliseconds_and_random(700, [0x92; 10]).expect("saga id");
    let input = submitted_record(vec![
        (
            "idempotency_key",
            SubmittedValue::string("checkout-f76-iso").unwrap(),
        ),
        ("order_id", SubmittedValue::U64(707)),
        ("sku", SubmittedValue::U64(101)),
        ("user_id", SubmittedValue::U64(202)),
        ("quantity", SubmittedValue::U64(1)),
        ("amount", SubmittedValue::U64(10)),
        ("reject_order", SubmittedValue::Bool(false)),
    ]);
    server
        .service
        .start_saga(
            server.request_context(&scoped_a, 1),
            StartSagaRequest::new(
                saga_id,
                server.lineage.clone(),
                SourceName::new("CheckoutOrder").unwrap(),
                input,
            ),
        )
        .await
        .expect("scoped_a starts saga");

    // ADR-0430: a foreign scoped principal sees absence in each operation.
    for result in [
        server
            .service
            .get_saga(
                server.request_context(&scoped_b, 2),
                GetSagaRequest::new(saga_id),
            )
            .await
            .expect("scoped peer get result"),
        server
            .service
            .await_saga(
                server.request_context(&scoped_b, 3),
                AwaitSagaRequest::new(saga_id, Duration::from_secs(1)).unwrap(),
            )
            .await
            .expect("scoped peer await result"),
        server
            .service
            .cancel_saga(
                server.request_context(&scoped_b, 4),
                CancelSagaRequest::new(saga_id),
            )
            .await
            .expect("scoped peer cancel result"),
        server
            .service
            .resume_saga(
                server.request_context(&scoped_b, 5),
                ResumeSagaRequest::new(saga_id),
            )
            .await
            .expect("scoped peer resume result"),
    ] {
        assert!(matches!(result, GetSagaResult::NotFound));
    }

    // F-76: Principal without any saga role gets AuthorizationDenied even for a
    // nonexistent saga ID (no existence oracle).
    let missing_id = SagaId::from_unix_milliseconds_and_random(701, [0x93; 10]).expect("saga id");
    let unpriv_err = server
        .service
        .get_saga(
            server.request_context(&unprivileged, 6),
            GetSagaRequest::new(missing_id),
        )
        .await
        .expect_err("unprivileged caller denied before lookup");
    assert_eq!(
        unpriv_err
            .public_error()
            .map(riffdb_errors::PublicError::kind),
        Some(riffdb_errors::PublicErrorKind::AuthorizationDenied),
    );

    // Owner and unscoped operator can still inspect the saga.
    assert!(matches!(
        server
            .service
            .get_saga(
                server.request_context(&scoped_a, 7),
                GetSagaRequest::new(saga_id),
            )
            .await
            .expect("owner get_saga"),
        GetSagaResult::Found(_)
    ));
    assert!(matches!(
        server
            .service
            .get_saga(
                server.request_context(&unscoped, 8),
                GetSagaRequest::new(saga_id),
            )
            .await
            .expect("unscoped operator get_saga"),
        GetSagaResult::Found(_)
    ));
}

#[tokio::test]
async fn unscoped_non_owner_cannot_hijack_partition_scoped_owners_blocked_authority_saga() {
    let server = SagaTestServer::new("f76-blocked-scoped-owner");
    let unscoped = server.issue_principal("unscoped-operator", 3600, 1);
    let schema = server.bundle.bundle().schema();
    let order_agg = schema.aggregates()[0].id();
    let mut part_a_builder = riffdb_types::PartitionKeyBuilder::new(order_agg);
    part_a_builder.push_u64(1).expect("part a");
    let part_a = part_a_builder.finish().expect("part a");
    let scoped_a_short = server.issue_principal_with_scope(
        "scoped-owner",
        60,
        2,
        PartitionScopeV1::Explicit(vec![riffdb_types::ScopedPartitionV1::new(
            server.lineage.clone(),
            part_a.clone(),
        )]),
        true,
    );

    let saga_id = SagaId::from_unix_milliseconds_and_random(702, [0x94; 10]).expect("saga id");
    server
        .service
        .start_saga(
            server.request_context(&scoped_a_short, 1),
            StartSagaRequest::new(
                saga_id,
                server.lineage.clone(),
                SourceName::new("CheckoutOrder").unwrap(),
                submitted_record(vec![
                    (
                        "idempotency_key",
                        SubmittedValue::string("checkout-f76-blocked-scoped").unwrap(),
                    ),
                    ("order_id", SubmittedValue::U64(708)),
                    ("sku", SubmittedValue::U64(101)),
                    ("user_id", SubmittedValue::U64(202)),
                    ("quantity", SubmittedValue::U64(1)),
                    ("amount", SubmittedValue::U64(10)),
                    ("reject_order", SubmittedValue::Bool(false)),
                ]),
            ),
        )
        .await
        .expect("scoped owner starts saga");

    // Advance wall clock past the partition-scoped owner's 60s expiry so the saga
    // enters `BlockedAuthority`.
    server
        .clock_seconds
        .store(ISSUED_SECONDS + 120, Ordering::Release);
    let awaited = server
        .service
        .await_saga(
            server.request_context(&unscoped, 2),
            AwaitSagaRequest::new(saga_id, Duration::from_secs(5)).unwrap(),
        )
        .await
        .expect("await_saga returns BlockedAuthority");
    let GetSagaResult::Found(blocked_view) = awaited else {
        panic!("expected Found");
    };
    assert_eq!(
        blocked_view.lifecycle_status(),
        SagaLifecycleStatusV1::BlockedAuthority
    );

    // F-76: An unscoped non-owner MUST NOT be able to replace a partition-scoped
    // owner's `retained_authority` via `resume_saga`, even when `BlockedAuthority`.
    let hijack_err = server
        .service
        .resume_saga(
            server.request_context(&unscoped, 3),
            ResumeSagaRequest::new(saga_id),
        )
        .await
        .expect_err("unscoped non-owner must be denied resuming partition-scoped owner's saga");
    assert_eq!(
        hijack_err
            .public_error()
            .map(riffdb_errors::PublicError::kind),
        Some(riffdb_errors::PublicErrorKind::AuthorizationDenied),
        "expected AuthorizationDenied, got {hijack_err:?}"
    );

    // F-76 (Pass-5 Decision 1): even a capability with the SAME `principal_id`
    // ("scoped-owner") but WIDER scope (`PartitionScopeV1::All`) MUST NOT widen
    // the saga's `retained_authority`.
    let same_principal_wider =
        server.issue_principal_with_scope("scoped-owner", 3600, 4, PartitionScopeV1::All, true);
    let same_principal_widen_err = server
        .service
        .resume_saga(
            server.request_context(&same_principal_wider, 30),
            ResumeSagaRequest::new(saga_id),
        )
        .await
        .expect_err(
            "same-principal wider capability must be denied resuming partition-scoped saga",
        );
    assert_eq!(
        same_principal_widen_err
            .public_error()
            .map(riffdb_errors::PublicError::kind),
        Some(riffdb_errors::PublicErrorKind::AuthorizationDenied),
        "expected AuthorizationDenied for same-principal widening, got {same_principal_widen_err:?}"
    );

    // A successor in the starter's lineage can resume the saga.
    let scoped_a_renewed = server.issue_principal_with_rotation(
        "scoped-owner",
        3600,
        3,
        PartitionScopeV1::Explicit(vec![riffdb_types::ScopedPartitionV1::new(
            server.lineage.clone(),
            part_a,
        )]),
        true,
        Some(scoped_a_short.capability_id()),
    );
    let resumed = server
        .service
        .resume_saga(
            server.request_context(&scoped_a_renewed, 4),
            ResumeSagaRequest::new(saga_id),
        )
        .await
        .expect("same partition-scoped owner with renewed capability can resume");
    let GetSagaResult::Found(resumed_view) = resumed else {
        panic!("expected Found");
    };
    assert_eq!(
        resumed_view.lifecycle_status(),
        SagaLifecycleStatusV1::RunningForward
    );
}

fn order_partition_scope(server: &SagaTestServer, partition: u64) -> PartitionScopeV1 {
    let order_agg = server.bundle.bundle().schema().aggregates()[0].id();
    let mut builder = riffdb_types::PartitionKeyBuilder::new(order_agg);
    builder.push_u64(partition).expect("partition value");
    PartitionScopeV1::Explicit(vec![riffdb_types::ScopedPartitionV1::new(
        server.lineage.clone(),
        builder.finish().expect("partition key"),
    )])
}

async fn seed_inventory_and_wallet(server: &SagaTestServer, principal: &AuthenticatedPrincipal) {
    server
        .exec_command(
            principal,
            1,
            "SeedInventory",
            vec![
                (
                    "idempotency_key",
                    SubmittedValue::string("seed-inv-101").unwrap(),
                ),
                ("sku", SubmittedValue::U64(101)),
                ("available", SubmittedValue::U64(10)),
            ],
        )
        .await;
    server
        .exec_command(
            principal,
            2,
            "SeedWallet",
            vec![
                (
                    "idempotency_key",
                    SubmittedValue::string("seed-wal-202").unwrap(),
                ),
                ("user_id", SubmittedValue::U64(202)),
                ("balance", SubmittedValue::U64(500)),
            ],
        )
        .await;
}

fn checkout_input(idempotency_key: &str, order_id: u64, quantity: u64) -> SubmittedRecord {
    submitted_record(vec![
        (
            "idempotency_key",
            SubmittedValue::string(idempotency_key).unwrap(),
        ),
        ("order_id", SubmittedValue::U64(order_id)),
        ("sku", SubmittedValue::U64(101)),
        ("user_id", SubmittedValue::U64(202)),
        ("quantity", SubmittedValue::U64(quantity)),
        ("amount", SubmittedValue::U64(100)),
        ("reject_order", SubmittedValue::Bool(false)),
    ])
}

async fn admit_checkout_without_await(
    server: &SagaTestServer,
    principal: &AuthenticatedPrincipal,
    saga_id: SagaId,
    idempotency_key: &str,
    order_id: u64,
    quantity: u64,
) {
    let started = server
        .service
        .start_saga(
            server.request_context(principal, 1_000 + order_id),
            StartSagaRequest::new(
                saga_id,
                server.lineage.clone(),
                SourceName::new("CheckoutOrder").unwrap(),
                checkout_input(idempotency_key, order_id, quantity),
            ),
        )
        .await
        .expect("admit saga");
    assert_eq!(
        started.instance().lifecycle_status(),
        SagaLifecycleStatusV1::RunningForward
    );
}

fn stored_saga(server: &SagaTestServer, saga_id: SagaId) -> StoredSagaInstanceV2 {
    server
        .real
        .storage
        .read_saga(saga_id)
        .expect("read saga")
        .expect("saga exists")
}

fn found_view(result: GetSagaResult) -> riffdb_service::SagaInstanceView {
    let GetSagaResult::Found(view) = result else {
        panic!("expected Found saga");
    };
    *view
}

fn public_kind(failure: &riffdb_service::ServiceFailure) -> Option<riffdb_errors::PublicErrorKind> {
    failure.public_error().map(riffdb_errors::PublicError::kind)
}

/// Claims the admitted saga as an external worker, persists the step-0
/// (`ReserveInventory`) `PendingStepInvocationV1`, and returns the prepared
/// `RunningForward` instance exactly as `PrepareSagaStep` would have left it.
fn prepare_reserve_step_as_worker(
    server: &SagaTestServer,
    saga_id: SagaId,
    quantity: u64,
) -> StoredSagaInstanceV2 {
    let now = Timestamp::new(ISSUED_SECONDS + 10, 0).unwrap();
    let lease_expires_at = Timestamp::new(ISSUED_SECONDS + 40, 0).unwrap();
    let claimed = server
        .real
        .storage
        .claim_due_sagas([0xAA; 16], now, lease_expires_at, 8, 0)
        .expect("claim_due_sagas")
        .into_iter()
        .find(|claimed| claimed.saga_id() == saga_id)
        .expect("saga is due");
    let reserve_cmd = server
        .bundle
        .bundle()
        .commands()
        .iter()
        .find(|cmd| cmd.name() == "ReserveInventory")
        .expect("ReserveInventory plan");
    let field = |name: &str| {
        reserve_cmd
            .input()
            .record()
            .fields()
            .iter()
            .find(|f| f.name() == name)
            .expect("input field")
            .id()
    };
    let step_idem_key =
        derive_saga_step_idempotency_key(saga_id, 0, SagaStepDirectionV1::Forward).unwrap();
    let step_record = CanonicalRecord::new(vec![
        (
            field("idempotency_key"),
            CanonicalValue::string(step_idem_key.expose_secret()).unwrap(),
        ),
        (field("sku"), CanonicalValue::U64(101)),
        (field("quantity"), CanonicalValue::U64(quantity)),
    ])
    .unwrap();
    let pending = riffdb_types::PendingStepInvocationV1::new(
        0,
        SagaStepDirectionV1::Forward,
        reserve_cmd.command_id(),
        server.lineage.clone(),
        claimed.contract_version(),
        claimed.contract_bundle_hash(),
        reserve_cmd.plan_hash(),
        riffdb_types::encode_canonical_command_input(&step_record).unwrap(),
        claimed.tenant_scope().clone(),
        claimed.delegated_actor_id().clone(),
        step_idem_key,
    )
    .unwrap();
    let prepared = restated_saga(
        &claimed,
        SagaLifecycleStatusV1::RunningForward,
        claimed.lease().copied(),
        Some(pending),
        None,
        now,
    );
    assert!(matches!(
        server
            .real
            .storage
            .compare_and_swap_saga(
                SagaCompareExpectedV1::fenced(claimed.revision(), claimed.fencing_token()),
                &prepared,
            )
            .unwrap(),
        riffdb_types::SagaCasOutcomeV1::Applied(_)
    ));
    prepared
}

fn restated_saga(
    current: &StoredSagaInstanceV2,
    status: SagaLifecycleStatusV1,
    lease: Option<riffdb_types::SagaLeaseStateV1>,
    pending: Option<riffdb_types::PendingStepInvocationV1>,
    diagnostic: Option<String>,
    now: Timestamp,
) -> StoredSagaInstanceV2 {
    StoredSagaInstanceV2::new(
        current.saga_id(),
        current.database_id(),
        current.environment().clone(),
        current.tenant_scope().clone(),
        current.contract_lineage().clone(),
        current.contract_version(),
        current.contract_bundle_hash(),
        current.saga_plan_hash(),
        current.saga_name().to_owned(),
        current.execution_role().to_owned(),
        current.delegated_actor_id().clone(),
        current.partition_hash(),
        current.caller_idempotency_key().clone(),
        current.retained_authority().clone(),
        current.revision().checked_next().unwrap(),
        current.fencing_token(),
        status,
        current.current_step_index(),
        current.cancel_requested(),
        0,
        now,
        lease,
        current.saga_input_bytes().to_vec(),
        pending,
        current.step_ledger().to_vec(),
        None,
        diagnostic,
        current.created_at(),
        now,
    )
    .unwrap()
}

/// Durably records the prepared forward invocation as `BlockedAuthority`, the
/// state a recovering worker leaves when step authorization is denied.
fn mark_prepared_step_blocked_authority(
    server: &SagaTestServer,
    prepared: &StoredSagaInstanceV2,
) -> StoredSagaInstanceV2 {
    let blocked = restated_saga(
        prepared,
        SagaLifecycleStatusV1::BlockedAuthority,
        None,
        prepared.pending_invocation().cloned(),
        Some("saga step command denied by current capability or policy".to_owned()),
        Timestamp::new(ISSUED_SECONDS + 10, 0).unwrap(),
    );
    assert!(matches!(
        server
            .real
            .storage
            .compare_and_swap_saga(
                SagaCompareExpectedV1::fenced(prepared.revision(), prepared.fencing_token()),
                &blocked,
            )
            .unwrap(),
        riffdb_types::SagaCasOutcomeV1::Applied(_)
    ));
    blocked
}

// req: WF-005, WF-013
#[tokio::test]
async fn different_capability_cannot_take_over_a_running_saga_and_owner_can_still_resume() {
    let server = SagaTestServer::new("f76-running-takeover");
    let owner = server.issue_principal("takeover-owner", 3600, 1);
    seed_inventory_and_wallet(&server, &owner).await;

    // A narrower capability minted for the SAME principal id is not ownership.
    let narrower_same_principal = server.issue_principal_with_scope(
        "takeover-owner",
        3600,
        2,
        order_partition_scope(&server, 1),
        true,
    );
    let saga_id = SagaId::from_unix_milliseconds_and_random(710, [0x95; 10]).expect("saga id");
    admit_checkout_without_await(&server, &owner, saga_id, "checkout-f76-running", 710, 2).await;
    let before_resume = stored_saga(&server, saga_id);

    let sibling_result = server
        .service
        .resume_saga(
            server.request_context(&narrower_same_principal, 4),
            ResumeSagaRequest::new(saga_id),
        )
        .await
        .expect("scoped sibling resume result");
    assert!(matches!(sibling_result, GetSagaResult::NotFound));
    assert_eq!(
        stored_saga(&server, saga_id)
            .retained_authority()
            .capability_id(),
        owner.capability_id(),
        "a running saga's retained authority must not be replaced by a different capability"
    );
    // Resume of a saga that is not parked is a no-op on saga state: it must not
    // fence out, unlease, or reset the retry budget of a live executor.
    assert_eq!(
        stored_saga(&server, saga_id),
        before_resume,
        "a different capability's resume of a running saga must change nothing"
    );
    // The original owner is not locked out by the narrower capability's resume.
    server
        .service
        .resume_saga(
            server.request_context(&owner, 5),
            ResumeSagaRequest::new(saga_id),
        )
        .await
        .expect("original owner can still resume its running saga");
    assert_eq!(
        stored_saga(&server, saga_id),
        before_resume,
        "the owner's resume of its healthy running saga must not supersede the executor either"
    );
    let completed = found_view(
        server
            .service
            .await_saga(
                server.request_context(&owner, 6),
                AwaitSagaRequest::new(saga_id, Duration::from_secs(5)).unwrap(),
            )
            .await
            .expect("await_saga succeeds"),
    );
    assert_eq!(
        completed.lifecycle_status(),
        SagaLifecycleStatusV1::Completed,
        "the saga must keep executing under the owner's unscoped authority"
    );
    assert_eq!(
        server.read_entity_u64_field("Inventory", 101, "available"),
        Some(8)
    );

    // A WIDER capability is denied on a running saga too, not only when blocked.
    let scoped_owner = server.issue_principal_with_scope(
        "scoped-running-owner",
        3600,
        3,
        order_partition_scope(&server, 1),
        true,
    );
    let wider_same_principal = server.issue_principal_with_scope(
        "scoped-running-owner",
        3600,
        4,
        PartitionScopeV1::All,
        true,
    );
    let scoped_saga_id =
        SagaId::from_unix_milliseconds_and_random(711, [0x96; 10]).expect("saga id");
    admit_checkout_without_await(
        &server,
        &scoped_owner,
        scoped_saga_id,
        "checkout-f76-running-scoped",
        711,
        1,
    )
    .await;
    let widen_err = server
        .service
        .resume_saga(
            server.request_context(&wider_same_principal, 7),
            ResumeSagaRequest::new(scoped_saga_id),
        )
        .await
        .expect_err("wider capability must be denied resuming a running saga");
    assert_eq!(
        public_kind(&widen_err),
        Some(riffdb_errors::PublicErrorKind::AuthorizationDenied),
        "expected AuthorizationDenied, got {widen_err:?}"
    );
    let scoped_after = stored_saga(&server, scoped_saga_id);
    assert_eq!(
        scoped_after.retained_authority().capability_id(),
        scoped_owner.capability_id()
    );
    assert_eq!(
        scoped_after.lifecycle_status(),
        SagaLifecycleStatusV1::RunningForward
    );
}

// req: WF-005, WF-013
#[tokio::test]
async fn no_wider_capability_replaces_retained_authority_only_when_blocked_authority() {
    let server = SagaTestServer::new("f76-blocked-narrower");
    let seeder = server.issue_principal("blocked-seeder", 3600, 1);
    seed_inventory_and_wallet(&server, &seeder).await;
    let short_lived_owner = server.issue_principal_with_scope(
        "blocked-owner",
        60,
        2,
        order_partition_scope(&server, 1),
        true,
    );
    let saga_id = SagaId::from_unix_milliseconds_and_random(712, [0x97; 10]).expect("saga id");
    admit_checkout_without_await(
        &server,
        &short_lived_owner,
        saga_id,
        "checkout-f76-blocked-narrower",
        1,
        2,
    )
    .await;

    // The owner's capability expires, so the first step blocks on authority.
    server
        .clock_seconds
        .store(ISSUED_SECONDS + 120, Ordering::Release);
    let blocked = found_view(
        server
            .service
            .await_saga(
                server.request_context(&seeder, 4),
                AwaitSagaRequest::new(saga_id, Duration::from_secs(5)).unwrap(),
            )
            .await
            .expect("await_saga returns BlockedAuthority"),
    );
    assert_eq!(
        blocked.lifecycle_status(),
        SagaLifecycleStatusV1::BlockedAuthority
    );

    let successor = server.issue_principal_with_rotation(
        "blocked-owner",
        3600,
        5,
        order_partition_scope(&server, 1),
        true,
        Some(short_lived_owner.capability_id()),
    );
    let resumed = found_view(
        server
            .service
            .resume_saga(
                server.request_context(&successor, 6),
                ResumeSagaRequest::new(saga_id),
            )
            .await
            .expect("no-wider capability may resume a BlockedAuthority saga"),
    );
    assert_eq!(
        resumed.lifecycle_status(),
        SagaLifecycleStatusV1::RunningForward
    );
    let replaced = stored_saga(&server, saga_id);
    assert_eq!(
        replaced.retained_authority().capability_id(),
        successor.capability_id(),
        "a blocked saga's retained authority is replaced by the no-wider capability"
    );

    // Separate unscoped authority must still pass the no-widen check.
    let widen_back =
        server.issue_principal_with_scope("blocked-owner", 3600, 7, PartitionScopeV1::All, true);
    let widen_err = server
        .service
        .resume_saga(
            server.request_context(&widen_back, 8),
            ResumeSagaRequest::new(saga_id),
        )
        .await
        .expect_err("wider capability must be denied");
    assert_eq!(
        public_kind(&widen_err),
        Some(riffdb_errors::PublicErrorKind::AuthorizationDenied)
    );
    assert_eq!(
        stored_saga(&server, saga_id)
            .retained_authority()
            .capability_id(),
        successor.capability_id()
    );
}

// req: WF-011, WF-012, ID-001, TXN-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_compensates_a_forward_step_that_committed_before_blocked_authority() {
    let server = SagaTestServer::new("saga-cancel-committed-blocked");
    let owner = server.issue_principal("cancel-owner", 3600, 1);
    seed_inventory_and_wallet(&server, &owner).await;
    let saga_id = SagaId::from_unix_milliseconds_and_random(720, [0x98; 10]).expect("saga id");
    admit_checkout_without_await(
        &server,
        &owner,
        saga_id,
        "checkout-cancel-committed",
        720,
        4,
    )
    .await;

    // The forward step commits, then the saga is recorded `BlockedAuthority`
    // with that invocation still pending (a recovery whose outcome lookup was
    // not completed before authorization was denied).
    let prepared = prepare_reserve_step_as_worker(&server, saga_id, 4);
    server
        .service
        .execute_prepared_saga_step_for_test(prepared.clone())
        .await
        .expect("step 0 command commits");
    assert_eq!(
        server.read_entity_u64_field("Inventory", 101, "available"),
        Some(6)
    );
    mark_prepared_step_blocked_authority(&server, &prepared);

    let cancelled = found_view(
        server
            .service
            .cancel_saga(
                server.request_context(&owner, 4),
                CancelSagaRequest::new(saga_id),
            )
            .await
            .expect("cancel_saga succeeds"),
    );
    assert!(cancelled.cancel_requested());
    assert_eq!(
        cancelled.lifecycle_status(),
        SagaLifecycleStatusV1::Compensating,
        "a committed forward step must be compensated, never dropped"
    );

    let terminal = found_view(
        server
            .service
            .await_saga(
                server.request_context(&owner, 5),
                AwaitSagaRequest::new(saga_id, Duration::from_secs(5)).unwrap(),
            )
            .await
            .expect("await_saga succeeds"),
    );
    assert_eq!(
        terminal.lifecycle_status(),
        SagaLifecycleStatusV1::Compensated
    );
    assert!(terminal.step_ledger().iter().any(|entry| {
        entry.step_index() == 0
            && entry.direction() == SagaStepDirectionV1::Forward
            && entry.effect_disposition() == SagaStepEffectDispositionV1::Effectful
    }));
    assert_eq!(
        server.read_entity_u64_field("Inventory", 101, "available"),
        Some(10),
        "the committed reservation must be released by compensation"
    );
    server.spawner.wait_for_idle().await;
}

// req: WF-011, WF-012, ID-001, TXN-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_drops_a_blocked_forward_invocation_without_reading_its_outcome() {
    let server = SagaTestServer::new("saga-cancel-atomic-drop");
    let owner = server.issue_principal("cancel-drop-owner", 3600, 1);
    seed_inventory_and_wallet(&server, &owner).await;
    let saga_id = SagaId::from_unix_milliseconds_and_random(721, [0x99; 10]).expect("saga id");
    admit_checkout_without_await(&server, &owner, saga_id, "checkout-cancel-drop", 721, 4).await;
    let prepared = prepare_reserve_step_as_worker(&server, saga_id, 4);
    let blocked = mark_prepared_step_blocked_authority(&server, &prepared);

    // Cancel does not look the step's outcome up (`ADR-0378`): a published
    // read could not prove the step will never commit. It drops the step in
    // the saga writer's own transaction, so an unavailable outcome read port
    // neither blocks it nor is consulted.
    server
        .outcome_reads_unavailable
        .store(true, Ordering::Release);
    let cancelled = found_view(
        server
            .service
            .cancel_saga(
                server.request_context(&owner, 4),
                CancelSagaRequest::new(saga_id),
            )
            .await
            .expect("cancel_saga drops the blocked step"),
    );
    assert!(cancelled.cancel_requested());
    assert_eq!(
        cancelled.lifecycle_status(),
        SagaLifecycleStatusV1::AbortedClean,
        "no step had committed, so the dropped saga ends without compensation"
    );
    assert!(cancelled.diagnostic_reason().is_none());
    let dropped = stored_saga(&server, saga_id);
    assert!(dropped.pending_invocation().is_none());
    assert!(dropped.revision() > blocked.revision());
    assert!(
        dropped.fencing_token() > blocked.fencing_token(),
        "the drop supersedes every executor of the dropped step"
    );

    // The step command the superseded executor had prepared is submitted
    // late, under the fencing token it read. It cannot commit.
    server
        .outcome_reads_unavailable
        .store(false, Ordering::Release);
    server
        .service
        .execute_prepared_saga_step_for_test(prepared)
        .await
        .expect_err("a step of a dropped invocation must not commit");
    assert_eq!(
        server.read_entity_u64_field("Inventory", 101, "available"),
        Some(10),
        "the dropped step applied nothing"
    );
    assert_eq!(stored_saga(&server, saga_id), dropped);
    server.spawner.wait_for_idle().await;
}

// req: WF-012, WF-013, TXN-042
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn superseded_executors_step_is_refused_by_the_coordinator_and_the_claimant_redrives_it() {
    let server = SagaTestServer::new("saga-step-fence-schedule");
    let owner = server.issue_principal("fence-owner", 3600, 1);
    seed_inventory_and_wallet(&server, &owner).await;
    let saga_id = SagaId::from_unix_milliseconds_and_random(723, [0x9B; 10]).expect("saga id");
    admit_checkout_without_await(&server, &owner, saga_id, "checkout-fence", 723, 4).await;
    let superseded = prepare_reserve_step_as_worker(&server, saga_id, 4);

    // Another executor claims the saga: next revision, next fencing token,
    // the same pending invocation.
    let now = Timestamp::new(ISSUED_SECONDS + 10, 0).unwrap();
    let claimed = StoredSagaInstanceV2::new(
        superseded.saga_id(),
        superseded.database_id(),
        superseded.environment().clone(),
        superseded.tenant_scope().clone(),
        superseded.contract_lineage().clone(),
        superseded.contract_version(),
        superseded.contract_bundle_hash(),
        superseded.saga_plan_hash(),
        superseded.saga_name().to_owned(),
        superseded.execution_role().to_owned(),
        superseded.delegated_actor_id().clone(),
        superseded.partition_hash(),
        superseded.caller_idempotency_key().clone(),
        superseded.retained_authority().clone(),
        superseded.revision().checked_next().unwrap(),
        superseded.fencing_token().checked_next().unwrap(),
        superseded.lifecycle_status(),
        superseded.current_step_index(),
        superseded.cancel_requested(),
        0,
        now,
        None,
        superseded.saga_input_bytes().to_vec(),
        superseded.pending_invocation().cloned(),
        superseded.step_ledger().to_vec(),
        None,
        None,
        superseded.created_at(),
        now,
    )
    .unwrap();
    assert!(matches!(
        server
            .real
            .storage
            .compare_and_swap_saga(
                SagaCompareExpectedV1::fenced(superseded.revision(), superseded.fencing_token()),
                &claimed,
            )
            .unwrap(),
        riffdb_types::SagaCasOutcomeV1::Applied(_)
    ));

    // The superseded executor's command passes authorization (the retained
    // capability and the pending invocation are unchanged) and is refused by
    // the writer. The coordinator neither stops nor fences.
    server
        .service
        .execute_prepared_saga_step_for_test(superseded)
        .await
        .expect_err("a superseded executor's step must not commit");
    assert_eq!(
        server.read_entity_u64_field("Inventory", 101, "available"),
        Some(10),
        "the refused step applied nothing"
    );

    // The claimant re-drives the same invocation under the same identity.
    server
        .service
        .execute_prepared_saga_step_for_test(claimed)
        .await
        .expect("the current executor's step commits on the same coordinator");
    assert_eq!(
        server.read_entity_u64_field("Inventory", 101, "available"),
        Some(6)
    );
    server.spawner.wait_for_idle().await;
}

// req: WF-011, ID-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_without_a_completed_outcome_lookup_never_reports_blocked_authority() {
    let server = SagaTestServer::new("saga-recovery-lookup-unavailable");
    let operator = server.issue_principal("recovery-operator", 3600, 1);
    seed_inventory_and_wallet(&server, &operator).await;
    let short_lived_owner = server.issue_principal("recovery-owner", 60, 2);
    let saga_id = SagaId::from_unix_milliseconds_and_random(722, [0x9A; 10]).expect("saga id");
    admit_checkout_without_await(
        &server,
        &short_lived_owner,
        saga_id,
        "checkout-recovery-lookup",
        722,
        4,
    )
    .await;
    let prepared = prepare_reserve_step_as_worker(&server, saga_id, 4);
    server
        .service
        .execute_prepared_saga_step_for_test(prepared)
        .await
        .expect("step 0 command commits");

    // The worker lease and the owner's capability both expire; the recovering
    // executor cannot complete its outcome lookup and authorization is denied.
    server
        .clock_seconds
        .store(ISSUED_SECONDS + 120, Ordering::Release);
    server
        .outcome_reads_unavailable
        .store(true, Ordering::Release);
    let recovered = found_view(
        server
            .service
            .await_saga(
                server.request_context(&operator, 4),
                AwaitSagaRequest::new(saga_id, Duration::from_millis(200)).unwrap(),
            )
            .await
            .expect("await_saga returns"),
    );
    assert_ne!(
        recovered.lifecycle_status(),
        SagaLifecycleStatusV1::BlockedAuthority,
        "a committed step must not be reported as denied-before-commit"
    );
    assert_eq!(
        recovered.lifecycle_status(),
        SagaLifecycleStatusV1::BlockedRetryable
    );
    assert!(stored_saga(&server, saga_id).pending_invocation().is_some());
    let reason = recovered.diagnostic_reason().expect("parked reason");
    assert!(
        reason.contains("denied") && reason.contains("outcome lookup"),
        "the parked reason must name the authority cause and the unconfirmed lookup: {reason}"
    );
    server.spawner.wait_for_idle().await;
}
