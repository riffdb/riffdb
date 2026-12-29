#![expect(
    clippy::expect_used,
    reason = "a running process graph retains every uniquely owned worker and validated fixed bound until orderly shutdown"
)]

//! Owning production component graph for the runnable P1 server.

#[path = "follower_service.rs"]
mod follower;
pub(crate) use follower::{FollowerDemotionReplayEvidence, RunningFollowerService};

use std::error::Error;
use std::fmt;
use std::num::{NonZeroU16, NonZeroU32};
use std::sync::Arc;
use std::time::Instant;

use riffdb_api_grpc::CheckedGrpcSecurityContext;
use riffdb_api_mcp::McpTelemetry;
use riffdb_auth::{
    AuthenticationContext, AuthenticationTelemetry, CapabilityDigestKeyProvider,
    CredentialAuthenticator, DigestKeyProviders, IdempotencyDigestKeyProvider,
};
use riffdb_commit::{
    CommitTelemetry, CoordinatorDurability, CoordinatorShutdownError, CoordinatorStartError,
    CoordinatorWorkloadCapacity, RunningCommandCoordinator,
};
use riffdb_conflict::{
    ConflictManager, ConflictManagerBuildError, ConflictManagerConfig, ConflictObserver,
    ShardedConflictManager,
};
use riffdb_errors::IncidentIdSource;
use riffdb_idempotency::IdempotencyDigestProvider;
use riffdb_observability::{
    AuthoritativeComponent, AuthoritativeCondition, Observability, ObservabilityBuildError,
};
use riffdb_outbox::{
    DeliveryPolicy, NoOutboxFailpoints, NoOutboxTelemetry, OutboxRecoveryResult, RecoveringOutbox,
};
use riffdb_policy::{
    AgentSessionAdmissionPolicy, AuthorizationTelemetry, CapabilityMutationFactsError,
    TrustedAudienceCatalog,
};
use riffdb_projection::{ProjectionNotifier, ProjectionSchemaRegistry};
use riffdb_service::{
    ApplicationExportApplication, ApplicationReimportApplication, ApplicationService,
    AuthoritativeReadPort, BuildInfo, CapabilityTokenIssuer, CatalogReadPort,
    ColumnarProjectionPort, ContractMigrationApplication, CurrentPolicyPort, CursorMonotonicClock,
    CursorTokenGenerator, EventConsumerClock, EventConsumerPort, EventLeaseTokenSource,
    ExactPredicateProjectionPort, ExactTextProjectionPort, LongPatternProjectionPort,
    OperationalStatusPort, ProjectionQueryPort, QueryModuleReadPort, ReactiveModuleReadPort,
    RequestDeadlineScheduler, RiffDbServiceActivator, ServiceDiagnostics, ServiceExecutors,
    ServiceHealthHooks, ServiceIdentity, ServiceJobSpawner, ServiceProcessMetadata,
    ServiceProviders, ServiceTelemetry, TokenizedTextProjectionPort,
};
use riffdb_storage_api::{
    OutboxDestinationIdV1, OutboxPageLimit, ReadableDigestKey, ReadableIdempotencyDigestInventory,
    StorageValueError, recover_event_consumers,
};
use riffdb_types::{Audience, Environment, Timestamp};

use crate::application_export_adapter::ServerApplicationExportCoordinator;
use crate::application_reimport_adapter::ServerApplicationReimportCoordinator;
use crate::auth_adapters::{
    ServerCapabilityTokenIssuer, ServerCredentialAuthenticator, ServerCurrentPolicyPort,
    ServerIdempotencyDigestProvider,
};
use crate::clocks::ProductionWallClocks;
use crate::columnar_adapter::{
    ColumnarRegistrationError, ColumnarRuntime, ServerColumnarProjectionPort,
    prepare_columnar_control_foundation,
};
use crate::columnar_worker::{
    ColumnarWorkerShutdownError, ColumnarWorkerShutdownObservation, ColumnarWorkerStartError,
    RunningColumnarWorker,
};
use crate::config::{ConfiguredProjection, ServerConfig};
use crate::consumer_adapter::ServerEventConsumerPort;
use crate::consumer_token::ProductionEventLeaseTokenSource;
use crate::cursor::{ProductionCursorMonotonicClock, ProductionCursorTokenGenerator};
use crate::exact_text_adapter::{
    ExactTextRuntime, ExactTextRuntimeOpenError, ExactTextWorkerShutdownError,
    ExactTextWorkerStartError, RunningExactTextWorker,
};
use crate::identifiers::{ProductionIdentifierSources, ServerRequestIdSource};
use crate::installation_adapter::ServerApplicationInstallationCoordinator;
use crate::lifecycle::{LifecycleInstallError, ProductionLifecycleRoute};
use crate::lifecycle_service::LifecycleApplicationService;
use crate::maintenance_adapter::MaintenanceController;
use crate::notifications::{FirstCommitNotificationHub, NotificationHubError};
use crate::operational_status::{OutboxRecoveryReadiness, ProductionOperationalStatusPort};
use crate::outbox_adapter::{
    NoDestinationOutboxHealth, ServerCommitNotificationSink, ServerOutboxStatusPort,
};
use crate::port_driver::{
    BlockingPortDriver, BlockingPortDriverShutdownError, BlockingPortDriverStartError,
};
use crate::projection_adapter::ServerProjectionQueryPort;
use crate::projection_worker::{
    ProjectionWorkerShutdownError, ProjectionWorkerStartError, RunningProjectionWorker,
};
use crate::read_adapters::{ServerAuthoritativeReadPort, ServerCatalogReadPort};
use crate::runtime_support::{
    ProductionObservabilityDiagnostics, ProductionObservabilityHealthHooks, RuntimeSupportError,
    SupervisedServiceJobSpawner, TokioRequestDeadlineScheduler,
};
use crate::server_generation::{
    ProductionServerGenerationSource, ServerGenerationSourceError, ServerGenerationV1,
};
use crate::startup::CheckedRedbStartup;
use crate::storage::SharedRedbOperationalPorts;

/// Closed graceful-shutdown stage order used by process evidence V1.
pub(crate) const PRODUCTION_SHUTDOWN_STAGE_COUNT: usize = 8;

/// Fixed-cardinality graceful-shutdown timing evidence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ProductionGraphShutdownStageEvidence {
    graph_elapsed_us: u64,
    elapsed_us: [u64; PRODUCTION_SHUTDOWN_STAGE_COUNT],
    columnar_shutdown: ColumnarWorkerShutdownObservation,
    checkpoint_close: riffdb_storage_redb::GracefulCheckpointCloseReceiptV1,
}

/// Names for `riffdb-shutdown-stages-v1`'s positional stage values.
///
/// The stage line is positional and unlabelled, which is how a 36-second
/// columnar backlog drain was read as an inexpensive shutdown: the reader had
/// no way to tell which slot was which, and a benchmark run emits three of
/// these lines from three different daemons, only one of which has a large
/// history. Emitting the names alongside removes both ambiguities without
/// touching the byte format harnesses already parse.
pub(crate) const PRODUCTION_SHUTDOWN_STAGE_LABELS_V1: [&str; PRODUCTION_SHUTDOWN_STAGE_COUNT] = [
    "service_jobs_idle",
    "exact_text_worker",
    "columnar_worker",
    "projection_worker",
    "notifications",
    "coordinator",
    "blocking_ports",
    // Byte-compatible V1 label: ADR-0188 removed the checkpoint write, so this
    // slot now times the bounded close while the separate closed receipt names
    // its actual stages.
    "validated_prefix_checkpoint_write",
];

impl ProductionGraphShutdownStageEvidence {
    /// Companion label line for [`Self::format_v1_line`]'s positional values.
    pub(crate) fn format_labels_v1_line() -> String {
        format!(
            "riffdb-shutdown-stage-labels-v1\t{}",
            PRODUCTION_SHUTDOWN_STAGE_LABELS_V1.join(",")
        )
    }

    /// Stable process-evidence line consumed by benchmark harnesses.
    pub(crate) fn format_v1_line(self) -> String {
        let values = self
            .elapsed_us
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "riffdb-shutdown-stages-v1\t{}\t{values}",
            self.graph_elapsed_us
        )
    }

    /// Closed checkpoint/lifecycle outcome emitted outside the stable stdout block.
    pub(crate) fn format_checkpoint_close_v1_line(self) -> String {
        self.checkpoint_close.format_v1_line()
    }
}

fn begin_shutdown_stage(index: usize) -> Instant {
    crate::operational_logging::emit(
        crate::operational_logging::OperationalEvent::ShutdownProgress {
            stage: index,
            complete: false,
            elapsed_us: 0,
        },
    );
    Instant::now()
}

fn finish_shutdown_stage(index: usize, started: Instant) -> u64 {
    let elapsed_us = elapsed_microseconds(started);
    crate::operational_logging::emit(
        crate::operational_logging::OperationalEvent::ShutdownProgress {
            stage: index,
            complete: true,
            elapsed_us,
        },
    );
    elapsed_us
}

/// Fixed P1 coordinator admission bound, independent of the 256-command
/// transaction ceiling and the reserved shutdown slot.
///
/// Two complete maximum groups may queue while the actor owns one physical
/// transition. Retained command byte bounds remain enforced by the public
/// request and storage transaction ceilings.
///
/// Override with `RIFFDB_P1_COORDINATOR_WORKLOAD_CAPACITY` (1..=4096) for
/// saturation evidence harnesses only; production deployments leave the env
/// unset so the compiled default applies.
const P1_COORDINATOR_WORKLOAD_CAPACITY: u16 = 512;
/// The bound on each of a graph close's follower hold flush and replication
/// source settle (`ADR-0413` Amendment 1 decision 3, `ADR-0380` decision 5).
const FOLLOWER_HOLD_CLOSE_BOUND: std::time::Duration = std::time::Duration::from_secs(5);

fn p1_coordinator_workload_capacity() -> u16 {
    const ENV: &str = "RIFFDB_P1_COORDINATOR_WORKLOAD_CAPACITY";
    match std::env::var(ENV) {
        Ok(raw) => {
            let parsed = raw
                .parse::<u16>()
                .unwrap_or(P1_COORDINATOR_WORKLOAD_CAPACITY);
            parsed.clamp(1, 4096)
        }
        Err(_) => P1_COORDINATOR_WORKLOAD_CAPACITY,
    }
}

/// One checked secret-key snapshot shared by startup, maintenance, and a graph generation.
#[derive(Clone)]
pub(crate) struct ProductionDigestKeys {
    capability: Arc<CapabilityDigestKeyProvider>,
    idempotency: Arc<IdempotencyDigestKeyProvider>,
    key_watcher: Option<Arc<crate::key_reload::LiveDigestKeyWatcher>>,
}

impl ProductionDigestKeys {
    /// Shares the exact providers parsed and namespace-checked in one file load.
    pub(crate) fn new(providers: DigestKeyProviders) -> Self {
        let (capability, idempotency) = providers.into_parts();
        Self {
            capability: Arc::new(capability),
            idempotency: Arc::new(idempotency),
            key_watcher: None,
        }
    }

    pub(crate) fn with_watcher(
        mut self,
        watcher: Arc<crate::key_reload::LiveDigestKeyWatcher>,
    ) -> Self {
        self.key_watcher = Some(watcher);
        self
    }

    /// Borrows capability keys for startup inventory construction.
    pub(crate) fn capability(&self) -> &CapabilityDigestKeyProvider {
        &self.capability
    }

    /// Borrows idempotency keys for startup inventory construction.
    pub(crate) fn idempotency(&self) -> &IdempotencyDigestKeyProvider {
        &self.idempotency
    }

    /// Shares capability keys with the private staged-authorization driver.
    pub(crate) fn shared_capability(&self) -> Arc<CapabilityDigestKeyProvider> {
        Arc::clone(&self.capability)
    }

    /// Shares idempotency keys with live telemetry or readers.
    pub(crate) fn shared_idempotency(&self) -> Arc<IdempotencyDigestKeyProvider> {
        Arc::clone(&self.idempotency)
    }

    fn into_parts(
        self,
    ) -> (
        Arc<CapabilityDigestKeyProvider>,
        Arc<IdempotencyDigestKeyProvider>,
    ) {
        (self.capability, self.idempotency)
    }
}

impl fmt::Debug for ProductionDigestKeys {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ProductionDigestKeys([REDACTED])")
    }
}

/// Complete move-only input set for the one production graph construction.
pub(crate) struct ProductionGraphBuilder {
    startup: CheckedRedbStartup,
    activator: RiffDbServiceActivator,
    digest_keys: ProductionDigestKeys,
    /// Names this database in its `RDB-LOG-0311` records.
    database_alias: riffdb_types::DatabaseAlias,
    environment: Environment,
    authorization_diagnostics: bool,
    grpc_audience: Audience,
    mcp_audience: Option<Audience>,
    trusted_audiences: Vec<Audience>,
    process: ServiceProcessMetadata,
    identifiers: ProductionIdentifierSources,
    clocks: ProductionWallClocks,
    server_generation: ProductionServerGenerationSource,
    lifecycle: Arc<ProductionLifecycleRoute>,
    maintenance: MaintenanceController,
    demotion: Option<Arc<crate::demotion_admission::DemotionController>>,
    offline_cutover_hold: Option<crate::offline_cutover_hold::OfflineCutoverPending>,
    projections: Vec<ConfiguredProjection>,
    projections_root: std::path::PathBuf,
    replication_root: std::path::PathBuf,
    archives: Vec<crate::config::ConfiguredArchive>,
    coordinator_durability: CoordinatorDurability,
    backup_root: std::path::PathBuf,
    retention: crate::config::RetentionConfig,
    limits: crate::config::DatabaseLimitsConfig,
    replication_quorum: crate::config::ReplicationQuorumConfig,
    outbox_destination: Option<crate::config::ConfiguredOutbox>,
    database_path: std::path::PathBuf,
    metrics_listen_address: Option<std::net::SocketAddr>,
    telemetry_flight_recorder_path: Option<std::path::PathBuf>,
    telemetry_flight_interval: std::time::Duration,
    telemetry_push: Option<crate::config::TelemetryPushConfig>,
}

impl ProductionGraphBuilder {
    /// Captures checked process facts without retaining configuration paths.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        startup: CheckedRedbStartup,
        activator: RiffDbServiceActivator,
        digest_keys: ProductionDigestKeys,
        config: &ServerConfig,
        database: &crate::config::DatabaseConfig,
        started_at: Timestamp,
        build: BuildInfo,
        identifiers: ProductionIdentifierSources,
        clocks: ProductionWallClocks,
        lifecycle: Arc<ProductionLifecycleRoute>,
        maintenance: MaintenanceController,
    ) -> Self {
        let grpc_audience = config.audience().clone();
        let mcp_audience = config.mcp_audience().cloned();
        let mut trusted_audiences = vec![grpc_audience.clone()];
        trusted_audiences.extend(mcp_audience.clone());
        let is_primary_database = config
            .databases()
            .first()
            .map(crate::config::DatabaseConfig::alias)
            == Some(database.alias());
        Self {
            startup,
            activator,
            digest_keys,
            database_alias: database.alias().clone(),
            environment: database.environment().clone(),
            authorization_diagnostics: database.authorization_diagnostics(),
            grpc_audience,
            mcp_audience,
            trusted_audiences,
            process: ServiceProcessMetadata::new(started_at, build),
            identifiers,
            clocks,
            server_generation: ProductionServerGenerationSource::new(),
            lifecycle,
            maintenance,
            demotion: None,
            offline_cutover_hold: None,
            projections: database.projections().to_vec(),
            projections_root: database.projections_root().to_path_buf(),
            replication_root: database.replication_root(),
            archives: database.archives().to_vec(),
            // ADR-0098 keeps hardened groups on their independently Immediate
            // two-phase path. Only standard storage admits journal epochs.
            coordinator_durability: match config.redb_commit_profile() {
                riffdb_storage_redb::RedbCommitProfile::Standard => CoordinatorDurability::Group,
                riffdb_storage_redb::RedbCommitProfile::Hardened => CoordinatorDurability::Sync,
            },
            backup_root: database.backup_root().to_path_buf(),
            retention: database.retention(),
            limits: database.limits(),
            replication_quorum: database.replication().clone(),
            outbox_destination: database.effective_outbox(),
            database_path: database.database_path().to_path_buf(),
            metrics_listen_address: config.metrics_listen_address(),
            telemetry_flight_recorder_path: if is_primary_database {
                config
                    .telemetry_flight_recorder_path()
                    .map(std::path::Path::to_path_buf)
            } else {
                None
            },
            telemetry_flight_interval: config.telemetry_flight_interval(),
            telemetry_push: if is_primary_database {
                config.telemetry_push().cloned()
            } else {
                None
            },
        }
    }

    pub(crate) fn with_demotion(
        mut self,
        demotion: Option<Arc<crate::demotion_admission::DemotionController>>,
    ) -> Self {
        self.demotion = demotion;
        self
    }

    pub(crate) fn with_offline_cutover_hold(
        mut self,
        hold: Option<crate::offline_cutover_hold::OfflineCutoverPending>,
    ) -> Self {
        self.offline_cutover_hold = hold;
        self
    }

    /// Constructs each production authority exactly once and publishes it atomically.
    pub(crate) fn build(self) -> Result<RunningProductionGraph, ProductionGraphBuildError> {
        let graph_build_started = std::time::Instant::now();
        let outcome = self.build_inner();
        // GraphRest is the remainder: whole build minus the three stages the
        // build names itself, so an unnamed cost inside the build still shows.
        crate::startup_census::record_graph_rest(graph_build_started);
        outcome
    }

    fn build_inner(self) -> Result<RunningProductionGraph, ProductionGraphBuildError> {
        let Self {
            mut startup,
            activator,
            digest_keys,
            database_alias,
            environment,
            authorization_diagnostics,
            grpc_audience,
            mcp_audience,
            trusted_audiences,
            process,
            identifiers,
            clocks,
            server_generation,
            lifecycle,
            maintenance,
            demotion,
            offline_cutover_hold,
            projections,
            projections_root,
            replication_root,
            archives,
            coordinator_durability,
            backup_root,
            retention,
            limits,
            replication_quorum,
            outbox_destination,
            database_path,
            metrics_listen_address,
            telemetry_flight_recorder_path,
            telemetry_flight_interval,
            telemetry_push,
        } = self;
        let _db_scope = crate::seam_node_state::enter_database(database_alias.clone());

        let server_generation = server_generation
            .next_generation()
            .map_err(ProductionGraphBuildError::ServerGeneration)?;

        let replication_publisher = startup.take_replication_publisher();
        let replication_publications = startup.take_replication_publications();
        let promotion_record = startup.take_promotion();
        let (
            database_id,
            retained_metadata,
            _validated_catalog_history,
            startup_lifecycle,
            allocator_capacity,
            operational_ports,
        ) = startup.into_parts();
        let registration_publications = replication_publications.clone();
        let archive_publications = replication_publications.clone();
        // This actual engine owner has no SharedRedb/worker backreference.
        let archive_engine_custody = operational_ports.archive_job_engine_custody_v1();
        let replication_observations = replication_publications.clone();
        let replication_source = replication_publications
            .map(|publications| {
                let repository = operational_ports
                    .bootstrap_repository(&replication_root)
                    .map_err(|_| ProductionGraphBuildError::CurrentView)?;
                Ok(crate::replication_source::PublishedReplicationSource::new(
                    publications,
                    crate::replication_bootstrap::BootstrapSourceJobs::from_repository(repository),
                ))
            })
            .transpose()?;
        let (capability_keys, idempotency_keys) = digest_keys.into_parts();
        let readable_idempotency_digests = ReadableIdempotencyDigestInventory::new(
            idempotency_keys
                .readable_key_ids()
                .map(ReadableDigestKey::v1)
                .collect(),
        )
        .map_err(ProductionGraphBuildError::ReadableIdempotencyDigests)?;
        let trusted_audiences = TrustedAudienceCatalog::new(trusted_audiences)
            .map_err(ProductionGraphBuildError::TrustedAudience)?;
        // Captured before their moves below: the ADR-0182 background scrub's
        // inputs reuse the readable idempotency digest inventory and the
        // process start timestamp.
        let scrub_idempotency_digests = readable_idempotency_digests.clone();
        let scrub_authorization_time = process.started_at();
        let runtime = lifecycle.runtime_routing();
        let spawner = SupervisedServiceJobSpawner::from_current_runtime(runtime.clone())
            .map_err(ProductionGraphBuildError::Runtime)?;

        let health: Arc<dyn ServiceHealthHooks> = Arc::new(runtime.clone());
        let evidence = operational_ports.storage_evidence_drain();
        #[cfg(feature = "test-fixtures")]
        if std::env::var_os("RIFFDB_TEST_STORAGE_EVIDENCE_SAMPLE").is_some_and(|value| value == "1")
        {
            // A fixed live sample, so a boundary test can observe the drain
            // tick in a configuration whose stores record nothing on their own.
            evidence.record_for_test(riffdb_storage_redb::StorageEvidence::BackendReadProbe([
                7, 7,
            ]));
        }
        crate::storage_evidence::register(evidence)
            .map_err(|_| ProductionGraphBuildError::Runtime(RuntimeSupportError))?;
        let mut storage =
            crate::startup_census::timed(crate::startup_census::StartupStage::CurrentViews, || {
                SharedRedbOperationalPorts::new(operational_ports, Some(health))
            })
            .map_err(|_| ProductionGraphBuildError::CurrentView)?;
        // `ADR-0380` decisions 12 and 16: a `Proposed` attempt left by a
        // crash is withdrawn, and its written-ahead audit intents committed,
        // as soon as the store is open and before any writer of this
        // generation exists: consumer and outbox recovery, columnar control
        // registration, the coordinator, the columnar worker and every later
        // lane. Only the store's own activation precedes the withdrawal. A
        // refused withdrawal fails start-up retryably; nothing is served.
        if lifecycle.online_execution_enabled() {
            maintenance
                .withdraw_proposed_before_serving(&storage.shared_read_ports())
                .map_err(|_| ProductionGraphBuildError::ProposedWithdrawal)?;
        }
        let consumer_recovery_time = clocks
            .process_time()
            .map_err(|_| ProductionGraphBuildError::CurrentView)?;
        crate::startup_census::timed(
            crate::startup_census::StartupStage::ConsumerRecovery,
            || {
                let incarnation = retained_metadata.history_incarnation();
                recover_event_consumers(&mut storage, consumer_recovery_time, incarnation)
            },
        )
        .map_err(|_| ProductionGraphBuildError::CurrentView)?;
        let bounded_startup = storage.bounded_startup();
        // Outbox normalization is skipped on the readiness path only when
        // bounded startup PROVED there is no in-flight `Delivering` entry to
        // normalize (ADR-0156 Amendment 3). With nothing in `Delivering` the
        // recovery has no transition to perform, and this path already discards
        // its return value in favour of `Degraded`.
        //
        // The scan reads durable `OUTBOX_PENDING` ranges in one composite view
        // (ADR-0420 Amendment 1): it is proportional to the backlog, never to
        // command history, and no in-memory index has to be warmed first. The
        // skip saves only that backlog-proportional scan.
        //
        // An inconclusive probe is not proof: it leaves the flag false and the
        // normalization runs. A positively observed `Delivering` entry never
        // reaches here -- it declines the certificate in the storage gate and
        // this start takes the complete path.
        let outbox_normalization_proven_unnecessary =
            bounded_startup && storage.outbox_delivering_proven_absent();
        let outbox_recovery_started = std::time::Instant::now();
        let outbox_recovery =
            if outbox_destination.is_some() || outbox_normalization_proven_unnecessary {
                OutboxRecoveryReadiness::Degraded
            } else {
                recover_outbox(storage.clone(), clocks.outbox())
            };
        crate::startup_census::record(
            crate::startup_census::StartupStage::OutboxRecovery,
            outbox_recovery_started,
        );
        let outbox_health = NoDestinationOutboxHealth::new(if bounded_startup {
            OutboxRecoveryReadiness::Degraded
        } else {
            outbox_recovery
        });
        if outbox_destination.is_some() {
            outbox_health.mark_destination_configured();
        }
        if !bounded_startup && outbox_destination.is_none() {
            outbox_health.refresh(&storage);
        } else if bounded_startup
            && outbox_destination.is_none()
            && let Ok(undelivered) = storage.has_undelivered_outbox_delivery()
        {
            // Emptiness is one bounded page; a count would walk the whole
            // undelivered backlog before readiness.
            outbox_health.set_known(undelivered);
        }
        // No writer, projection worker, or pruning authority exists yet. The
        // all-or-nothing common-control batch therefore installs every fresh
        // BeforeFirst retention fence before those capabilities can open.
        let columnar_bindings = prepare_columnar_control_foundation(
            &storage,
            &projections,
            &projections_root,
            retained_metadata.history_incarnation(),
        )
        .map_err(|source| ProductionGraphBuildError::ColumnarRegistration {
            source,
            cleanup: None,
        })?;
        let blocking = BlockingPortDriver::with_limits(
            runtime.clone(),
            usize::from(limits.blocking_worker_threads().get()),
            usize::from(limits.max_blocking_operations().get()),
        )
        .map_err(ProductionGraphBuildError::BlockingDriver)?;
        let notifications = FirstCommitNotificationHub::from_retained_application_sequence(
            retained_metadata.application_sequence(),
            runtime.clone(),
        );
        let commit_notifications = ServerCommitNotificationSink::new(
            notifications.clone(),
            storage.clone(),
            outbox_health.clone(),
        );

        let idempotency_digests: Arc<dyn IdempotencyDigestProvider> = Arc::new(
            ServerIdempotencyDigestProvider::new(Arc::clone(&idempotency_keys)),
        );

        let authentication_clock = clocks.authentication();
        let authorization_clock = clocks.authorization();
        let admission_clock = clocks.admission();
        let administration_clock = clocks.administration();
        // `ADR-0380` decision 6: stream audits are written ahead into an open
        // proposal's sidecar, stamped by the coordinator's clock.
        let proposal_audit = crate::proposal_audit::ProposalAuditDiversion::new(Arc::new(
            administration_clock.clone(),
        ));
        let consumer_clock: Arc<dyn EventConsumerClock> = Arc::new(administration_clock.clone());
        let live_query_clock: Arc<dyn riffdb_service::LiveQueryClock> =
            Arc::new(administration_clock.clone());
        let event_lease_tokens: Arc<dyn EventLeaseTokenSource> =
            Arc::new(ProductionEventLeaseTokenSource);
        let hosted_request_ids = identifiers.request_ids();
        let incident_ids: Arc<dyn IncidentIdSource> = Arc::new(identifiers.incident_ids());
        let observability = match Observability::new_production(Arc::clone(&incident_ids)) {
            Ok(observability) => Arc::new(observability),
            Err(source) => {
                let _ = notifications.shutdown();
                let _ = blocking.shutdown_and_drain();
                return Err(ProductionGraphBuildError::Observability(source));
            }
        };
        for component in [
            AuthoritativeComponent::Storage,
            AuthoritativeComponent::Catalog,
            AuthoritativeComponent::CommitCoordinator,
        ] {
            observability
                .health()
                .set_authoritative(component, AuthoritativeCondition::Healthy);
        }
        let authentication_telemetry: Arc<dyn AuthenticationTelemetry> = observability.clone();
        let authorization_telemetry: Arc<dyn AuthorizationTelemetry> = observability.clone();
        let conflict_observer: Arc<dyn ConflictObserver> = observability.clone();
        let commit_telemetry: Arc<dyn CommitTelemetry> = observability.clone();
        let mcp_telemetry: Arc<dyn McpTelemetry> = observability.clone();

        let authenticator: Arc<dyn CredentialAuthenticator> =
            Arc::new(ServerCredentialAuthenticator::new(
                storage.clone(),
                Arc::clone(&capability_keys),
                authentication_clock,
                authentication_telemetry,
            ));
        let authentication =
            AuthenticationContext::new(database_id, environment.clone(), grpc_audience);
        let application_authentication = authentication.clone();
        let hosted_authentication = mcp_audience
            .map(|audience| AuthenticationContext::new(database_id, environment.clone(), audience));
        let security = CheckedGrpcSecurityContext::new(
            Arc::clone(&authenticator),
            authentication,
            Arc::clone(&capability_keys),
        );

        let policy: Arc<dyn CurrentPolicyPort> = Arc::new(ServerCurrentPolicyPort::new(
            storage.clone(),
            authorization_clock.clone(),
            database_id,
            environment.clone(),
            trusted_audiences,
            authorization_telemetry,
        ));
        let control_policy = Arc::clone(&policy);
        let token_issuer: Arc<dyn CapabilityTokenIssuer> = Arc::new(
            ServerCapabilityTokenIssuer::new(Arc::clone(&capability_keys)),
        );
        let catalog_adapter = Arc::new(ServerCatalogReadPort::new(storage.clone(), &blocking));
        let catalog: Arc<dyn CatalogReadPort> = catalog_adapter.clone();
        let query_modules: Arc<dyn QueryModuleReadPort> = catalog_adapter.clone();
        let reactive_modules: Arc<dyn ReactiveModuleReadPort> = catalog_adapter.clone();
        let authoritative: Arc<dyn AuthoritativeReadPort> =
            Arc::new(ServerAuthoritativeReadPort::with_live_idempotency_keys(
                catalog_adapter.as_ref(),
                Arc::clone(&idempotency_digests),
                Some(Arc::clone(&idempotency_keys)),
                readable_idempotency_digests,
                database_id,
                environment.clone(),
                notifications.clone(),
                &blocking,
            ));
        let administration_clock: Arc<dyn riffdb_commit::AdministrationClock> =
            Arc::new(administration_clock);
        let event_consumers: Arc<dyn EventConsumerPort> = Arc::new(ServerEventConsumerPort::new(
            storage.clone(),
            database_id,
            Arc::clone(&administration_clock),
            &blocking,
        ));

        let conflicts: Arc<dyn ConflictManager> = match ShardedConflictManager::with_observer(
            ConflictManagerConfig::default(),
            conflict_observer,
        ) {
            Ok(conflicts) => Arc::new(conflicts),
            Err(source) => {
                return Err(cleanup_after_conflict_start_failure(
                    source,
                    blocking,
                    &notifications,
                ));
            }
        };
        let configured_coordinator_capacity = limits
            .max_coordinator_capacity()
            .map_or_else(p1_coordinator_workload_capacity, NonZeroU16::get);
        let coordinator_capacity =
            CoordinatorWorkloadCapacity::new(configured_coordinator_capacity)
                .expect("the validated coordinator workload capacity is nonzero");
        let coordinator = match RunningCommandCoordinator::start_with_telemetry(
            coordinator_capacity,
            coordinator_durability,
            storage.clone(),
            conflicts,
            Arc::new(admission_clock),
            Arc::new(identifiers.service_uuids()),
            administration_clock,
            Arc::new(authorization_clock),
            Arc::new(identifiers.provenance_ids()),
            Arc::new(commit_notifications),
            commit_telemetry,
        ) {
            Ok(coordinator) => coordinator,
            Err(source) => {
                return Err(cleanup_after_coordinator_start_failure(
                    source,
                    blocking,
                    &notifications,
                ));
            }
        };
        // The voter population is the control plane's applied voters, when
        // one is configured (ADR-0387 decision 8).
        let configured_voter_ids = crate::control_plane_host::voter_population();
        // Admission and release bound to the control plane, when one is
        // configured, at the epoch the store writes at (ADR-0387 decision 5).
        let control_admission = crate::control_plane_host::admission(
            storage
                .shared_read_ports()
                .observe_replication_source_progress_v3()
                .ok()
                .map(|progress| progress.history().lineage().leadership_epoch()),
        );
        // A store whose admission row is handed off at its epoch admits
        // nothing there again (ADR-0387 Amendment 2 item 1).
        if let Some(admission) = &control_admission {
            close_handed_off_admission(
                admission,
                riffdb_storage_api::ReplicationPrimaryAdmissionReadPort::read_replication_primary_admission(&storage.shared_read_ports()),
            );
        }
        // Bound at the writer before any executor is handed out: every
        // mutation of every caller is admitted there (ADR-0387 decision 5).
        if let Some(admission) = &control_admission {
            let _first = coordinator.bind_control_admission(Arc::clone(admission));
        }
        // The epoch step of this node's own `Continue` designation, written
        // through the coordinator and then admitted (ADR-0403 decision 3).
        let control_stepper = control_admission.clone().map(|admission| {
            let executor = coordinator.control_plane_executor();
            let stepper: crate::control_plane_host::EpochStepper = Arc::new(move |request| {
                let executor = executor.clone();
                let admission = Arc::clone(&admission);
                Box::pin(async move {
                    let receipt = executor
                        .reserve_capacity()
                        .await
                        .ok()?
                        .submit_epoch_step(request, Arc::clone(&admission))
                        .ok()?;
                    let outcome = receipt.completion().await;
                    #[cfg(feature = "test-fixtures")]
                    crate::control_plane_host::fixture::observe(&format!(
                        "epoch-step\t{:?}",
                        outcome.as_ref().map_err(|error| error.kind())
                    ));
                    let epoch = outcome.ok()?.stepped_epoch()?;
                    admission.set_data_epoch(epoch);
                    Some(epoch)
                })
            });
            stepper
        });
        // The registrar of every member and learner, which opens admission
        // at a designated epoch once each is registered (ADR-0410 decision 4).
        let control_registrar =
            control_admission
                .clone()
                .map(|admission| crate::control_plane_host::Registrar {
                    executor: coordinator.control_plane_executor(),
                    admission,
                });
        // `ADR-0380`: under quorum acknowledgement — or under a control plane,
        // where each epoch's replicated designation policy governs whether the
        // epoch is `Local` or `Quorum` — the source records follower cutover
        // reports and ships composed `C` while `Proposed`.
        let cutover_quorum = if replication_source.is_some() {
            match replication_quorum.commit_acknowledgement {
                crate::config::CommitAcknowledgementMode::Quorum {
                    required_followers,
                    timeout,
                } => {
                    let quorum = crate::cutover_quorum::CutoverQuorum::new(
                        crate::cutover_quorum::CutoverQuorumPolicy {
                            k: required_followers,
                            quorum_ack_timeout: timeout,
                            voters: configured_voter_ids.clone(),
                        },
                        crate::replication_source::IDLE_LIMIT.saturating_mul(2),
                        crate::cutover_quorum::CutoverQuorum::counting_sets_for(
                            storage.shared_read_ports(),
                            configured_voter_ids.clone(),
                        ),
                    );
                    if let Some(policy) = crate::control_plane_host::designation_policy() {
                        quorum.bind_designation_policy(policy);
                    }
                    Some(quorum)
                }
                crate::config::CommitAcknowledgementMode::Local
                    if crate::control_plane_host::hosted() =>
                {
                    let quorum = crate::cutover_quorum::CutoverQuorum::new(
                        crate::cutover_quorum::CutoverQuorumPolicy {
                            k: std::num::NonZeroU32::MIN,
                            quorum_ack_timeout: replication_quorum.quorum_ack_timeout(),
                            voters: configured_voter_ids.clone(),
                        },
                        crate::replication_source::IDLE_LIMIT.saturating_mul(2),
                        crate::cutover_quorum::CutoverQuorum::counting_sets_for(
                            storage.shared_read_ports(),
                            configured_voter_ids.clone(),
                        ),
                    );
                    if let Some(policy) = crate::control_plane_host::designation_policy() {
                        quorum.bind_designation_policy(policy);
                    }
                    Some(quorum)
                }
                crate::config::CommitAcknowledgementMode::Local => None,
            }
        } else {
            None
        };
        let replication_source = replication_source.map(|source| {
            let held_cutover_ports = storage.shared_read_ports();
            let held_cutover_maintenance = maintenance.storage();
            source
                .with_coordinator(coordinator.control_plane_executor())
                .with_cutover_quorum(cutover_quorum.clone())
                .with_latest_held_cutover(move || {
                    let slot = held_cutover_maintenance.read().ok()?;
                    let owner = slot.ordinary_ref().ok()?;
                    riffdb_storage_redb::RedbOnlineMigrationController::read_latest_held_cutover(
                        owner,
                        &held_cutover_ports,
                    )
                    .ok()
                    .flatten()
                })
        });
        // Taken after the source's builders: release, health and clean close
        // share the points the source counts (`ADR-0413` Amendment 1).
        let acknowledged_points = replication_source
            .as_ref()
            .map(crate::replication_source::PublishedReplicationSource::acknowledged_points);
        let hold_flush = replication_source
            .as_ref()
            .map(crate::replication_source::PublishedReplicationSource::hold_flush);
        if let (Some(quorum), Some(points)) = (&cutover_quorum, &acknowledged_points) {
            quorum.bind_acknowledged_points(Arc::clone(points));
        }
        // The registration maintenance step judges budgets from the same
        // points health does (`ADR-0413` Amendment 1 decision 5).
        let registration_counting = acknowledged_points.as_ref().map(|points| {
            let shared = storage.shared_read_ports();
            shared.bind_counted_acknowledgements(Arc::clone(points) as _);
            shared
        });
        // `ADR-0380` decisions 5 and 8: a proposal freezes the hold rows of
        // every acknowledgement mode, not only a quorum primary's.
        let hold_rows = replication_source
            .as_ref()
            .map(crate::replication_source::PublishedReplicationSource::hold_rows);
        let empty_projection_registry = ProjectionSchemaRegistry::new(Vec::new())
            .expect("the empty checked projection registry is valid");
        let projection_notifier = ProjectionNotifier::from_registry(&empty_projection_registry);
        let projection_worker =
            match RunningProjectionWorker::start(storage.clone(), projection_notifier.clone()) {
                Ok(worker) => worker,
                Err(source) => {
                    return Err(cleanup_after_projection_start_failure(
                        source,
                        coordinator,
                        blocking,
                        &notifications,
                    ));
                }
            };
        let projection_status = projection_worker.status();

        let columnar_runtime = match ColumnarRuntime::open_prepared(
            storage.clone(),
            columnar_bindings,
            &projections_root,
            retained_metadata.history_incarnation(),
            server_generation.bytes(),
            clocks.columnar_replay(),
        ) {
            Ok(runtime) => runtime,
            Err(source) => {
                return Err(cleanup_after_columnar_registration_failure(
                    source,
                    projection_worker,
                    coordinator,
                    blocking,
                    &notifications,
                ));
            }
        };
        let columnar_lifecycle = columnar_runtime.lifecycle_observation();
        crate::startup_census::record_columnar_lifecycle(
            columnar_lifecycle.cold_sources(),
            columnar_lifecycle.activations(),
            columnar_lifecycle.population_passes(),
        );
        let columnar_worker = match RunningColumnarWorker::start(
            Arc::clone(&columnar_runtime),
            Some(observability.metrics().clone()),
        ) {
            Ok(worker) => worker,
            Err(source) => {
                return Err(cleanup_after_columnar_start_failure(
                    source,
                    projection_worker,
                    coordinator,
                    blocking,
                    &notifications,
                ));
            }
        };
        // Columnar apply readiness folds into aggregate operational health.
        let columnar_status = columnar_worker.status();
        let retention_columnar_runtime = Arc::clone(&columnar_runtime);
        let columnar_adapter = Arc::new(ServerColumnarProjectionPort::new(columnar_runtime));
        let columnar: Arc<dyn ColumnarProjectionPort> = columnar_adapter.clone();
        let columnar_admission: Arc<dyn riffdb_service::ColumnarAdmissionPort> =
            columnar_adapter.clone();
        let vector_projection: Arc<dyn riffdb_service::VectorProjectionPort> = columnar_adapter;
        let cursor_clock: Arc<dyn CursorMonotonicClock> =
            Arc::new(ProductionCursorMonotonicClock::new());
        let initial_exact_generation = exact_generation_from_process(&server_generation);
        let exact_runtime = match ExactTextRuntime::open(
            catalog_adapter.provider_source(storage.projection_reads()),
            &projections_root,
            retained_metadata.history_incarnation(),
            initial_exact_generation,
            Arc::clone(&cursor_clock),
        ) {
            Ok(runtime) => runtime,
            Err(source) => {
                return Err(cleanup_after_exact_runtime_failure(
                    source,
                    columnar_worker,
                    projection_worker,
                    coordinator,
                    blocking,
                    &notifications,
                ));
            }
        };
        let exact_worker = match RunningExactTextWorker::start(Arc::clone(&exact_runtime)) {
            Ok(worker) => worker,
            Err(source) => {
                return Err(cleanup_after_exact_worker_failure(
                    source,
                    columnar_worker,
                    projection_worker,
                    coordinator,
                    blocking,
                    &notifications,
                ));
            }
        };
        let exact_text: Arc<dyn ExactTextProjectionPort> = exact_runtime.clone();
        let exact_predicate: Arc<dyn ExactPredicateProjectionPort> = exact_runtime.clone();
        let long_pattern: Arc<dyn LongPatternProjectionPort> = exact_runtime.clone();
        let tokenized_text: Arc<dyn TokenizedTextProjectionPort> = exact_runtime;

        let executors = ServiceExecutors::new(
            coordinator.administration_audit_executor(),
            coordinator.control_plane_executor(),
            coordinator.command_executor(),
            coordinator
                .command_idempotency_inspector(Arc::clone(&idempotency_digests))
                .with_direct_repository(Arc::new(storage.clone())),
        );
        let diagnostics = Arc::new(ProductionObservabilityDiagnostics::new(
            runtime.clone(),
            observability.clone(),
        ));
        let projection: Arc<dyn ProjectionQueryPort> = Arc::new(ServerProjectionQueryPort::new(
            storage.clone(),
            projection_notifier,
            &blocking,
        ));
        let outbox = Arc::new(ServerOutboxStatusPort::new(storage.clone(), &blocking));
        // ADR-0182/ADR-0203: the background scrub's process-local status is
        // shared by its worker and the authenticated health it reports into.
        let scrub_status = crate::scrub_worker::BackgroundScrubStatus::new();
        let archive_status = crate::archive_worker::ArchiveWorkersStatus::new();
        let source_worker_status = crate::source_worker::SourceWorkerStatus::new();
        let operational: Arc<dyn OperationalStatusPort> = Arc::new(
            ProductionOperationalStatusPort::new_with_vector_storage(
                allocator_capacity,
                runtime.clone(),
                notifications.clone(),
                outbox_health.clone(),
                projection_status,
                columnar_status,
                storage.clone(),
            )
            .with_storage_scrub(scrub_status.clone())
            .with_archive_status(archive_status.clone())
            .with_source_worker_status(source_worker_status.clone())
            .with_promotion_receipt_finding(maintenance.promotion_receipt_finding())
            .with_replication_counting(
                replication_observations,
                configured_voter_ids.clone(),
                acknowledged_points
                    .clone()
                    .map(|points| (storage.shared_read_ports(), points)),
                &blocking,
            ),
        );
        let health: Arc<dyn ServiceHealthHooks> = Arc::new(
            ProductionObservabilityHealthHooks::new(runtime.clone(), observability.clone()),
        );
        // A failed ADR-0182 background scrub records an internal incident and
        // degrades Storage through its health member; the production health
        // hooks are only its fail-closed fallback without an incident identity.
        let retention_failure = crate::retention_worker::RetentionLaneFailureSinks {
            incident_ids: Arc::clone(&incident_ids),
            diagnostics: Arc::clone(&diagnostics) as Arc<dyn ServiceDiagnostics>,
            observability: Some(Arc::clone(&observability)),
        };
        let scrub_failure = crate::scrub_worker::ScrubFailureSinks {
            incident_ids: Arc::clone(&incident_ids),
            diagnostics: Arc::clone(&diagnostics) as Arc<dyn ServiceDiagnostics>,
            health: Arc::clone(&health),
        };
        let service_spawner: Arc<dyn ServiceJobSpawner> = Arc::new(spawner.clone());
        let deadline_scheduler: Arc<dyn RequestDeadlineScheduler> =
            Arc::new(TokioRequestDeadlineScheduler);
        let cursor_tokens: Arc<dyn CursorTokenGenerator> =
            Arc::new(ProductionCursorTokenGenerator::new());
        let cutover_publication =
            maintenance.publish_cutover_quorum(cutover_quorum.clone(), storage.shared_read_ports());
        let migration = maintenance.migration_coordinator(&blocking, storage.clone());
        let offline_maintenance = maintenance.coordinator(&blocking);
        let installation = Arc::new(ServerApplicationInstallationCoordinator::new(
            storage.clone(),
            maintenance.installation_migration_receipts(),
            &blocking,
        ));
        let application_export = Arc::new(ServerApplicationExportCoordinator::new(
            storage.clone(),
            &blocking,
            clocks.application_export(),
        ));
        let application_reimport = Arc::new(ServerApplicationReimportCoordinator::new(
            storage.clone(),
            &blocking,
        ));
        let saga_notify = Arc::new(crate::saga_worker::SagaWorkNotification::new());
        let saga_coordinator = Arc::new(crate::saga_worker::ServerSagaCoordinator::new(
            storage.clone(),
            &blocking,
            Arc::clone(&saga_notify),
            crate::saga_worker::SagaStepIdentityResolver {
                database_id,
                environment: environment.clone(),
                digests: Arc::clone(&idempotency_digests),
            },
        ));
        let saga_clock = clocks.authorization();
        let saga_worker_id = server_generation.bytes();
        // Retained for the bounded journal/checkpoint/lifecycle close ceremony.
        let shutdown_storage = storage.clone();
        let demotion_policy = Arc::clone(&policy);
        let demotion_environment = environment.clone();
        let providers = ServiceProviders::new(
            catalog,
            policy,
            authoritative,
            projection,
            Some(outbox),
            operational,
            token_issuer,
            incident_ids,
            Arc::clone(&diagnostics) as Arc<dyn ServiceDiagnostics>,
            observability.clone() as Arc<dyn ServiceTelemetry>,
            health,
            service_spawner,
            deadline_scheduler,
            cursor_tokens,
            cursor_clock,
        )
        .with_query_executor(Arc::new(storage.query_executor()))
        .with_contextual_causation(
            riffdb_service::ContextualCausationTokenCodec::from_provider(Arc::clone(
                &capability_keys,
            )
                as Arc<dyn riffdb_service::ContextualCausationMacProvider>),
        )
        .with_query_modules(query_modules)
        .with_reactive_modules(reactive_modules)
        .with_event_consumers(event_consumers, consumer_clock, event_lease_tokens)
        .with_live_query_clock(live_query_clock)
        .with_columnar(columnar)
        .with_columnar_admission(columnar_admission)
        .with_exact_text(exact_text)
        .with_long_pattern(long_pattern)
        .with_exact_predicate(exact_predicate)
        .with_tokenized_text(tokenized_text)
        .with_vector_projection(vector_projection)
        .with_offline_maintenance(offline_maintenance)
        .with_promotion_receipt_loss_acknowledgement(
            maintenance.promotion_receipt_loss_acknowledgement(&blocking),
        )
        .with_contract_migration(migration)
        .with_application_installation(installation)
        .with_storage_capacity_reporter(Arc::new(
            crate::storage_capacity_log::StorageCapacityLog::new(database_alias.clone()),
        ));
        // ADR-0387 decision 12: the cluster operator surface, on a node that
        // hosts a control plane, running or awaiting `cluster init`, and
        // serves as a source.
        let (providers, primary_progress) = match replication_source.as_ref() {
            Some(source) if crate::control_plane_host::hosted() => {
                let guard = crate::control_plane_host::publish_primary_progress(
                    crate::control_plane_host::PrimaryReleaseProgress {
                        storage: storage.clone(),
                        points: source.acknowledged_points(),
                        acknowledgements: source.subscribe_acknowledgements(),
                    },
                );
                let providers = providers.with_cluster_administration(Arc::new(
                    crate::cluster_administration::ClusterAdministration::new(
                        crate::cluster_administration::ReleaseBarrier::new(
                            storage.clone(),
                            source.acknowledged_points(),
                            Some(source.subscribe_acknowledgements()),
                            replication_quorum.quorum_ack_timeout(),
                            maintenance.membership_cutover_settler(storage.clone()),
                        ),
                        maintenance.control_store_initialiser(storage.clone()),
                        coordinator.control_plane_executor(),
                    ),
                ));
                (providers, Some(guard))
            }
            _ => (providers, None),
        };
        let providers = providers
            .with_application_export(application_export)
            .with_application_reimport(application_reimport)
            .with_saga_coordinator(saga_coordinator)
            .with_proposal_audit(Arc::new(proposal_audit.clone()));
        let disk_paths = crate::config::DatabaseDiskPaths::new(
            database_path.clone(),
            projections_root.clone(),
            outbox_destination
                .as_ref()
                .and_then(|outbox| outbox.directory().map(std::path::Path::to_path_buf)),
            Some(backup_root.clone()),
        );
        let resource_governor = Arc::new(crate::config::ServerDatabaseResourceGovernor::new(
            limits,
            disk_paths.clone(),
        ));
        let providers = providers.with_resource_admission(Arc::clone(&resource_governor)
            as Arc<dyn riffdb_service::DatabaseResourceAdmissionPort>);
        let identity = ServiceIdentity::new(
            database_id,
            environment.clone(),
            AgentSessionAdmissionPolicy::Discard,
            retained_metadata.history_incarnation(),
        )
        .with_authorization_diagnostics(authorization_diagnostics);
        let service = Arc::new(activator.activate(identity, process, executors, providers));
        let follower_ack_receiver = replication_source
            .as_ref()
            .map(crate::replication_source::PublishedReplicationSource::subscribe_acknowledgements);
        let offline_acknowledged_points = acknowledged_points.clone();
        let offline_ack_receiver = follower_ack_receiver.clone();
        let replication_service = replication_source.map(|source| {
            Arc::new(riffdb_service::ReplicationService::new(
                service.as_ref().clone(),
                Arc::new(source),
            )) as Arc<dyn riffdb_service::ReplicationApplication>
        });
        let promotion_retry = match promotion_record {
            Some(record) => {
                let mut svc = riffdb_service::SourcePromotionRetryService::new(
                    service.as_ref().clone(),
                    record.clone(),
                );
                if record.attempt().request().lossless_switchover() {
                    let (_, bytes) =
                        match riffdb_storage_redb::encode_committed_promotion_anchor_receipt(
                            &record,
                        ) {
                            Ok(encoded) => encoded,
                            Err(_) => {
                                let _ = cleanup_unpublished_graph(
                                    exact_worker,
                                    columnar_worker,
                                    projection_worker,
                                    coordinator,
                                    blocking,
                                    &notifications,
                                );
                                return Err(ProductionGraphBuildError::CurrentView);
                            }
                        };
                    svc = svc.with_handoff_promotion_receipt(bytes);
                }
                Some(Arc::new(svc) as Arc<dyn riffdb_service::FollowerPromotionApplication>)
            }
            None => None,
        };
        let demotion_service = demotion.map(|controller| {
            Arc::new(riffdb_service::PrimaryDemotionService::new(
                database_id,
                demotion_environment,
                demotion_policy,
                controller,
            )) as Arc<dyn riffdb_service::PrimaryDemotionApplication>
        });
        let production_service = Arc::new(
            crate::lifecycle_service::ProductionApplicationService::new(
                service.clone(),
                storage.clone(),
                idempotency_digests,
                database_id,
                environment,
            )
            .with_commit_quorum(
                replication_quorum.commit_acknowledgement,
                follower_ack_receiver,
            )
            .with_acknowledged_points(acknowledged_points)
            .with_designation_policy(
                crate::control_plane_host::designation_policy(),
                replication_quorum.quorum_ack_timeout(),
            )
            .with_quorum_voters(crate::control_plane_host::quorum_configurations())
            .with_control_admission(
                control_admission
                    .clone()
                    .map(|admission| (admission, crate::control_plane_host::release_gate())),
            )
            .with_migration(service.clone())
            .with_reimport(service.clone()),
        );
        let application_service: Arc<dyn ApplicationService> = production_service.clone();
        let migration_service: Arc<dyn ContractMigrationApplication> = production_service.clone();
        let export_service: Arc<dyn ApplicationExportApplication> = service.clone();
        let reimport_service: Arc<dyn ApplicationReimportApplication> = production_service;
        let raw_service = Some(service.clone());
        let saga_service = service;

        if let Err(source) = lifecycle.install_activated_with_telemetry(
            application_service,
            security,
            server_generation,
            retained_metadata.history_incarnation(),
            startup_lifecycle,
            allocator_capacity,
            Some(observability.clone() as Arc<dyn ServiceTelemetry>),
        ) {
            lifecycle.stop();
            let cleanup = cleanup_unpublished_graph(
                exact_worker,
                columnar_worker,
                projection_worker,
                coordinator,
                blocking,
                &notifications,
            );
            return Err(ProductionGraphBuildError::Activation { source, cleanup });
        }
        if let Err(source) = lifecycle.install_contract_migration(migration_service) {
            lifecycle.stop();
            let cleanup = cleanup_unpublished_graph(
                exact_worker,
                columnar_worker,
                projection_worker,
                coordinator,
                blocking,
                &notifications,
            );
            return Err(ProductionGraphBuildError::Activation { source, cleanup });
        }
        if let Err(source) = lifecycle.install_application_export(export_service) {
            lifecycle.stop();
            let cleanup = cleanup_unpublished_graph(
                exact_worker,
                columnar_worker,
                projection_worker,
                coordinator,
                blocking,
                &notifications,
            );
            return Err(ProductionGraphBuildError::Activation { source, cleanup });
        }
        if let Err(source) = lifecycle.install_application_reimport(reimport_service) {
            lifecycle.stop();
            let cleanup = cleanup_unpublished_graph(
                exact_worker,
                columnar_worker,
                projection_worker,
                coordinator,
                blocking,
                &notifications,
            );
            return Err(ProductionGraphBuildError::Activation { source, cleanup });
        }
        if let Some(replication_service) = replication_service
            && let Err(source) = lifecycle.install_replication(replication_service)
        {
            lifecycle.stop();
            let cleanup = cleanup_unpublished_graph(
                exact_worker,
                columnar_worker,
                projection_worker,
                coordinator,
                blocking,
                &notifications,
            );
            return Err(ProductionGraphBuildError::Activation { source, cleanup });
        }
        if let Some(promotion_retry) = promotion_retry
            && let Err(source) = lifecycle.install_promotion(promotion_retry)
        {
            lifecycle.stop();
            let cleanup = cleanup_unpublished_graph(
                exact_worker,
                columnar_worker,
                projection_worker,
                coordinator,
                blocking,
                &notifications,
            );
            return Err(ProductionGraphBuildError::Activation { source, cleanup });
        }
        if let Some(demotion_service) = demotion_service
            && let Err(source) = lifecycle.install_demotion(demotion_service)
        {
            lifecycle.stop();
            let cleanup = cleanup_unpublished_graph(
                exact_worker,
                columnar_worker,
                projection_worker,
                coordinator,
                blocking,
                &notifications,
            );
            return Err(ProductionGraphBuildError::Activation { source, cleanup });
        }
        // The control plane reports the store's durable history itself: a
        // designation's anchor must be the tail its epoch step succeeds,
        // which a publication can trail (ADR-0403 decision 3).
        let control_reads = storage.shared_read_ports();
        let handoff_reads = storage.shared_read_ports();
        let prepared_maintenance = maintenance.storage();
        let prepared_drainer_maintenance = maintenance.clone();
        let control_binding = crate::control_plane_host::attach(
            &lifecycle,
            control_policy,
            Arc::new(move || {
                control_reads
                    .observe_replication_source_progress_v3()
                    .ok()
                    .map(|progress| progress.history())
            }),
            control_stepper,
            None,
            control_registrar,
            Some(Arc::new(move || {
                let history = handoff_reads
                    .observe_replication_source_progress_v3()
                    .ok()?
                    .history();
                let row = riffdb_storage_api::ReplicationPrimaryAdmissionReadPort::read_replication_primary_admission(&handoff_reads).ok()?;
                row.handoff()
                    .filter(|handoff| handoff.lineage() == history.lineage())
                    .map(|handoff| handoff.handoff())
            })),
            Some(Arc::new(
                move |history: &riffdb_storage_api::ChangelogHistoryStateV3| {
                    let slot = prepared_maintenance.try_read().ok()?;
                    let owner = slot.ordinary_ref().ok()?;
                    let (_, sidecar) = riffdb_storage_redb::RedbOnlineMigrationController::read_proposed_or_activating_cutover(owner)
                        .ok()??;
                    (sidecar.cutover().predecessor() == history.tail()).then(|| {
                        riffdb_replication::ControlPreparedCutoverRank {
                            attempt: sidecar.attempt().get(),
                            cutover_hash: sidecar.cutover().position().history_hash(),
                        }
                    })
                },
            )),
            Some(Arc::new(move || {
                let maintenance = prepared_drainer_maintenance.clone();
                Box::pin(async move {
                    let receiver = maintenance.request_primary_prepared_drain()?;
                    receiver.await.ok()?
                })
            })),
        );
        // ADR-0380 decision 14: a promoted or re-designated primary whose
        // store is at `C` with a durable `RDBOMPV1` prepared marker still
        // present refuses all application requests until `min(K, |S|)` members
        // of every counting set of its own epoch are prepared or have applied
        // `C` under that epoch.
        let prepared_cutover_hold = {
            let marker = riffdb_storage_redb::read_active_follower_prepared_marker(&database_path)
                .ok()
                .flatten();
            let current_tail = storage
                .shared_read_ports()
                .observe_replication_source_progress_v3()
                .ok()
                .map(|progress| progress.history().tail());
            match (marker, current_tail) {
                (Some(marker), Some(tail))
                    if tail.sequence() >= marker.cutover().position().sequence() =>
                {
                    let designation_policy = crate::control_plane_host::designation_policy();
                    let local_immediate = designation_policy.is_none()
                        && matches!(
                            replication_quorum.commit_acknowledgement,
                            crate::config::CommitAcknowledgementMode::Local
                        );
                    if local_immediate {
                        let _ = riffdb_storage_redb::discard_follower_prepared_marker(
                            &database_path,
                            marker.operation_id(),
                        );
                        None
                    } else {
                        if let Some(quorum) = cutover_quorum.as_ref() {
                            quorum.set_unheld_cutover_active(true);
                        }
                        let _ = lifecycle
                            .maintenance()
                            .mark_migration_awaiting_quorum(marker.operation_id());
                        Some(
                            crate::prepared_cutover_hold::PreparedCutoverHoldGuard::spawn(
                                crate::prepared_cutover_hold::PreparedCutoverHoldInputs {
                                    database_path: database_path.clone(),
                                    marker,
                                    storage: storage.shared_read_ports(),
                                    commit_acknowledgement: replication_quorum
                                        .commit_acknowledgement,
                                    voters: configured_voter_ids.clone(),
                                    designation_policy,
                                    acknowledged_points: offline_acknowledged_points.clone(),
                                    follower_ack_receiver: offline_ack_receiver.clone(),
                                    cutover_quorum: cutover_quorum.clone(),
                                    maintenance_lifecycle: lifecycle.maintenance(),
                                },
                            ),
                        )
                    }
                }
                _ => None,
            }
        };
        let offline_cutover_activation = match offline_cutover_hold {
            Some(pending) => {
                let edge = match riffdb_storage_api::CatalogRepository::read_contract_migration_edge(
                    &storage.shared_read_ports(),
                    pending.parent_bundle_hash,
                ) {
                    Ok(Some(edge)) => edge,
                    _ => {
                        drop(control_binding);
                        drop(primary_progress);
                        drop(cutover_publication);
                        lifecycle.stop();
                        let _ = cleanup_unpublished_graph(
                            exact_worker,
                            columnar_worker,
                            projection_worker,
                            coordinator,
                            blocking,
                            &notifications,
                        );
                        return Err(ProductionGraphBuildError::CurrentView);
                    }
                };
                Some(
                    crate::offline_cutover_hold::OfflineCutoverActivationGuard::spawn(
                        crate::offline_cutover_hold::OfflineCutoverActivationInputs {
                            target: crate::offline_cutover_hold::OfflineCutoverTarget {
                                operation_id: pending.operation_id,
                                administration_sequence: edge.migration().administration_sequence(),
                            },
                            storage: storage.shared_read_ports(),
                            commit_acknowledgement: replication_quorum.commit_acknowledgement,
                            voters: configured_voter_ids.clone(),
                            designation_policy: crate::control_plane_host::designation_policy(),
                            quorum_configurations: crate::control_plane_host::quorum_configurations(
                            ),
                            acknowledged_points: offline_acknowledged_points,
                            follower_ack_receiver: offline_ack_receiver,
                            maintenance_lifecycle: lifecycle.maintenance(),
                            maintenance: maintenance.clone(),
                        },
                    ),
                )
            }
            None => None,
        };
        let lifecycle_for_hosted: Arc<dyn riffdb_api_grpc::GrpcLifecycleRoute> = lifecycle.clone();
        let hosted_service: Arc<dyn ApplicationService> =
            Arc::new(LifecycleApplicationService::new(lifecycle_for_hosted));

        let mut saga_worker = match crate::saga_worker::RunningSagaWorker::start(
            storage.clone(),
            saga_service,
            saga_clock,
            saga_worker_id,
            saga_notify,
            control_admission.clone(),
        ) {
            Ok(worker) => worker,
            Err(source) => {
                lifecycle.stop();
                let cleanup = cleanup_unpublished_graph(
                    exact_worker,
                    columnar_worker,
                    projection_worker,
                    coordinator,
                    blocking,
                    &notifications,
                );
                return Err(ProductionGraphBuildError::SagaWorker { source, cleanup });
            }
        };
        let mut archive_workers = crate::archive_worker::RunningArchiveWorkers::start(
            archives,
            backup_root,
            archive_publications,
            archive_engine_custody,
        );
        archive_workers.register_status(&archive_status);
        let mut registration_worker =
            crate::replication_registration_worker::RunningRegistrationMaintenance::start(
                registration_publications,
                registration_counting,
                coordinator.control_plane_executor(),
            );
        // ADR-0182 Decision 3: after readiness the server starts one
        // background scrub driving the complete exact-end validation over a
        // least-authority MVCC reader. It holds no mutation lease, advances
        // under its rows-per-step bound, and is cancelled by shutdown.
        let (mut scrub_worker, retention_validation_inputs) = {
            let capability_inventory =
                match riffdb_storage_api::ReadableCapabilityDigestInventory::new(
                    capability_keys
                        .readable_key_ids()
                        .map(ReadableDigestKey::v1)
                        .collect(),
                ) {
                    Ok(inventory) => inventory,
                    Err(source) => {
                        lifecycle.stop();
                        registration_worker.shutdown();
                        saga_worker.shutdown();
                        archive_workers.shutdown();
                        let _ = cleanup_unpublished_graph(
                            exact_worker,
                            columnar_worker,
                            projection_worker,
                            coordinator,
                            blocking,
                            &notifications,
                        );
                        return Err(ProductionGraphBuildError::ReadableIdempotencyDigests(
                            source,
                        ));
                    }
                };
            let scrub_inputs = riffdb_storage_api::StartupValidationInputs::new(
                scrub_authorization_time,
                capability_inventory,
                scrub_idempotency_digests,
            );
            let worker = match crate::scrub_worker::RunningScrubWorker::start(
                storage.shared_read_ports(),
                scrub_inputs.clone(),
                scrub_status,
                scrub_failure,
            ) {
                Ok(worker) => worker,
                Err(_) => {
                    lifecycle.stop();
                    registration_worker.shutdown();
                    saga_worker.shutdown();
                    archive_workers.shutdown();
                    let _ = cleanup_unpublished_graph(
                        exact_worker,
                        columnar_worker,
                        projection_worker,
                        coordinator,
                        blocking,
                        &notifications,
                    );
                    return Err(ProductionGraphBuildError::CurrentView);
                }
            };
            (worker, scrub_inputs)
        };
        // ADR-0182 sections 6 and 7: the online retention lane, driven only
        // by this database's configuration. Its handle runs retention steps
        // and nothing else, each one queued on the sole ordered writer.
        let online_retention_lane = match storage.online_retention_lane() {
            Ok(lane) => lane,
            Err(_) => {
                lifecycle.stop();
                let _ = scrub_worker.shutdown();
                registration_worker.shutdown();
                saga_worker.shutdown();
                archive_workers.shutdown();
                let _ = cleanup_unpublished_graph(
                    exact_worker,
                    columnar_worker,
                    projection_worker,
                    coordinator,
                    blocking,
                    &notifications,
                );
                return Err(ProductionGraphBuildError::CurrentView);
            }
        };
        let retention_lane =
            match crate::retention_worker::RunningRetentionLane::start_with_columnar(
                retention,
                online_retention_lane,
                retention_failure,
                retention_validation_inputs,
                Some(retention_columnar_runtime),
            ) {
                Ok(lane) => lane,
                Err(_) => {
                    lifecycle.stop();
                    let _ = scrub_worker.shutdown();
                    registration_worker.shutdown();
                    saga_worker.shutdown();
                    archive_workers.shutdown();
                    let _ = cleanup_unpublished_graph(
                        exact_worker,
                        columnar_worker,
                        projection_worker,
                        coordinator,
                        blocking,
                        &notifications,
                    );
                    return Err(ProductionGraphBuildError::CurrentView);
                }
            };
        let mut retention_lane = retention_lane;
        // ADR-0392 Decisions 1-4: designated-primary authoritative projection
        // source publication and D10 collection worker under the shared pacing
        // owner. Followers never build RunningProductionGraph and never run this.
        let source_worker = match crate::source_worker::RunningSourceWorker::start_with_status(
            storage.shared_read_ports(),
            &database_path,
            source_worker_status,
        ) {
            Ok(worker) => worker,
            Err(_) => {
                lifecycle.stop();
                let _ = retention_lane.shutdown();
                let _ = scrub_worker.shutdown();
                registration_worker.shutdown();
                saga_worker.shutdown();
                archive_workers.shutdown();
                let _ = cleanup_unpublished_graph(
                    exact_worker,
                    columnar_worker,
                    projection_worker,
                    coordinator,
                    blocking,
                    &notifications,
                );
                return Err(ProductionGraphBuildError::CurrentView);
            }
        };
        let outbox_worker = outbox_destination.map(|config| {
            crate::outbox_worker::RunningLocalOutbox::start(
                config,
                storage.clone(),
                clocks.outbox(),
                database_id,
                std::num::NonZeroU64::new(retained_metadata.history_incarnation())
                    .expect("validated nonzero history incarnation"),
                outbox_health,
                control_admission.clone(),
            )
        });
        let telemetry_descriptor = crate::telemetry_exporter::DatabaseMetricsDescriptor {
            alias: database_alias.clone(),
            role: crate::telemetry_exporter::DatabaseServingRole::Primary,
            disk_paths,
            max_storage_bytes: limits.max_storage_bytes().map(std::num::NonZeroU64::get),
            observability: Some(Arc::clone(&observability)),
        };
        let telemetry_exporter =
            crate::telemetry_exporter::RunningTelemetryExporter::start_for_database(
                Arc::clone(&observability),
                database_path,
                telemetry_descriptor,
                metrics_listen_address,
                telemetry_flight_recorder_path,
                telemetry_flight_interval,
                telemetry_push,
            );
        Ok(RunningProductionGraph {
            offline_cutover_activation,
            prepared_cutover_hold,
            control_binding,
            primary_progress,
            cutover_publication: Some(cutover_publication),
            raw_service,
            registration_worker,
            saga_worker,
            archive_workers,
            lifecycle,
            spawner,
            notifications,
            hosted_authenticator: authenticator,
            application_authentication,
            hosted_authentication,
            hosted_service,
            hosted_request_ids,
            mcp_telemetry,
            observability,
            replication_publisher,
            storage: shutdown_storage,
            scrub_worker,
            retention_lane,
            source_worker,
            outbox_worker,
            resource_governor,
            telemetry_exporter,
            exact_worker: Some(exact_worker),
            columnar_worker: Some(columnar_worker),
            projection_worker: Some(projection_worker),
            coordinator: Some(coordinator),
            blocking: Some(blocking),
            quiesced_for_cutover: None,
            cutover_quorum,
            hold_rows,
            proposal_audit,
            hold_flush,
        })
    }
}

fn recover_outbox(
    storage: SharedRedbOperationalPorts,
    mut clock: crate::clocks::ServerOutboxClock,
) -> OutboxRecoveryReadiness {
    let mut failpoints = NoOutboxFailpoints;
    let mut telemetry = NoOutboxTelemetry;
    match RecoveringOutbox::after_authoritative_readiness(storage).recover(
        &server_outbox_recovery_policy(),
        &mut clock,
        &mut failpoints,
        &mut telemetry,
    ) {
        OutboxRecoveryResult::Ready { .. } => OutboxRecoveryReadiness::Ready,
        OutboxRecoveryResult::Degraded { .. } => OutboxRecoveryReadiness::Degraded,
    }
}

fn exact_generation_from_process(
    generation: &ServerGenerationV1,
) -> riffdb_types::ProjectionGeneration {
    let bytes = generation.bytes();
    let first = u64::from_be_bytes(bytes[..8].try_into().expect("fixed process generation"));
    let second = u64::from_be_bytes(bytes[8..].try_into().expect("fixed process generation"));
    riffdb_types::ProjectionGeneration::new(first ^ second)
        .unwrap_or_else(riffdb_types::ProjectionGeneration::first)
}

fn server_outbox_recovery_policy() -> DeliveryPolicy {
    let destination = OutboxDestinationIdV1::new("server/no-destination-recovery")
        .expect("static recovery destination identity is valid");
    let timeout = NonZeroU32::new(5).expect("static timeout is nonzero");
    let lease = NonZeroU32::new(10).expect("static lease is nonzero");
    let attempts = NonZeroU32::new(32).expect("static attempt bound is nonzero");
    let retry_delays = vec![NonZeroU32::MIN; 31];
    let scan_limit =
        OutboxPageLimit::new(NonZeroU16::new(500).expect("static page limit is nonzero"))
            .expect("static page limit is bounded");
    DeliveryPolicy::new(
        destination,
        timeout,
        lease,
        attempts,
        retry_delays,
        scan_limit,
    )
    .expect("static recovery policy is valid")
}

impl fmt::Debug for ProductionGraphBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ProductionGraphBuilder([CHECKED_INPUTS])")
    }
}

/// Owning guard for every thread, service job, and process-local authority in P1.
#[must_use = "the production graph must be explicitly shut down and joined"]
pub(crate) struct RunningProductionGraph {
    /// Background waiter lifting an offline cutover quorum activation hold
    /// (`ADR-0380` decision 20), aborted first on shutdown.
    offline_cutover_activation: Option<crate::offline_cutover_hold::OfflineCutoverActivationGuard>,
    /// Background waiter lifting a new-epoch unheld-`C` activation hold
    /// (`ADR-0380` decision 14), aborted first on shutdown.
    prepared_cutover_hold: Option<crate::prepared_cutover_hold::PreparedCutoverHoldGuard>,
    /// This graph's binding to the control plane, released first as the
    /// graph stops so the plane keeps no handle on its store.
    control_binding: Option<crate::control_plane_host::ControlGraphBinding>,
    /// Releases this generation's `PRIMARY_PROGRESS` handle on shutdown so no
    /// `RedbSharedPorts` clone outlives the graph.
    primary_progress: Option<crate::control_plane_host::PrimaryProgressGuard>,
    /// This graph's follower quorum as the maintenance controller publishes
    /// it, withdrawn with the control binding so the controller, which
    /// outlives the graph, keeps no handle on its store.
    cutover_publication: Option<crate::maintenance_adapter::CutoverQuorumPublication>,
    raw_service: Option<Arc<riffdb_service::RiffDbService>>,
    registration_worker: crate::replication_registration_worker::RunningRegistrationMaintenance,
    saga_worker: crate::saga_worker::RunningSagaWorker,
    archive_workers: crate::archive_worker::RunningArchiveWorkers,
    lifecycle: Arc<ProductionLifecycleRoute>,
    spawner: SupervisedServiceJobSpawner,
    notifications: FirstCommitNotificationHub,
    hosted_authenticator: Arc<dyn CredentialAuthenticator>,
    application_authentication: AuthenticationContext,
    hosted_authentication: Option<AuthenticationContext>,
    hosted_service: Arc<dyn ApplicationService>,
    hosted_request_ids: ServerRequestIdSource,
    mcp_telemetry: Arc<dyn McpTelemetry>,
    observability: Arc<Observability>,
    replication_publisher: Option<Arc<crate::replication_publication::ReplicationPublication>>,
    /// Activated storage retained for the bounded graceful-close ceremony.
    storage: SharedRedbOperationalPorts,
    scrub_worker: crate::scrub_worker::RunningScrubWorker,
    retention_lane: crate::retention_worker::RunningRetentionLane,
    source_worker: crate::source_worker::RunningSourceWorker,
    outbox_worker: Option<crate::outbox_worker::RunningLocalOutbox>,
    resource_governor: Arc<crate::config::ServerDatabaseResourceGovernor>,
    telemetry_exporter: crate::telemetry_exporter::RunningTelemetryExporter,
    exact_worker: Option<RunningExactTextWorker>,
    columnar_worker: Option<RunningColumnarWorker>,
    projection_worker: Option<RunningProjectionWorker>,
    coordinator: Option<RunningCommandCoordinator>,
    blocking: Option<BlockingPortDriver>,
    quiesced_for_cutover: Option<QuiescedCutoverState>,
    /// The contract cutover quorum of a quorum-acknowledging primary
    /// (`ADR-0380` decisions 1, 2 and 10); `None` when the cutover is held
    /// at once (local acknowledgement or no replication source).
    cutover_quorum: Option<Arc<crate::cutover_quorum::CutoverQuorum>>,
    /// The hold-row freeze a proposal takes whenever this generation serves
    /// a replication source, whatever its acknowledgement mode (`ADR-0380`
    /// decisions 5 and 8); `None` without a replication source.
    hold_rows: Option<Arc<crate::cutover_quorum::HoldRowGate>>,
    /// The write-ahead routing of stream audits while a proposal is open
    /// (`ADR-0380` decision 6).
    proposal_audit: crate::proposal_audit::ProposalAuditDiversion,
    /// The clean-close persisted advance of each follower hold (`ADR-0413`
    /// Amendment 1 decision 3); `None` without a replication source.
    hold_flush: Option<crate::replication_source::HoldFlush>,
}

struct QuiescedCutoverState {
    exact: Option<ExactTextWorkerShutdownError>,
    columnar: Option<ColumnarWorkerShutdownError>,
    columnar_shutdown: ColumnarWorkerShutdownObservation,
    projection: Option<ProjectionWorkerShutdownError>,
    notification_failed: bool,
    coordinator: Option<CoordinatorShutdownError>,
}

impl Drop for RunningProductionGraph {
    fn drop(&mut self) {
        if self.exact_worker.is_none()
            && self.columnar_worker.is_none()
            && self.projection_worker.is_none()
            && self.coordinator.is_none()
            && self.blocking.is_none()
        {
            return;
        }
        drop(self.offline_cutover_activation.take());
        drop(self.prepared_cutover_hold.take());
        drop(self.control_binding.take());
        drop(self.primary_progress.take());
        drop(self.cutover_publication.take());
        self.lifecycle.stop();
        self.notify_replication_unavailable();
        if let Some(worker) = &mut self.outbox_worker {
            worker.shutdown();
        }
        let _ = self.retention_lane.shutdown();
        self.source_worker.shutdown();
        let _ = self.scrub_worker.shutdown();
        drop(self.raw_service.take());
        self.registration_worker.shutdown();
        self.saga_worker.shutdown();
        self.archive_workers.shutdown();
        if let Some(worker) = self.exact_worker.take() {
            let _ = worker.shutdown();
        }
        if let Some(worker) = self.columnar_worker.take() {
            let _ = worker.shutdown();
        }
        if let Some(worker) = self.projection_worker.take() {
            let _ = worker.shutdown();
        }
        let _ = self.notifications.shutdown();
        if let Some(coordinator) = self.coordinator.take() {
            let _ = coordinator.shutdown();
        }
        if let Some(blocking) = self.blocking.take() {
            let _ = blocking.shutdown_and_drain();
        }
        self.telemetry_exporter.shutdown();
    }
}

impl RunningProductionGraph {
    /// Atomically updates soft per-database quotas and rate limits online
    /// (`ADR-0445` Decision 2).
    pub(crate) fn update_soft_limits(&self, limits: crate::config::DatabaseLimitsConfig) {
        self.resource_governor.update_soft_limits(limits);
        self.telemetry_exporter
            .update_storage_quota(limits.max_storage_bytes().map(std::num::NonZeroU64::get));
    }

    /// Exact successful command-completion groups by size, with no business labels.
    pub(crate) fn write_completion_group_snapshot(
        &self,
    ) -> [u64; riffdb_observability::MAX_WRITE_GROUP_SIZE] {
        self.observability.write_completion_group_snapshot()
    }

    /// The background scrub's bounded work observation for the ADR-0182
    /// evidence: closed state, rows walked, total microseconds, and rows per
    /// second when complete. Redaction-safe: counters only.
    pub(crate) fn scrub_observation(&self) -> crate::scrub_worker::ScrubObservation {
        self.scrub_worker.observation()
    }

    /// The online retention lane's closed state and bounded counters for the
    /// shutdown census. Internal only: no health member or RPC carries it.
    pub(crate) fn retention_observation(
        &self,
    ) -> crate::retention_worker::RetentionLaneObservation {
        self.retention_lane.observation()
    }

    /// Dispatch-reason counts plus selected/deferred totals for shutdown evidence.
    pub(crate) fn command_group_dispatch_snapshot(
        &self,
    ) -> (
        [u64; riffdb_observability::COMMAND_GROUP_DISPATCH_REASON_COUNT],
        u64,
        u64,
    ) {
        self.observability.command_group_dispatch_snapshot()
    }

    /// Per-stage read-pipeline histograms for shutdown evidence.
    pub(crate) fn read_stage_snapshot(
        &self,
    ) -> [(
        u64,
        u64,
        [u64; riffdb_observability::HISTOGRAM_UPPER_BOUNDS.len()],
    ); riffdb_observability::READ_PIPELINE_STAGE_COUNT] {
        self.observability.read_stage_snapshot()
    }

    /// Per-stage mutating-command service histograms for shutdown evidence.
    pub(crate) fn write_service_stage_snapshot(
        &self,
    ) -> [(
        u64,
        u64,
        [u64; riffdb_observability::HISTOGRAM_UPPER_BOUNDS.len()],
    ); riffdb_observability::WRITE_SERVICE_STAGE_COUNT] {
        self.observability.write_service_stage_snapshot()
    }

    /// Per-stage coordinator command histograms for shutdown evidence.
    pub(crate) fn command_stage_snapshot(
        &self,
    ) -> [(
        u64,
        u64,
        [u64; riffdb_observability::HISTOGRAM_UPPER_BOUNDS.len()],
    ); riffdb_observability::COMMAND_PIPELINE_STAGE_COUNT] {
        self.observability.command_stage_snapshot()
    }

    /// Complete fixed-cardinality writer evidence for benchmark and shutdown diagnosis.
    pub(crate) fn writer_evidence_snapshot(
        &self,
    ) -> riffdb_observability::WriterEvidenceSnapshotV1 {
        self.observability.writer_evidence_snapshot()
    }

    /// Fixed-cardinality ordered-completion evidence for shutdown diagnosis.
    pub(crate) fn completion_lane_evidence_snapshot(
        &self,
    ) -> riffdb_observability::CompletionLaneEvidenceSnapshotV1 {
        self.observability.completion_lane_evidence_snapshot()
    }

    /// History incarnation retained from the successful open that built this graph.
    ///
    /// Available after activation even once ordinary admission is closed for
    /// offline maintenance (corrupt-target restore floor).
    pub(crate) fn retained_history_incarnation(&self) -> Option<u64> {
        self.lifecycle.retained_history_incarnation()
    }

    /// Process metrics registry for maintenance-driver operator signals.
    pub(crate) fn metrics(&self) -> riffdb_observability::MetricRegistry {
        self.observability.metrics().clone()
    }

    /// Borrows the underlying API-neutral `RiffDbService` while running.
    pub(crate) fn raw_service(&self) -> Option<Arc<riffdb_service::RiffDbService>> {
        self.raw_service.clone()
    }

    /// Cloneable pure-read shared handle over the live redb database.
    pub(crate) fn shared_read_ports(&self) -> riffdb_storage_redb::RedbSharedPorts {
        self.storage.shared_read_ports()
    }

    /// The contract cutover quorum, when this generation is a
    /// quorum-acknowledging primary (`ADR-0380`).
    pub(crate) fn cutover_quorum(&self) -> Option<Arc<crate::cutover_quorum::CutoverQuorum>> {
        self.cutover_quorum.clone()
    }

    /// The hold-row freeze, when this generation serves a replication
    /// source (`ADR-0380` decisions 5 and 8).
    pub(crate) fn hold_rows(&self) -> Option<Arc<crate::cutover_quorum::HoldRowGate>> {
        self.hold_rows.clone()
    }

    /// The hold points of this generation's writers outside the cutover gate
    /// (`ADR-0380` decision 4): the saga worker, the outbox worker, the
    /// retention lane, columnar control and registration maintenance. Each
    /// held writer keeps its state and resumes where it stopped.
    /// The coordinator's cutover backstop (`ADR-0380` decision 5), while
    /// the coordinator runs.
    pub(crate) fn coordinator_cutover_seal(
        &self,
    ) -> Option<riffdb_commit::CoordinatorCutoverSealHandle> {
        self.coordinator
            .as_ref()
            .map(RunningCommandCoordinator::cutover_seal_handle)
    }

    /// The write-ahead routing of this generation's stream audits
    /// (`ADR-0380` decision 6).
    pub(crate) fn proposal_audit(&self) -> crate::proposal_audit::ProposalAuditDiversion {
        self.proposal_audit.clone()
    }

    pub(crate) fn writer_holds(&self) -> crate::writer_hold::GenerationWriterHolds {
        let mut holds = vec![
            self.saga_worker.writer_hold(),
            self.retention_lane.writer_hold(),
            self.source_worker.writer_hold(),
            self.registration_worker.writer_hold(),
        ];
        holds.extend(
            self.outbox_worker
                .as_ref()
                .map(crate::outbox_worker::RunningLocalOutbox::writer_hold),
        );
        holds.extend(
            self.columnar_worker
                .as_ref()
                .map(RunningColumnarWorker::writer_hold),
        );
        crate::writer_hold::GenerationWriterHolds::new(holds)
    }

    /// Degrades storage health with an incident when an online storage scrub
    /// observes a structural, retained-history, or catalog-semantic defect.
    pub(crate) fn record_online_scrub_failure(&self) {
        self.scrub_worker.status().record_online_scrub_failure();
    }

    /// Returns the optional hosted-MCP dependencies over the shared lifecycle.
    pub(crate) fn hosted_mcp_dependencies(&self) -> Option<HostedMcpDependencies> {
        Some(HostedMcpDependencies {
            authenticator: Arc::clone(&self.hosted_authenticator),
            authentication: self.hosted_authentication.clone()?,
            service: Arc::clone(&self.hosted_service),
            request_ids: self.hosted_request_ids.clone(),
            telemetry: Arc::clone(&self.mcp_telemetry),
            cutover_route: None,
        })
    }

    /// Returns the hosted-HTTP dependencies over the shared lifecycle.
    pub(crate) fn hosted_http_dependencies(&self) -> HostedHttpDependencies {
        HostedHttpDependencies {
            authenticator: Arc::clone(&self.hosted_authenticator),
            authentication: self.application_authentication.clone(),
            service: Arc::clone(&self.hosted_service),
            request_ids: self.hosted_request_ids.clone(),
            cutover_route: None,
        }
    }

    /// Returns the active transport route and authenticator for this generation.
    pub(crate) fn active_generation_routes(&self) -> crate::hibernation::ActiveGenerationRoutes {
        crate::hibernation::ActiveGenerationRoutes {
            lifecycle: Arc::clone(&self.lifecycle),
            hosted_authenticator: Arc::clone(&self.hosted_authenticator),
        }
    }

    /// Returns true when no accepted service jobs, commit subscribers, or
    /// pending outbox deliveries prevent idle hibernation.
    pub(crate) fn is_idle_for_hibernation(&self) -> bool {
        let outbox_idle = match self.storage.has_undelivered_outbox_delivery() {
            Ok(undelivered) => !undelivered,
            Err(error) => {
                self.outbox_worker.is_none()
                    && error.kind() == riffdb_storage_api::StorageErrorKind::Unavailable
                    && self.storage.outbox_delivering_proven_absent()
            }
        };
        let saga_idle = !self.storage.has_claimable_saga().unwrap_or(true);
        self.spawner.active_jobs() == 0
            && self.notifications.active_subscribers() == Ok(0)
            && outbox_idle
            && saga_idle
    }

    /// Stops new RPC admission and terminalizes live commit streams.
    ///
    /// The remaining graph stays alive so handlers admitted before closure can
    /// finish against valid coordinator and storage owners. Closing the hub is
    /// what lets a graceful transport drain complete when a subscription is
    /// waiting for its next sequence hint.
    pub(crate) fn begin_transport_shutdown(&self) -> Result<(), NotificationHubError> {
        self.lifecycle.stop();
        self.notify_replication_unavailable();
        self.notifications.shutdown()
    }

    pub(crate) fn begin_cutover_idle_drain(&self) -> Result<(), NotificationHubError> {
        self.notifications.begin_cutover_idle_drain()
    }

    pub(crate) fn end_cutover_idle_drain(&self) -> Result<(), NotificationHubError> {
        self.notifications.end_cutover_idle_drain()
    }

    /// Signals active `StreamChangelog` subscribers to close immediately before an
    /// in-place role transition (`ADR-0353` Decision 3) where `HostedGrpc` remains open.
    pub(crate) fn notify_replication_unavailable(&self) {
        if let Some(publisher) = &self.replication_publisher {
            riffdb_storage_api::ChangelogPublicationPort::observe_source_unavailable_v3(
                publisher.as_ref(),
            );
        }
    }

    /// Persists each follower hold to its in-memory point at clean close
    /// (`ADR-0413` Amendment 1 decision 3), while the coordinator and source
    /// still run. Bounded: a hold left behind only retains more history.
    async fn flush_follower_holds(&self) {
        if let Some(flush) = &self.hold_flush
            && tokio::time::timeout(FOLLOWER_HOLD_CLOSE_BOUND, flush.flush())
                .await
                .is_err()
        {
            tracing::warn!(
                bound_ms = u64::try_from(FOLLOWER_HOLD_CLOSE_BOUND.as_millis()).unwrap_or(u64::MAX),
                "the clean-close follower hold flush did not finish within its bound; \
                 an unpersisted hold only retains more history"
            );
        }
    }

    /// Waits, bounded, for any lazy hold worker the flush did not see end
    /// (once the coordinator has stopped, its refused advance ends it), and
    /// for every replication stream, detached acknowledgement and bounded
    /// read, which end once told the source is unavailable. Each holds the
    /// source's artifact inventory and store, which the next generation of a
    /// cutover opens (`ADR-0380` decision 5).
    async fn settle_follower_hold_workers(&self) {
        if let Some(flush) = &self.hold_flush
            && tokio::time::timeout(FOLLOWER_HOLD_CLOSE_BOUND, flush.settled())
                .await
                .is_err()
        {
            tracing::warn!(
                bound_ms = u64::try_from(FOLLOWER_HOLD_CLOSE_BOUND.as_millis()).unwrap_or(u64::MAX),
                "a replication stream, acknowledgement, hold worker or bootstrap job \
                 still ran when the graph's close bound elapsed; the next generation \
                 may not open the replication artifact inventory"
            );
        }
    }

    /// Closes admission, drains accepted work, and joins every retained worker.
    ///
    /// The hosted transport must first stop accepting requests and drain every
    /// handler that already obtained a service clone. This method then proves
    /// that all independently supervised service work and lower workers drain.
    /// After the writer lane and blocking ports drain, storage classifies the
    /// retained checkpoint without mutation and commits CLEAN last.
    pub(crate) async fn shutdown(self) -> Result<(), ProductionGraphShutdownError> {
        self.shutdown_with_stage_evidence().await.map(|_| ())
    }

    /// Same exact graceful drain with one fixed-cardinality timing receipt.
    pub(crate) async fn shutdown_with_stage_evidence(
        mut self,
    ) -> Result<ProductionGraphShutdownStageEvidence, ProductionGraphShutdownError> {
        let graph_started = Instant::now();
        let mut elapsed_us = [0_u64; PRODUCTION_SHUTDOWN_STAGE_COUNT];
        self.flush_follower_holds().await;
        drop(self.offline_cutover_activation.take());
        drop(self.prepared_cutover_hold.take());
        drop(self.control_binding.take());
        drop(self.primary_progress.take());
        drop(self.cutover_publication.take());
        self.lifecycle.stop();
        self.notify_replication_unavailable();
        if let Some(worker) = &mut self.outbox_worker {
            worker.shutdown();
        }
        // The online retention lane is a writer: it stops before any drain
        // so no step overlaps the coordinator drain or the graceful close. A
        // step in progress completes as one atomic transition first.
        let _retention_stop = self.retention_lane.shutdown();
        self.source_worker.shutdown();
        // The background scrub is read-only and cancellable at any page
        // boundary; it stops first so the drain below observes a settled
        // health classification.
        let _scrub_stop = self.scrub_worker.shutdown();
        let started = begin_shutdown_stage(0);
        drop(self.raw_service.take());
        self.registration_worker.shutdown();
        self.saga_worker.shutdown();
        let job_drain_timed_out = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            self.spawner.wait_for_idle(),
        )
        .await
        .is_err();
        self.archive_workers.shutdown();
        elapsed_us[0] = finish_shutdown_stage(0, started);

        let started = begin_shutdown_stage(1);
        let exact = self
            .exact_worker
            .take()
            .expect("a running graph retains one exact text worker")
            .shutdown()
            .err();
        elapsed_us[1] = finish_shutdown_stage(1, started);
        let started = begin_shutdown_stage(2);
        let columnar = self
            .columnar_worker
            .take()
            .expect("a running graph retains one columnar worker")
            .shutdown();
        let columnar_shutdown = columnar
            .as_ref()
            .copied()
            .unwrap_or(ColumnarWorkerShutdownObservation::Failed);
        let columnar = columnar.err();
        elapsed_us[2] = finish_shutdown_stage(2, started);
        let started = begin_shutdown_stage(3);
        let projection = self
            .projection_worker
            .take()
            .expect("a running graph retains one projection worker")
            .shutdown()
            .err();
        elapsed_us[3] = finish_shutdown_stage(3, started);
        let started = begin_shutdown_stage(4);
        let notification_failed = self.notifications.shutdown().is_err() || job_drain_timed_out;
        elapsed_us[4] = finish_shutdown_stage(4, started);
        let started = begin_shutdown_stage(5);
        let coordinator = self
            .coordinator
            .take()
            .expect("a running graph retains one coordinator")
            .shutdown()
            .err();
        elapsed_us[5] = finish_shutdown_stage(5, started);
        let started = begin_shutdown_stage(6);
        let blocking = self
            .blocking
            .take()
            .expect("a running graph retains one blocking driver")
            .shutdown_and_drain()
            .err();
        self.telemetry_exporter.shutdown_async().await;
        elapsed_us[6] = finish_shutdown_stage(6, started);
        self.settle_follower_hold_workers().await;
        let started = begin_shutdown_stage(7);
        let checkpoint_close = if shutdown_prerequisites_succeeded([
            exact.is_some(),
            columnar.is_some(),
            projection.is_some(),
            notification_failed,
            coordinator.is_some(),
            blocking.is_some(),
        ]) {
            self.storage.complete_graceful_close()
        } else {
            riffdb_storage_redb::GracefulCheckpointCloseReceiptV1::barrier_failed([0; 3])
        };
        if let Some(publisher) = self.replication_publisher.take() {
            riffdb_storage_api::ChangelogPublicationPort::observe_source_unavailable_v3(
                publisher.as_ref(),
            );
        }
        elapsed_us[7] = finish_shutdown_stage(7, started);
        let evidence = ProductionGraphShutdownStageEvidence {
            graph_elapsed_us: elapsed_microseconds(graph_started),
            elapsed_us,
            columnar_shutdown,
            checkpoint_close,
        };
        // Make redb's allocator-state persistence and file trim observable as
        // a named release stage after the combined checkpoint/CLEAN commit.
        let release_stage = crate::shutdown_census::ShutdownReleaseStage::GraphStorageRelease;
        crate::operational_logging::emit(
            crate::operational_logging::OperationalEvent::StorageRelease {
                complete: false,
                elapsed_us: 0,
            },
        );
        let release_started = Instant::now();
        drop(self);
        let release_elapsed_us = elapsed_microseconds(release_started);
        crate::shutdown_census::record(release_stage, release_started);
        crate::operational_logging::emit(
            crate::operational_logging::OperationalEvent::StorageRelease {
                complete: true,
                elapsed_us: release_elapsed_us,
            },
        );
        shutdown_result_with_checkpoint_close(
            exact,
            columnar,
            projection,
            notification_failed,
            coordinator,
            blocking,
            checkpoint_close,
        )
        .map_err(|error| error.with_columnar_shutdown_observation(columnar_shutdown))?;
        Ok(evidence)
    }

    /// Stops route admission and drains and joins every background and authoritative
    /// writer (`outbox`, `retention`, `scrub`, `registration`, `saga`, supervised jobs,
    /// `archive`, derived workers, `notifications`, and `CommitCoordinator`) while
    /// keeping `self.storage` open so online cutover captures the exact final frontier
    /// with zero concurrent writers.
    pub(crate) async fn quiesce_authoritative_writers_for_cutover(
        &mut self,
    ) -> Result<(), ProductionGraphShutdownError> {
        if self.quiesced_for_cutover.is_some() {
            return Ok(());
        }
        self.lifecycle.stop();
        self.notify_replication_unavailable();
        if let Some(worker) = &mut self.outbox_worker {
            worker.shutdown_for_maintenance();
        }
        let _retention_stop = self.retention_lane.shutdown_for_maintenance();
        self.source_worker.shutdown_for_maintenance();
        let _scrub_stop = self.scrub_worker.shutdown();
        drop(self.raw_service.take());
        self.registration_worker.shutdown();
        self.saga_worker.shutdown();
        let job_drain_timed_out = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            self.spawner.wait_for_idle(),
        )
        .await
        .is_err();
        self.archive_workers.shutdown();

        let exact = self
            .exact_worker
            .take()
            .and_then(|worker| worker.shutdown().err());
        let (columnar_shutdown, columnar) = match self.columnar_worker.take() {
            Some(worker) => {
                let obs = worker.shutdown();
                let shutdown_obs = obs
                    .as_ref()
                    .copied()
                    .unwrap_or(ColumnarWorkerShutdownObservation::Failed);
                (shutdown_obs, obs.err())
            }
            None => (ColumnarWorkerShutdownObservation::BetweenPasses, None),
        };
        let projection = self
            .projection_worker
            .take()
            .and_then(|worker| worker.shutdown().err());
        let notification_failed = self.notifications.shutdown().is_err() || job_drain_timed_out;
        let coordinator = self
            .coordinator
            .take()
            .and_then(|worker| worker.shutdown().err());

        let failed = !shutdown_stages_succeeded(
            &exact,
            &columnar,
            &projection,
            notification_failed,
            &coordinator,
            &None,
        );
        self.quiesced_for_cutover = Some(QuiescedCutoverState {
            exact,
            columnar,
            columnar_shutdown,
            projection,
            notification_failed,
            coordinator,
        });
        if failed {
            let state = self
                .quiesced_for_cutover
                .take()
                .unwrap_or(QuiescedCutoverState {
                    exact: None,
                    columnar: None,
                    columnar_shutdown,
                    projection: None,
                    notification_failed: true,
                    coordinator: None,
                });
            return shutdown_result(
                state.exact,
                state.columnar,
                state.projection,
                state.notification_failed,
                state.coordinator,
                None,
            )
            .map_err(|err| err.with_columnar_shutdown_observation(state.columnar_shutdown));
        }
        Ok(())
    }

    /// Maintenance-only shutdown with a closed boundary between fully drained
    /// workers and closing the final blocking storage ports.
    pub(crate) async fn shutdown_for_maintenance(
        self,
        recovery: &crate::maintenance_recovery_controller::MaintenanceRecoveryController,
    ) -> Result<(), ProductionGraphShutdownError> {
        self.shutdown_for_maintenance_with_stage_evidence(recovery)
            .await
            .map(|_| ())
    }

    /// Maintenance drain with the same closed timing order as ordinary shutdown.
    pub(crate) async fn shutdown_for_maintenance_with_stage_evidence(
        mut self,
        recovery: &crate::maintenance_recovery_controller::MaintenanceRecoveryController,
    ) -> Result<ProductionGraphShutdownStageEvidence, ProductionGraphShutdownError> {
        let graph_started = Instant::now();
        let mut elapsed_us = [0_u64; PRODUCTION_SHUTDOWN_STAGE_COUNT];
        self.flush_follower_holds().await;
        drop(self.offline_cutover_activation.take());
        drop(self.prepared_cutover_hold.take());
        drop(self.control_binding.take());
        drop(self.primary_progress.take());
        drop(self.cutover_publication.take());
        self.lifecycle.stop();
        self.notify_replication_unavailable();
        if let Some(worker) = &mut self.outbox_worker {
            worker.shutdown_for_maintenance();
        }
        // Maintenance has the same writer and reader owners as ordinary
        // shutdown. Join them before draining the coordinator or declaring
        // DrainComplete; field Drop after CLEAN is too late.
        let _retention_stop = self.retention_lane.shutdown_for_maintenance();
        self.source_worker.shutdown_for_maintenance();
        let _scrub_stop = self.scrub_worker.shutdown();
        let started = Instant::now();
        drop(self.raw_service.take());
        self.registration_worker.shutdown();
        self.saga_worker.shutdown();
        let job_drain_timed_out = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            self.spawner.wait_for_idle(),
        )
        .await
        .is_err();
        self.archive_workers.shutdown();
        elapsed_us[0] = elapsed_microseconds(started);

        let quiesced = self.quiesced_for_cutover.take();
        let (exact, columnar, columnar_shutdown, projection, notification_failed, coordinator) =
            if let Some(state) = quiesced {
                (
                    state.exact,
                    state.columnar,
                    state.columnar_shutdown,
                    state.projection,
                    state.notification_failed,
                    state.coordinator,
                )
            } else {
                let started = Instant::now();
                let exact = self
                    .exact_worker
                    .take()
                    .expect("a running graph retains one exact text worker")
                    .shutdown()
                    .err();
                elapsed_us[1] = elapsed_microseconds(started);
                let started = Instant::now();
                let columnar = self
                    .columnar_worker
                    .take()
                    .expect("a running graph retains one columnar worker")
                    .shutdown();
                let columnar_shutdown = columnar
                    .as_ref()
                    .copied()
                    .unwrap_or(ColumnarWorkerShutdownObservation::Failed);
                let columnar = columnar.err();
                elapsed_us[2] = elapsed_microseconds(started);
                let started = Instant::now();
                let projection = self
                    .projection_worker
                    .take()
                    .expect("a running graph retains one projection worker")
                    .shutdown()
                    .err();
                elapsed_us[3] = elapsed_microseconds(started);
                let started = Instant::now();
                let notification_failed =
                    self.notifications.shutdown().is_err() || job_drain_timed_out;
                elapsed_us[4] = elapsed_microseconds(started);
                let started = Instant::now();
                let coordinator = self
                    .coordinator
                    .take()
                    .expect("a running graph retains one coordinator")
                    .shutdown()
                    .err();
                elapsed_us[5] = elapsed_microseconds(started);
                (
                    exact,
                    columnar,
                    columnar_shutdown,
                    projection,
                    notification_failed,
                    coordinator,
                )
            };
        #[cfg(feature = "test-fixtures")]
        recovery.verify_background_drain([
            self.outbox_worker
                .as_ref()
                .is_none_or(crate::outbox_worker::RunningLocalOutbox::is_joined),
            self.retention_lane.is_joined() && self.source_worker.is_joined(),
            self.scrub_worker.is_joined(),
        ]);
        recovery.reached(
            crate::maintenance_recovery_controller::MaintenanceRecoveryBoundary::DrainComplete,
        );
        let started = Instant::now();
        let blocking = self
            .blocking
            .take()
            .expect("a running graph retains one blocking driver")
            .shutdown_and_drain()
            .err();
        self.telemetry_exporter.shutdown();
        elapsed_us[6] = elapsed_microseconds(started);
        self.settle_follower_hold_workers().await;
        let started = Instant::now();
        let checkpoint_close = if shutdown_prerequisites_succeeded([
            exact.is_some(),
            columnar.is_some(),
            projection.is_some(),
            notification_failed,
            coordinator.is_some(),
            blocking.is_some(),
        ]) {
            self.storage.complete_graceful_close()
        } else {
            riffdb_storage_redb::GracefulCheckpointCloseReceiptV1::barrier_failed([0; 3])
        };
        if let Some(publisher) = self.replication_publisher.take() {
            riffdb_storage_api::ChangelogPublicationPort::observe_source_unavailable_v3(
                publisher.as_ref(),
            );
        }
        elapsed_us[7] = elapsed_microseconds(started);
        let evidence = ProductionGraphShutdownStageEvidence {
            graph_elapsed_us: elapsed_microseconds(graph_started),
            elapsed_us,
            columnar_shutdown,
            checkpoint_close,
        };
        // Releasing the graph's storage owners is where `redb::Database::drop`
        // runs, and that drop is not free: redb persists its allocator-state
        // table and trims the file so the NEXT open can skip a full repair.
        // It used to happen implicitly at function exit, after
        // `graph_elapsed_us` was already computed, so the whole cost fell
        // outside every shutdown receipt this process emits. Dropping it here
        // changes nothing about what is dropped or in what order relative to
        // any live user — every worker above is already joined and the final
        // graceful close is done — it only makes the cost nameable.
        let release_started = Instant::now();
        drop(self);
        crate::shutdown_census::record(
            crate::shutdown_census::ShutdownReleaseStage::GraphStorageRelease,
            release_started,
        );
        shutdown_result_with_checkpoint_close(
            exact,
            columnar,
            projection,
            notification_failed,
            coordinator,
            blocking,
            checkpoint_close,
        )
        .map_err(|error| error.with_columnar_shutdown_observation(columnar_shutdown))?;
        Ok(evidence)
    }
}

fn elapsed_microseconds(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

fn shutdown_prerequisites_succeeded(failed: [bool; 6]) -> bool {
    failed.into_iter().all(|failed| !failed)
}

/// Cloned least-authority inputs for the optional loopback MCP transport.
#[derive(Clone)]
pub(crate) struct HostedMcpDependencies {
    pub(crate) authenticator: Arc<dyn CredentialAuthenticator>,
    pub(crate) authentication: AuthenticationContext,
    pub(crate) service: Arc<dyn ApplicationService>,
    pub(crate) request_ids: ServerRequestIdSource,
    pub(crate) telemetry: Arc<dyn McpTelemetry>,
    /// The database's cutover route, when the transport serves through one:
    /// a request waits on it asynchronously before it authenticates
    /// (`ADR-0380` Amendment 3 item 3).
    pub(crate) cutover_route: Option<Arc<crate::cutover_hold_gate::CutoverHoldRoute>>,
}

impl fmt::Debug for HostedMcpDependencies {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("HostedMcpDependencies([CAPABILITIES])")
    }
}

/// Cloned least-authority inputs for the optional HTTP/JSON application ingress.
#[derive(Clone)]
pub(crate) struct HostedHttpDependencies {
    pub(crate) authenticator: Arc<dyn CredentialAuthenticator>,
    pub(crate) authentication: AuthenticationContext,
    pub(crate) service: Arc<dyn ApplicationService>,
    pub(crate) request_ids: ServerRequestIdSource,
    /// The database's cutover route, when the transport serves through one:
    /// a request waits on it asynchronously before it authenticates
    /// (`ADR-0380` Amendment 3 item 3).
    pub(crate) cutover_route: Option<Arc<crate::cutover_hold_gate::CutoverHoldRoute>>,
}

impl fmt::Debug for HostedHttpDependencies {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("HostedHttpDependencies([CAPABILITIES])")
    }
}

impl fmt::Debug for RunningProductionGraph {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("RunningProductionGraph([OWNING_CAPABILITIES])")
    }
}

fn cleanup_after_conflict_start_failure(
    source: ConflictManagerBuildError,
    blocking: BlockingPortDriver,
    notifications: &FirstCommitNotificationHub,
) -> ProductionGraphBuildError {
    let notification_failed = notifications.shutdown().is_err();
    let blocking = blocking.shutdown_and_drain().err();
    ProductionGraphBuildError::ConflictManager {
        source,
        cleanup: shutdown_result(None, None, None, notification_failed, None, blocking).err(),
    }
}

fn cleanup_after_coordinator_start_failure(
    source: CoordinatorStartError,
    blocking: BlockingPortDriver,
    notifications: &FirstCommitNotificationHub,
) -> ProductionGraphBuildError {
    let notification_failed = notifications.shutdown().is_err();
    let blocking = blocking.shutdown_and_drain().err();
    ProductionGraphBuildError::Coordinator {
        source,
        cleanup: shutdown_result(None, None, None, notification_failed, None, blocking).err(),
    }
}

fn cleanup_after_projection_start_failure(
    source: ProjectionWorkerStartError,
    coordinator: RunningCommandCoordinator,
    blocking: BlockingPortDriver,
    notifications: &FirstCommitNotificationHub,
) -> ProductionGraphBuildError {
    let notification_failed = notifications.shutdown().is_err();
    let coordinator = coordinator.shutdown().err();
    let blocking = blocking.shutdown_and_drain().err();
    ProductionGraphBuildError::ProjectionWorker {
        source,
        cleanup: shutdown_result(None, None, None, notification_failed, coordinator, blocking)
            .err(),
    }
}

fn cleanup_after_columnar_registration_failure(
    source: ColumnarRegistrationError,
    projection_worker: RunningProjectionWorker,
    coordinator: RunningCommandCoordinator,
    blocking: BlockingPortDriver,
    notifications: &FirstCommitNotificationHub,
) -> ProductionGraphBuildError {
    let projection = projection_worker.shutdown().err();
    let notification_failed = notifications.shutdown().is_err();
    let coordinator = coordinator.shutdown().err();
    let blocking = blocking.shutdown_and_drain().err();
    ProductionGraphBuildError::ColumnarRegistration {
        source,
        cleanup: shutdown_result(
            None,
            None,
            projection,
            notification_failed,
            coordinator,
            blocking,
        )
        .err(),
    }
}

fn cleanup_after_columnar_start_failure(
    source: ColumnarWorkerStartError,
    projection_worker: RunningProjectionWorker,
    coordinator: RunningCommandCoordinator,
    blocking: BlockingPortDriver,
    notifications: &FirstCommitNotificationHub,
) -> ProductionGraphBuildError {
    let projection = projection_worker.shutdown().err();
    let notification_failed = notifications.shutdown().is_err();
    let coordinator = coordinator.shutdown().err();
    let blocking = blocking.shutdown_and_drain().err();
    ProductionGraphBuildError::ColumnarWorker {
        source,
        cleanup: shutdown_result(
            None,
            None,
            projection,
            notification_failed,
            coordinator,
            blocking,
        )
        .err(),
    }
}

fn cleanup_after_exact_runtime_failure(
    source: ExactTextRuntimeOpenError,
    columnar_worker: RunningColumnarWorker,
    projection_worker: RunningProjectionWorker,
    coordinator: RunningCommandCoordinator,
    blocking: BlockingPortDriver,
    notifications: &FirstCommitNotificationHub,
) -> ProductionGraphBuildError {
    let columnar = columnar_worker.shutdown().err();
    let projection = projection_worker.shutdown().err();
    let notification_failed = notifications.shutdown().is_err();
    let coordinator = coordinator.shutdown().err();
    let blocking = blocking.shutdown_and_drain().err();
    ProductionGraphBuildError::ExactTextRuntime {
        source,
        cleanup: shutdown_result(
            None,
            columnar,
            projection,
            notification_failed,
            coordinator,
            blocking,
        )
        .err(),
    }
}

fn cleanup_after_exact_worker_failure(
    source: ExactTextWorkerStartError,
    columnar_worker: RunningColumnarWorker,
    projection_worker: RunningProjectionWorker,
    coordinator: RunningCommandCoordinator,
    blocking: BlockingPortDriver,
    notifications: &FirstCommitNotificationHub,
) -> ProductionGraphBuildError {
    let columnar = columnar_worker.shutdown().err();
    let projection = projection_worker.shutdown().err();
    let notification_failed = notifications.shutdown().is_err();
    let coordinator = coordinator.shutdown().err();
    let blocking = blocking.shutdown_and_drain().err();
    ProductionGraphBuildError::ExactTextWorker {
        source,
        cleanup: shutdown_result(
            None,
            columnar,
            projection,
            notification_failed,
            coordinator,
            blocking,
        )
        .err(),
    }
}

fn cleanup_unpublished_graph(
    exact_worker: RunningExactTextWorker,
    columnar_worker: RunningColumnarWorker,
    projection_worker: RunningProjectionWorker,
    coordinator: RunningCommandCoordinator,
    blocking: BlockingPortDriver,
    notifications: &FirstCommitNotificationHub,
) -> Option<ProductionGraphShutdownError> {
    let exact = exact_worker.shutdown().err();
    let columnar = columnar_worker.shutdown().err();
    let projection = projection_worker.shutdown().err();
    let notification_failed = notifications.shutdown().is_err();
    let coordinator = coordinator.shutdown().err();
    let blocking = blocking.shutdown_and_drain().err();
    shutdown_result(
        exact,
        columnar,
        projection,
        notification_failed,
        coordinator,
        blocking,
    )
    .err()
}

fn shutdown_result(
    exact: Option<ExactTextWorkerShutdownError>,
    columnar: Option<ColumnarWorkerShutdownError>,
    projection: Option<ProjectionWorkerShutdownError>,
    notification_failed: bool,
    coordinator: Option<CoordinatorShutdownError>,
    blocking: Option<BlockingPortDriverShutdownError>,
) -> Result<(), ProductionGraphShutdownError> {
    if shutdown_stages_succeeded(
        &exact,
        &columnar,
        &projection,
        notification_failed,
        &coordinator,
        &blocking,
    ) {
        Ok(())
    } else {
        Err(ProductionGraphShutdownError {
            exact,
            columnar,
            projection,
            notification_failed,
            coordinator,
            blocking,
            checkpoint_close_receipt: None,
            columnar_shutdown_observation: None,
        })
    }
}

fn checkpoint_close_succeeded(lifecycle: riffdb_storage_redb::GracefulLifecycleOutcomeV1) -> bool {
    lifecycle == riffdb_storage_redb::GracefulLifecycleOutcomeV1::CleanCommitted
}

fn shutdown_result_with_checkpoint_close(
    exact: Option<ExactTextWorkerShutdownError>,
    columnar: Option<ColumnarWorkerShutdownError>,
    projection: Option<ProjectionWorkerShutdownError>,
    notification_failed: bool,
    coordinator: Option<CoordinatorShutdownError>,
    blocking: Option<BlockingPortDriverShutdownError>,
    checkpoint_close: riffdb_storage_redb::GracefulCheckpointCloseReceiptV1,
) -> Result<(), ProductionGraphShutdownError> {
    let prior = shutdown_result(
        exact,
        columnar,
        projection,
        notification_failed,
        coordinator,
        blocking,
    );
    if prior.is_ok() && checkpoint_close_succeeded(checkpoint_close.lifecycle()) {
        return Ok(());
    }
    Err(prior
        .err()
        .unwrap_or_else(ProductionGraphShutdownError::checkpoint_close_only)
        .with_checkpoint_close_receipt(checkpoint_close))
}

fn shutdown_stages_succeeded(
    exact: &Option<ExactTextWorkerShutdownError>,
    columnar: &Option<ColumnarWorkerShutdownError>,
    projection: &Option<ProjectionWorkerShutdownError>,
    notification_failed: bool,
    coordinator: &Option<CoordinatorShutdownError>,
    blocking: &Option<BlockingPortDriverShutdownError>,
) -> bool {
    exact.is_none()
        && columnar.is_none()
        && projection.is_none()
        && !notification_failed
        && coordinator.is_none()
        && blocking.is_none()
}

/// Closed construction failure with cleanup evidence for any started owner.
pub(crate) enum ProductionGraphBuildError {
    ServerGeneration(ServerGenerationSourceError),
    CurrentView,
    ReadableIdempotencyDigests(StorageValueError),
    TrustedAudience(CapabilityMutationFactsError),
    Runtime(RuntimeSupportError),
    Observability(ObservabilityBuildError),
    BlockingDriver(BlockingPortDriverStartError),
    ConflictManager {
        source: ConflictManagerBuildError,
        cleanup: Option<ProductionGraphShutdownError>,
    },
    Coordinator {
        source: CoordinatorStartError,
        cleanup: Option<ProductionGraphShutdownError>,
    },
    ProjectionWorker {
        source: ProjectionWorkerStartError,
        cleanup: Option<ProductionGraphShutdownError>,
    },
    ColumnarRegistration {
        source: ColumnarRegistrationError,
        cleanup: Option<ProductionGraphShutdownError>,
    },
    ColumnarWorker {
        source: ColumnarWorkerStartError,
        cleanup: Option<ProductionGraphShutdownError>,
    },
    ExactTextRuntime {
        source: ExactTextRuntimeOpenError,
        cleanup: Option<ProductionGraphShutdownError>,
    },
    ExactTextWorker {
        source: ExactTextWorkerStartError,
        cleanup: Option<ProductionGraphShutdownError>,
    },
    SagaWorker {
        source: std::io::Error,
        cleanup: Option<ProductionGraphShutdownError>,
    },
    Activation {
        source: LifecycleInstallError,
        cleanup: Option<ProductionGraphShutdownError>,
    },
    /// A `Proposed` cutover left by a crash could not be withdrawn before
    /// any writer started (`ADR-0380` decisions 12 and 16); retryable.
    ProposedWithdrawal,
}

impl ProductionGraphBuildError {
    /// Closed, non-secret class naming which owner refused to start.
    ///
    /// `kind=graph_build` alone tells an operator only that process
    /// construction failed, which is true of fifteen different owners. This
    /// narrows it to one without dumping a source: the discriminant is a fixed
    /// string set, carries no path, identity, or stored value, and follows the
    /// same shape as the startup refusal that already names its storage class.
    pub(crate) const fn class(&self) -> &'static str {
        match self {
            Self::ServerGeneration(_) => "server_generation",
            Self::CurrentView => "current_view",
            Self::ReadableIdempotencyDigests(_) => "idempotency_digests",
            Self::TrustedAudience(_) => "trusted_audience",
            Self::Runtime(_) => "runtime",
            Self::Observability(_) => "observability",
            Self::BlockingDriver(_) => "blocking_driver",
            Self::ConflictManager { .. } => "conflict_manager",
            Self::Coordinator { .. } => "coordinator",
            Self::ProjectionWorker { .. } => "projection_worker",
            Self::ColumnarRegistration { .. } => "columnar_registration",
            Self::ColumnarWorker { .. } => "columnar_worker",
            Self::ExactTextRuntime { .. } => "exact_text_runtime",
            Self::ExactTextWorker { .. } => "exact_text_worker",
            Self::SagaWorker { .. } => "saga_worker",
            Self::Activation { .. } => "activation",
            Self::ProposedWithdrawal => "proposed_withdrawal",
        }
    }
}

impl fmt::Debug for ProductionGraphBuildError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ProductionGraphBuildError([REDACTED])")
    }
}

impl fmt::Display for ProductionGraphBuildError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cleanup_failed = match self {
            Self::ConflictManager { cleanup, .. }
            | Self::Coordinator { cleanup, .. }
            | Self::ProjectionWorker { cleanup, .. }
            | Self::ColumnarRegistration { cleanup, .. }
            | Self::ColumnarWorker { cleanup, .. }
            | Self::ExactTextRuntime { cleanup, .. }
            | Self::ExactTextWorker { cleanup, .. }
            | Self::SagaWorker { cleanup, .. }
            | Self::Activation { cleanup, .. } => cleanup.is_some(),
            Self::ServerGeneration(_)
            | Self::CurrentView
            | Self::ReadableIdempotencyDigests(_)
            | Self::TrustedAudience(_)
            | Self::Runtime(_)
            | Self::Observability(_)
            | Self::BlockingDriver(_)
            | Self::ProposedWithdrawal => false,
        };
        if cleanup_failed {
            formatter
                .write_str("the production component graph could not be constructed or cleaned up")
        } else {
            formatter.write_str("the production component graph could not be constructed")
        }
    }
}

impl Error for ProductionGraphBuildError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::ServerGeneration(source) => Some(source),
            Self::CurrentView | Self::ProposedWithdrawal => None,
            Self::ReadableIdempotencyDigests(source) => Some(source),
            Self::TrustedAudience(source) => Some(source),
            Self::Runtime(source) => Some(source),
            Self::Observability(source) => Some(source),
            Self::BlockingDriver(source) => Some(source),
            Self::ConflictManager { source, .. } => Some(source),
            Self::Coordinator { source, .. } => Some(source),
            Self::ProjectionWorker { source, .. } => Some(source),
            Self::ColumnarRegistration { source, .. } => Some(source),
            Self::ColumnarWorker { source, .. } => Some(source),
            Self::ExactTextRuntime { source, .. } => Some(source),
            Self::ExactTextWorker { source, .. } => Some(source),
            Self::SagaWorker { source, .. } => Some(source),
            Self::Activation { source, .. } => Some(source),
        }
    }
}

/// Aggregate evidence that every shutdown stage was attempted in order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ProductionGraphShutdownError {
    exact: Option<ExactTextWorkerShutdownError>,
    columnar: Option<ColumnarWorkerShutdownError>,
    projection: Option<ProjectionWorkerShutdownError>,
    notification_failed: bool,
    coordinator: Option<CoordinatorShutdownError>,
    blocking: Option<BlockingPortDriverShutdownError>,
    checkpoint_close_receipt: Option<riffdb_storage_redb::GracefulCheckpointCloseReceiptV1>,
    columnar_shutdown_observation: Option<ColumnarWorkerShutdownObservation>,
}

impl ProductionGraphShutdownError {
    const fn checkpoint_close_only() -> Self {
        Self {
            exact: None,
            columnar: None,
            projection: None,
            notification_failed: false,
            coordinator: None,
            blocking: None,
            checkpoint_close_receipt: None,
            columnar_shutdown_observation: None,
        }
    }

    fn with_checkpoint_close_receipt(
        mut self,
        receipt: riffdb_storage_redb::GracefulCheckpointCloseReceiptV1,
    ) -> Self {
        self.checkpoint_close_receipt = Some(receipt);
        self
    }

    fn with_columnar_shutdown_observation(
        mut self,
        observation: ColumnarWorkerShutdownObservation,
    ) -> Self {
        self.columnar_shutdown_observation = Some(observation);
        self
    }

    pub(crate) const fn checkpoint_close_receipt(
        &self,
    ) -> Option<riffdb_storage_redb::GracefulCheckpointCloseReceiptV1> {
        self.checkpoint_close_receipt
    }
}

impl fmt::Display for ProductionGraphShutdownError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let _failed_stages = usize::from(self.exact.is_some())
            + usize::from(self.columnar.is_some())
            + usize::from(self.projection.is_some())
            + usize::from(self.notification_failed)
            + usize::from(self.coordinator.is_some())
            + usize::from(self.blocking.is_some());
        formatter.write_str("the production component graph did not shut down cleanly")
    }
}

impl Error for ProductionGraphShutdownError {}

/// Closes `admission` at the epoch a store's admission row hands off, read
/// as `row` (ADR-0387 Amendment 2 item 1). A row that cannot be read fails
/// closed: admission stays closed at the store's own epoch, since the row
/// might hold a hand-off there, and the failure is reported.
fn close_handed_off_admission(
    admission: &riffdb_commit::ControlAdmission,
    row: Result<
        riffdb_storage_api::ReplicationPrimaryAdmissionV1,
        riffdb_storage_api::StorageError,
    >,
) {
    match row {
        Ok(row) => {
            if let Some(handoff) = row.handoff() {
                admission.close_for_handoff(handoff.lineage().leadership_epoch());
            }
        }
        Err(error) => {
            if let Some(epoch) = admission.data_epoch() {
                admission.close_for_handoff(epoch);
            }
            tracing::error!(
                error_kind = ?error.kind(),
                "the primary admission row could not be read; write and read admission \
                 stay closed at the store's epoch until a later designation moves it"
            );
        }
    }
}

// The architecture tests read production source up to the first test
// attribute, so test-only re-exports stay below it.
#[cfg(test)]
pub(crate) use follower::follower_replication_statistics;

#[cfg(test)]
mod tests {
    use super::{
        P1_COORDINATOR_WORKLOAD_CAPACITY, PRODUCTION_SHUTDOWN_STAGE_LABELS_V1,
        ProductionGraphShutdownStageEvidence, checkpoint_close_succeeded,
        shutdown_prerequisites_succeeded, shutdown_result_with_checkpoint_close,
        shutdown_stages_succeeded,
    };
    use crate::columnar_worker::ColumnarWorkerShutdownObservation;
    use riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS;
    use riffdb_storage_redb::GracefulCheckpointCloseReceiptV1;

    const SOURCE: &str = include_str!("process_graph.rs");

    fn production_source() -> &'static str {
        SOURCE
            .split_once("#[cfg(test)]")
            .expect("process graph has an architecture-test boundary")
            .0
    }

    /// WP-984 review N1: an admission row that cannot be read keeps
    /// admission closed at the store's epoch, rather than opening it.
    #[test]
    fn an_unreadable_admission_row_keeps_admission_closed() {
        use riffdb_commit::{
            AdmissionAuthorityCell, AdmissionRefusal, AuthorityInstant, ControlAdmission,
            ControlVoteCell, MonotonicLeaseClock,
        };
        use std::sync::Arc;
        let epoch = riffdb_types::LeadershipEpochV1::new(4).unwrap();
        let cell = Arc::new(AdmissionAuthorityCell::closed());
        let writer = cell.try_claim_writer().unwrap();
        let vote = Arc::new(ControlVoteCell::new());
        vote.publish(epoch);
        writer.open(epoch, AuthorityInstant::UNBOUNDED);
        let admission = ControlAdmission::new(
            cell,
            vote,
            Arc::new(MonotonicLeaseClock::new()),
            Some(epoch),
        );
        assert!(admission.admit().is_ok(), "the fixture admits while open");
        super::close_handed_off_admission(
            &admission,
            Err(riffdb_storage_api::StorageError::new(
                riffdb_storage_api::StorageErrorKind::CorruptData,
                None,
            )),
        );
        assert_eq!(
            admission.admit().map(|_| ()),
            Err(AdmissionRefusal::Closed),
            "a read error fails closed"
        );
    }

    #[test]
    fn production_coordinator_never_selects_memory_durability() {
        let source = production_source();
        assert!(!source.contains("DurabilityMode::Memory"));
    }

    #[test]
    fn production_coordinator_can_queue_two_maximum_physical_groups() {
        assert_eq!(
            usize::from(P1_COORDINATOR_WORKLOAD_CAPACITY),
            MAX_GROUPED_WRITE_TRANSITIONS * 2
        );
    }

    #[test]
    fn semantic_authorities_have_one_construction_site() {
        let source = production_source();
        for constructor in [
            "SharedRedbOperationalPorts::new(",
            "BlockingPortDriver::with_limits(",
            "FirstCommitNotificationHub::from_retained_application_sequence(",
            "Observability::new_production(",
            "ShardedConflictManager::with_observer(",
            "RunningCommandCoordinator::start_with_telemetry(",
            "RunningProjectionWorker::start(",
            "RunningColumnarWorker::start(",
            "ExactTextRuntime::open(",
            "RunningExactTextWorker::start(",
            "CheckedGrpcSecurityContext::new(",
            "activator.activate(",
        ] {
            assert_eq!(
                source.matches(constructor).count(),
                1,
                "unexpected construction count for {constructor}"
            );
        }
    }

    #[test]
    fn process_generation_is_sampled_once_before_service_publication() {
        let source = production_source();
        assert_eq!(
            source
                .matches("ProductionServerGenerationSource::new()")
                .count(),
            1
        );
        assert_eq!(source.matches(".next_generation()").count(), 1);
        let sample = source
            .find(".next_generation()")
            .expect("one generation sample");
        let activate = source
            .find("activator.activate(")
            .expect("service activation");
        let install = source
            .find("lifecycle.install_activated_with_telemetry(")
            .expect("route publication");
        assert!(sample < activate);
        assert!(activate < install);
    }

    #[test]
    fn hosted_request_id_authority_is_retained_without_premature_consumption() {
        let source = production_source();
        assert_eq!(source.matches("identifiers.request_ids()").count(), 1);
        assert!(source.contains("let hosted_request_ids = identifiers.request_ids();"));
        assert!(source.contains("hosted_request_ids: ServerRequestIdSource,"));
        assert!(source.contains("hosted_request_ids,"));
        assert!(source.contains("request_ids: self.hosted_request_ids.clone(),"));
        assert!(!source.contains("next_request_id("));
    }

    #[test]
    fn shutdown_order_is_route_jobs_workers_notifications_coordinator_ports_then_bounded_close() {
        let source = production_source();
        let body = source
            .split_once("pub(crate) async fn shutdown_with_stage_evidence")
            .expect("shutdown method")
            .1
            // Bound the body to this method only (not shutdown_for_maintenance).
            .split_once("pub(crate) async fn shutdown_for_maintenance")
            .expect("maintenance shutdown follows production shutdown")
            .0;
        let route = body.find("self.lifecycle.stop()").expect("route close");
        let jobs = body
            .find("self.spawner.wait_for_idle()")
            .expect("job drain");
        let columnar = body
            .find("let columnar = self")
            .expect("columnar worker drain");
        let projection = body
            .find("let projection = self")
            .expect("projection worker drain");
        let notifications = body.find("notifications.shutdown()").expect("hub stop");
        let coordinator = body
            .find("let coordinator = self")
            .expect("coordinator drain");
        let ports = body.find("let blocking = self").expect("port drain");
        let bounded_close = body
            .find("self.storage.complete_graceful_close()")
            .expect("bounded graceful close");
        assert!(route < jobs);
        assert!(jobs < columnar);
        assert!(columnar < projection);
        assert!(projection < notifications);
        assert!(notifications < coordinator);
        assert!(coordinator < ports);
        assert!(ports < bounded_close);
    }

    #[test]
    fn maintenance_shutdown_runs_bounded_close_after_the_final_port_drain() {
        let source = production_source();
        let body = source
            .split_once("pub(crate) async fn shutdown_for_maintenance_with_stage_evidence")
            .expect("maintenance shutdown method")
            .1
            .split_once("/// Cloned least-authority inputs")
            .expect("hosted dependencies follow maintenance shutdown")
            .0;
        let drain_boundary = body
            .find("MaintenanceRecoveryBoundary::DrainComplete")
            .expect("maintenance drain boundary");
        let ports = body.find("let blocking = self").expect("port drain");
        let bounded_close = body
            .find("self.storage.complete_graceful_close()")
            .expect("maintenance bounded close");
        let aggregation = body
            .find("shutdown_result_with_checkpoint_close(")
            .expect("error aggregation");
        assert!(drain_boundary < ports);
        assert!(ports < bounded_close);
        assert!(bounded_close < aggregation);
    }

    // req: STO-023, REC-004
    #[test]
    fn shutdown_failure_is_checked_before_combined_checkpoint_close() {
        let source = production_source();
        let ordinary = source
            .split_once("pub(crate) async fn shutdown_with_stage_evidence")
            .expect("ordinary shutdown")
            .1
            .split_once("pub(crate) async fn shutdown_for_maintenance")
            .expect("ordinary shutdown boundary")
            .0;
        let maintenance = source
            .split_once("pub(crate) async fn shutdown_for_maintenance_with_stage_evidence")
            .expect("maintenance shutdown")
            .1
            .split_once("/// Cloned least-authority inputs")
            .expect("maintenance shutdown boundary")
            .0;

        for body in [ordinary, maintenance] {
            let successful_drain = body
                .find("shutdown_prerequisites_succeeded([")
                .expect("all shutdown failures checked");
            let checkpoint = body
                .find("self.storage.complete_graceful_close()")
                .expect("conditional combined checkpoint/CLEAN write");
            assert!(successful_drain < checkpoint);
        }
    }

    // req: STO-023, REC-004
    #[test]
    fn shutdown_stage_success_requires_every_captured_stage_to_succeed() {
        assert!(shutdown_stages_succeeded(
            &None, &None, &None, false, &None, &None
        ));
        assert!(!shutdown_stages_succeeded(
            &None, &None, &None, true, &None, &None
        ));
    }

    #[test]
    fn shutdown_has_no_checkpoint_writer_or_proof_builder() {
        let source = production_source();
        assert!(!source.contains("write_shutdown_validated_prefix_checkpoint"));
        assert!(!source.contains("write_validated_prefix_checkpoint"));
        assert!(!source.contains("build_checkpoint_from_snapshot"));
        assert!(!source.contains("replace_checkpoint_entity_heads"));
    }

    #[test]
    fn every_failed_shutdown_prerequisite_vetoes_clean() {
        assert!(shutdown_prerequisites_succeeded([false; 6]));
        for failed in 0..6 {
            let mut prerequisites = [false; 6];
            prerequisites[failed] = true;
            assert!(
                !shutdown_prerequisites_succeeded(prerequisites),
                "failed prerequisite {failed} must veto CLEAN"
            );
        }
    }

    #[test]
    // req: STO-023, REC-004, PERF-019
    fn every_noncommitted_checkpoint_close_vetoes_graph_success() {
        use riffdb_storage_redb::GracefulLifecycleOutcomeV1::{
            CleanCommitted, CleanFailed, CleanNotAttempted, CleanUnknown,
        };

        assert!(checkpoint_close_succeeded(CleanCommitted));
        for failure in [CleanNotAttempted, CleanFailed, CleanUnknown] {
            assert!(!checkpoint_close_succeeded(failure));
        }

        let receipt = GracefulCheckpointCloseReceiptV1::barrier_failed([3, 0, 0]);
        let Err(error) =
            shutdown_result_with_checkpoint_close(None, None, None, false, None, None, receipt)
        else {
            panic!("barrier_failed must veto successful graph shutdown")
        };
        assert_eq!(error.checkpoint_close_receipt(), Some(receipt));
    }

    // req: PERF-019
    #[test]
    fn shutdown_stage_receipt_has_exact_v1_shape() {
        let evidence = ProductionGraphShutdownStageEvidence {
            graph_elapsed_us: 9,
            elapsed_us: [1, 2, 3, 4, 5, 6, 7, 8],
            columnar_shutdown: ColumnarWorkerShutdownObservation::BetweenPasses,
            checkpoint_close: GracefulCheckpointCloseReceiptV1::barrier_failed([9, 0, 0]),
        };
        assert_eq!(
            evidence.format_v1_line(),
            "riffdb-shutdown-stages-v1\t9\t1,2,3,4,5,6,7,8"
        );
        assert_eq!(
            evidence.format_checkpoint_close_v1_line(),
            "riffdb-graceful-checkpoint-close-v1\tbarrier_failed\tclean_not_attempted\t9,0,0"
        );
        assert_eq!(
            evidence.columnar_shutdown,
            ColumnarWorkerShutdownObservation::BetweenPasses
        );
    }

    // req: PERF-007, PERF-008, PERF-019
    #[test]
    fn process_graph_retains_all_closed_columnar_shutdown_observations() {
        for observation in [
            ColumnarWorkerShutdownObservation::BetweenPasses,
            ColumnarWorkerShutdownObservation::AbandonedUnpublished,
            ColumnarWorkerShutdownObservation::Failed,
        ] {
            let evidence = ProductionGraphShutdownStageEvidence {
                graph_elapsed_us: 0,
                elapsed_us: [0; super::PRODUCTION_SHUTDOWN_STAGE_COUNT],
                columnar_shutdown: observation,
                checkpoint_close: GracefulCheckpointCloseReceiptV1::barrier_failed([0; 3]),
            };
            assert_eq!(evidence.columnar_shutdown, observation);

            let error = super::ProductionGraphShutdownError::checkpoint_close_only()
                .with_columnar_shutdown_observation(observation);
            assert_eq!(error.columnar_shutdown_observation, Some(observation));
        }
    }

    // req: PERF-019
    #[test]
    fn shutdown_progress_labels_are_closed_and_redaction_safe() {
        assert_eq!(PRODUCTION_SHUTDOWN_STAGE_LABELS_V1.len(), 8);
        assert_eq!(PRODUCTION_SHUTDOWN_STAGE_LABELS_V1[0], "service_jobs_idle");
        assert_eq!(
            PRODUCTION_SHUTDOWN_STAGE_LABELS_V1[7],
            "validated_prefix_checkpoint_write"
        );
        assert!(PRODUCTION_SHUTDOWN_STAGE_LABELS_V1.iter().all(|label| {
            label
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte == b'_')
        }));
    }

    // req: PERF-019
    #[test]
    fn ordinary_shutdown_names_storage_release_after_final_certificate() {
        let source = production_source();
        let body = source
            .split_once("pub(crate) async fn shutdown_with_stage_evidence")
            .expect("ordinary shutdown")
            .1
            .split_once("pub(crate) async fn shutdown_for_maintenance")
            .expect("ordinary shutdown boundary")
            .0;
        let checkpoint = body
            .find("self.storage.complete_graceful_close()")
            .expect("final combined checkpoint and certificate");
        let release_boundary = body
            .find("ShutdownReleaseStage::GraphStorageRelease")
            .expect("named graph release");
        let release = body.find("drop(self)").expect("explicit graph release");
        assert!(checkpoint < release_boundary && release_boundary < release);
    }
}
