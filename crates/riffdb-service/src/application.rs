//! Object-safe operation-specific application-service traits.

use std::future::Future;
use std::pin::Pin;

use crate::{
    AbortContractMigrationRequest, ApplicationInstallationOperationResult,
    ApplyContractMigrationRequest, CheckContractMigrationRequest, ContractMigrationStartResult,
    ContractValidationResult, ControlContractMigrationResult, CreateCapabilityInvocation,
    CreateCapabilityResult, CreateOfflineBackupRequest, DeployContractRequest,
    DeployContractResult, DescribeEventRequest, DescribeEventResult, DiscoverCommandToolsRequest,
    DiscoverCommandToolsResult, DiscoverResourcesRequest, DiscoverResourcesResult,
    ExecuteCommandRequest, ExecuteCommandResult, ExplainCommandRequest, ExplainCommandResult,
    GetActiveContractRequest, GetActiveContractResult, GetApplicationInstallationRequest,
    GetApplicationInstallationResult, GetCommitRequest, GetCommitResult,
    GetContractMigrationOperationRequest, GetContractMigrationOperationResult,
    GetContractVersionRequest, GetContractVersionResult, GetEntityRequest, GetEntityResult,
    GetOfflineMaintenanceOperationRequest, GetOfflineMaintenanceOperationResult,
    GetProjectionStatusRequest, GetProjectionStatusResult, GetReactiveWakeupResult, HealthContext,
    HealthRequest, HealthResult, InspectVectorStateRequest, InspectVectorStateResult,
    ListPendingOutboxDeliveriesRequest, ListPendingOutboxDeliveriesResult,
    OfflineMaintenanceStartResult, PauseContractMigrationRequest, QueryProjectionRequest,
    QueryProjectionResult, RecoveryRestoreOfflineBackupInvocation, ReplayEventsRequest,
    ReplayEventsResult, RequestContext, ResolveCommandOutcomeRequest, ResolveCommandOutcomeResult,
    RestoreOfflineBackupInvocation, ResumeContractMigrationRequest, RetireOfflineBackupRequest,
    RevokeCapabilityRequest, RevokeCapabilityResult, ScanCommitsRequest, ScanCommitsResult,
    ScanIndexRequest, ScanIndexResult, ServiceResult, StartApplicationInstallationRequest,
    StatisticsRequest, StatisticsResult, SubscribeToCommitsRequest, SubscribeToCommitsResult,
    TailEventsRequest, TailEventsResult, TraceProvenanceRequest, TraceProvenanceResult,
    ValidateContractRequest,
};

/// One boxed, sendable operation future used to keep service traits object-safe.
pub type ServiceFuture<'a, T> = Pin<Box<dyn Future<Output = ServiceResult<T>> + Send + 'a>>;

/// Contract validation, explanation, deployment, and catalog reads.
pub trait ContractApplication: Send + Sync {
    /// Validates bounded contract source without deploying it.
    fn validate_contract(
        &self,
        context: RequestContext,
        request: ValidateContractRequest,
    ) -> ServiceFuture<'_, ContractValidationResult>;

    /// Explains one exact checked command plan.
    fn explain_command(
        &self,
        context: RequestContext,
        request: ExplainCommandRequest,
    ) -> ServiceFuture<'_, ExplainCommandResult>;

    /// Compiles and attempts one typed catalog deployment.
    fn deploy_contract(
        &self,
        context: RequestContext,
        request: DeployContractRequest,
    ) -> ServiceFuture<'_, DeployContractResult>;

    /// Reads the active checked contract descriptor.
    fn get_active_contract(
        &self,
        context: RequestContext,
        request: GetActiveContractRequest,
    ) -> ServiceFuture<'_, GetActiveContractResult>;

    /// Reads one exact historical checked contract descriptor.
    fn get_contract_version(
        &self,
        context: RequestContext,
        request: GetContractVersionRequest,
    ) -> ServiceFuture<'_, GetContractVersionResult>;
}

/// Checked command invocation and outcome recovery.
pub trait CommandApplication: Send + Sync {
    /// Executes one classified command through the sole-writer coordinator.
    fn execute_command(
        &self,
        context: RequestContext,
        request: ExecuteCommandRequest,
    ) -> ServiceFuture<'_, ExecuteCommandResult>;

    /// Resolves one durable outcome under current disclosure policy.
    fn resolve_command_outcome(
        &self,
        context: RequestContext,
        request: ResolveCommandOutcomeRequest,
    ) -> ServiceFuture<'_, ResolveCommandOutcomeResult>;

    /// Recovers the stored outcome of one exact resubmitted command.
    ///
    /// The request is the command submission whose result was lost. Nothing
    /// is admitted, reserved, or executed: a stored outcome is returned only
    /// when the durable record holds the same canonical input, a record for
    /// different input is the idempotency-key-reuse error, an absent record
    /// is `NotFound`, and a pending admission is `OutcomeUnknown`.
    fn recover_command_outcome(
        &self,
        context: RequestContext,
        request: ExecuteCommandRequest,
    ) -> ServiceFuture<'_, ResolveCommandOutcomeResult>;
}

/// Authoritative and derived data queries.
pub trait QueryApplication: Send + Sync {
    /// Reads one exact entity with policy-selected fields.
    fn get_entity(
        &self,
        context: RequestContext,
        request: GetEntityRequest,
    ) -> ServiceFuture<'_, GetEntityResult>;

    /// Scans one checked index with bounded server-side pagination.
    fn scan_index(
        &self,
        context: RequestContext,
        request: ScanIndexRequest,
    ) -> ServiceFuture<'_, ScanIndexResult>;

    /// Queries one exact projection generation/frontier boundary.
    fn query_projection(
        &self,
        context: RequestContext,
        request: QueryProjectionRequest,
    ) -> ServiceFuture<'_, QueryProjectionResult>;

    /// Reads one exact projection lifecycle status.
    fn get_projection_status(
        &self,
        context: RequestContext,
        request: GetProjectionStatusRequest,
    ) -> ServiceFuture<'_, GetProjectionStatusResult>;

    /// Inspects one compiler-declared vector field under exact role authority.
    fn inspect_vector_state(
        &self,
        _context: RequestContext,
        _request: InspectVectorStateRequest,
    ) -> ServiceFuture<'_, InspectVectorStateResult> {
        Box::pin(async { Err(riffdb_errors::PublicError::authorization_denied().into()) })
    }
}

/// Commit-log reads, subscription establishment, and provenance tracing.
pub trait CommitApplication: Send + Sync {
    /// Reads one exact application commit.
    fn get_commit(
        &self,
        context: RequestContext,
        request: GetCommitRequest,
    ) -> ServiceFuture<'_, GetCommitResult>;

    /// Scans an upper-fenced bounded commit page.
    fn scan_commits(
        &self,
        context: RequestContext,
        request: ScanCommitsRequest,
    ) -> ServiceFuture<'_, ScanCommitsResult>;

    /// Establishes one bounded, policy-filtered commit subscription.
    fn subscribe_to_commits(
        &self,
        context: RequestContext,
        request: SubscribeToCommitsRequest,
    ) -> ServiceFuture<'_, SubscribeToCommitsResult>;

    /// Traces from one exact commit or provenance selector.
    fn trace_provenance(
        &self,
        context: RequestContext,
        request: TraceProvenanceRequest,
    ) -> ServiceFuture<'_, TraceProvenanceResult>;
}

/// Symbolic event catalog, replay, and bounded tail reads.
pub trait EventServiceApplication: Send + Sync {
    /// Describes one event in the active checked catalog.
    fn describe_event(
        &self,
        context: RequestContext,
        request: DescribeEventRequest,
    ) -> ServiceFuture<'_, DescribeEventResult>;

    /// Replays one exact partition through an opaque continuation.
    fn replay_events(
        &self,
        context: RequestContext,
        request: ReplayEventsRequest,
    ) -> ServiceFuture<'_, ReplayEventsResult>;

    /// Performs one bounded unary tail observation.
    fn tail_events(
        &self,
        context: RequestContext,
        request: TailEventsRequest,
    ) -> ServiceFuture<'_, TailEventsResult>;
}

/// Health, statistics, capabilities, and outbox administration.
pub trait AdministrationApplication: Send + Sync {
    /// Durably fences the primary under distinct current administrative authority.
    fn fence_replication_primary(
        &self,
        _context: RequestContext,
        _request: crate::FenceReplicationPrimaryRequest,
    ) -> ServiceFuture<'_, crate::FenceReplicationPrimaryResult> {
        Box::pin(async { Err(riffdb_errors::PublicError::storage_unavailable().into()) })
    }

    /// Registers an immutable follower policy through current administrative authority.
    fn register_follower(
        &self,
        _context: RequestContext,
        _request: crate::RegisterFollowerRequest,
    ) -> ServiceFuture<'_, crate::RegisterFollowerResult> {
        Box::pin(async { Err(riffdb_errors::PublicError::storage_unavailable().into()) })
    }
    /// Ends one `CompensationFailed` saga as `AbortedUncompensated`, recording
    /// the operator, the reason, the time and the steps left uncompensated
    /// (`ADR-0381` decision 9). Only an unscoped full-role orchestrator in the
    /// saga's tenant may call it; no command runs. Administration gRPC and CLI
    /// only, never MCP or the application SDK surface.
    fn abandon_saga(
        &self,
        _context: RequestContext,
        _request: crate::AbandonSagaRequest,
    ) -> ServiceFuture<'_, crate::GetSagaResult> {
        Box::pin(async { Err(riffdb_errors::PublicError::storage_unavailable().into()) })
    }

    /// Acknowledges the loss of the store's retired promotion receipt
    /// (`ADR-0379` decision 11): an audited capability-administration command
    /// that writes the bounded external acknowledgement, quiets the standing
    /// `promotion_receipt_missing` finding and never lifts a fence.
    /// Administration gRPC and CLI only, never MCP or the application SDK
    /// surface.
    fn acknowledge_promotion_receipt_loss(
        &self,
        _context: RequestContext,
        _request: crate::AcknowledgePromotionReceiptLossRequest,
    ) -> ServiceFuture<'_, crate::AcknowledgePromotionReceiptLossResult> {
        Box::pin(async { Err(riffdb_errors::PublicError::storage_unavailable().into()) })
    }

    /// Reads the control plane's applied membership and policy (`ADR-0387`
    /// decision 12). Administration gRPC and CLI only.
    fn get_cluster_status(
        &self,
        _context: RequestContext,
        _request: crate::GetClusterStatusRequest,
    ) -> ServiceFuture<'_, crate::ClusterResult> {
        Box::pin(async { Err(riffdb_errors::PublicError::storage_unavailable().into()) })
    }

    /// Applies one explicit control-plane membership or policy change on the
    /// leader (`ADR-0387` decisions 8 and 12). Administration gRPC and CLI
    /// only. The completion borrows nothing: a caller drops its route and
    /// service references before awaiting it, since `cluster promote` on a
    /// follower leader replaces that follower's graph (ADR-0387 Amendment 3
    /// items 4 and 6).
    fn change_cluster(
        &self,
        _context: RequestContext,
        _request: crate::ChangeClusterRequest,
    ) -> ServiceFuture<'static, crate::ClusterResult> {
        Box::pin(async { Err(riffdb_errors::PublicError::storage_unavailable().into()) })
    }

    /// Retires exactly the selected registration generation through durable audit.
    fn retire_follower(
        &self,
        _context: RequestContext,
        _request: crate::RetireFollowerRequest,
    ) -> ServiceFuture<'_, crate::RetireFollowerResult> {
        Box::pin(async { Err(riffdb_errors::PublicError::storage_unavailable().into()) })
    }

    /// Returns either restricted pre-bootstrap or authenticated health.
    fn health(
        &self,
        context: HealthContext,
        request: HealthRequest,
    ) -> ServiceFuture<'_, HealthResult>;

    /// Returns bounded authenticated operational statistics.
    fn statistics(
        &self,
        context: RequestContext,
        request: StatisticsRequest,
    ) -> ServiceFuture<'_, StatisticsResult>;

    /// Performs exactly one normal or bootstrap capability-create invocation.
    fn create_capability(
        &self,
        invocation: CreateCapabilityInvocation,
    ) -> ServiceFuture<'_, CreateCapabilityResult>;

    /// Revokes one capability through current policy and the coordinator.
    fn revoke_capability(
        &self,
        context: RequestContext,
        request: RevokeCapabilityRequest,
    ) -> ServiceFuture<'_, RevokeCapabilityResult>;

    /// Lists bounded payload-free pending outbox status.
    fn list_pending_outbox_deliveries(
        &self,
        context: RequestContext,
        request: ListPendingOutboxDeliveriesRequest,
    ) -> ServiceFuture<'_, ListPendingOutboxDeliveriesResult>;
}

/// Policy-filtered offline maintenance with receipt-backed uncertainty recovery.
///
/// This surface is separate from [`AdministrationApplication`] because its
/// external maintenance receipt is the accepted audit exception. Its methods
/// never enter the durable `ServiceOperationV1` audit lifecycle.
pub trait OfflineMaintenanceApplication: Send + Sync {
    /// Admits or resolves one immutable offline-backup operation.
    fn create_offline_backup(
        &self,
        context: RequestContext,
        request: CreateOfflineBackupRequest,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult>;

    /// Admits or resolves one staged, independently authorized restore.
    fn restore_offline_backup(
        &self,
        invocation: RestoreOfflineBackupInvocation,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult>;

    /// Restores an exact selected archived suffix through the same offline ceremony.
    fn restore_archived_backup(
        &self,
        _invocation: crate::RestoreArchivedBackupInvocation,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult> {
        Box::pin(async { Err(riffdb_errors::PublicError::storage_unavailable().into()) })
    }

    /// Admits or resolves one receipted immutable-backup retirement.
    fn retire_offline_backup(
        &self,
        context: RequestContext,
        request: RetireOfflineBackupRequest,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult>;

    /// Admits or resolves the selector-free offline storage scrub (ADR-0203).
    fn start_offline_storage_scrub(
        &self,
        context: RequestContext,
        request: crate::StartOfflineStorageScrubRequest,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult>;

    /// Reads one bounded receipt-derived maintenance observation.
    fn get_offline_maintenance_operation(
        &self,
        context: RequestContext,
        request: GetOfflineMaintenanceOperationRequest,
    ) -> ServiceFuture<'_, GetOfflineMaintenanceOperationResult>;
}

/// Policy-filtered contract migration with receipt-backed uncertainty recovery.
pub trait ContractMigrationApplication: Send + Sync {
    /// Starts or resolves one complete read-only migration preflight.
    fn check_contract_migration(
        &self,
        context: RequestContext,
        request: CheckContractMigrationRequest,
    ) -> ServiceFuture<'_, ContractMigrationStartResult>;

    /// Starts or resolves one exactly confirmed staged migration.
    fn apply_contract_migration(
        &self,
        context: RequestContext,
        request: ApplyContractMigrationRequest,
    ) -> ServiceFuture<'_, ContractMigrationStartResult>;

    /// Observes one caller-stable or latest receipt after the selected database is ready.
    fn get_contract_migration_operation(
        &self,
        context: RequestContext,
        request: GetContractMigrationOperationRequest,
    ) -> ServiceFuture<'_, GetContractMigrationOperationResult>;

    /// Pauses an active online migration between bounded batches (`MIG-024`).
    fn pause_contract_migration(
        &self,
        context: RequestContext,
        request: PauseContractMigrationRequest,
    ) -> ServiceFuture<'_, ControlContractMigrationResult>;

    /// Resumes a paused online migration from the last committed journal batch (`MIG-024`).
    fn resume_contract_migration(
        &self,
        context: RequestContext,
        request: ResumeContractMigrationRequest,
    ) -> ServiceFuture<'_, ControlContractMigrationResult>;

    /// Aborts an active or paused online migration cleanly (`MIG-024`).
    fn abort_contract_migration(
        &self,
        context: RequestContext,
        request: AbortContractMigrationRequest,
    ) -> ServiceFuture<'_, ControlContractMigrationResult>;
}

/// Policy-filtered exact application installation campaign orchestration.
///
/// This operator-only trait is intentionally separate from [`ApplicationService`]
/// so generated/stable application clients cannot acquire installation methods
/// merely by receiving the ordinary application facade.
pub trait ApplicationInstallationApplication: Send + Sync {
    /// Starts, resumes, or resolves one exact caller-stable campaign.
    fn start_application_installation(
        &self,
        context: RequestContext,
        request: StartApplicationInstallationRequest,
    ) -> ServiceFuture<'_, ApplicationInstallationOperationResult>;

    /// Observes one protected campaign after resolving its retained lineage.
    fn get_application_installation(
        &self,
        context: RequestContext,
        request: GetApplicationInstallationRequest,
    ) -> ServiceFuture<'_, GetApplicationInstallationResult>;
}

/// Recovery-only restore capability exposed while no current database is trusted.
///
/// This trait is intentionally not a supertrait of [`ApplicationService`].
/// The server lifecycle may expose it only for an empty, unreadable, or corrupt
/// target. Its one operation delegates complete staging validation plus fresh
/// staged authentication and authorization to the recovery coordinator.
pub trait RecoveryOfflineMaintenanceApplication: Send + Sync {
    /// Stages, validates, freshly authorizes, and then admits one restore.
    fn restore_offline_backup(
        &self,
        invocation: RecoveryRestoreOfflineBackupInvocation,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult>;
    /// Validates and authorizes a private archive candidate before admission.
    fn restore_archived_backup(
        &self,
        _invocation: crate::RecoveryRestoreArchivedBackupInvocation,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult> {
        Box::pin(async { Err(riffdb_errors::PublicError::storage_unavailable().into()) })
    }
}

/// Exact current-database restore retry after an interrupted healthy restore.
///
/// This trait is intentionally not a supertrait of [`ApplicationService`] or
/// [`OfflineMaintenanceApplication`]. It can neither create a backup nor
/// observe a receipt, and one instance is frozen to a single operation
/// identity before it is published by the server lifecycle.
pub trait RestoreRetryOfflineMaintenanceApplication: Send + Sync {
    /// Reauthorizes and reacquires the one frozen restore operation.
    fn restore_offline_backup(
        &self,
        invocation: RestoreOfflineBackupInvocation,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult>;

    /// Reauthorizes the exact archived restore, preserving its distinct input identity.
    fn restore_archived_backup(
        &self,
        _invocation: crate::RestoreArchivedBackupInvocation,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult> {
        Box::pin(async { Err(riffdb_errors::PublicError::storage_unavailable().into()) })
    }
}

/// Current-policy-filtered command-tool and resource discovery.
pub trait DiscoveryApplication: Send + Sync {
    /// Lists visible command descriptors with compiler-owned names verbatim.
    fn discover_command_tools(
        &self,
        context: RequestContext,
        request: DiscoverCommandToolsRequest,
    ) -> ServiceFuture<'_, DiscoverCommandToolsResult>;

    /// Lists visible semantic resource descriptors.
    fn discover_resources(
        &self,
        context: RequestContext,
        request: DiscoverResourcesRequest,
    ) -> ServiceFuture<'_, DiscoverResourcesResult>;

    /// Reads the opaque generation for the singleton reactive wakeup resource.
    fn get_reactive_wakeup(
        &self,
        context: RequestContext,
    ) -> ServiceFuture<'_, GetReactiveWakeupResult>;
}

/// Marker trait grouping the coherent object-safe application surfaces.
pub trait ApplicationService:
    ContractApplication
    + CommandApplication
    + QueryApplication
    + CommitApplication
    + EventServiceApplication
    + AdministrationApplication
    + OfflineMaintenanceApplication
    + ApplicationInstallationApplication
    + DiscoveryApplication
    + crate::SymbolicQueryApplication
    + crate::ProjectedQueryApplication
    + crate::EventConsumerServiceApplication
    + crate::ContextualSubscriptionApplication
    + crate::LiveNamedQueryApplication
{
}

impl<T> ApplicationService for T where
    T: ContractApplication
        + CommandApplication
        + QueryApplication
        + CommitApplication
        + EventServiceApplication
        + AdministrationApplication
        + OfflineMaintenanceApplication
        + ApplicationInstallationApplication
        + DiscoveryApplication
        + crate::SymbolicQueryApplication
        + crate::ProjectedQueryApplication
        + crate::EventConsumerServiceApplication
        + crate::ContextualSubscriptionApplication
        + crate::LiveNamedQueryApplication
{
}
