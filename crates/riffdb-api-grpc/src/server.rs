//! Tonic service implementations over the API-neutral application service.

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use futures_util::future::{AbortHandle, Abortable, join_all};
use futures_util::stream::{FuturesUnordered, StreamExt};
use riffdb_auth::{
    AuthenticatedPrincipal, AuthenticationContext, CapabilityDigestKeyProvider,
    CredentialAuthenticator,
};
use riffdb_errors::{
    ApplicationError, ApplicationErrorCode, ApplicationErrorContext, ApplicationOperation,
    PublicError, PublicErrorKind,
};
use riffdb_proto::{
    MAX_CONTRACT_MIGRATION_REQUEST_BYTES, MAX_EXECUTE_REQUEST_BYTES, MAX_PUBLIC_REQUEST_BYTES,
    MAX_PUBLIC_RESPONSE_BYTES, PublicWireError, app::v1 as app_v1, application_error_to_proto, v1,
    validate_public_message,
};
use riffdb_service::{
    ApplicationErrorContextBuilder, ApplicationExportApplication, ApplicationReimportApplication,
    ApplicationService, BootstrapCapabilityResult, BootstrapRequestContext, CommitSubscription,
    CommitSubscriptionEvent, ContractMigrationApplication, CreateCapabilityInvocation,
    CreateCapabilityResult, DeployContractResult, HealthContext, HealthRequest, HealthResult,
    LiveQuerySubscription, LiveQueryUpdate, MAX_COMMIT_SUBSCRIPTION_LIFETIME, ReadPipelineStage,
    RecoveryOfflineMaintenanceApplication, RecoveryRestoreOfflineBackupInvocation,
    RequestCancellationHandle, RequestContext, RequestControl, RestoreOfflineBackupInvocation,
    RestoreRetryOfflineMaintenanceApplication, ServiceFailure, ServiceFuture, ServiceResult,
    ServiceTelemetry, ServiceTelemetryEvent, WriteServiceStage,
};
use riffdb_types::{
    Audience, ContractLineage, ContractVersion, CutoverHoldClassV1, DatabaseAlias,
    MAX_DATABASES_PER_PROCESS, OfflineMaintenanceInputHash, OfflineMaintenanceOperationId,
    RequestId, ServiceOperationV1,
};
use tonic::codegen::tokio_stream::Stream;
use tonic::metadata::MetadataMap;
use tonic::{Request, Response, Status};

use crate::authentication::{
    AUTHORIZATION_METADATA_KEY, BOOTSTRAP_TOKEN_METADATA_KEY, UNAUTHENTICATED_MESSAGE,
    authenticate_and_retain_normal_request, authenticate_normal_request,
    prepare_loopback_bootstrap_token, retain_normal_request_credential,
};
use crate::conversion::*;
use crate::error::{
    RESPONSE_TOO_LARGE_MESSAGE, status_from_application_boundary, status_from_application_error,
    status_from_application_failure, status_from_public_error, status_from_service_failure,
    structural_validation_status,
};
use crate::generated::admin_service_server::{AdminService, AdminServiceServer};
use crate::generated::application_session_service_server::{
    ApplicationSessionService, ApplicationSessionServiceServer,
};
use crate::generated::command_service_server::{CommandService, CommandServiceServer};
use crate::generated::commit_service_server::{CommitService, CommitServiceServer};
use crate::generated::contract_service_server::{ContractService, ContractServiceServer};
use crate::generated::event_service_server::{EventService, EventServiceServer};
use crate::generated::query_service_server::{QueryService, QueryServiceServer};
use crate::generated_app::application_query_service_server::{
    ApplicationQueryService, ApplicationQueryServiceServer,
};
use crate::projected_query_conversion::{
    execute_projected_query_request_from_proto, execute_projected_query_result_to_proto_for_request,
};
use crate::{DATABASE_METADATA_KEY, EMERGENCY_INTERNAL_MESSAGE};

const GRPC_TIMEOUT_METADATA_KEY: &str = "grpc-timeout";
#[path = "replication.rs"]
mod replication;
pub use replication::ReplicationResponseStream;
#[path = "control_plane.rs"]
mod control_plane;
pub use control_plane::{
    ControlPlaneRpcHandler, ControlPlaneServiceServer, DesigneeStanding, MemberStreamBinding,
    MemberStreamEnd, MemberStreamGuard, MemberStreamPhase, VerifiedPeerCertificate,
    control_rpc_method_label,
};
#[cfg(feature = "client")]
pub use control_plane::{ControlPlaneWireClient, ControlPlaneWireError};
const APPLICATION_SESSION_PROTOCOL_V1: u32 = 1;
const MAX_APPLICATION_SESSION_IN_FLIGHT: usize = 128;
const MAX_APPLICATION_SESSION_WORK: u64 = 1_048_576;
const MAX_APPLICATION_SESSION_LIFETIME: Duration = Duration::from_secs(15 * 60);
const MAX_APPLICATION_SESSION_OUTPUT_STALL: Duration = Duration::from_secs(30);
const MAX_APPLICATION_SESSION_ERROR_DETAILS_BYTES: usize = 64 * 1024;

/// Server-owned atomic route across initializing and activated service stages.
pub trait GrpcLifecycleRoute: Send + Sync {
    /// Admits only the dedicated, externally audited promotion service.
    fn admit_follower_promotion(
        &self,
    ) -> Option<Arc<dyn riffdb_service::FollowerPromotionApplication>> {
        None
    }

    /// Admits only the dedicated, FenceReplicationPrimary-authorized demotion service.
    fn admit_primary_demotion(
        &self,
    ) -> Option<Arc<dyn riffdb_service::PrimaryDemotionApplication>> {
        None
    }

    /// Admits the administrative replication service only in the ready stage.
    fn admit_replication(&self) -> Option<Arc<dyn riffdb_service::ReplicationApplication>> {
        None
    }

    /// Admits the database's control-plane endpoint once it runs (`ADR-0387`).
    fn admit_control_plane(&self) -> Option<Arc<dyn ControlPlaneRpcHandler>> {
        None
    }

    /// Atomically admits one authenticated operation in the current lifecycle.
    ///
    /// Implementations must reject before authentication when the operation is
    /// unavailable, and must never return a service for a broader lifecycle
    /// surface than the supplied exact operation permits.
    fn admit_authenticated(
        &self,
        operation: ServiceOperationV1,
    ) -> Option<Arc<dyn ApplicationService>>;

    /// Atomically admits one current-database maintenance action.
    ///
    /// This separate process-local registry must never be converted into a
    /// durable [`ServiceOperationV1`] value. Restore admission carries the
    /// structurally checked operation identity so retry-only lifecycle stages
    /// reject unrelated requests before credential authentication.
    fn admit_offline_maintenance(
        &self,
        operation: GrpcOfflineMaintenanceOperation,
    ) -> Option<Arc<dyn ApplicationService>>;

    /// Returns the typed refusal for offline maintenance this route withholds
    /// for its cause, or `None` when the answer is the retryable
    /// `StorageUnavailable`.
    ///
    /// ADR-0062 Amendments 1 and 2: a database with no active contract
    /// refuses every offline-maintenance RPC with the non-retryable
    /// `ContractMismatch` that names no version, before any receipt, read or
    /// authorization. The route gives it only to an authenticated caller
    /// (Amendment 3).
    fn offline_maintenance_refusal(&self) -> Option<PublicError>;

    /// Atomically admits one current-database contract-migration action.
    fn admit_contract_migration(
        &self,
        _operation: GrpcContractMigrationOperation,
    ) -> Option<Arc<dyn ContractMigrationApplication>> {
        None
    }

    /// Atomically admits one current-database symbolic export action.
    fn admit_application_export(
        &self,
        _operation: GrpcApplicationExportOperation,
    ) -> Option<Arc<dyn ApplicationExportApplication>> {
        None
    }

    /// Atomically admits one current-database compiler-owned reimport action.
    fn admit_application_reimport(
        &self,
        _operation: GrpcApplicationReimportOperation,
    ) -> Option<Arc<dyn ApplicationReimportApplication>> {
        None
    }

    /// Returns the sole current-database restore retry service for exact input.
    ///
    /// This capability is disjoint from the ordinary application service and
    /// cannot create a backup, observe a receipt, or invoke another operation.
    fn admit_restore_retry(
        &self,
        operation_id: OfflineMaintenanceOperationId,
        input_hash: OfflineMaintenanceInputHash,
    ) -> Option<Arc<dyn RestoreRetryOfflineMaintenanceApplication>>;

    /// Returns the sole restricted staged-only restore service for exact input.
    ///
    /// Recovery mode exposes no normal application service, backup creation,
    /// receipt polling, or current-database security context.
    fn admit_recovery_restore(
        &self,
        operation_id: OfflineMaintenanceOperationId,
        input_hash: OfflineMaintenanceInputHash,
    ) -> Option<Arc<dyn RecoveryOfflineMaintenanceApplication>>;

    /// Returns the checked transport security installed after startup validation.
    ///
    /// Callers must first establish that the exact lifecycle operation is
    /// admissible. Initializing and stopped routes return no context.
    fn security_context(&self) -> Option<CheckedGrpcSecurityContext>;

    /// Returns the security context every request is authenticated against
    /// before any readiness admission, or `None` where this route cannot
    /// authenticate an ordinary caller yet.
    ///
    /// ADR-0391 Amendment 1: a database in `DeploymentRequired`, `Ready` or
    /// `Exhausted` returns its context (decision 1). Before bootstrap, while
    /// initializing or stopped, with the store offline for maintenance, and
    /// in recovery it returns `None`, and admission answers first (decision
    /// 2). It never admits anything.
    fn serving_security_context(&self) -> Option<CheckedGrpcSecurityContext>;

    /// Samples readiness and the checked security context for inbound authentication.
    /// A swapping route implements this with one read of its active generation.
    fn admission_security_context(&self) -> GrpcAdmissionSecurityContext {
        match self.serving_security_context() {
            Some(security) => GrpcAdmissionSecurityContext::Serving(security),
            None if self.awaiting_successor_routes() => {
                GrpcAdmissionSecurityContext::AwaitingSuccessor
            }
            None => GrpcAdmissionSecurityContext::Unavailable,
        }
    }

    /// Returns current-database authentication scoped only to an admitted retry.
    fn restore_retry_security_context(&self) -> Option<CheckedGrpcRestoreRetrySecurityContext>;

    /// Returns the one opaque process generation installed with the activated route.
    ///
    /// The bytes are presentation-only and carry no semantic or authorization
    /// meaning. Initializing and stopped routes must not expose them.
    fn server_generation(&self) -> Option<[u8; 16]>;

    /// Returns the durable history incarnation fixed at activation.
    ///
    /// Absent only while initializing or stopped. Clients use this value to
    /// detect restore rewinds of sequence-derived observations.
    fn history_incarnation(&self) -> Option<u64>;

    /// Routes restricted Health through the current API-neutral service stage.
    fn restricted_health(&self, request: HealthRequest) -> Option<ServiceFuture<'_, HealthResult>>;

    /// Checks whether bootstrap token preparation is legal without changing state.
    fn bootstrap_available(&self) -> bool;

    /// Atomically admits one legal bootstrap attempt and returns its exact service.
    ///
    /// At most one caller may hold bootstrap admission. For initial bootstrap,
    /// the transition must close the shared pre-bootstrap Health issuer before
    /// returning, so submission has no close-versus-submit race.
    fn begin_bootstrap(&self) -> Option<Arc<dyn ApplicationService>>;

    /// Applies the terminal lifecycle disposition for the admitted bootstrap attempt.
    ///
    /// `Created` and `Replayed` transition to authenticated deployment-required
    /// routing. `OutcomeUnknown`, `Failed`, and `Abandoned` stop routing. The
    /// server-owned route applies the separately reviewed conflict disposition.
    fn finish_bootstrap(&self, completion: GrpcBootstrapCompletion);

    /// Applies the terminal lifecycle disposition for an admitted first deployment.
    fn finish_deployment(&self, completion: GrpcDeploymentCompletion);

    /// Returns the service telemetry sink for read-pipeline residual stages.
    ///
    /// Populated after activation on production routes. Test and initializing
    /// routes return `None` (stages are simply not recorded).
    fn read_stage_telemetry(&self) -> Option<Arc<dyn ServiceTelemetry>> {
        None
    }

    /// Acquires a bounded cutover-hold permit for a caller of `class`
    /// (`ADR-0352` Decision 1.4, `ADR-0380` decision 3), returning `Immediate`
    /// in steady state, for a read or control while a proposal is open, or
    /// `Parked` (`<= 4,096` FIFO waiters, `<= 3s` ceiling) otherwise.
    fn try_acquire_cutover_permit(
        &self,
        class: CutoverHoldClassV1,
    ) -> Option<CutoverPermitAttempt> {
        let _ = class;
        None
    }

    /// Whether a committed cutover swap has taken this route's generation
    /// down, so a request has nothing to authenticate against until the
    /// successor's routes are installed (`ADR-0380` Amendment 4 item 2).
    fn awaiting_successor_routes(&self) -> bool {
        false
    }

    /// Waits, holding no inbound permit and no waiter slot, until the
    /// successor's routes are installed or `until` passes; returns whether
    /// routes are installed (`ADR-0380` Amendment 4 item 2).
    fn wait_for_successor_routes(
        &self,
        until: Instant,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        let _ = until;
        Box::pin(std::future::ready(true))
    }

    /// Inspects or signals an open contract-cutover proposal for one
    /// `ChangeCluster` arm (`ADR-0380` decision 13): returns `false` when the
    /// change must be refused retryably (`SwitchoverTo` while `Proposed`), and
    /// `true` otherwise (having signalled `MembershipChange` withdrawal if a
    /// voter membership change met `Proposed`).
    fn prepare_cluster_change_for_cutover(&self, _change: &riffdb_service::ClusterChange) -> bool {
        true
    }
}

/// One route observation before authentication or inbound work is admitted.
#[derive(Debug)]
pub enum GrpcAdmissionSecurityContext {
    /// A serving generation can check ordinary credentials.
    Serving(CheckedGrpcSecurityContext),
    /// A committed swap withdrew the prior generation while routing to its successor.
    AwaitingSuccessor,
    /// This lifecycle stage admits or refuses the request before authenticating.
    Unavailable,
}

/// RAII guard tracking an in-flight request across a `CutoverHoldGate` (`MIG-022`).
pub struct CutoverInFlightGuard {
    on_drop: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl CutoverInFlightGuard {
    /// Creates an in-flight guard invoking `on_drop` exactly once on drop.
    #[must_use]
    pub fn new(on_drop: impl FnOnce() + Send + Sync + 'static) -> Self {
        Self {
            on_drop: Some(Box::new(on_drop)),
        }
    }
}

impl fmt::Debug for CutoverInFlightGuard {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CutoverInFlightGuard([ACTIVE])")
    }
}

impl Drop for CutoverInFlightGuard {
    fn drop(&mut self) {
        if let Some(on_drop) = self.on_drop.take() {
            on_drop();
        }
    }
}

/// The latest instant a request on a connection that has not authenticated
/// may wait before it authenticates and is still answered: the connection's
/// pre-authentication deadline less a margin. The listener puts it in each
/// request's extensions; it is `None` once the connection authenticated
/// (`ADR-0380` Amendment 4 item 2).
#[derive(Clone)]
pub struct PreAuthenticationAnswerDeadline(Arc<dyn Fn() -> Option<Instant> + Send + Sync>);

impl PreAuthenticationAnswerDeadline {
    /// Reads the connection's answer deadline from `deadline` when asked.
    #[must_use]
    pub fn new(deadline: impl Fn() -> Option<Instant> + Send + Sync + 'static) -> Self {
        Self(Arc::new(deadline))
    }

    /// The answer deadline, while the connection has not authenticated.
    #[must_use]
    pub fn get(&self) -> Option<Instant> {
        (self.0)()
    }
}

impl fmt::Debug for PreAuthenticationAnswerDeadline {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PreAuthenticationAnswerDeadline")
    }
}

/// How much earlier than a request's own deadline its cutover park ends, so
/// the deadline outcome reaches the caller before the transport's timer for
/// the same deadline, started on arrival, cancels the call.
const PARKED_CUTOVER_DEADLINE_LEAD: Duration = Duration::from_millis(5);

/// A parked caller's wait for the cutover gate, ended at `deadline` with the
/// deadline outcome (`ADR-0380` Amendment 3 item 3): a write parked behind a
/// committed swap waits for the release or its own deadline, on every
/// transport alike.
async fn park_within_deadline(
    parked: std::pin::Pin<
        Box<dyn Future<Output = Result<CutoverInFlightGuard, PublicError>> + Send>,
    >,
    deadline: Instant,
) -> Result<CutoverInFlightGuard, ParkedCutoverEnd> {
    match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), parked).await {
        Ok(Ok(guard)) => Ok(guard),
        Ok(Err(error)) => Err(ParkedCutoverEnd::Refused(error)),
        Err(_elapsed) => Err(ParkedCutoverEnd::DeadlineExceeded),
    }
}

/// Why a parked cutover wait ended without a permit.
enum ParkedCutoverEnd {
    /// The gate refused the caller.
    Refused(PublicError),
    /// The caller's own deadline passed while it was parked.
    DeadlineExceeded,
}

impl ParkedCutoverEnd {
    fn status(&self, refused: impl FnOnce(&PublicError) -> Status) -> Status {
        match self {
            Self::Refused(error) => refused(error),
            Self::DeadlineExceeded => {
                status_from_service_failure(&ServiceFailure::DeadlineExceeded)
            }
        }
    }
}

/// Fast-path vs parked outcome of `GrpcLifecycleRoute::try_acquire_cutover_permit`.
pub enum CutoverPermitAttempt {
    /// Gate is open; caller proceeds immediately on the fast path.
    Immediate(CutoverInFlightGuard),
    /// Gate is holding during `CuttingOver`; caller parks in FIFO order.
    Parked(
        std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<CutoverInFlightGuard, PublicError>>
                    + Send
                    + 'static,
            >,
        >,
    ),
    /// Gate waiter queue (`4,096`) is full; caller receives retryable `StorageUnavailable`.
    Rejected(PublicError),
}

impl fmt::Debug for CutoverPermitAttempt {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Immediate(_) => formatter.write_str("CutoverPermitAttempt::Immediate"),
            Self::Parked(_) => formatter.write_str("CutoverPermitAttempt::Parked"),
            Self::Rejected(_) => formatter.write_str("CutoverPermitAttempt::Rejected"),
        }
    }
}

/// Bounded selector registry for independently owned database lifecycle routes.
pub struct GrpcDatabaseRoutes {
    routes: RwLock<BTreeMap<DatabaseAlias, Arc<dyn GrpcLifecycleRoute>>>,
    /// Control-plane endpoints the process holds, beside the lifecycle
    /// routes rather than inside one (ADR-0393 Amendment 1 decision 1): a
    /// route replacement never removes, replaces or wakes one.
    control_endpoints: RwLock<BTreeMap<DatabaseAlias, Arc<dyn ControlPlaneRpcHandler>>>,
}

impl GrpcDatabaseRoutes {
    /// Constructs a canonical registry. Duplicate, empty, or oversized
    /// registries fail before a transport can be served.
    pub fn new(
        routes: impl IntoIterator<Item = (DatabaseAlias, Arc<dyn GrpcLifecycleRoute>)>,
    ) -> Result<Self, GrpcDatabaseRoutesError> {
        let mut checked = BTreeMap::new();
        for (alias, route) in routes {
            if checked.len() >= MAX_DATABASES_PER_PROCESS || checked.insert(alias, route).is_some()
            {
                return Err(GrpcDatabaseRoutesError);
            }
        }
        if checked.is_empty() {
            return Err(GrpcDatabaseRoutesError);
        }
        Ok(Self {
            routes: RwLock::new(checked),
            control_endpoints: RwLock::new(BTreeMap::new()),
        })
    }

    fn single(route: Arc<dyn GrpcLifecycleRoute>) -> Self {
        Self {
            routes: RwLock::new(BTreeMap::from([(DatabaseAlias::default_alias(), route)])),
            control_endpoints: RwLock::new(BTreeMap::new()),
        }
    }

    /// Registers the process-held control-plane endpoint of database
    /// `alias` (ADR-0393 Amendment 1 decision 1), once for the life of the
    /// process. A second registration for the alias, or one for an alias the
    /// registry does not hold, is refused.
    pub fn hold_control_endpoint(
        &self,
        alias: DatabaseAlias,
        endpoint: Arc<dyn ControlPlaneRpcHandler>,
    ) -> Result<(), GrpcDatabaseRoutesError> {
        if !self.contains(&alias) {
            return Err(GrpcDatabaseRoutesError);
        }
        let mut endpoints = self
            .control_endpoints
            .write()
            .map_err(|_| GrpcDatabaseRoutesError)?;
        if endpoints.contains_key(&alias) {
            return Err(GrpcDatabaseRoutesError);
        }
        endpoints.insert(alias, endpoint);
        Ok(())
    }

    /// The control endpoint the request's database metadata selects, by the
    /// same selector rule as the lifecycle routes but never through one.
    fn select_control_endpoint(
        &self,
        metadata: &MetadataMap,
    ) -> Option<Arc<dyn ControlPlaneRpcHandler>> {
        let alias = self.select(metadata).map(|(alias, _)| alias)?;
        self.control_endpoints.read().ok()?.get(&alias).cloned()
    }

    /// Looks up one database's control endpoint directly by alias (`ADR-0444`).
    pub(crate) fn control_endpoint_by_alias(
        &self,
        alias: &DatabaseAlias,
    ) -> Option<Arc<dyn ControlPlaneRpcHandler>> {
        self.control_endpoints.read().ok()?.get(alias).cloned()
    }

    /// Returns any registered control endpoint on this node for shared
    /// node-level leaf validity checks on `AppendBatch` (`ADR-0444` Decision 3).
    pub(crate) fn any_control_endpoint(&self) -> Option<Arc<dyn ControlPlaneRpcHandler>> {
        self.control_endpoints.read().ok()?.values().next().cloned()
    }

    /// Current lifecycle route registered for `alias`, if any.
    #[must_use]
    pub fn route(&self, alias: &DatabaseAlias) -> Option<Arc<dyn GrpcLifecycleRoute>> {
        self.routes.read().ok()?.get(alias).cloned()
    }

    /// Atomically replaces one existing alias after its old graph is closed.
    pub fn replace(
        &self,
        alias: &DatabaseAlias,
        route: Arc<dyn GrpcLifecycleRoute>,
    ) -> Result<(), GrpcDatabaseRoutesError> {
        let mut routes = self.routes.write().map_err(|_| GrpcDatabaseRoutesError)?;
        let existing = routes.get_mut(alias).ok_or(GrpcDatabaseRoutesError)?;
        *existing = route;
        Ok(())
    }

    /// Atomically registers a newly provisioned database alias if capacity and uniqueness allow.
    pub fn insert(
        &self,
        alias: DatabaseAlias,
        route: Arc<dyn GrpcLifecycleRoute>,
    ) -> Result<(), GrpcDatabaseRoutesError> {
        let mut routes = self.routes.write().map_err(|_| GrpcDatabaseRoutesError)?;
        if routes.len() >= MAX_DATABASES_PER_PROCESS || routes.contains_key(&alias) {
            return Err(GrpcDatabaseRoutesError);
        }
        routes.insert(alias, route);
        Ok(())
    }

    /// Atomically removes a deprovisioned database alias while preserving at least one active route.
    pub fn remove(&self, alias: &DatabaseAlias) -> Result<(), GrpcDatabaseRoutesError> {
        let mut routes = self.routes.write().map_err(|_| GrpcDatabaseRoutesError)?;
        if routes.len() <= 1 || !routes.contains_key(alias) {
            return Err(GrpcDatabaseRoutesError);
        }
        routes.remove(alias);
        Ok(())
    }

    /// Returns whether the route registry currently contains `alias`.
    #[must_use]
    pub fn contains(&self, alias: &DatabaseAlias) -> bool {
        self.routes
            .read()
            .is_ok_and(|routes| routes.contains_key(alias))
    }

    fn select(
        &self,
        metadata: &MetadataMap,
    ) -> Option<(DatabaseAlias, Arc<dyn GrpcLifecycleRoute>)> {
        let routes = self.routes.read().ok()?;
        let mut selectors = metadata.get_all(DATABASE_METADATA_KEY).iter();
        let selected = selectors.next();
        if selectors.next().is_some() {
            return None;
        }
        match selected {
            Some(value) => {
                let alias = value
                    .to_str()
                    .ok()
                    .and_then(|value| DatabaseAlias::new(value).ok())?;
                routes.get(&alias).cloned().map(|route| (alias, route))
            }
            None if routes.len() == 1 => routes
                .iter()
                .next()
                .map(|(alias, route)| (alias.clone(), Arc::clone(route))),
            None => None,
        }
    }
}

impl fmt::Debug for GrpcDatabaseRoutes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GrpcDatabaseRoutes")
            .field(
                "database_count",
                &self.routes.read().map_or(0, |routes| routes.len()),
            )
            .finish_non_exhaustive()
    }
}

/// A database route registry violated its closed count or uniqueness rules.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GrpcDatabaseRoutesError;

impl fmt::Display for GrpcDatabaseRoutesError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("invalid gRPC database route registry")
    }
}

impl Error for GrpcDatabaseRoutesError {}

/// Closed transport-local offline-maintenance admission registry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GrpcOfflineMaintenanceOperation {
    /// Start or resolve immutable backup creation.
    CreateBackup,
    /// Start or resolve immutable backup retirement.
    RetireBackup,
    /// Start or resolve the selector-free offline storage scrub (ADR-0203).
    StorageScrub,
    /// Start or resolve staged restore with its checked receipt and semantic-input identity.
    RestoreBackup {
        /// Caller-stable receipt identity.
        operation_id: OfflineMaintenanceOperationId,
        /// Canonical operation kind, name, and replacement-confirmation identity.
        input_hash: OfflineMaintenanceInputHash,
    },
    /// Observe one protected external receipt.
    GetOperation,
}

/// Closed transport-local contract-migration admission registry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GrpcContractMigrationOperation {
    /// Start or resolve one read-only preflight.
    Check,
    /// Start or resolve one staged apply.
    Apply,
    /// Observe one protected external receipt.
    GetOperation,
    /// Pause an active online migration (`MIG-024`).
    Pause,
    /// Resume a paused online migration (`MIG-024`).
    Resume,
    /// Abort an active or paused online migration (`MIG-024`).
    Abort,
}

impl GrpcContractMigrationOperation {
    /// How the control meets an open cutover proposal (`ADR-0380` decision
    /// 17): status, pause, resume and abort answer without parking; a check
    /// or an apply parks with the writes.
    #[must_use]
    pub const fn cutover_hold_class(self) -> CutoverHoldClassV1 {
        match self {
            Self::GetOperation | Self::Pause | Self::Resume | Self::Abort => {
                CutoverHoldClassV1::Control
            }
            Self::Check | Self::Apply => CutoverHoldClassV1::Write,
        }
    }
}

/// The cutover hold class of one gRPC method at HTTP ingress (`ADR-0380`
/// decision 3). A method the transport does not classify parks.
#[must_use]
pub fn cutover_hold_class_for_path(path: &str) -> CutoverHoldClassV1 {
    if let Some((operation, _, _)) = normal_v1_method(path) {
        return operation.cutover_hold_class();
    }
    match path {
        "/riffdb.v1.AdminService/Health" => ServiceOperationV1::GetHealth.cutover_hold_class(),
        "/riffdb.v1.AdminService/GetContractMigrationOperation" => {
            GrpcContractMigrationOperation::GetOperation.cutover_hold_class()
        }
        "/riffdb.v1.AdminService/GetOfflineMaintenanceOperation" => CutoverHoldClassV1::Read,
        "/riffdb.v1.AdminService/PauseContractMigration" => {
            GrpcContractMigrationOperation::Pause.cutover_hold_class()
        }
        "/riffdb.v1.AdminService/ResumeContractMigration" => {
            GrpcContractMigrationOperation::Resume.cutover_hold_class()
        }
        "/riffdb.v1.AdminService/AbortContractMigration" => {
            GrpcContractMigrationOperation::Abort.cutover_hold_class()
        }
        // ADR-0380 decision 4 & ADR-0389 decision 8: offline maintenance starts
        // bypass the proposal hold so `admit_start` returns the typed
        // `MaintenanceBusy` response immediately instead of parking on the gate
        // until the cutover hold timeout expires.
        "/riffdb.v1.AdminService/CreateOfflineBackup"
        | "/riffdb.v1.AdminService/RetireOfflineBackup"
        | "/riffdb.v1.AdminService/StartOfflineStorageScrub" => CutoverHoldClassV1::Control,
        _ => CutoverHoldClassV1::Write,
    }
}

/// Closed transport-local application-export admission registry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GrpcApplicationExportOperation {
    /// Start or exactly replay one immutable snapshot export.
    Start,
    /// Release one bounded canonical JSONL page.
    GetPage,
    /// Observe one protected durable checkpoint or receipt.
    GetOperation,
    /// Close one nonterminal operation with an incomplete receipt.
    Cancel,
}

/// Closed transport-local application-reimport admission registry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GrpcApplicationReimportOperation {
    /// Start or exactly resume one immutable source-bound campaign.
    Start,
    /// Apply one hash-bound canonical source page.
    ApplyPage,
    /// Observe one protected durable checkpoint or receipt.
    GetOperation,
    /// Close one nonterminal unpublished campaign.
    Cancel,
}

/// Transport-observed terminal classification for one admitted bootstrap attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GrpcBootstrapCompletion {
    /// The first durable capability and marker were created.
    Created,
    /// The retained credential recovered the original durable transition.
    Replayed,
    /// Storage returned the closed bootstrap-conflict result.
    Conflict,
    /// The application service reported that durable completion is uncertain.
    OutcomeUnknown,
    /// The admitted attempt ended with another definite failure.
    Failed,
    /// The transport future disappeared before observing a terminal result.
    Abandoned,
}

/// Transport-observed terminal classification for deployment-required activation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GrpcDeploymentCompletion {
    /// A new active catalog was committed.
    Activated,
    /// The exact candidate was already active.
    AlreadyActive,
    /// A definite non-activating result or failure leaves deployment required.
    NotActivated,
    /// The application service reported uncertain durable completion.
    OutcomeUnknown,
    /// The transport future disappeared before observing a terminal result.
    Abandoned,
}

/// Maximum concurrent inbound gRPC requests admitted for body decoding and dispatch.
pub const MAX_CONCURRENT_GRPC_INBOUND_REQUESTS: usize = 256;

/// Explicit hard cap used to derive one finite service request deadline.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GrpcRequestLimits {
    maximum_request_duration: Duration,
    maximum_concurrent_requests: usize,
}

impl GrpcRequestLimits {
    /// Accepts a nonzero cap no larger than the POC's longest public operation.
    pub fn new(maximum_request_duration: Duration) -> Result<Self, GrpcConfigurationError> {
        if maximum_request_duration.is_zero()
            || maximum_request_duration > MAX_COMMIT_SUBSCRIPTION_LIFETIME
        {
            return Err(GrpcConfigurationError);
        }
        Ok(Self {
            maximum_request_duration,
            maximum_concurrent_requests: MAX_CONCURRENT_GRPC_INBOUND_REQUESTS,
        })
    }

    /// Overrides the concurrent inbound request cap within the hard ceiling.
    pub fn with_max_concurrent_requests(
        mut self,
        maximum_concurrent_requests: usize,
    ) -> Result<Self, GrpcConfigurationError> {
        if maximum_concurrent_requests == 0
            || maximum_concurrent_requests > MAX_CONCURRENT_GRPC_INBOUND_REQUESTS
        {
            return Err(GrpcConfigurationError);
        }
        self.maximum_concurrent_requests = maximum_concurrent_requests;
        Ok(self)
    }

    /// Returns the maximum number of concurrent inbound gRPC requests.
    #[must_use]
    pub const fn max_concurrent_requests(self) -> usize {
        self.maximum_concurrent_requests
    }

    /// The end of a request's wait parked behind a cutover gate: its own
    /// deadline (`ADR-0380` Amendment 3 item 3), [`PARKED_CUTOVER_DEADLINE_LEAD`]
    /// early so the server answers with the deadline outcome before the
    /// transport's own timer, which started when the request arrived, cancels
    /// the call. The wait precedes authentication, so `grpc-timeout` is read
    /// leniently here (`ADR-0391` decision 4): a malformed value bounds the
    /// wait by the request duration limit and is refused, as always, after
    /// authentication.
    fn parked_cutover_deadline(self, metadata: &MetadataMap) -> Instant {
        let requested = grpc_timeout(metadata)
            .ok()
            .flatten()
            .unwrap_or(self.maximum_request_duration)
            .min(self.maximum_request_duration)
            .saturating_sub(PARKED_CUTOVER_DEADLINE_LEAD);
        let now = Instant::now();
        now.checked_add(requested).unwrap_or(now)
    }

    fn deadline(self, metadata: &MetadataMap) -> Result<Instant, Status> {
        let requested = grpc_timeout(metadata)?.unwrap_or(self.maximum_request_duration);
        let duration = requested.min(self.maximum_request_duration);
        Instant::now()
            .checked_add(duration)
            .ok_or_else(|| Status::internal(crate::EMERGENCY_INTERNAL_MESSAGE))
    }
}

/// Invalid server request-limit configuration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GrpcConfigurationError;

impl fmt::Display for GrpcConfigurationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("gRPC request duration is outside the POC hard bound")
    }
}

impl Error for GrpcConfigurationError {}

/// Cloneable transport security installed only after checked startup activation.
#[derive(Clone)]
pub struct CheckedGrpcSecurityContext {
    authenticator: Arc<dyn CredentialAuthenticator>,
    authentication: AuthenticationContext,
    bootstrap_keys: Arc<CapabilityDigestKeyProvider>,
}

impl CheckedGrpcSecurityContext {
    /// Packages the exact startup-validated authentication scope and key custody.
    #[must_use]
    pub fn new(
        authenticator: Arc<dyn CredentialAuthenticator>,
        authentication: AuthenticationContext,
        bootstrap_keys: Arc<CapabilityDigestKeyProvider>,
    ) -> Self {
        Self {
            authenticator,
            authentication,
            bootstrap_keys,
        }
    }
}

impl fmt::Debug for CheckedGrpcSecurityContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CheckedGrpcSecurityContext([CAPABILITY])")
    }
}

/// Cloneable current-database authentication scoped to exact restore retry.
///
/// Unlike [`CheckedGrpcSecurityContext`], this capability carries no bootstrap
/// digest-key custody and is never used by an ordinary application operation.
#[derive(Clone)]
pub struct CheckedGrpcRestoreRetrySecurityContext {
    authenticator: Arc<dyn CredentialAuthenticator>,
    authentication: AuthenticationContext,
}

impl CheckedGrpcRestoreRetrySecurityContext {
    /// Packages the validated current-database authentication boundary.
    #[must_use]
    pub fn new(
        authenticator: Arc<dyn CredentialAuthenticator>,
        authentication: AuthenticationContext,
    ) -> Self {
        Self {
            authenticator,
            authentication,
        }
    }
}

impl fmt::Debug for CheckedGrpcRestoreRetrySecurityContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CheckedGrpcRestoreRetrySecurityContext([CAPABILITY])")
    }
}

/// One transport adapter shared by every generated gRPC service.
#[derive(Clone)]
pub struct GrpcApplication {
    routes: Arc<GrpcDatabaseRoutes>,
    limits: GrpcRequestLimits,
    inbound_permits: Arc<tokio::sync::Semaphore>,
    authentication_audience: Option<Audience>,
    replication_confidential: bool,
    member_streams: MemberStreams,
}

/// Where this adapter serves replication streams under a control plane
/// (ADR-0393 decisions 1 and 8).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MemberStreams {
    /// No control plane is configured: every stream keeps its existing rules.
    Unconfigured,
    /// An application listener of a control-plane node: a stream naming a
    /// member's hold is refused as not a member.
    ApplicationListener,
    /// The cluster listener: only a stream bound to a member is served.
    ClusterListener,
}

impl GrpcApplication {
    /// Selects replication exposure for a server-owned confidential listener.
    /// The daemon calls this only after constructing TLS or a protected local
    /// socket. Request headers and peer-provided claims never select this mode.
    #[must_use]
    pub fn for_confidential_listener(&self) -> Self {
        let mut application = self.clone();
        application.replication_confidential = true;
        application
    }

    /// Marks this adapter as serving a node with a configured control plane
    /// (ADR-0393 decision 8): its application listeners refuse a stream that
    /// names a member's registration hold. The daemon calls this once, from
    /// its configuration; no request selects it.
    #[must_use]
    pub fn with_control_plane(mut self) -> Self {
        self.member_streams = MemberStreams::ApplicationListener;
        self
    }

    /// Selects the cluster listener's adapter (ADR-0393 decision 1): a
    /// confidential listener whose handshake verified a member leaf, serving
    /// only streams bound to a member.
    #[must_use]
    pub fn for_cluster_listener(&self) -> Self {
        let mut application = self.for_confidential_listener();
        application.member_streams = MemberStreams::ClusterListener;
        application
    }

    /// Wires transport-only dependencies around the shared application service.
    #[must_use]
    pub fn new(lifecycle: Arc<dyn GrpcLifecycleRoute>, limits: GrpcRequestLimits) -> Self {
        Self {
            routes: Arc::new(GrpcDatabaseRoutes::single(lifecycle)),
            limits,
            inbound_permits: Arc::new(tokio::sync::Semaphore::new(
                limits.maximum_concurrent_requests,
            )),
            authentication_audience: None,
            replication_confidential: false,
            member_streams: MemberStreams::Unconfigured,
        }
    }

    /// Wires one route and the configured public authentication audience.
    #[must_use]
    pub fn new_with_audience(
        lifecycle: Arc<dyn GrpcLifecycleRoute>,
        limits: GrpcRequestLimits,
        authentication_audience: Audience,
    ) -> Self {
        Self {
            routes: Arc::new(GrpcDatabaseRoutes::single(lifecycle)),
            limits,
            inbound_permits: Arc::new(tokio::sync::Semaphore::new(
                limits.maximum_concurrent_requests,
            )),
            authentication_audience: Some(authentication_audience),
            replication_confidential: false,
            member_streams: MemberStreams::Unconfigured,
        }
    }

    /// Wires transport-only dependencies around a checked multi-database route registry.
    #[must_use]
    pub fn with_database_routes(
        routes: Arc<GrpcDatabaseRoutes>,
        limits: GrpcRequestLimits,
    ) -> Self {
        Self {
            routes,
            limits,
            inbound_permits: Arc::new(tokio::sync::Semaphore::new(
                limits.maximum_concurrent_requests,
            )),
            authentication_audience: None,
            replication_confidential: false,
            member_streams: MemberStreams::Unconfigured,
        }
    }

    /// Wires checked routes and the configured public authentication audience.
    #[must_use]
    pub fn with_database_routes_and_audience(
        routes: Arc<GrpcDatabaseRoutes>,
        limits: GrpcRequestLimits,
        authentication_audience: Audience,
    ) -> Self {
        Self {
            routes,
            limits,
            inbound_permits: Arc::new(tokio::sync::Semaphore::new(
                limits.maximum_concurrent_requests,
            )),
            authentication_audience: Some(authentication_audience),
            replication_confidential: false,
            member_streams: MemberStreams::Unconfigured,
        }
    }

    /// Builds the bounded contract service without enabling compression.
    #[must_use]
    pub fn contract_server(&self) -> GrpcInboundService<ContractServiceServer<Self>> {
        GrpcInboundService::new(
            self.clone(),
            ContractServiceServer::new(self.clone())
                .max_decoding_message_size(MAX_PUBLIC_REQUEST_BYTES)
                .max_encoding_message_size(MAX_PUBLIC_RESPONSE_BYTES),
        )
    }

    /// Builds the bounded command service without enabling compression.
    #[must_use]
    pub fn command_server(&self) -> GrpcInboundService<CommandServiceServer<Self>> {
        GrpcInboundService::new(
            self.clone(),
            CommandServiceServer::new(self.clone())
                .max_decoding_message_size(MAX_EXECUTE_REQUEST_BYTES)
                .max_encoding_message_size(MAX_PUBLIC_RESPONSE_BYTES),
        )
    }

    /// Builds the optional bounded generated-operation session service.
    #[must_use]
    pub fn application_session_server(
        &self,
    ) -> GrpcInboundService<ApplicationSessionServiceServer<Self>> {
        GrpcInboundService::new(
            self.clone(),
            ApplicationSessionServiceServer::new(self.clone())
                .max_decoding_message_size(MAX_EXECUTE_REQUEST_BYTES)
                .max_encoding_message_size(MAX_PUBLIC_RESPONSE_BYTES),
        )
    }

    /// Builds the bounded query service without enabling compression.
    #[must_use]
    pub fn query_server(&self) -> GrpcInboundService<QueryServiceServer<Self>> {
        GrpcInboundService::new(
            self.clone(),
            QueryServiceServer::new(self.clone())
                .max_decoding_message_size(MAX_PUBLIC_REQUEST_BYTES)
                .max_encoding_message_size(MAX_PUBLIC_RESPONSE_BYTES),
        )
    }

    /// Builds the bounded commit service and stream-item ceiling.
    #[must_use]
    pub fn commit_server(&self) -> GrpcInboundService<CommitServiceServer<Self>> {
        GrpcInboundService::new(
            self.clone(),
            CommitServiceServer::new(self.clone())
                .max_decoding_message_size(MAX_PUBLIC_REQUEST_BYTES)
                .max_encoding_message_size(MAX_PUBLIC_RESPONSE_BYTES),
        )
    }

    /// Builds the bounded symbolic event service.
    #[must_use]
    pub fn event_server(&self) -> GrpcInboundService<EventServiceServer<Self>> {
        GrpcInboundService::new(
            self.clone(),
            EventServiceServer::new(self.clone())
                .max_decoding_message_size(MAX_EXECUTE_REQUEST_BYTES)
                .max_encoding_message_size(MAX_PUBLIC_RESPONSE_BYTES),
        )
    }

    /// Builds the bounded administration service without a privileged path.
    #[must_use]
    pub fn admin_server(&self) -> GrpcInboundService<AdminServiceServer<Self>> {
        GrpcInboundService::new(
            self.clone(),
            AdminServiceServer::new(self.clone())
                .max_decoding_message_size(MAX_CONTRACT_MIGRATION_REQUEST_BYTES)
                .max_encoding_message_size(MAX_PUBLIC_RESPONSE_BYTES),
        )
    }

    /// Builds the bounded symbolic application query service.
    #[must_use]
    pub fn application_query_server(
        &self,
    ) -> GrpcInboundService<ApplicationQueryServiceServer<Self>> {
        GrpcInboundService::new(
            self.clone(),
            ApplicationQueryServiceServer::new(self.clone())
                .max_decoding_message_size(MAX_PUBLIC_REQUEST_BYTES)
                .max_encoding_message_size(MAX_PUBLIC_RESPONSE_BYTES),
        )
    }

    /// Returns the read-stage sink only for the operation the stages describe.
    ///
    /// Every other stage in the read histogram is recorded on the query path,
    /// so admitting another operation's authentication and admission here would
    /// leave two stages counting a different population than the other thirteen.
    fn read_stage_telemetry_for_operation(
        lifecycle: &dyn GrpcLifecycleRoute,
        operation: ServiceOperationV1,
    ) -> Option<Arc<dyn ServiceTelemetry>> {
        (operation == ServiceOperationV1::ExecuteQuery)
            .then(|| lifecycle.read_stage_telemetry())
            .flatten()
    }

    /// Assembles the request context and reports how long authentication took.
    ///
    /// The caller subtracts the returned authentication span from its own
    /// enclosing span, so `Authn` and `AdmissionContext` partition the residual
    /// instead of double counting it.
    fn normal_context_timed(
        &self,
        metadata: &MetadataMap,
        request_id: RequestId,
        security: &CheckedGrpcSecurityContext,
        telemetry: Option<&dyn ServiceTelemetry>,
    ) -> Result<(RequestContext, CancellationGuard, Duration), Status> {
        let (principal, deadline, authn_elapsed) =
            if let Some((principal, deadline, authn_elapsed)) = take_pre_admitted_security() {
                (principal, deadline, authn_elapsed)
            } else {
                let authn_started = Instant::now();
                let principal = authenticate_normal_request(
                    metadata,
                    security.authenticator.as_ref(),
                    &security.authentication,
                )?;
                let authn_elapsed = authn_started.elapsed();
                // ADR-0391 decision 4: authenticate before parsing `grpc-timeout`.
                let deadline = self.limits.deadline(metadata)?;
                (principal, deadline, authn_elapsed)
            };
        if let Some(telemetry) = telemetry {
            telemetry.record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
                stage: ReadPipelineStage::Authn,
                elapsed: authn_elapsed,
            });
        }
        let (control, cancellation) = RequestControl::new(deadline);
        Ok((
            RequestContext::from_authenticated_grpc(request_id, principal, control, None),
            CancellationGuard(cancellation),
            authn_elapsed,
        ))
    }

    /// Admits and authenticates one already bounded transport batch.
    ///
    /// Authentication establishes only the transport principal. Every item
    /// receives independent request control and still traverses every ordinary
    /// API-neutral current-policy and response-release authorization safe point.
    fn normal_batch_invocation_with(
        &self,
        lifecycle: &dyn GrpcLifecycleRoute,
        operation: ServiceOperationV1,
        metadata: &MetadataMap,
    ) -> Result<(Arc<dyn ApplicationService>, AuthenticatedPrincipal, Instant), Status> {
        let telemetry = Self::read_stage_telemetry_for_operation(lifecycle, operation);
        if let Some(pre_admitted) = take_pre_admitted_invocation(operation) {
            if let Some(telemetry) = telemetry.as_ref() {
                telemetry.record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
                    stage: ReadPipelineStage::Authn,
                    elapsed: pre_admitted.authn_elapsed,
                });
                telemetry.record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
                    stage: ReadPipelineStage::AdmissionContext,
                    elapsed: pre_admitted.admission_elapsed,
                });
            }
            return Ok((
                pre_admitted.service,
                pre_admitted.principal,
                pre_admitted.deadline,
            ));
        }
        let admission_started = Instant::now();
        let (service, security) = self.normal_admission(lifecycle, metadata, operation)?;
        let authn_started = Instant::now();
        let principal = authenticate_normal_request(
            metadata,
            security.authenticator.as_ref(),
            &security.authentication,
        )?;
        let authn_elapsed = authn_started.elapsed();
        let deadline = self.limits.deadline(metadata)?;
        if let Some(telemetry) = telemetry.as_ref() {
            telemetry.record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
                stage: ReadPipelineStage::Authn,
                elapsed: authn_elapsed,
            });
            telemetry.record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
                stage: ReadPipelineStage::AdmissionContext,
                elapsed: admission_started.elapsed().saturating_sub(authn_elapsed),
            });
        }
        Ok((service, principal, deadline))
    }

    fn normal_invocation(
        &self,
        operation: ServiceOperationV1,
        metadata: &MetadataMap,
        request_id: RequestId,
    ) -> Result<
        (
            Arc<dyn ApplicationService>,
            RequestContext,
            CancellationGuard,
        ),
        Status,
    > {
        let lifecycle = self.select_lifecycle(metadata)?;
        self.normal_invocation_with(lifecycle.as_ref(), operation, metadata, request_id)
    }

    fn normal_invocation_with(
        &self,
        lifecycle: &dyn GrpcLifecycleRoute,
        operation: ServiceOperationV1,
        metadata: &MetadataMap,
        request_id: RequestId,
    ) -> Result<
        (
            Arc<dyn ApplicationService>,
            RequestContext,
            CancellationGuard,
        ),
        Status,
    > {
        // Read-pipeline stages describe one read. This helper also serves
        // commands and every other normal RPC, and recording their admission and
        // authentication into the read histogram made `authn` and
        // `admission_context` the only two populated stages of a write-dominated
        // run, with counts unrelated to the read count. Gate them on the read
        // operation exactly as `SpawnDispatch` already is, so every stage in the
        // histogram is charged to the same population of requests.
        let telemetry = Self::read_stage_telemetry_for_operation(lifecycle, operation);
        if let Some(pre_admitted) = take_pre_admitted_invocation(operation) {
            if let Some(telemetry) = telemetry.as_ref() {
                telemetry.record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
                    stage: ReadPipelineStage::Authn,
                    elapsed: pre_admitted.authn_elapsed,
                });
                telemetry.record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
                    stage: ReadPipelineStage::AdmissionContext,
                    elapsed: pre_admitted.admission_elapsed,
                });
            }
            let (context, cancellation) = Self::finish_normal_invocation(
                request_id,
                pre_admitted.principal,
                pre_admitted.deadline,
            );
            return Ok((pre_admitted.service, context, cancellation));
        }
        // AdmissionContext spans lifecycle admission, security selection,
        // deadline parsing, and request-context assembly — everything in this
        // function except the authentication measured as `Authn`.
        let admission_started = Instant::now();
        let (service, security) = self.normal_admission(lifecycle, metadata, operation)?;
        let (context, cancellation, authn_elapsed) = self.normal_context_timed(
            metadata,
            request_id,
            &security,
            telemetry.as_ref().map(AsRef::as_ref),
        )?;
        if let Some(telemetry) = telemetry.as_ref() {
            telemetry.record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
                stage: ReadPipelineStage::AdmissionContext,
                elapsed: admission_started.elapsed().saturating_sub(authn_elapsed),
            });
        }
        Ok((service, context, cancellation))
    }

    fn normal_admission(
        &self,
        lifecycle: &dyn GrpcLifecycleRoute,
        metadata: &MetadataMap,
        operation: ServiceOperationV1,
    ) -> Result<(Arc<dyn ApplicationService>, CheckedGrpcSecurityContext), Status> {
        let service = lifecycle
            .admit_authenticated(operation)
            .ok_or_else(|| not_admitted(lifecycle, metadata))?;
        let security = lifecycle.security_context().ok_or_else(service_not_ready)?;
        Ok((service, security))
    }

    fn ready_maintenance_admission(
        &self,
        lifecycle: &dyn GrpcLifecycleRoute,
        metadata: &MetadataMap,
        operation: GrpcOfflineMaintenanceOperation,
    ) -> Result<(Arc<dyn ApplicationService>, CheckedGrpcSecurityContext), Status> {
        if let Some((service, security)) = take_pre_admitted_maintenance(operation) {
            return Ok((service, security));
        }
        let service = lifecycle
            .admit_offline_maintenance(operation)
            .ok_or_else(|| maintenance_not_admitted(lifecycle, metadata))?;
        let security = lifecycle.security_context().ok_or_else(service_not_ready)?;
        Ok((service, security))
    }

    fn ready_migration_admission(
        &self,
        lifecycle: &dyn GrpcLifecycleRoute,
        operation: GrpcContractMigrationOperation,
    ) -> Result<
        (
            Arc<dyn ContractMigrationApplication>,
            CheckedGrpcSecurityContext,
        ),
        Status,
    > {
        if let Some((service, security)) = take_pre_admitted_migration(operation) {
            return Ok((service, security));
        }
        let service = lifecycle
            .admit_contract_migration(operation)
            .ok_or_else(service_not_ready)?;
        let security = lifecycle.security_context().ok_or_else(service_not_ready)?;
        Ok((service, security))
    }

    fn ready_application_export_admission(
        &self,
        lifecycle: &dyn GrpcLifecycleRoute,
        operation: GrpcApplicationExportOperation,
    ) -> Result<
        (
            Arc<dyn ApplicationExportApplication>,
            CheckedGrpcSecurityContext,
        ),
        Status,
    > {
        if let Some((service, security)) = take_pre_admitted_export(operation) {
            return Ok((service, security));
        }
        let service = lifecycle
            .admit_application_export(operation)
            .ok_or_else(service_not_ready)?;
        let security = lifecycle.security_context().ok_or_else(service_not_ready)?;
        Ok((service, security))
    }

    fn ready_application_reimport_admission(
        &self,
        lifecycle: &dyn GrpcLifecycleRoute,
        operation: GrpcApplicationReimportOperation,
    ) -> Result<
        (
            Arc<dyn ApplicationReimportApplication>,
            CheckedGrpcSecurityContext,
        ),
        Status,
    > {
        if let Some((service, security)) = take_pre_admitted_reimport(operation) {
            return Ok((service, security));
        }
        let service = lifecycle
            .admit_application_reimport(operation)
            .ok_or_else(service_not_ready)?;
        let security = lifecycle.security_context().ok_or_else(service_not_ready)?;
        Ok((service, security))
    }

    fn restore_context(
        &self,
        metadata: &MetadataMap,
        request_id: RequestId,
        security: &CheckedGrpcSecurityContext,
    ) -> Result<
        (
            RequestContext,
            riffdb_auth::RetainedOpaqueCredential,
            CancellationGuard,
        ),
        Status,
    > {
        let (principal, credential) = authenticate_and_retain_normal_request(
            metadata,
            security.authenticator.as_ref(),
            &security.authentication,
        )?;
        let deadline = self.limits.deadline(metadata)?;
        let (control, cancellation) = RequestControl::new(deadline);
        Ok((
            RequestContext::from_authenticated_grpc(request_id, principal, control, None),
            credential,
            CancellationGuard(cancellation),
        ))
    }

    fn restore_retry_context(
        &self,
        metadata: &MetadataMap,
        request_id: RequestId,
        security: &CheckedGrpcRestoreRetrySecurityContext,
    ) -> Result<
        (
            RequestContext,
            riffdb_auth::RetainedOpaqueCredential,
            CancellationGuard,
        ),
        Status,
    > {
        let (principal, credential) = authenticate_and_retain_normal_request(
            metadata,
            security.authenticator.as_ref(),
            &security.authentication,
        )?;
        let deadline = self.limits.deadline(metadata)?;
        let (control, cancellation) = RequestControl::new(deadline);
        Ok((
            RequestContext::from_authenticated_grpc(request_id, principal, control, None),
            credential,
            CancellationGuard(cancellation),
        ))
    }

    fn recovery_restore_context(
        &self,
        metadata: &MetadataMap,
        request_id: RequestId,
        request: riffdb_service::RestoreOfflineBackupRequest,
    ) -> Result<(RecoveryRestoreOfflineBackupInvocation, CancellationGuard), Status> {
        let credential = retain_normal_request_credential(metadata)?;
        let deadline = self.limits.deadline(metadata)?;
        let (control, cancellation) = RequestControl::new(deadline);
        Ok((
            RecoveryRestoreOfflineBackupInvocation::from_restricted_grpc(
                request_id, control, request, credential,
            ),
            CancellationGuard(cancellation),
        ))
    }

    fn bootstrap_context(
        &self,
        metadata: &MetadataMap,
        peer: Option<SocketAddr>,
        request_id: RequestId,
        security: &CheckedGrpcSecurityContext,
    ) -> Result<(BootstrapRequestContext, CancellationGuard), Status> {
        let digests = prepare_loopback_bootstrap_token(metadata, peer, &security.bootstrap_keys)?;
        let deadline = self.limits.deadline(metadata)?;
        let (control, cancellation) = RequestControl::new(deadline);
        Ok((
            BootstrapRequestContext::from_loopback_grpc(request_id, control, digests),
            CancellationGuard(cancellation),
        ))
    }

    fn bootstrap_security(
        &self,
        lifecycle: &dyn GrpcLifecycleRoute,
    ) -> Result<CheckedGrpcSecurityContext, Status> {
        if !lifecycle.bootstrap_available() {
            return Err(service_not_ready());
        }
        lifecycle.security_context().ok_or_else(service_not_ready)
    }

    /// The process-held control endpoint the request's database metadata
    /// selects (ADR-0393 Amendment 1 decision 1); none is refused as
    /// retryable `UNAVAILABLE`.
    pub(crate) fn select_control_endpoint(
        &self,
        metadata: &MetadataMap,
    ) -> Result<Arc<dyn ControlPlaneRpcHandler>, Status> {
        self.routes
            .select_control_endpoint(metadata)
            .ok_or_else(service_not_ready)
    }

    /// Returns any registered control endpoint for shared node-level mTLS
    /// validity checking on `AppendBatch` (`ADR-0444` Decision 3).
    pub(crate) fn any_control_endpoint(&self) -> Result<Arc<dyn ControlPlaneRpcHandler>, Status> {
        self.routes
            .any_control_endpoint()
            .ok_or_else(service_not_ready)
    }

    /// Looks up one database's control endpoint directly by alias (`ADR-0444`).
    pub(crate) fn control_endpoint_by_alias(
        &self,
        alias: &DatabaseAlias,
    ) -> Option<Arc<dyn ControlPlaneRpcHandler>> {
        self.routes.control_endpoint_by_alias(alias)
    }

    fn select_lifecycle(
        &self,
        metadata: &MetadataMap,
    ) -> Result<Arc<dyn GrpcLifecycleRoute>, Status> {
        self.select_database(metadata).map(|(_, route)| route)
    }

    fn select_database(
        &self,
        metadata: &MetadataMap,
    ) -> Result<(DatabaseAlias, Arc<dyn GrpcLifecycleRoute>), Status> {
        // ADR-0391 Amendment 1 decision 5: a selector that selects no
        // database (absent among several, duplicated, malformed or unknown)
        // is answered as a failed authentication, exactly as a known alias
        // with no credential, so it reveals neither existence nor syntax.
        self.routes.select(metadata).ok_or_else(unauthenticated)
    }

    /// The principal the transport authenticated before it took the
    /// request's permits, or, where it did not, the caller authenticated now
    /// (`ADR-0380` Amendment 4 item 1).
    fn authenticated_or_now(
        authenticated: Option<&(AuthenticatedPrincipal, Duration)>,
        lifecycle: &dyn GrpcLifecycleRoute,
        metadata: &MetadataMap,
    ) -> Result<Option<(AuthenticatedPrincipal, Duration)>, Status> {
        match authenticated {
            Some(authenticated) => Ok(Some(authenticated.clone())),
            None => Self::authenticate_before_admission(lifecycle, metadata),
        }
    }

    /// ADR-0391 Amendment 1 decision 1: where the route can authenticate, the
    /// caller is authenticated before any readiness admission. Returns the
    /// principal and the time authentication took, or `None` where the route
    /// has no serving security context and admission answers first.
    fn authenticate_before_admission(
        lifecycle: &dyn GrpcLifecycleRoute,
        metadata: &MetadataMap,
    ) -> Result<Option<(AuthenticatedPrincipal, Duration)>, Status> {
        let Some(security) = lifecycle.serving_security_context() else {
            return Ok(None);
        };
        Self::authenticate_with_security(&security, metadata).map(Some)
    }

    fn authenticate_with_security(
        security: &CheckedGrpcSecurityContext,
        metadata: &MetadataMap,
    ) -> Result<(AuthenticatedPrincipal, Duration), Status> {
        let started = Instant::now();
        let principal = authenticate_normal_request(
            metadata,
            security.authenticator.as_ref(),
            &security.authentication,
        )?;
        Ok((principal, started.elapsed()))
    }
}

/// The principal authenticated before admission, or, where none was, the
/// caller authenticated now against the admitted route's context.
fn authenticated_after_admission(
    early: Option<(AuthenticatedPrincipal, Duration)>,
    metadata: &MetadataMap,
    security: &CheckedGrpcSecurityContext,
) -> Result<(AuthenticatedPrincipal, Duration), Status> {
    if let Some(early) = early {
        return Ok(early);
    }
    let started = Instant::now();
    let principal = authenticate_normal_request(
        metadata,
        security.authenticator.as_ref(),
        &security.authentication,
    )?;
    Ok((principal, started.elapsed()))
}

struct BootstrapLifecycleGuard<'a> {
    lifecycle: &'a dyn GrpcLifecycleRoute,
    completed: bool,
}

impl<'a> BootstrapLifecycleGuard<'a> {
    fn new(lifecycle: &'a dyn GrpcLifecycleRoute) -> Self {
        Self {
            lifecycle,
            completed: false,
        }
    }

    fn complete(mut self, completion: GrpcBootstrapCompletion) {
        self.completed = true;
        self.lifecycle.finish_bootstrap(completion);
    }
}

impl Drop for BootstrapLifecycleGuard<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.lifecycle
                .finish_bootstrap(GrpcBootstrapCompletion::Abandoned);
        }
    }
}

struct DeploymentLifecycleGuard<'a> {
    lifecycle: &'a dyn GrpcLifecycleRoute,
    completed: bool,
}

impl<'a> DeploymentLifecycleGuard<'a> {
    fn new(lifecycle: &'a dyn GrpcLifecycleRoute) -> Self {
        Self {
            lifecycle,
            completed: false,
        }
    }

    fn complete(mut self, completion: GrpcDeploymentCompletion) {
        self.completed = true;
        self.lifecycle.finish_deployment(completion);
    }
}

impl Drop for DeploymentLifecycleGuard<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.lifecycle
                .finish_deployment(GrpcDeploymentCompletion::Abandoned);
        }
    }
}

fn classify_bootstrap_completion(
    result: &ServiceResult<CreateCapabilityResult>,
) -> GrpcBootstrapCompletion {
    match result {
        Ok(CreateCapabilityResult::Bootstrap(BootstrapCapabilityResult::Created(_))) => {
            GrpcBootstrapCompletion::Created
        }
        Ok(CreateCapabilityResult::Bootstrap(BootstrapCapabilityResult::Replayed(_))) => {
            GrpcBootstrapCompletion::Replayed
        }
        Ok(CreateCapabilityResult::Bootstrap(BootstrapCapabilityResult::BootstrapConflict)) => {
            GrpcBootstrapCompletion::Conflict
        }
        Err(failure)
            if failure
                .public_error()
                .is_some_and(|error| error.kind() == PublicErrorKind::OutcomeUnknown) =>
        {
            GrpcBootstrapCompletion::OutcomeUnknown
        }
        Ok(CreateCapabilityResult::Normal(_)) | Err(_) => GrpcBootstrapCompletion::Failed,
    }
}

/// Classifies one API-neutral deployment result for the shared server lifecycle.
///
/// Every in-process transport must use this exact classifier so activation,
/// definite non-activation, and uncertain completion cannot diverge by adapter.
#[must_use]
pub fn classify_grpc_deployment_completion(
    result: &ServiceResult<DeployContractResult>,
) -> GrpcDeploymentCompletion {
    match result {
        Ok(DeployContractResult::Activated(_)) => GrpcDeploymentCompletion::Activated,
        Ok(DeployContractResult::AlreadyActive(_)) => GrpcDeploymentCompletion::AlreadyActive,
        Err(failure)
            if failure
                .public_error()
                .is_some_and(|error| error.kind() == PublicErrorKind::OutcomeUnknown) =>
        {
            GrpcDeploymentCompletion::OutcomeUnknown
        }
        Ok(DeployContractResult::ExpectedActiveVersionMismatch { .. })
        | Ok(DeployContractResult::ExpectedApplicationIdentityMismatch { .. })
        | Ok(DeployContractResult::InvalidSource(_))
        | Ok(DeployContractResult::IncompatibleCandidate(_))
        | Ok(DeployContractResult::MigrationRequired(_))
        | Ok(DeployContractResult::BundleConflict)
        | Err(_) => GrpcDeploymentCompletion::NotActivated,
    }
}

fn log_contract_deployment_rejection_response(
    database_alias: &str,
    request_id: &riffdb_types::RequestId,
    response: &v1::DeployContractResponse,
) {
    use v1::compilation_diagnostics::Diagnostics;
    use v1::deploy_contract_response::Result as DeployResult;

    let (outcome, count, codes): (&'static str, usize, Vec<&str>) = match response.result.as_ref() {
        Some(DeployResult::Activated(_) | DeployResult::AlreadyActive(_)) | None => return,
        Some(DeployResult::InvalidSource(diagnostics)) => match diagnostics.diagnostics.as_ref() {
            Some(Diagnostics::Syntax(list)) => (
                "invalid_source",
                list.diagnostics.len(),
                list.diagnostics
                    .iter()
                    .take(8)
                    .map(|diag| diag.code.as_str())
                    .collect(),
            ),
            Some(Diagnostics::Semantic(list)) => (
                "invalid_source",
                list.diagnostics.len(),
                list.diagnostics
                    .iter()
                    .take(8)
                    .map(|diag| diag.code.as_str())
                    .collect(),
            ),
            None => ("invalid_source", 0, Vec::new()),
        },
        Some(DeployResult::IncompatibleCandidate(_)) => ("incompatible_candidate", 0, Vec::new()),
        Some(DeployResult::MigrationRequired(_)) => ("migration_required", 0, Vec::new()),
        Some(DeployResult::ExpectedActiveVersionMismatch(_)) => {
            ("expected_active_version_mismatch", 0, Vec::new())
        }
        Some(DeployResult::ExpectedApplicationIdentityMismatch(_)) => {
            ("expected_application_identity_mismatch", 0, Vec::new())
        }
        Some(DeployResult::BundleConflict(_)) => ("bundle_conflict", 0, Vec::new()),
    };
    let request_id_text = request_id.to_string();
    riffdb_observability::log_contract_deployment_rejection(
        database_alias,
        &request_id_text,
        outcome,
        count,
        &codes,
    );
}

impl fmt::Debug for GrpcApplication {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("GrpcApplication([CAPABILITY])")
    }
}

struct CancellationGuard(RequestCancellationHandle);

impl Drop for CancellationGuard {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

struct PreAdmittedInvocation {
    operation: ServiceOperationV1,
    service: Arc<dyn ApplicationService>,
    principal: AuthenticatedPrincipal,
    deadline: Instant,
    authn_elapsed: Duration,
    admission_elapsed: Duration,
}

#[derive(Default)]
struct PreAdmittedState {
    started_at: Option<Instant>,
    invocation: Option<PreAdmittedInvocation>,
    maintenance: Option<(
        GrpcOfflineMaintenanceOperation,
        Arc<dyn ApplicationService>,
        CheckedGrpcSecurityContext,
    )>,
    migration: Option<(
        GrpcContractMigrationOperation,
        Arc<dyn ContractMigrationApplication>,
        CheckedGrpcSecurityContext,
    )>,
    export: Option<(
        GrpcApplicationExportOperation,
        Arc<dyn ApplicationExportApplication>,
        CheckedGrpcSecurityContext,
    )>,
    reimport: Option<(
        GrpcApplicationReimportOperation,
        Arc<dyn ApplicationReimportApplication>,
        CheckedGrpcSecurityContext,
    )>,
    security: Option<(AuthenticatedPrincipal, Instant, Duration)>,
}

tokio::task_local! {
    static PRE_ADMITTED_STATE: std::sync::Mutex<PreAdmittedState>;
}

fn peek_pre_admitted_started_at() -> Option<Instant> {
    PRE_ADMITTED_STATE
        .try_with(|cell| cell.lock().ok().and_then(|guard| guard.started_at))
        .ok()
        .flatten()
}

fn has_pre_admitted_invocation(operation: ServiceOperationV1) -> bool {
    PRE_ADMITTED_STATE
        .try_with(|cell| {
            cell.lock().ok().is_some_and(|guard| {
                guard
                    .invocation
                    .as_ref()
                    .is_some_and(|item| item.operation == operation)
            })
        })
        .unwrap_or(false)
}

fn take_pre_admitted_invocation(operation: ServiceOperationV1) -> Option<PreAdmittedInvocation> {
    PRE_ADMITTED_STATE
        .try_with(|cell| {
            let mut guard = cell.lock().ok()?;
            if guard
                .invocation
                .as_ref()
                .is_some_and(|item| item.operation == operation)
            {
                guard.invocation.take()
            } else {
                None
            }
        })
        .ok()
        .flatten()
}

fn take_pre_admitted_maintenance(
    operation: GrpcOfflineMaintenanceOperation,
) -> Option<(Arc<dyn ApplicationService>, CheckedGrpcSecurityContext)> {
    PRE_ADMITTED_STATE
        .try_with(|cell| {
            let mut guard = cell.lock().ok()?;
            if guard
                .maintenance
                .as_ref()
                .is_some_and(|(op, _, _)| *op == operation)
            {
                guard
                    .maintenance
                    .take()
                    .map(|(_, service, security)| (service, security))
            } else {
                None
            }
        })
        .ok()
        .flatten()
}

fn take_pre_admitted_migration(
    operation: GrpcContractMigrationOperation,
) -> Option<(
    Arc<dyn ContractMigrationApplication>,
    CheckedGrpcSecurityContext,
)> {
    PRE_ADMITTED_STATE
        .try_with(|cell| {
            let mut guard = cell.lock().ok()?;
            if guard
                .migration
                .as_ref()
                .is_some_and(|(op, _, _)| *op == operation)
            {
                guard
                    .migration
                    .take()
                    .map(|(_, service, security)| (service, security))
            } else {
                None
            }
        })
        .ok()
        .flatten()
}

fn take_pre_admitted_export(
    operation: GrpcApplicationExportOperation,
) -> Option<(
    Arc<dyn ApplicationExportApplication>,
    CheckedGrpcSecurityContext,
)> {
    PRE_ADMITTED_STATE
        .try_with(|cell| {
            let mut guard = cell.lock().ok()?;
            if guard
                .export
                .as_ref()
                .is_some_and(|(op, _, _)| *op == operation)
            {
                guard
                    .export
                    .take()
                    .map(|(_, service, security)| (service, security))
            } else {
                None
            }
        })
        .ok()
        .flatten()
}

fn take_pre_admitted_reimport(
    operation: GrpcApplicationReimportOperation,
) -> Option<(
    Arc<dyn ApplicationReimportApplication>,
    CheckedGrpcSecurityContext,
)> {
    PRE_ADMITTED_STATE
        .try_with(|cell| {
            let mut guard = cell.lock().ok()?;
            if guard
                .reimport
                .as_ref()
                .is_some_and(|(op, _, _)| *op == operation)
            {
                guard
                    .reimport
                    .take()
                    .map(|(_, service, security)| (service, security))
            } else {
                None
            }
        })
        .ok()
        .flatten()
}

fn take_pre_admitted_security() -> Option<(AuthenticatedPrincipal, Instant, Duration)> {
    PRE_ADMITTED_STATE
        .try_with(|cell| cell.lock().ok()?.security.take())
        .ok()
        .flatten()
}

/// Transport wrapper that enforces the concurrent inbound work cap and
/// authenticates credentials before Tonic decodes the request body.
#[derive(Clone)]
pub struct GrpcInboundService<S> {
    application: GrpcApplication,
    inner: S,
}

impl<S> GrpcInboundService<S> {
    pub(crate) fn new(application: GrpcApplication, inner: S) -> Self {
        Self { application, inner }
    }
}

impl<S> fmt::Debug for GrpcInboundService<S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("GrpcInboundService([CAPABILITY])")
    }
}

impl<S> tonic::server::NamedService for GrpcInboundService<S>
where
    S: tonic::server::NamedService,
{
    const NAME: &'static str = S::NAME;
}

impl<S, B> tonic::codegen::Service<tonic::codegen::http::Request<B>> for GrpcInboundService<S>
where
    S: tonic::codegen::Service<
            tonic::codegen::http::Request<B>,
            Response = tonic::codegen::http::Response<tonic::body::Body>,
            Error = std::convert::Infallible,
        > + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    B: tonic::codegen::Body + Send + 'static,
    B::Error: Into<tonic::codegen::StdError> + Send + 'static,
{
    type Response = tonic::codegen::http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: tonic::codegen::http::Request<B>) -> Self::Future {
        let path = req.uri().path();
        if !is_known_grpc_method(path) {
            return Box::pin(self.inner.call(req));
        }
        let metadata = MetadataMap::from_headers(req.headers().clone());
        if is_unauthenticated_liveness_health(path, &metadata) {
            let inner_future = self.inner.call(req);
            let pre_admitted = PreAdmittedState {
                started_at: Some(Instant::now()),
                ..PreAdmittedState::default()
            };
            return Box::pin(
                PRE_ADMITTED_STATE.scope(std::sync::Mutex::new(pre_admitted), inner_future),
            );
        }
        // A control-plane RPC is served by a process-held handler that checks
        // the verified leaf first (`ADR-0393` decision 4) and takes its gate
        // permit there after the member certificate check.
        let lifecycle = if riffdb_proto::control::ControlRpcRouteV1::from_path(path).is_some() {
            None
        } else {
            self.application.select_lifecycle(&metadata).ok()
        };
        if let Some(lifecycle) = lifecycle
            .as_ref()
            .filter(|lifecycle| lifecycle.awaiting_successor_routes())
        {
            // `ADR-0380` Amendment 4 item 2: the committed swap has no route
            // to authenticate against. The request waits for the successor's
            // routes holding no inbound permit and no waiter slot, then
            // authenticates.
            let lifecycle = Arc::clone(lifecycle);
            let app = self.application.clone();
            let clone = self.inner.clone();
            let inner = std::mem::replace(&mut self.inner, clone);
            return Box::pin(async move {
                serve_after_successor_routes(app, inner, req, metadata, lifecycle).await
            });
        }
        match self
            .application
            .admit_inbound(&req, &metadata, lifecycle.as_deref())
        {
            Err(status) => Box::pin(async move { Ok(status.into_http()) }),
            Ok(InboundAdmission::AwaitingSuccessor(route)) => {
                let app = self.application.clone();
                let clone = self.inner.clone();
                let inner = std::mem::replace(&mut self.inner, clone);
                Box::pin(serve_after_successor_routes(
                    app, inner, req, metadata, route,
                ))
            }
            Ok(InboundAdmission::Ready {
                pre_admitted,
                permit,
                guard,
            }) => {
                let inner_future = self.inner.call(req);
                Box::pin(PRE_ADMITTED_STATE.scope(
                    std::sync::Mutex::new(*pre_admitted),
                    async move {
                        let _permit = permit;
                        let _guard = guard;
                        inner_future.await
                    },
                ))
            }
            Ok(InboundAdmission::Parked {
                permit,
                parked,
                deadline,
                authenticated,
            }) => {
                let app = self.application.clone();
                let clone = self.inner.clone();
                let inner = std::mem::replace(&mut self.inner, clone);
                let arrival = Instant::now();
                let park = Park {
                    arrival,
                    permit,
                    parked,
                    deadline,
                    authenticated,
                };
                Box::pin(async move { serve_after_park(app, inner, req, park).await })
            }
        }
    }
}

/// The routes that bypass the cutover gate at the transport (`ADR-0380`
/// decision 3, Amendment 4 item 3): the role-transition RPCs drive the gate
/// themselves while they await completion, attached followers drain fenced
/// primaries over `StreamChangelog`, and credentialed `Health` takes no gate
/// permit. They authenticate first like every other route.
fn skips_cutover_gate(path: &str) -> bool {
    matches!(
        path,
        "/riffdb.v1.ReplicationService/StreamChangelog"
            | "/riffdb.v1.AdminService/PromoteFollower"
            | "/riffdb.v1.AdminService/DemotePrimaryToFollower"
            | "/riffdb.v1.AdminService/ChangeCluster"
            | "/riffdb.v1.AdminService/Health"
    )
}

fn is_unauthenticated_liveness_health(path: &str, metadata: &MetadataMap) -> bool {
    path == "/riffdb.v1.AdminService/Health"
        && !has_normal_or_bootstrap_credentials(metadata)
        && !metadata.contains_key(DATABASE_METADATA_KEY)
}

fn is_known_grpc_method(path: &str) -> bool {
    normal_v1_method(path).is_some()
        || application_query_method(path).is_some()
        || ready_maintenance_method(path).is_some()
        || ready_migration_method(path).is_some()
        || ready_export_method(path).is_some()
        || ready_reimport_method(path).is_some()
        || skips_cutover_gate(path)
        || matches!(
            path,
            "/riffdb.v1.AdminService/CreateCapability"
                | "/riffdb.v1.AdminService/RestoreOfflineBackup"
                | "/riffdb.v1.AdminService/RestoreArchivedBackup"
        )
        || riffdb_proto::control::ControlRpcRouteV1::from_path(path).is_some()
}

/// The cutover gate's future for a parked caller.
type ParkedCutoverPermit =
    Pin<Box<dyn Future<Output = Result<CutoverInFlightGuard, PublicError>> + Send + 'static>>;

/// What an inbound request was admitted with (`ADR-0380` Amendment 4 item
/// 1): it selected its database and authenticated first, then took an
/// inbound permit, then a gate permit.
enum InboundAdmission {
    /// Authentication observed the committed swap after the first route check.
    AwaitingSuccessor(Arc<dyn GrpcLifecycleRoute>),
    /// Admitted now. `permit` is `None` for handler-authenticated routes
    /// (`RestoreOfflineBackup`, `RestoreArchivedBackup`, bootstrap
    /// `CreateCapability`), which acquire their inbound permit after decoding
    /// and authenticating in their handler.
    Ready {
        pre_admitted: Box<PreAdmittedState>,
        permit: Option<tokio::sync::OwnedSemaphorePermit>,
        guard: Option<CutoverInFlightGuard>,
    },
    /// Authenticated as `authenticated`, and parked behind a cutover until
    /// `deadline`; admitted after the release.
    Parked {
        permit: tokio::sync::OwnedSemaphorePermit,
        parked: ParkedCutoverPermit,
        deadline: Instant,
        authenticated: Option<(AuthenticatedPrincipal, Duration)>,
    },
}

enum InboundAuthentication {
    AwaitingSuccessor(Arc<dyn GrpcLifecycleRoute>),
    Checked(Option<(AuthenticatedPrincipal, Duration)>),
}

impl GrpcApplication {
    fn try_acquire_inbound_permit(
        &self,
        path: &str,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, Status> {
        Arc::clone(&self.inbound_permits)
            .try_acquire_owned()
            .map_err(|_| {
                if let Some((_, app_operation)) = application_query_method(path) {
                    status_from_application_error(&ApplicationError::new(
                        ApplicationErrorCode::Overloaded,
                        app_operation,
                        ApplicationErrorContext::empty(),
                        None,
                    ))
                } else {
                    status_from_public_error(&PublicError::overloaded())
                }
            })
    }

    /// Authenticates, then takes the inbound permit, then the cutover gate
    /// permit, then admits (`ADR-0380` Amendment 4 item 1). A caller that
    /// fails authentication is answered at once and holds neither permit.
    /// Readiness admission follows the gate, so a request parked behind a
    /// cutover is admitted on the routes installed by its release. Only a
    /// request the transport authenticated takes a gate permit here: a
    /// restore and the control-plane RPCs take their permit in their handler
    /// after authenticating (or checking the member certificate), and
    /// bootstrap `CreateCapability` and credentialed `Health` take none.
    fn admit_inbound<B>(
        &self,
        req: &tonic::codegen::http::Request<B>,
        metadata: &MetadataMap,
        lifecycle: Option<&dyn GrpcLifecycleRoute>,
    ) -> Result<InboundAdmission, Status> {
        let path = req.uri().path();
        if let Some(route) = riffdb_proto::control::ControlRpcRouteV1::from_path(path) {
            self.check_control_inbound_head(route, req, metadata)?;
            let permit = self.try_acquire_inbound_permit(path)?;
            let pre_admitted =
                self.pre_admit_http_request(path, req.headers(), req.extensions(), None)?;
            return Ok(InboundAdmission::Ready {
                pre_admitted: Box::new(pre_admitted),
                permit: Some(permit),
                guard: None,
            });
        }
        let authenticated = match self.authenticate_inbound(path, metadata) {
            Ok(InboundAuthentication::AwaitingSuccessor(route)) => {
                return Ok(InboundAdmission::AwaitingSuccessor(route));
            }
            Ok(InboundAuthentication::Checked(authenticated)) => authenticated,
            Err(status) => {
                return Err(
                    if let Some((_, app_operation)) = application_query_method(path) {
                        let boundary = ApplicationErrorContextBuilder::without_trace(app_operation);
                        status_from_application_boundary(status, &boundary)
                    } else {
                        status
                    },
                );
            }
        };
        let handler_authenticates = matches!(
            path,
            "/riffdb.v1.AdminService/RestoreOfflineBackup"
                | "/riffdb.v1.AdminService/RestoreArchivedBackup"
        ) || (path == "/riffdb.v1.AdminService/CreateCapability"
            && !metadata.contains_key(AUTHORIZATION_METADATA_KEY));
        if handler_authenticates
            || (path == "/riffdb.v1.AdminService/Health" && authenticated.is_none())
        {
            let pre_admitted = self.pre_admit_http_request(
                path,
                req.headers(),
                req.extensions(),
                authenticated.as_ref(),
            )?;
            return Ok(InboundAdmission::Ready {
                pre_admitted: Box::new(pre_admitted),
                permit: None,
                guard: None,
            });
        }
        if authenticated.is_none() {
            // Route has no serving security context yet (e.g. pre-bootstrap or
            // a mock route without `serving_security_context`): admit/authenticate
            // before taking an inbound permit so an unauthenticated caller never
            // acquires one.
            let pre_admitted =
                self.pre_admit_http_request(path, req.headers(), req.extensions(), None)?;
            let permit = self.try_acquire_inbound_permit(path)?;
            let guard = match lifecycle
                .filter(|_| !skips_cutover_gate(path))
                .and_then(|l| l.try_acquire_cutover_permit(cutover_hold_class_for_path(path)))
            {
                None => None,
                Some(CutoverPermitAttempt::Immediate(guard)) => Some(guard),
                Some(CutoverPermitAttempt::Rejected(error)) => {
                    return Err(cutover_rejection_status(path, &error));
                }
                Some(CutoverPermitAttempt::Parked(parked)) => {
                    return Ok(InboundAdmission::Parked {
                        permit,
                        parked,
                        deadline: self.limits.parked_cutover_deadline(metadata),
                        authenticated: None,
                    });
                }
            };
            return Ok(InboundAdmission::Ready {
                pre_admitted: Box::new(pre_admitted),
                permit: Some(permit),
                guard,
            });
        }
        let permit = self.try_acquire_inbound_permit(path)?;
        let attempt = lifecycle
            .filter(|_| !skips_cutover_gate(path))
            .and_then(|lifecycle| {
                lifecycle.try_acquire_cutover_permit(cutover_hold_class_for_path(path))
            });
        let guard = match attempt {
            None => None,
            Some(CutoverPermitAttempt::Immediate(guard)) => Some(guard),
            Some(CutoverPermitAttempt::Rejected(error)) => {
                return Err(cutover_rejection_status(path, &error));
            }
            Some(CutoverPermitAttempt::Parked(parked)) => {
                return Ok(InboundAdmission::Parked {
                    permit,
                    parked,
                    deadline: self.limits.parked_cutover_deadline(metadata),
                    authenticated,
                });
            }
        };
        let pre_admitted = self.pre_admit_http_request(
            path,
            req.headers(),
            req.extensions(),
            authenticated.as_ref(),
        )?;
        Ok(InboundAdmission::Ready {
            pre_admitted: Box::new(pre_admitted),
            permit: Some(permit),
            guard,
        })
    }

    /// Authenticates a request whose route the transport authenticates,
    /// before it takes any permit (`ADR-0380` Amendment 4 item 1). A swap
    /// observed at authentication remains distinct from other unavailable routes.
    fn authenticate_inbound(
        &self,
        path: &str,
        metadata: &MetadataMap,
    ) -> Result<InboundAuthentication, Status> {
        let authenticates = normal_v1_method(path).is_some()
            || application_query_method(path).is_some()
            || ready_maintenance_method(path).is_some()
            || ready_migration_method(path).is_some()
            || ready_export_method(path).is_some()
            || ready_reimport_method(path).is_some()
            || skips_cutover_gate(path)
            || (path == "/riffdb.v1.AdminService/CreateCapability"
                && metadata.contains_key(AUTHORIZATION_METADATA_KEY));
        if !authenticates {
            return Ok(InboundAuthentication::Checked(None));
        }
        if path == "/riffdb.v1.ReplicationService/StreamChangelog" && !self.replication_confidential
        {
            return Err(Status::permission_denied(
                "replication requires a confidential connection",
            ));
        }
        if path == "/riffdb.v1.AdminService/Health" {
            let _ = retain_normal_request_credential(metadata)?;
        }
        let lifecycle = self.select_lifecycle(metadata)?;
        match lifecycle.admission_security_context() {
            GrpcAdmissionSecurityContext::Serving(security) => {
                let authenticated = Self::authenticate_with_security(&security, metadata)?;
                Ok(InboundAuthentication::Checked(Some(authenticated)))
            }
            GrpcAdmissionSecurityContext::AwaitingSuccessor => {
                Ok(InboundAuthentication::AwaitingSuccessor(lifecycle))
            }
            GrpcAdmissionSecurityContext::Unavailable => Ok(InboundAuthentication::Checked(None)),
        }
    }

    /// Checks a control-plane request head (`ADR-0393` decision 4 (a)-(c))
    /// before taking an inbound permit (`ADR-0380` Amendment 4 item 1).
    fn check_control_inbound_head<B>(
        &self,
        route: riffdb_proto::control::ControlRpcRouteV1,
        req: &tonic::codegen::http::Request<B>,
        metadata: &MetadataMap,
    ) -> Result<(), Status> {
        let label = control_plane::control_rpc_route_label(route);
        let refuse_unauthenticated = || {
            riffdb_observability::record_control_rpc_refusal(
                riffdb_observability::ControlRpcRefusalKind::Unauthenticated,
                label,
            );
            unauthenticated()
        };
        if !self.replication_confidential {
            return Err(Status::permission_denied(
                "replication requires a confidential connection",
            ));
        }
        let peer = req
            .extensions()
            .get::<VerifiedPeerCertificate>()
            .ok_or_else(refuse_unauthenticated)?;
        let deadline = self.limits.deadline(metadata)?;
        if deadline <= Instant::now() {
            return Err(Status::deadline_exceeded(
                crate::error::DEADLINE_EXCEEDED_MESSAGE,
            ));
        }
        let handler = match route {
            riffdb_proto::control::ControlRpcRouteV1::Single(_) => {
                self.select_control_endpoint(metadata)?
            }
            riffdb_proto::control::ControlRpcRouteV1::AppendBatch => self.any_control_endpoint()?,
        };
        if !handler.peer_valid_now(peer) {
            return Err(refuse_unauthenticated());
        }
        Ok(())
    }

    /// Takes the inbound permit and cutover gate permit of a route that
    /// authenticates in its handler, once it has authenticated (`ADR-0380`
    /// Amendment 4 item 1). The restores decode, admit by their exact
    /// operation and input, then authenticate (`ADR-0394`), so only an
    /// authenticated caller acquires either permit or parks. A caller that
    /// parked is admitted again on the routes installed by its release, as the
    /// principal it authenticated as.
    async fn admitted_after_cutover_permit<T>(
        &self,
        lifecycle: &dyn GrpcLifecycleRoute,
        metadata: &MetadataMap,
        admitted: T,
        admit_again: impl FnOnce(&dyn GrpcLifecycleRoute) -> Option<T>,
    ) -> Result<
        (
            (
                tokio::sync::OwnedSemaphorePermit,
                Option<CutoverInFlightGuard>,
            ),
            T,
        ),
        Status,
    > {
        let permit = self.try_acquire_inbound_permit("")?;
        match lifecycle.try_acquire_cutover_permit(CutoverHoldClassV1::Write) {
            None => Ok(((permit, None), admitted)),
            Some(CutoverPermitAttempt::Immediate(guard)) => Ok(((permit, Some(guard)), admitted)),
            Some(CutoverPermitAttempt::Rejected(error)) => Err(status_from_public_error(&error)),
            Some(CutoverPermitAttempt::Parked(parked)) => {
                let guard =
                    park_within_deadline(parked, self.limits.parked_cutover_deadline(metadata))
                        .await
                        .map_err(|end| end.status(status_from_public_error))?;
                let admitted = admit_again(lifecycle)
                    .ok_or_else(|| maintenance_not_admitted(lifecycle, metadata))?;
                Ok(((permit, Some(guard)), admitted))
            }
        }
    }
}

/// Serves a request that arrived while the committed swap had no route to
/// authenticate against (`ADR-0380` Amendment 4 item 2). It waits for the
/// successor's routes holding no inbound permit and no waiter slot, until
/// they are installed, its own deadline, or shortly before its connection's
/// pre-authentication deadline, whichever comes first; then it is admitted
/// as any other request. A wait that ends before the install is answered
/// retryable `StorageUnavailable`, or the deadline outcome once the
/// request's own deadline has passed.
async fn serve_after_successor_routes<S, B>(
    app: GrpcApplication,
    inner: S,
    mut req: tonic::codegen::http::Request<B>,
    metadata: MetadataMap,
    lifecycle: Arc<dyn GrpcLifecycleRoute>,
) -> Result<tonic::codegen::http::Response<tonic::body::Body>, std::convert::Infallible>
where
    S: tonic::codegen::Service<
            tonic::codegen::http::Request<B>,
            Response = tonic::codegen::http::Response<tonic::body::Body>,
            Error = std::convert::Infallible,
        > + Send
        + 'static,
    S::Future: Send + 'static,
    B: Send + 'static,
{
    let arrival = Instant::now();
    let caller_deadline = grpc_timeout(&metadata).ok().flatten().map(|timeout| {
        let lead = timeout.saturating_sub(PARKED_CUTOVER_DEADLINE_LEAD);
        arrival.checked_add(lead).unwrap_or(arrival)
    });
    let request_deadline = app.limits.parked_cutover_deadline(&metadata);
    let until = req
        .extensions()
        .get::<PreAuthenticationAnswerDeadline>()
        .and_then(PreAuthenticationAnswerDeadline::get)
        .map_or(request_deadline, |connection| {
            connection.min(request_deadline)
        });
    let mut lifecycle = lifecycle;
    let mut arrival = arrival;
    loop {
        if Instant::now() >= until || !lifecycle.wait_for_successor_routes(until).await {
            let now = Instant::now();
            let status = if caller_deadline.is_some_and(|deadline| now >= deadline) {
                ParkedCutoverEnd::DeadlineExceeded.status(|_| service_not_ready())
            } else {
                cutover_rejection_status(req.uri().path(), &PublicError::storage_unavailable())
            };
            return Ok(status.into_http());
        }
        // The first wait consumes the arrival's budget. Any subsequent wait
        // or gate park consumes only the remaining budget.
        let post_swap = Instant::now();
        if !restate_grpc_timeout_after_park(req.headers_mut(), arrival, post_swap) {
            return Ok(ParkedCutoverEnd::DeadlineExceeded
                .status(|_| service_not_ready())
                .into_http());
        }
        let metadata = MetadataMap::from_headers(req.headers().clone());
        match app.admit_inbound(&req, &metadata, Some(lifecycle.as_ref())) {
            Err(status) => return Ok(status.into_http()),
            Ok(InboundAdmission::AwaitingSuccessor(route)) => {
                lifecycle = route;
                arrival = post_swap;
            }
            Ok(InboundAdmission::Ready {
                pre_admitted,
                permit,
                guard,
            }) => return serve_admitted(inner, req, *pre_admitted, permit, guard).await,
            Ok(InboundAdmission::Parked {
                permit,
                parked,
                deadline,
                authenticated,
            }) => {
                let park = Park {
                    arrival: post_swap,
                    permit,
                    parked,
                    deadline: deadline.min(request_deadline),
                    authenticated,
                };
                return serve_after_park(app, inner, req, park).await;
            }
        }
    }
}

/// An authenticated request parked behind a cutover.
struct Park {
    arrival: Instant,
    permit: tokio::sync::OwnedSemaphorePermit,
    parked: ParkedCutoverPermit,
    deadline: Instant,
    authenticated: Option<(AuthenticatedPrincipal, Duration)>,
}

/// Serves an authenticated request parked behind a cutover once the gate
/// admits it, or answers it when its own deadline passes first (`ADR-0380`
/// Amendment 3 item 3). It is admitted on the routes installed by its
/// release, as the principal it authenticated as before it parked
/// (Amendment 4 item 1); the service reloads current capability state when
/// it executes.
async fn serve_after_park<S, B>(
    app: GrpcApplication,
    inner: S,
    mut req: tonic::codegen::http::Request<B>,
    park: Park,
) -> Result<tonic::codegen::http::Response<tonic::body::Body>, std::convert::Infallible>
where
    S: tonic::codegen::Service<
            tonic::codegen::http::Request<B>,
            Response = tonic::codegen::http::Response<tonic::body::Body>,
            Error = std::convert::Infallible,
        > + Send
        + 'static,
    S::Future: Send + 'static,
    B: Send + 'static,
{
    let guard = match park_within_deadline(park.parked, park.deadline).await {
        Ok(guard) => guard,
        Err(end) => {
            let status = end.status(|err| cutover_rejection_status(req.uri().path(), err));
            return Ok(status.into_http());
        }
    };
    // The deadline after the park is the arrival's, not a fresh one from
    // `grpc-timeout`.
    if !restate_grpc_timeout_after_park(req.headers_mut(), park.arrival, Instant::now()) {
        drop(guard);
        return Ok(ParkedCutoverEnd::DeadlineExceeded
            .status(|err| cutover_rejection_status(req.uri().path(), err))
            .into_http());
    }
    let pre_admitted = match app.pre_admit_http_request(
        req.uri().path(),
        req.headers(),
        req.extensions(),
        park.authenticated.as_ref(),
    ) {
        Ok(state) => state,
        Err(status) => return Ok(status.into_http()),
    };
    serve_admitted(inner, req, pre_admitted, Some(park.permit), Some(guard)).await
}

/// Calls the wrapped service with the request's admission in scope, holding
/// its inbound and gate permits until the handler's future completes.
async fn serve_admitted<S, B>(
    mut inner: S,
    req: tonic::codegen::http::Request<B>,
    pre_admitted: PreAdmittedState,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    guard: Option<CutoverInFlightGuard>,
) -> Result<tonic::codegen::http::Response<tonic::body::Body>, std::convert::Infallible>
where
    S: tonic::codegen::Service<
            tonic::codegen::http::Request<B>,
            Response = tonic::codegen::http::Response<tonic::body::Body>,
            Error = std::convert::Infallible,
        > + Send
        + 'static,
    S::Future: Send + 'static,
    B: Send + 'static,
{
    let _ = std::future::poll_fn(|cx| inner.poll_ready(cx)).await;
    let inner_future = inner.call(req);
    PRE_ADMITTED_STATE
        .scope(std::sync::Mutex::new(pre_admitted), async move {
            let _permit = permit;
            let _guard = guard;
            inner_future.await
        })
        .await
}

fn cutover_rejection_status(path: &str, err: &PublicError) -> Status {
    if path == "/riffdb.v1.ApplicationSessionService/Open" {
        status_from_application_error(&ApplicationError::new(
            ApplicationErrorCode::StorageUnavailable,
            ApplicationOperation::DescribeContract,
            ApplicationErrorContext::empty(),
            None,
        ))
    } else if let Some((_, app_operation)) = application_query_method(path) {
        status_from_application_error(&ApplicationError::new(
            ApplicationErrorCode::StorageUnavailable,
            app_operation,
            ApplicationErrorContext::empty(),
            None,
        ))
    } else {
        status_from_public_error(err)
    }
}

fn normal_v1_method(path: &str) -> Option<(ServiceOperationV1, bool, bool)> {
    match path {
        "/riffdb.v1.CommandService/Execute" | "/riffdb.v1.CommandService/ExecuteBatch" => {
            Some((ServiceOperationV1::ExecuteCommand, true, false))
        }
        "/riffdb.v1.CommandService/GetOutcome" => {
            Some((ServiceOperationV1::ResolveCommandOutcome, true, false))
        }
        "/riffdb.v1.CommandService/RecoverOutcome" => {
            Some((ServiceOperationV1::RecoverCommandOutcome, true, false))
        }
        "/riffdb.v1.ApplicationSessionService/Open" => {
            Some((ServiceOperationV1::DescribeContract, false, false))
        }
        "/riffdb.v1.ContractService/ValidateContract" => {
            Some((ServiceOperationV1::ValidateContract, false, false))
        }
        "/riffdb.v1.ContractService/ExplainCommand" => {
            Some((ServiceOperationV1::ExplainCommand, false, false))
        }
        "/riffdb.v1.ContractService/DeployContract" => {
            Some((ServiceOperationV1::DeployContract, false, false))
        }
        "/riffdb.v1.ContractService/GetActiveContract" => {
            Some((ServiceOperationV1::GetActiveContract, false, false))
        }
        "/riffdb.v1.ContractService/GetContractVersion" => {
            Some((ServiceOperationV1::GetContractVersion, false, false))
        }
        "/riffdb.v1.ContractService/DiscoverCommandTools" => {
            Some((ServiceOperationV1::DiscoverCommandTools, true, true))
        }
        "/riffdb.v1.ContractService/DiscoverResources" => {
            Some((ServiceOperationV1::DiscoverResources, true, true))
        }
        "/riffdb.v1.ContractService/GetReactiveWakeup" => {
            Some((ServiceOperationV1::GetReactiveWakeup, false, false))
        }
        "/riffdb.v1.QueryService/GetEntity" => Some((ServiceOperationV1::GetEntity, false, false)),
        "/riffdb.v1.QueryService/ScanIndex" => Some((ServiceOperationV1::ScanIndex, false, false)),
        "/riffdb.v1.QueryService/QueryProjection" => {
            Some((ServiceOperationV1::QueryProjection, false, false))
        }
        "/riffdb.v1.QueryService/GetProjectionStatus" => {
            Some((ServiceOperationV1::GetProjectionStatus, false, false))
        }
        "/riffdb.v1.QueryService/WatchNamedQuery" => {
            Some((ServiceOperationV1::WatchNamedQuery, false, false))
        }
        "/riffdb.v1.CommitService/GetCommit" => Some((ServiceOperationV1::GetCommit, true, false)),
        "/riffdb.v1.CommitService/ScanCommits" => {
            Some((ServiceOperationV1::ScanCommits, true, false))
        }
        "/riffdb.v1.CommitService/SubscribeCommits" => {
            Some((ServiceOperationV1::SubscribeToCommits, true, false))
        }
        "/riffdb.v1.CommitService/TraceProvenance" => {
            Some((ServiceOperationV1::TraceProvenance, false, false))
        }
        "/riffdb.v1.EventService/DescribeEvent" => {
            Some((ServiceOperationV1::DescribeEvent, false, false))
        }
        "/riffdb.v1.EventService/ReplayEvents" => {
            Some((ServiceOperationV1::ReplayEvents, false, false))
        }
        "/riffdb.v1.EventService/TailEvents" => {
            Some((ServiceOperationV1::TailEvents, false, false))
        }
        "/riffdb.v1.EventService/ConsumeEventStream"
        | "/riffdb.v1.EventService/StreamEventConsumer" => {
            Some((ServiceOperationV1::ConsumeEventStream, false, false))
        }
        "/riffdb.v1.EventService/AcknowledgeEventStream" => {
            Some((ServiceOperationV1::AcknowledgeEventStream, false, false))
        }
        "/riffdb.v1.EventService/NegativeAcknowledgeEventStream" => Some((
            ServiceOperationV1::NegativeAcknowledgeEventStream,
            false,
            false,
        )),
        "/riffdb.v1.EventService/SeekEventStreamConsumer" => {
            Some((ServiceOperationV1::SeekEventStreamConsumer, false, false))
        }
        "/riffdb.v1.EventService/RetireEventStreamConsumer" => {
            Some((ServiceOperationV1::RetireEventStreamConsumer, false, false))
        }
        "/riffdb.v1.EventService/GetEventStreamConsumerStatus" => Some((
            ServiceOperationV1::GetEventStreamConsumerStatus,
            false,
            false,
        )),
        "/riffdb.v1.EventService/ConsumeContextualSubscription" => Some((
            ServiceOperationV1::ConsumeContextualSubscription,
            false,
            false,
        )),
        "/riffdb.v1.EventService/AcknowledgeContextualSubscription" => Some((
            ServiceOperationV1::AcknowledgeContextualSubscription,
            false,
            false,
        )),
        "/riffdb.v1.EventService/NegativeAcknowledgeContextualSubscription" => Some((
            ServiceOperationV1::NegativeAcknowledgeContextualSubscription,
            false,
            false,
        )),
        "/riffdb.v1.EventService/GetContextualSubscriptionStatus" => Some((
            ServiceOperationV1::GetContextualSubscriptionStatus,
            false,
            false,
        )),
        "/riffdb.v1.EventService/ExecuteContextualReaction" => {
            Some((ServiceOperationV1::ExecuteContextualReaction, true, false))
        }
        "/riffdb.v1.AdminService/Stats" => Some((ServiceOperationV1::GetStatistics, true, false)),
        "/riffdb.v1.AdminService/RegisterFollower" => {
            Some((ServiceOperationV1::RegisterFollower, false, false))
        }
        "/riffdb.v1.AdminService/RetireFollower" => {
            Some((ServiceOperationV1::RetireFollower, false, false))
        }
        "/riffdb.v1.AdminService/AbandonSaga" => {
            Some((ServiceOperationV1::AbandonSaga, false, false))
        }
        "/riffdb.v1.AdminService/AcknowledgePromotionReceiptLoss" => Some((
            ServiceOperationV1::AcknowledgePromotionReceiptLoss,
            false,
            false,
        )),
        "/riffdb.v1.AdminService/GetClusterStatus" => {
            Some((ServiceOperationV1::GetClusterStatus, false, false))
        }
        "/riffdb.v1.AdminService/ChangeCluster" => {
            Some((ServiceOperationV1::ChangeCluster, false, false))
        }
        "/riffdb.v1.AdminService/FenceReplicationPrimary" => {
            Some((ServiceOperationV1::FenceReplicationPrimary, false, false))
        }
        "/riffdb.v1.AdminService/RevokeCapability" => {
            Some((ServiceOperationV1::RevokeCapability, false, false))
        }
        "/riffdb.v1.AdminService/ListPendingOutboxDeliveries" => Some((
            ServiceOperationV1::ListPendingOutboxDeliveries,
            false,
            false,
        )),
        "/riffdb.v1.AdminService/StartApplicationInstallation" => Some((
            ServiceOperationV1::StartApplicationInstallation,
            false,
            false,
        )),
        "/riffdb.v1.AdminService/GetApplicationInstallation" => {
            Some((ServiceOperationV1::GetApplicationInstallation, false, false))
        }
        _ => None,
    }
}

fn application_query_method(path: &str) -> Option<(ServiceOperationV1, ApplicationOperation)> {
    match path {
        "/riffdb.app.v1.ApplicationQueryService/DescribeContract"
        | "/riffdb.app.v1.ApplicationQueryService/GetApplicationCatalog" => Some((
            ServiceOperationV1::DescribeContract,
            ApplicationOperation::DescribeContract,
        )),
        "/riffdb.app.v1.ApplicationQueryService/CheckQuery" => Some((
            ServiceOperationV1::CheckQuery,
            ApplicationOperation::CheckQuery,
        )),
        "/riffdb.app.v1.ApplicationQueryService/ExplainQuery" => Some((
            ServiceOperationV1::ExplainQuery,
            ApplicationOperation::ExplainQuery,
        )),
        "/riffdb.app.v1.ApplicationQueryService/ExecuteQuery" => Some((
            ServiceOperationV1::ExecuteQuery,
            ApplicationOperation::ExecuteQuery,
        )),
        "/riffdb.app.v1.ApplicationQueryService/DeployQueryModule" => Some((
            ServiceOperationV1::DeployQueryModule,
            ApplicationOperation::DeployQueryModule,
        )),
        "/riffdb.app.v1.ApplicationQueryService/DeployReactiveModule" => Some((
            ServiceOperationV1::DeployReactiveModule,
            ApplicationOperation::DeployReactiveModule,
        )),
        "/riffdb.app.v1.ApplicationQueryService/GetQueryModule" => Some((
            ServiceOperationV1::ExplainQuery,
            ApplicationOperation::GetQueryModule,
        )),
        "/riffdb.app.v1.ApplicationQueryService/ExecuteProjectedQuery" => Some((
            ServiceOperationV1::ExecuteProjectedQuery,
            ApplicationOperation::ExecuteProjectedQuery,
        )),
        "/riffdb.app.v1.ApplicationQueryService/InspectVectorState" => Some((
            ServiceOperationV1::InspectVectorState,
            ApplicationOperation::InspectVectorState,
        )),
        _ => None,
    }
}

fn ready_maintenance_method(path: &str) -> Option<GrpcOfflineMaintenanceOperation> {
    match path {
        "/riffdb.v1.AdminService/CreateOfflineBackup" => {
            Some(GrpcOfflineMaintenanceOperation::CreateBackup)
        }
        "/riffdb.v1.AdminService/RetireOfflineBackup" => {
            Some(GrpcOfflineMaintenanceOperation::RetireBackup)
        }
        "/riffdb.v1.AdminService/StartOfflineStorageScrub" => {
            Some(GrpcOfflineMaintenanceOperation::StorageScrub)
        }
        "/riffdb.v1.AdminService/GetOfflineMaintenanceOperation" => {
            Some(GrpcOfflineMaintenanceOperation::GetOperation)
        }
        _ => None,
    }
}

fn ready_migration_method(path: &str) -> Option<GrpcContractMigrationOperation> {
    match path {
        "/riffdb.v1.AdminService/CheckContractMigration" => {
            Some(GrpcContractMigrationOperation::Check)
        }
        "/riffdb.v1.AdminService/ApplyContractMigration" => {
            Some(GrpcContractMigrationOperation::Apply)
        }
        "/riffdb.v1.AdminService/GetContractMigrationOperation" => {
            Some(GrpcContractMigrationOperation::GetOperation)
        }
        "/riffdb.v1.AdminService/PauseContractMigration" => {
            Some(GrpcContractMigrationOperation::Pause)
        }
        "/riffdb.v1.AdminService/ResumeContractMigration" => {
            Some(GrpcContractMigrationOperation::Resume)
        }
        "/riffdb.v1.AdminService/AbortContractMigration" => {
            Some(GrpcContractMigrationOperation::Abort)
        }
        _ => None,
    }
}

fn ready_export_method(path: &str) -> Option<GrpcApplicationExportOperation> {
    match path {
        "/riffdb.v1.AdminService/StartApplicationExport" => {
            Some(GrpcApplicationExportOperation::Start)
        }
        "/riffdb.v1.AdminService/GetApplicationExportPage" => {
            Some(GrpcApplicationExportOperation::GetPage)
        }
        "/riffdb.v1.AdminService/GetApplicationExport" => {
            Some(GrpcApplicationExportOperation::GetOperation)
        }
        "/riffdb.v1.AdminService/CancelApplicationExport" => {
            Some(GrpcApplicationExportOperation::Cancel)
        }
        _ => None,
    }
}

fn ready_reimport_method(path: &str) -> Option<GrpcApplicationReimportOperation> {
    match path {
        "/riffdb.v1.AdminService/StartApplicationReimport" => {
            Some(GrpcApplicationReimportOperation::Start)
        }
        "/riffdb.v1.AdminService/ApplyApplicationReimportPage" => {
            Some(GrpcApplicationReimportOperation::ApplyPage)
        }
        "/riffdb.v1.AdminService/GetApplicationReimport" => {
            Some(GrpcApplicationReimportOperation::GetOperation)
        }
        "/riffdb.v1.AdminService/CancelApplicationReimport" => {
            Some(GrpcApplicationReimportOperation::Cancel)
        }
        _ => None,
    }
}

impl GrpcApplication {
    fn finish_normal_invocation(
        request_id: RequestId,
        principal: AuthenticatedPrincipal,
        deadline: Instant,
    ) -> (RequestContext, CancellationGuard) {
        let (control, cancellation) = RequestControl::new(deadline);
        (
            RequestContext::from_authenticated_grpc(request_id, principal, control, None),
            CancellationGuard(cancellation),
        )
    }

    pub(crate) fn pre_authenticate_security(
        &self,
        metadata: &MetadataMap,
        security: &CheckedGrpcSecurityContext,
    ) -> Result<(AuthenticatedPrincipal, Instant), Status> {
        if let Some((principal, deadline, _)) = take_pre_admitted_security() {
            return Ok((principal, deadline));
        }
        let principal = authenticate_normal_request(
            metadata,
            security.authenticator.as_ref(),
            &security.authentication,
        )?;
        let deadline = self.limits.deadline(metadata)?;
        Ok((principal, deadline))
    }

    /// Selects, authenticates and admits a request before its body is read.
    /// `authenticated` is the principal the transport authenticated before it
    /// took the request's permits (`ADR-0380` Amendment 4 item 1); it is
    /// admitted as that principal rather than authenticated again.
    fn pre_admit_http_request(
        &self,
        path: &str,
        headers: &tonic::codegen::http::HeaderMap,
        extensions: &tonic::codegen::http::Extensions,
        authenticated: Option<&(AuthenticatedPrincipal, Duration)>,
    ) -> Result<PreAdmittedState, Status> {
        let started_at = Instant::now();
        let metadata = MetadataMap::from_headers(headers.clone());

        if let Some((operation, needs_incarnation, needs_generation)) = normal_v1_method(path) {
            let lifecycle = self.select_lifecycle(&metadata)?;
            let admission_started = Instant::now();
            let early = Self::authenticated_or_now(authenticated, lifecycle.as_ref(), &metadata)?;
            if needs_generation {
                lifecycle
                    .server_generation()
                    .ok_or_else(service_not_ready)?;
            }
            if needs_incarnation {
                lifecycle
                    .history_incarnation()
                    .ok_or_else(service_not_ready)?;
            }
            let (service, security) =
                self.normal_admission(lifecycle.as_ref(), &metadata, operation)?;
            let (principal, authn_elapsed) =
                authenticated_after_admission(early, &metadata, &security)?;
            let deadline = self.limits.deadline(&metadata)?;
            let admission_elapsed = admission_started.elapsed().saturating_sub(authn_elapsed);
            return Ok(PreAdmittedState {
                started_at: Some(started_at),
                invocation: Some(PreAdmittedInvocation {
                    operation,
                    service,
                    principal,
                    deadline,
                    authn_elapsed,
                    admission_elapsed,
                }),
                ..PreAdmittedState::default()
            });
        }

        if let Some((operation, app_operation)) = application_query_method(path) {
            let attempt = (|| -> Result<PreAdmittedInvocation, Status> {
                let lifecycle = self.select_lifecycle(&metadata)?;
                let admission_started = Instant::now();
                let early =
                    Self::authenticated_or_now(authenticated, lifecycle.as_ref(), &metadata)?;
                let (service, security) =
                    self.normal_admission(lifecycle.as_ref(), &metadata, operation)?;
                let (principal, authn_elapsed) =
                    authenticated_after_admission(early, &metadata, &security)?;
                let deadline = self.limits.deadline(&metadata)?;
                let admission_elapsed = admission_started.elapsed().saturating_sub(authn_elapsed);
                Ok(PreAdmittedInvocation {
                    operation,
                    service,
                    principal,
                    deadline,
                    authn_elapsed,
                    admission_elapsed,
                })
            })();
            return match attempt {
                Ok(invocation) => Ok(PreAdmittedState {
                    started_at: Some(started_at),
                    invocation: Some(invocation),
                    ..PreAdmittedState::default()
                }),
                // Every pre-admission refusal is answered here, before the
                // body is read, so no refusal depends on whether the body
                // would decode (ADR-0391 decision 4 and Amendment 1 decision
                // 2): a failed authentication, a revoked credential, and a
                // route that cannot admit the operation, in the same envelope
                // a cutover refusal uses.
                Err(status) => {
                    let boundary = ApplicationErrorContextBuilder::without_trace(app_operation);
                    Err(status_from_application_boundary(status, &boundary))
                }
            };
        }

        if let Some(maintenance_op) = ready_maintenance_method(path) {
            let lifecycle = self.select_lifecycle(&metadata)?;
            let early = Self::authenticated_or_now(authenticated, lifecycle.as_ref(), &metadata)?;
            let service = lifecycle
                .admit_offline_maintenance(maintenance_op)
                .ok_or_else(|| maintenance_not_admitted(lifecycle.as_ref(), &metadata))?;
            let security = lifecycle.security_context().ok_or_else(service_not_ready)?;
            let (principal, authn_elapsed) =
                authenticated_after_admission(early, &metadata, &security)?;
            let deadline = self.limits.deadline(&metadata)?;
            return Ok(PreAdmittedState {
                started_at: Some(started_at),
                maintenance: Some((maintenance_op, service, security)),
                security: Some((principal, deadline, authn_elapsed)),
                ..PreAdmittedState::default()
            });
        }

        if let Some(migration_op) = ready_migration_method(path) {
            let lifecycle = self.select_lifecycle(&metadata)?;
            let early = Self::authenticated_or_now(authenticated, lifecycle.as_ref(), &metadata)?;
            let service = lifecycle
                .admit_contract_migration(migration_op)
                .ok_or_else(service_not_ready)?;
            let security = lifecycle.security_context().ok_or_else(service_not_ready)?;
            let (principal, authn_elapsed) =
                authenticated_after_admission(early, &metadata, &security)?;
            let deadline = self.limits.deadline(&metadata)?;
            return Ok(PreAdmittedState {
                started_at: Some(started_at),
                migration: Some((migration_op, service, security)),
                security: Some((principal, deadline, authn_elapsed)),
                ..PreAdmittedState::default()
            });
        }

        if let Some(export_op) = ready_export_method(path) {
            let lifecycle = self.select_lifecycle(&metadata)?;
            let early = Self::authenticated_or_now(authenticated, lifecycle.as_ref(), &metadata)?;
            let service = lifecycle
                .admit_application_export(export_op)
                .ok_or_else(service_not_ready)?;
            let security = lifecycle.security_context().ok_or_else(service_not_ready)?;
            let (principal, authn_elapsed) =
                authenticated_after_admission(early, &metadata, &security)?;
            let deadline = self.limits.deadline(&metadata)?;
            return Ok(PreAdmittedState {
                started_at: Some(started_at),
                export: Some((export_op, service, security)),
                security: Some((principal, deadline, authn_elapsed)),
                ..PreAdmittedState::default()
            });
        }

        if let Some(reimport_op) = ready_reimport_method(path) {
            let lifecycle = self.select_lifecycle(&metadata)?;
            let early = Self::authenticated_or_now(authenticated, lifecycle.as_ref(), &metadata)?;
            let service = lifecycle
                .admit_application_reimport(reimport_op)
                .ok_or_else(service_not_ready)?;
            let security = lifecycle.security_context().ok_or_else(service_not_ready)?;
            let (principal, authn_elapsed) =
                authenticated_after_admission(early, &metadata, &security)?;
            let deadline = self.limits.deadline(&metadata)?;
            return Ok(PreAdmittedState {
                started_at: Some(started_at),
                reimport: Some((reimport_op, service, security)),
                security: Some((principal, deadline, authn_elapsed)),
                ..PreAdmittedState::default()
            });
        }

        match path {
            "/riffdb.v1.AdminService/PromoteFollower"
            | "/riffdb.v1.AdminService/DemotePrimaryToFollower" => {
                let lifecycle = self.select_lifecycle(&metadata)?;
                // ADR-0391 decision 4 and Amendment 1: authentication where the
                // route can authenticate, then readiness admission, then the
                // body. Admission is a pure check here; the handler admits
                // again so a cutover in between is observed.
                let early =
                    Self::authenticated_or_now(authenticated, lifecycle.as_ref(), &metadata)?;
                let admitted = if path == "/riffdb.v1.AdminService/PromoteFollower" {
                    lifecycle.admit_follower_promotion().is_some()
                } else {
                    lifecycle.admit_primary_demotion().is_some()
                };
                if !admitted {
                    return Err(service_not_ready());
                }
                let security = lifecycle.security_context().ok_or_else(service_not_ready)?;
                let (principal, authn_elapsed) =
                    authenticated_after_admission(early, &metadata, &security)?;
                let deadline = self.limits.deadline(&metadata)?;
                return Ok(PreAdmittedState {
                    started_at: Some(started_at),
                    security: Some((principal, deadline, authn_elapsed)),
                    ..PreAdmittedState::default()
                });
            }
            // ADR-0391 decision 4: no branch below parses `grpc-timeout`
            // before its credential is checked. A branch that does not
            // authenticate here leaves the parse to its handler, which
            // authenticates first. Health keeps its unauthenticated liveness
            // mode, so its handler alone decides.
            "/riffdb.v1.AdminService/Health" => {
                if let Some((principal, authn_elapsed)) = authenticated.cloned() {
                    let deadline = self.limits.deadline(&metadata)?;
                    return Ok(PreAdmittedState {
                        started_at: Some(started_at),
                        security: Some((principal, deadline, authn_elapsed)),
                        ..PreAdmittedState::default()
                    });
                }
            }
            "/riffdb.v1.AdminService/RestoreOfflineBackup"
            | "/riffdb.v1.AdminService/RestoreArchivedBackup" => {
                let _ = retain_normal_request_credential(&metadata)?;
                let _ = self.select_lifecycle(&metadata)?;
                // The restore paths admit, and choose their authenticator, from
                // the exact operation id and input hash in the body: a restore
                // retry authenticates only for its exact interrupted input and
                // recovery mode never authenticates against current state. The
                // handler verifies the credential after decoding.
            }
            "/riffdb.v1.AdminService/CreateCapability" => {
                // The create mode lives in the body, so verify whichever
                // credential is presented before the body is decoded.
                if !has_normal_or_bootstrap_credentials(&metadata) {
                    return Err(unauthenticated());
                }
                let lifecycle = self.select_lifecycle(&metadata)?;
                if metadata.contains_key(AUTHORIZATION_METADATA_KEY) {
                    // Authentication where the route can authenticate, then
                    // readiness admission, as on every normal riffdb.v1
                    // operation (ADR-0391 Amendment 1).
                    let early =
                        Self::authenticated_or_now(authenticated, lifecycle.as_ref(), &metadata)?;
                    let (_, security) = self.normal_admission(
                        lifecycle.as_ref(),
                        &metadata,
                        ServiceOperationV1::CreateCapability,
                    )?;
                    let (principal, authn_elapsed) =
                        authenticated_after_admission(early, &metadata, &security)?;
                    let deadline = self.limits.deadline(&metadata)?;
                    return Ok(PreAdmittedState {
                        started_at: Some(started_at),
                        security: Some((principal, deadline, authn_elapsed)),
                        ..PreAdmittedState::default()
                    });
                }
                let security = self.bootstrap_security(lifecycle.as_ref())?;
                let _ = prepare_loopback_bootstrap_token(
                    &metadata,
                    http_peer(extensions),
                    &security.bootstrap_keys,
                )?;
            }
            "/riffdb.v1.ReplicationService/StreamChangelog" => {
                if !self.replication_confidential {
                    return Err(Status::permission_denied(
                        "replication requires a confidential connection",
                    ));
                }
                // Admit, then authenticate, before the strict decoder reads the
                // body. Admission is a pure check; the handler admits again.
                let lifecycle = self.select_lifecycle(&metadata)?;
                let early =
                    Self::authenticated_or_now(authenticated, lifecycle.as_ref(), &metadata)?;
                // A member that is not the designee is admitted only to
                // answer `NOT_DESIGNEE` once the stream binds (ADR-0414
                // Amendment 3).
                if lifecycle.admit_replication().is_none()
                    && !self.answers_not_designee(lifecycle.as_ref())
                {
                    return Err(service_not_ready());
                }
                let security = lifecycle.security_context().ok_or_else(service_not_ready)?;
                let (principal, authn_elapsed) =
                    authenticated_after_admission(early, &metadata, &security)?;
                let deadline = self.limits.deadline(&metadata)?;
                return Ok(PreAdmittedState {
                    started_at: Some(started_at),
                    security: Some((principal, deadline, authn_elapsed)),
                    ..PreAdmittedState::default()
                });
            }
            // ADR-0393 decision 4: the control service itself checks the
            // verified leaf, then the deadline, then the credential, so none
            // of them is checked here out of that order.
            _ if !self.replication_confidential
                && riffdb_proto::control::ControlRpcRouteV1::from_path(path).is_some() =>
            {
                return Err(Status::permission_denied(
                    "replication requires a confidential connection",
                ));
            }
            _ => {}
        }

        Ok(PreAdmittedState {
            started_at: Some(started_at),
            ..PreAdmittedState::default()
        })
    }
}

/// The transport peer of one HTTP request, read the way `Request::remote_addr` does.
fn http_peer(extensions: &tonic::codegen::http::Extensions) -> Option<SocketAddr> {
    let mut probe = tonic::codegen::http::Request::new(());
    *probe.extensions_mut() = extensions.clone();
    Request::from_http(probe).remote_addr()
}

async fn retain_batch_item_cancellation<T, F>(cancellation: CancellationGuard, future: F) -> T
where
    F: Future<Output = T>,
{
    let _cancellation = cancellation;
    future.await
}

fn split_request<T>(request: Request<T>) -> (MetadataMap, Option<SocketAddr>, T) {
    let peer = request.remote_addr();
    let (metadata, _extensions, message) = request.into_parts();
    (metadata, peer, message)
}

fn unauthenticated() -> Status {
    Status::unauthenticated(UNAUTHENTICATED_MESSAGE)
}

fn service_not_ready() -> Status {
    status_from_public_error(&PublicError::storage_unavailable())
}

/// The answer to offline maintenance the route did not admit: its typed
/// refusal when the lifecycle names one (ADR-0062 Amendment 1), otherwise the
/// retryable not-ready status. Where the route can authenticate, either is
/// given only to an authenticated caller; any other gets the authentication
/// failure, so an anonymous caller never learns the lifecycle state (ADR-0062
/// Amendment 3, ADR-0391 Amendment 1).
fn maintenance_not_admitted(lifecycle: &dyn GrpcLifecycleRoute, metadata: &MetadataMap) -> Status {
    if let Err(status) = GrpcApplication::authenticate_before_admission(lifecycle, metadata) {
        return status;
    }
    lifecycle
        .offline_maintenance_refusal()
        .map_or_else(service_not_ready, |refusal| {
            status_from_public_error(&refusal)
        })
}

/// The answer to an operation the route did not admit. Where the route can
/// authenticate, an unauthenticated caller gets the authentication failure
/// and only an authenticated one learns the route is not ready (ADR-0391
/// Amendment 1).
fn not_admitted(lifecycle: &dyn GrpcLifecycleRoute, metadata: &MetadataMap) -> Status {
    match GrpcApplication::authenticate_before_admission(lifecycle, metadata) {
        Err(status) => status,
        Ok(_) => service_not_ready(),
    }
}

fn map_service<T>(result: ServiceResult<T>) -> Result<T, Status> {
    result.map_err(|failure| status_from_service_failure(&failure))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SessionOperationKind {
    Command,
    Query,
}

#[derive(Clone)]
struct ApplicationSessionMetadata(MetadataMap);

impl ApplicationSessionMetadata {
    fn copy_for_operation(&self) -> MetadataMap {
        self.0.clone()
    }
}

impl fmt::Debug for ApplicationSessionMetadata {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ApplicationSessionMetadata([REDACTED])")
    }
}

impl SessionOperationKind {
    const fn proto(self) -> i32 {
        match self {
            Self::Command => v1::ApplicationSessionOperationKind::Command as i32,
            Self::Query => v1::ApplicationSessionOperationKind::Query as i32,
        }
    }
}

type ApplicationSessionOutputStream =
    Pin<Box<dyn Stream<Item = Result<v1::ApplicationSessionResponse, Status>> + Send + 'static>>;
type ApplicationSessionOperation = Pin<
    Box<
        dyn Future<
                Output = (
                    u64,
                    SessionOperationKind,
                    Option<Result<v1::ApplicationSessionResponse, Status>>,
                ),
            > + Send
            + 'static,
    >,
>;

struct ApplicationSessionScope {
    contract: app_v1::ContractSelector,
    query_module_hashes: Vec<Vec<u8>>,
    maximum_in_flight: usize,
    opening_correlation_id: u64,
}

fn application_session_failure(
    correlation_id: u64,
    operation: SessionOperationKind,
    status: Status,
) -> v1::ApplicationSessionResponse {
    let details = if status.details().len() <= MAX_APPLICATION_SESSION_ERROR_DETAILS_BYTES {
        status.details().to_vec()
    } else {
        Vec::new()
    };
    v1::ApplicationSessionResponse {
        correlation_id,
        response: Some(v1::application_session_response::Response::Failure(
            v1::ApplicationSessionFailure {
                operation_kind: operation.proto(),
                grpc_code: status.code() as i32,
                details,
            },
        )),
    }
}

fn application_session_public_error(
    correlation_id: u64,
    operation: SessionOperationKind,
    error: PublicError,
) -> v1::ApplicationSessionResponse {
    let status = match operation {
        SessionOperationKind::Command => status_from_public_error(&error),
        SessionOperationKind::Query => {
            let context =
                ApplicationErrorContextBuilder::without_trace(ApplicationOperation::ExecuteQuery);
            status_from_application_failure(&ServiceFailure::from(error), &context)
        }
    };
    application_session_failure(correlation_id, operation, status)
}

fn application_session_overloaded(
    correlation_id: u64,
    operation: SessionOperationKind,
) -> v1::ApplicationSessionResponse {
    application_session_public_error(correlation_id, operation, PublicError::overloaded())
}

fn application_session_not_ready(
    correlation_id: u64,
    operation: SessionOperationKind,
) -> v1::ApplicationSessionResponse {
    application_session_public_error(
        correlation_id,
        operation,
        PublicError::storage_unavailable(),
    )
}

fn application_session_request_matches(
    request: &v1::application_session_request::Request,
    contract: &app_v1::ContractSelector,
    query_module_hashes: &[Vec<u8>],
) -> Result<SessionOperationKind, Status> {
    match request {
        v1::application_session_request::Request::Command(command) => {
            if command.expected_contract_version != Some(contract.version) {
                let version = ContractVersion::new(contract.version)
                    .ok_or_else(|| Status::internal(EMERGENCY_INTERNAL_MESSAGE))?;
                return Err(status_from_public_error(&PublicError::contract_mismatch(
                    version,
                )));
            }
            Ok(SessionOperationKind::Command)
        }
        v1::application_session_request::Request::Query(query) => {
            let selected = query
                .contract
                .as_ref()
                .ok_or_else(|| Status::failed_precondition(EMERGENCY_INTERNAL_MESSAGE))?;
            let named = matches!(
                query.query,
                Some(app_v1::execute_query_request::Query::QueryName(_))
            );
            let module = query.module_hash.as_ref().is_some_and(|hash| {
                query_module_hashes
                    .binary_search_by(|candidate| candidate.as_slice().cmp(hash.as_slice()))
                    .is_ok()
            });
            let code = if selected.lineage != contract.lineage
                || selected.version != contract.version
                || selected.bundle_hash != contract.bundle_hash
            {
                Some(ApplicationErrorCode::ContractMismatch)
            } else if !named {
                Some(ApplicationErrorCode::QueryInvalid)
            } else if !module {
                Some(ApplicationErrorCode::ModuleUnavailable)
            } else {
                None
            };
            if let Some(code) = code {
                return Err(status_from_application_error(&ApplicationError::new(
                    code,
                    ApplicationOperation::ExecuteQuery,
                    ApplicationErrorContext::empty(),
                    None,
                )));
            }
            Ok(SessionOperationKind::Query)
        }
        v1::application_session_request::Request::Open(_)
        | v1::application_session_request::Request::Cancel(_) => {
            Err(structural_validation_status())
        }
    }
}

fn application_session_operation(
    application: GrpcApplication,
    metadata: ApplicationSessionMetadata,
    correlation_id: u64,
    request: v1::application_session_request::Request,
    kind: SessionOperationKind,
) -> (ApplicationSessionOperation, AbortHandle) {
    let (abort, registration) = AbortHandle::new_pair();
    let operation = async move {
        let started_at = Instant::now();
        let mut op_metadata = metadata.copy_for_operation();
        // The operation's deadline from its arrival, for the swap wait, park and after.
        let mut arrival = Instant::now();
        let caller_deadline = grpc_timeout(&op_metadata).ok().flatten().map(|timeout| {
            let lead = timeout.saturating_sub(PARKED_CUTOVER_DEADLINE_LEAD);
            arrival.checked_add(lead).unwrap_or(arrival)
        });
        let op_deadline = application.limits.parked_cutover_deadline(&op_metadata);
        let session_status = |status: Status| match kind {
            SessionOperationKind::Command => status,
            SessionOperationKind::Query => status_from_application_boundary(
                status,
                &ApplicationErrorContextBuilder::without_trace(ApplicationOperation::ExecuteQuery),
            ),
        };
        let session_deadline_exceeded = || {
            let status = match kind {
                SessionOperationKind::Command => {
                    status_from_service_failure(&ServiceFailure::DeadlineExceeded)
                }
                SessionOperationKind::Query => status_from_application_failure(
                    &ServiceFailure::DeadlineExceeded,
                    &ApplicationErrorContextBuilder::without_trace(
                        ApplicationOperation::ExecuteQuery,
                    ),
                ),
            };
            application_session_failure(correlation_id, kind, status)
        };
        let service_op = match kind {
            SessionOperationKind::Command => ServiceOperationV1::ExecuteCommand,
            SessionOperationKind::Query => ServiceOperationV1::ExecuteQuery,
        };
        let lifecycle = match application.select_lifecycle(&op_metadata) {
            Ok(lifecycle) => lifecycle,
            Err(status) => {
                return application_session_failure(correlation_id, kind, session_status(status));
            }
        };
        // ADR-0380 Amendment 4 item 2: wait out a committed swap holding no
        // inbound permit and no gate waiter slot.
        if lifecycle.awaiting_successor_routes() {
            if !lifecycle.wait_for_successor_routes(op_deadline).await {
                let now = Instant::now();
                return if caller_deadline.is_some_and(|deadline| now >= deadline) {
                    session_deadline_exceeded()
                } else {
                    application_session_not_ready(correlation_id, kind)
                };
            }
            let post_swap = Instant::now();
            let mut headers = op_metadata.clone().into_headers();
            if !restate_grpc_timeout_after_park(&mut headers, arrival, post_swap) {
                return session_deadline_exceeded();
            }
            op_metadata = MetadataMap::from_headers(headers);
            arrival = post_swap;
        }
        // ADR-0380 Amendment 4 item 1: authenticate before taking an inbound
        // permit or a cutover gate permit.
        let early = match GrpcApplication::authenticate_before_admission(
            lifecycle.as_ref(),
            &op_metadata,
        ) {
            Ok(early) => early,
            Err(status) => {
                return application_session_failure(correlation_id, kind, session_status(status));
            }
        };
        let Ok(_permit) = application.inbound_permits.try_acquire() else {
            return application_session_overloaded(correlation_id, kind);
        };
        let mut parked = false;
        let hold_class = service_op.cutover_hold_class();
        let cutover_guard = match lifecycle.try_acquire_cutover_permit(hold_class) {
            None => Ok(None),
            Some(CutoverPermitAttempt::Immediate(guard)) => Ok(Some(guard)),
            Some(CutoverPermitAttempt::Rejected(err)) => Err(ParkedCutoverEnd::Refused(err)),
            Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                parked = true;
                let park_deadline = application
                    .limits
                    .parked_cutover_deadline(&op_metadata)
                    .min(op_deadline);
                park_within_deadline(parked_fut, park_deadline)
                    .await
                    .map(Some)
            }
        };
        let cutover_guard = match cutover_guard {
            Ok(guard) if parked => {
                let mut headers = op_metadata.clone().into_headers();
                if restate_grpc_timeout_after_park(&mut headers, arrival, Instant::now()) {
                    op_metadata = MetadataMap::from_headers(headers);
                    Ok(guard)
                } else {
                    Err(ParkedCutoverEnd::DeadlineExceeded)
                }
            }
            other => other,
        };
        let _cutover_guard = match cutover_guard {
            Ok(guard) => guard,
            Err(ParkedCutoverEnd::Refused(err)) => {
                return application_session_public_error(correlation_id, kind, err);
            }
            Err(ParkedCutoverEnd::DeadlineExceeded) => {
                return session_deadline_exceeded();
            }
        };
        let pre_admitted = (|| -> Result<PreAdmittedState, Status> {
            let admission_started = Instant::now();
            if kind == SessionOperationKind::Command {
                lifecycle
                    .history_incarnation()
                    .ok_or_else(service_not_ready)?;
            }
            let (service, security) =
                application.normal_admission(lifecycle.as_ref(), &op_metadata, service_op)?;
            let (principal, authn_elapsed) =
                authenticated_after_admission(early, &op_metadata, &security)?;
            let deadline = application.limits.deadline(&op_metadata)?;
            let admission_elapsed = admission_started.elapsed().saturating_sub(authn_elapsed);
            Ok(PreAdmittedState {
                started_at: Some(started_at),
                invocation: Some(PreAdmittedInvocation {
                    operation: service_op,
                    service,
                    principal,
                    deadline,
                    authn_elapsed,
                    admission_elapsed,
                }),
                ..PreAdmittedState::default()
            })
        })();
        let pre_admitted = match pre_admitted {
            Ok(state) => state,
            Err(status) => {
                return application_session_failure(correlation_id, kind, session_status(status));
            }
        };
        let result = PRE_ADMITTED_STATE
            .scope(std::sync::Mutex::new(pre_admitted), async {
                match request {
                    v1::application_session_request::Request::Command(command) => {
                        let mut request = Request::new(command);
                        *request.metadata_mut() = op_metadata;
                        CommandService::execute(&application, request)
                            .await
                            .map(|response| v1::ApplicationSessionResponse {
                                correlation_id,
                                response: Some(
                                    v1::application_session_response::Response::Command(
                                        response.into_inner(),
                                    ),
                                ),
                            })
                    }
                    v1::application_session_request::Request::Query(query) => {
                        let mut request = Request::new(query);
                        *request.metadata_mut() = op_metadata;
                        request.extensions_mut().insert(DisableWireFrameShortcut);
                        ApplicationQueryService::execute_query(&application, request)
                            .await
                            .map(|response| v1::ApplicationSessionResponse {
                                correlation_id,
                                response: Some(v1::application_session_response::Response::Query(
                                    response.into_inner(),
                                )),
                            })
                    }
                    v1::application_session_request::Request::Open(_)
                    | v1::application_session_request::Request::Cancel(_) => {
                        Err(structural_validation_status())
                    }
                }
            })
            .await;
        result.unwrap_or_else(|status| application_session_failure(correlation_id, kind, status))
    };
    let future = async move {
        let response = Abortable::new(operation, registration).await.ok();
        (correlation_id, kind, response.map(Ok))
    };
    (Box::pin(future), abort)
}

async fn send_application_session_output(
    output: &tokio::sync::mpsc::Sender<Result<v1::ApplicationSessionResponse, Status>>,
    item: Result<v1::ApplicationSessionResponse, Status>,
) -> bool {
    send_application_session_output_with_timeout(output, item, MAX_APPLICATION_SESSION_OUTPUT_STALL)
        .await
}

async fn send_application_session_output_with_timeout(
    output: &tokio::sync::mpsc::Sender<Result<v1::ApplicationSessionResponse, Status>>,
    item: Result<v1::ApplicationSessionResponse, Status>,
    timeout: Duration,
) -> bool {
    matches!(
        tokio::time::timeout(timeout, output.send(item)).await,
        Ok(Ok(()))
    )
}

fn advance_application_session_correlation(
    last_correlation_id: &mut u64,
    correlation_id: u64,
) -> Result<(), Status> {
    if correlation_id == 0 || correlation_id <= *last_correlation_id {
        return Err(structural_validation_status());
    }
    *last_correlation_id = correlation_id;
    Ok(())
}

async fn run_application_session(
    application: GrpcApplication,
    metadata: ApplicationSessionMetadata,
    mut inbound: tonic::Streaming<v1::ApplicationSessionRequest>,
    output: tokio::sync::mpsc::Sender<Result<v1::ApplicationSessionResponse, Status>>,
    scope: ApplicationSessionScope,
) {
    let mut live = BTreeMap::<u64, (AbortHandle, SessionOperationKind)>::new();
    let mut operations = FuturesUnordered::<ApplicationSessionOperation>::new();
    let mut accepted_work = 0_u64;
    let mut last_correlation_id = scope.opening_correlation_id;
    let lifetime = tokio::time::sleep(MAX_APPLICATION_SESSION_LIFETIME);
    tokio::pin!(lifetime);

    loop {
        tokio::select! {
            _ = &mut lifetime => {
                let _ = send_application_session_output(&output, Err(Status::deadline_exceeded(EMERGENCY_INTERNAL_MESSAGE))).await;
                break;
            }
            completed = operations.next(), if !operations.is_empty() => {
                let Some((correlation_id, _kind, response)) = completed else {
                    continue;
                };
                live.remove(&correlation_id);
                if let Some(response) = response
                    && !send_application_session_output(&output, response).await
                {
                    break;
                }
            }
            message = inbound.message() => {
                let message = match message {
                    Ok(Some(message)) => message,
                    Ok(None) => break,
                    Err(status) => {
                        let _ = send_application_session_output(&output, Err(status)).await;
                        break;
                    }
                };
                if advance_application_session_correlation(
                    &mut last_correlation_id,
                    message.correlation_id,
                )
                .is_err()
                {
                    let _ = send_application_session_output(&output, Err(structural_validation_status())).await;
                    break;
                }
                let Some(request) = message.request else {
                    let _ = send_application_session_output(&output, Err(structural_validation_status())).await;
                    break;
                };
                match request {
                    v1::application_session_request::Request::Cancel(cancel) => {
                        let (disposition, target_failure) = match live.remove(&cancel.target_correlation_id) {
                            Some((abort, SessionOperationKind::Command)) => {
                                abort.abort();
                                (
                                    v1::ApplicationSessionCancellationDisposition::CommandOutcomeUnknown,
                                    Some(application_session_failure(
                                        cancel.target_correlation_id,
                                        SessionOperationKind::Command,
                                        Status::unknown(EMERGENCY_INTERNAL_MESSAGE),
                                    )),
                                )
                            }
                            Some((abort, SessionOperationKind::Query)) => {
                                abort.abort();
                                (
                                    v1::ApplicationSessionCancellationDisposition::QueryCancelled,
                                    Some(application_session_failure(
                                        cancel.target_correlation_id,
                                        SessionOperationKind::Query,
                                        Status::cancelled(EMERGENCY_INTERNAL_MESSAGE),
                                    )),
                                )
                            }
                            None => (
                                v1::ApplicationSessionCancellationDisposition::NotLive,
                                None,
                            ),
                        };
                        if let Some(failure) = target_failure
                            && !send_application_session_output(&output, Ok(failure)).await
                        {
                            break;
                        }
                        let response = v1::ApplicationSessionResponse {
                            correlation_id: message.correlation_id,
                            response: Some(v1::application_session_response::Response::Cancellation(
                                v1::ApplicationSessionCancellation {
                                    target_correlation_id: cancel.target_correlation_id,
                                    disposition: disposition as i32,
                                },
                            )),
                        };
                        if !send_application_session_output(&output, Ok(response)).await {
                            break;
                        }
                    }
                    v1::application_session_request::Request::Open(_) => {
                        let _ = send_application_session_output(&output, Err(structural_validation_status())).await;
                        break;
                    }
                    operation => {
                        accepted_work = accepted_work.saturating_add(1);
                        let kind = match application_session_request_matches(
                            &operation,
                            &scope.contract,
                            &scope.query_module_hashes,
                        ) {
                            Ok(kind) => kind,
                            Err(status) => {
                                let response = match operation {
                                    v1::application_session_request::Request::Command(_) => {
                                        application_session_failure(
                                            message.correlation_id,
                                            SessionOperationKind::Command,
                                            status,
                                        )
                                    }
                                    v1::application_session_request::Request::Query(_) => {
                                        application_session_failure(
                                            message.correlation_id,
                                            SessionOperationKind::Query,
                                            status,
                                        )
                                    }
                                    v1::application_session_request::Request::Open(_)
                                    | v1::application_session_request::Request::Cancel(_) => {
                                        let _ = send_application_session_output(&output, Err(structural_validation_status())).await;
                                        break;
                                    }
                                };
                                if !send_application_session_output(&output, Ok(response)).await {
                                    break;
                                }
                                continue;
                            }
                        };
                        if accepted_work > MAX_APPLICATION_SESSION_WORK {
                            let _ = send_application_session_output(&output, Err(Status::resource_exhausted(EMERGENCY_INTERNAL_MESSAGE))).await;
                            break;
                        }
                        // Aborted futures remain in `operations` until the
                        // scheduler observes their cancellation. Count those
                        // slots too so a cancel flood cannot transiently grow
                        // the task set beyond the negotiated ceiling.
                        if operations.len() >= scope.maximum_in_flight {
                            let response =
                                application_session_overloaded(message.correlation_id, kind);
                            if !send_application_session_output(&output, Ok(response)).await {
                                break;
                            }
                            continue;
                        }
                        let (future, abort) = application_session_operation(
                            application.clone(),
                            metadata.clone(),
                            message.correlation_id,
                            operation,
                            kind,
                        );
                        live.insert(message.correlation_id, (abort, kind));
                        operations.push(future);
                    }
                }
            }
        }
    }

    for (_, (abort, _)) in live {
        abort.abort();
    }
}

/// Captures one batch item from the service result without Status round-trips.
///
/// Application-classified [`ServiceFailure::Public`] failures become the item
/// error arm. Service-control failures collapse the whole RPC without building
/// application identities that would be discarded.
fn batch_item_from_service_result(
    result: ServiceResult<riffdb_service::ExecuteCommandResult>,
    item_error_context: &ApplicationErrorContextBuilder,
    history_incarnation: u64,
) -> Result<v1::ExecuteCommandBatchItem, Status> {
    match result {
        Ok(result) => {
            let response = execute_command_result_to_proto(&result, history_incarnation)?;
            Ok(v1::ExecuteCommandBatchItem {
                result: Some(v1::execute_command_batch_item::Result::Response(response)),
            })
        }
        Err(failure) => match &failure {
            ServiceFailure::Public(_) => {
                let error = item_error_context
                    .build(&failure)
                    .expect("public failures always map to an application error");
                Ok(v1::ExecuteCommandBatchItem {
                    result: Some(v1::execute_command_batch_item::Result::Error(
                        application_error_to_proto(&error),
                    )),
                })
            }
            ServiceFailure::Cancelled
            | ServiceFailure::DeadlineExceeded
            | ServiceFailure::ResponseTooLarge
            | ServiceFailure::EmergencyInternal(_) => Err(status_from_service_failure(&failure)),
        },
    }
}

/// Assembles the batch response under the ADR-0084 field-1 rule.
///
/// Legacy `responses` are cloned only after every item is known to have
/// succeeded, so mixed batches never pay a wasted success-row clone.
fn assemble_execute_batch_response(
    items: Vec<v1::ExecuteCommandBatchItem>,
) -> Result<v1::ExecuteCommandBatchResponse, Status> {
    let mut all_success = true;
    for item in &items {
        match item.result.as_ref() {
            Some(v1::execute_command_batch_item::Result::Response(_)) => {}
            Some(v1::execute_command_batch_item::Result::Error(_)) => {
                all_success = false;
            }
            None => {
                return Err(Status::internal(crate::EMERGENCY_INTERNAL_MESSAGE));
            }
        }
    }
    let responses = if all_success {
        items
            .iter()
            .map(|item| match item.result.as_ref() {
                Some(v1::execute_command_batch_item::Result::Response(response)) => {
                    response.clone()
                }
                _ => unreachable!("all_success implies every item is a response arm"),
            })
            .collect()
    } else {
        Vec::new()
    };
    let response = v1::ExecuteCommandBatchResponse { responses, items };
    // validate_public_message reports MessageTooLarge when encoded_len exceeds
    // MAX_PUBLIC_RESPONSE_BYTES (including all-success legacy-mirror doubling).
    validate_public_message(&response).map_err(|error| match error {
        PublicWireError::MessageTooLarge => Status::resource_exhausted(RESPONSE_TOO_LARGE_MESSAGE),
        _ => Status::internal(crate::EMERGENCY_INTERNAL_MESSAGE),
    })?;
    Ok(response)
}

fn map_application_service<T>(
    result: ServiceResult<T>,
    context: &ApplicationErrorContextBuilder,
) -> Result<T, Status> {
    result.map_err(|failure| status_from_application_failure(&failure, context))
}

#[derive(Clone, Copy)]
struct DisableWireFrameShortcut;

#[derive(Clone)]
struct CachedProtoQueryResponse {
    _fields_pin: Arc<BTreeMap<String, riffdb_service::SymbolicResultField>>,
    _enum_names_pin: riffdb_service::SharedEnumVariantNames,
    fields_ptr: usize,
    enum_names_ptr: usize,
    identity: riffdb_service::SymbolicQueryIdentity,
    application_head: u64,
    outcome: String,
    wire_cache_id: u64,
    encoded_wire_bytes: Arc<[u8]>,
    response: Arc<app_v1::ExecuteQueryResponse>,
}

const LOCAL_PROTO_QUERY_RESPONSE_CACHE_CAP: usize = 512;
const LOCAL_PROTO_HASH_SLOTS: usize = 1024;
const SHARED_WIRE_CACHE_SHARDS: usize = 64;
const SHARED_WIRE_CACHE_SHARD_CAP: usize = 64;

#[derive(Default)]
struct SharedWireCacheShard {
    by_id: Vec<(u64, Arc<[u8]>)>,
    next_id_slot: usize,
    by_result: Vec<CachedProtoQueryResponse>,
    next_result_slot: usize,
}

impl SharedWireCacheShard {
    fn insert(&mut self, entry: CachedProtoQueryResponse) {
        let id = entry.wire_cache_id;
        let bytes = Arc::clone(&entry.encoded_wire_bytes);
        if self.by_id.len() < SHARED_WIRE_CACHE_SHARD_CAP {
            self.by_id.push((id, bytes));
        } else {
            self.by_id[self.next_id_slot] = (id, bytes);
            self.next_id_slot = (self.next_id_slot + 1) % SHARED_WIRE_CACHE_SHARD_CAP;
        }
        if self.by_result.len() < SHARED_WIRE_CACHE_SHARD_CAP {
            self.by_result.push(entry);
        } else {
            self.by_result[self.next_result_slot] = entry;
            self.next_result_slot = (self.next_result_slot + 1) % SHARED_WIRE_CACHE_SHARD_CAP;
        }
    }
}

static NEXT_WIRE_CACHE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
static SHARED_WIRE_CACHE: std::sync::OnceLock<
    [std::sync::Mutex<SharedWireCacheShard>; SHARED_WIRE_CACHE_SHARDS],
> = std::sync::OnceLock::new();

fn shared_wire_cache() -> &'static [std::sync::Mutex<SharedWireCacheShard>; SHARED_WIRE_CACHE_SHARDS]
{
    SHARED_WIRE_CACHE.get_or_init(|| {
        std::array::from_fn(|_| std::sync::Mutex::new(SharedWireCacheShard::default()))
    })
}

fn lookup_shared_cached_wire_response(id: u64) -> Option<Arc<[u8]>> {
    let shard = (id as usize) & (SHARED_WIRE_CACHE_SHARDS - 1);
    let guard = shared_wire_cache()[shard].lock().ok()?;
    guard
        .by_id
        .iter()
        .find(|(entry_id, _)| *entry_id == id)
        .map(|(_, bytes)| Arc::clone(bytes))
}

fn lookup_shared_cached_proto_result(
    fields_ptr: usize,
    enum_names_ptr: usize,
    application_head: u64,
    outcome: &str,
    identity: &riffdb_service::SymbolicQueryIdentity,
) -> Option<CachedProtoQueryResponse> {
    let shard = ((fields_ptr >> 4) ^ (enum_names_ptr >> 4)) & (SHARED_WIRE_CACHE_SHARDS - 1);
    let guard = shared_wire_cache()[shard].lock().ok()?;
    guard
        .by_result
        .iter()
        .find(|entry| {
            entry.fields_ptr == fields_ptr
                && entry.enum_names_ptr == enum_names_ptr
                && entry.application_head == application_head
                && entry.outcome == outcome
                && &entry.identity == identity
        })
        .cloned()
}

fn insert_shared_cached_proto_result(entry: CachedProtoQueryResponse) {
    let id_shard = (entry.wire_cache_id as usize) & (SHARED_WIRE_CACHE_SHARDS - 1);
    let result_shard =
        ((entry.fields_ptr >> 4) ^ (entry.enum_names_ptr >> 4)) & (SHARED_WIRE_CACHE_SHARDS - 1);
    if id_shard == result_shard {
        if let Ok(mut guard) = shared_wire_cache()[id_shard].lock() {
            guard.insert(entry);
        }
    } else {
        if let Ok(mut guard) = shared_wire_cache()[id_shard].lock() {
            let id = entry.wire_cache_id;
            let bytes = Arc::clone(&entry.encoded_wire_bytes);
            if guard.by_id.len() < SHARED_WIRE_CACHE_SHARD_CAP {
                guard.by_id.push((id, bytes));
            } else {
                let slot = guard.next_id_slot;
                guard.by_id[slot] = (id, bytes);
                guard.next_id_slot = (slot + 1) % SHARED_WIRE_CACHE_SHARD_CAP;
            }
        }
        if let Ok(mut guard) = shared_wire_cache()[result_shard].lock() {
            if guard.by_result.len() < SHARED_WIRE_CACHE_SHARD_CAP {
                guard.by_result.push(entry);
            } else {
                let slot = guard.next_result_slot;
                guard.by_result[slot] = entry;
                guard.next_result_slot = (slot + 1) % SHARED_WIRE_CACHE_SHARD_CAP;
            }
        }
    }
}

const fn make_wire_cache_carrier(wire_cache_id: u64) -> app_v1::ExecuteQueryResponse {
    app_v1::ExecuteQueryResponse {
        identity: None,
        outcome: String::new(),
        application_head: wire_cache_id,
        fields: Vec::new(),
        next_cursor: None,
        selected_result_encoding: i32::MIN,
        compact_result: None,
        packed_result: None,
        disposition: 0,
    }
}

pub(crate) fn try_take_cached_wire_response<M: 'static>(item: &M) -> Option<Arc<[u8]>> {
    let response = (item as &dyn std::any::Any).downcast_ref::<app_v1::ExecuteQueryResponse>()?;
    if response.selected_result_encoding != i32::MIN
        || response.identity.is_some()
        || !response.outcome.is_empty()
        || !response.fields.is_empty()
        || response.application_head == 0
    {
        return None;
    }
    let wire_cache_id = response.application_head;
    if let Some(bytes) = LOCAL_PROTO_QUERY_RESPONSE_CACHE.with(|cell| {
        let guard = cell.try_borrow().ok()?;
        guard.lookup_by_wire_id(wire_cache_id)
    }) {
        return Some(bytes);
    }
    lookup_shared_cached_wire_response(wire_cache_id)
}

struct LocalProtoQueryResponseCache {
    entries: Vec<CachedProtoQueryResponse>,
    next_slot: usize,
    by_wire_id: [u16; LOCAL_PROTO_HASH_SLOTS],
    by_fields_ptr: [u16; LOCAL_PROTO_HASH_SLOTS],
}

impl Default for LocalProtoQueryResponseCache {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            next_slot: 0,
            by_wire_id: [0; LOCAL_PROTO_HASH_SLOTS],
            by_fields_ptr: [0; LOCAL_PROTO_HASH_SLOTS],
        }
    }
}

impl LocalProtoQueryResponseCache {
    fn fields_bucket(fields_ptr: usize, enum_names_ptr: usize) -> usize {
        ((fields_ptr >> 4)
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            .wrapping_add(enum_names_ptr >> 4))
            & (LOCAL_PROTO_HASH_SLOTS - 1)
    }

    fn lookup_by_wire_id(&self, wire_cache_id: u64) -> Option<Arc<[u8]>> {
        let bucket = (wire_cache_id as usize) & (LOCAL_PROTO_HASH_SLOTS - 1);
        let idx1 = self.by_wire_id[bucket] as usize;
        if idx1 != 0
            && let Some(entry) = self.entries.get(idx1 - 1)
            && entry.wire_cache_id == wire_cache_id
        {
            return Some(Arc::clone(&entry.encoded_wire_bytes));
        }
        self.entries
            .iter()
            .find(|entry| entry.wire_cache_id == wire_cache_id)
            .map(|entry| Arc::clone(&entry.encoded_wire_bytes))
    }

    fn lookup_by_result(
        &self,
        fields_ptr: usize,
        enum_names_ptr: usize,
        result: &riffdb_service::ExecuteSymbolicQueryResult,
    ) -> Option<&CachedProtoQueryResponse> {
        let bucket = Self::fields_bucket(fields_ptr, enum_names_ptr);
        let idx1 = self.by_fields_ptr[bucket] as usize;
        if idx1 != 0
            && let Some(entry) = self.entries.get(idx1 - 1)
            && entry.fields_ptr == fields_ptr
            && entry.enum_names_ptr == enum_names_ptr
            && entry.application_head == result.application_head()
            && entry.outcome == result.outcome()
            && &entry.identity == result.identity()
        {
            return Some(entry);
        }
        self.entries.iter().find(|entry| {
            entry.fields_ptr == fields_ptr
                && entry.enum_names_ptr == enum_names_ptr
                && entry.application_head == result.application_head()
                && entry.outcome == result.outcome()
                && &entry.identity == result.identity()
        })
    }

    fn insert(&mut self, entry: CachedProtoQueryResponse) {
        let wire_bucket = (entry.wire_cache_id as usize) & (LOCAL_PROTO_HASH_SLOTS - 1);
        let fields_bucket = Self::fields_bucket(entry.fields_ptr, entry.enum_names_ptr);
        let slot = if self.entries.len() < LOCAL_PROTO_QUERY_RESPONSE_CACHE_CAP {
            let slot = self.entries.len();
            self.entries.push(entry);
            slot
        } else {
            let slot = self.next_slot;
            self.entries[slot] = entry;
            self.next_slot = (slot + 1) % LOCAL_PROTO_QUERY_RESPONSE_CACHE_CAP;
            slot
        };
        self.by_wire_id[wire_bucket] = (slot + 1) as u16;
        self.by_fields_ptr[fields_bucket] = (slot + 1) as u16;
    }
}

std::thread_local! {
    static LOCAL_PROTO_QUERY_RESPONSE_CACHE: std::cell::RefCell<LocalProtoQueryResponseCache> =
        std::cell::RefCell::new(LocalProtoQueryResponseCache::default());
}

fn execute_symbolic_query_result_to_proto_cached(
    result: riffdb_service::ExecuteSymbolicQueryResult,
    allow_wire_shortcut: bool,
) -> Result<app_v1::ExecuteQueryResponse, Status> {
    if !result.is_cache_pinned()
        || result.next_cursor().is_some()
        || result.compact_result().is_some()
        || result.is_packed_result()
    {
        return execute_symbolic_query_result_to_proto(result);
    }
    let fields_ptr = Arc::as_ptr(result.shared_fields()) as usize;
    let enum_names_ptr =
        std::ptr::from_ref(result.shared_enum_variant_names_ref().as_ref()) as usize;
    if let Some(cached) = LOCAL_PROTO_QUERY_RESPONSE_CACHE.with(|cell| {
        let guard = cell.try_borrow().ok()?;
        guard
            .lookup_by_result(fields_ptr, enum_names_ptr, &result)
            .map(|entry| {
                if allow_wire_shortcut {
                    make_wire_cache_carrier(entry.wire_cache_id)
                } else {
                    (*entry.response).clone()
                }
            })
    }) {
        return Ok(cached);
    }
    if let Some(shared_entry) = lookup_shared_cached_proto_result(
        fields_ptr,
        enum_names_ptr,
        result.application_head(),
        result.outcome(),
        result.identity(),
    ) {
        let out = if allow_wire_shortcut {
            make_wire_cache_carrier(shared_entry.wire_cache_id)
        } else {
            (*shared_entry.response).clone()
        };
        LOCAL_PROTO_QUERY_RESPONSE_CACHE.with(|cell| {
            if let Ok(mut guard) = cell.try_borrow_mut() {
                guard.insert(shared_entry);
            }
        });
        return Ok(out);
    }
    let fields_pin = Arc::clone(result.shared_fields());
    let enum_names_pin = result.shared_enum_variant_names_ref().clone();
    let identity = result.identity().clone();
    let application_head = result.application_head();
    let outcome = result.outcome().to_owned();
    let response = execute_symbolic_query_result_to_proto(result)?;
    let encoded_len = riffdb_proto::validate_public_message_encoded_len(&response)
        .map_err(|_| Status::internal(crate::EMERGENCY_INTERNAL_MESSAGE))?;
    let mut wire_buf = Vec::with_capacity(encoded_len);
    tonic_prost::prost::Message::encode_raw(&response, &mut wire_buf);
    let encoded_wire_bytes: Arc<[u8]> = Arc::from(wire_buf);
    let wire_cache_id = NEXT_WIRE_CACHE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let response_arc = Arc::new(response);
    let entry = CachedProtoQueryResponse {
        _fields_pin: fields_pin,
        _enum_names_pin: enum_names_pin,
        fields_ptr,
        enum_names_ptr,
        identity,
        application_head,
        outcome,
        wire_cache_id,
        encoded_wire_bytes,
        response: Arc::clone(&response_arc),
    };
    insert_shared_cached_proto_result(entry.clone());
    LOCAL_PROTO_QUERY_RESPONSE_CACHE.with(|cell| {
        if let Ok(mut guard) = cell.try_borrow_mut() {
            guard.insert(entry);
        }
    });
    if allow_wire_shortcut {
        Ok(make_wire_cache_carrier(wire_cache_id))
    } else {
        Ok((*response_arc).clone())
    }
}

fn application_context(
    operation: ApplicationOperation,
    request_id: RequestId,
    contract: Option<&app_v1::ContractSelector>,
    operation_symbol: Option<&str>,
) -> ApplicationErrorContextBuilder {
    let mut context = ApplicationErrorContextBuilder::new(operation, request_id);
    if let Some(contract) = contract
        && let (Ok(lineage), Some(version)) = (
            ContractLineage::new(contract.lineage.clone()),
            ContractVersion::new(contract.version),
        )
    {
        context = context.with_contract(lineage, version);
    }
    if let Some(symbol) = operation_symbol {
        context = context.with_operation_symbol(symbol.to_owned());
    }
    context
}

/// The end of a stream's lifetime that the caller's own `grpc-timeout`
/// asks for, unclamped by the request duration limit, or `None` when the
/// caller sets no timeout. Only an established replication stream uses it:
/// its establishment stays bounded by the request deadline (`REP-003`), and
/// the source bounds its lifetime whatever the caller asks.
pub(crate) fn requested_stream_lifetime(metadata: &MetadataMap) -> Result<Option<Instant>, Status> {
    grpc_timeout(metadata)?
        .map(|requested| {
            Instant::now()
                .checked_add(requested)
                .ok_or_else(invalid_request)
        })
        .transpose()
}

/// After a request was parked behind a cutover gate, restates its
/// `grpc-timeout` as what is left at `now` of the deadline the caller asked
/// for on `arrival` (`ADR-0380` Amendment 3 item 3), so every deadline
/// derived after the park counts the time spent parked. Only the caller's own
/// value is restated, unclamped: a request without `grpc-timeout` keeps none
/// and gets the operation's own default after the park, and a longer one is
/// not cut to the request duration limit here. A malformed `grpc-timeout` is
/// left as it is, to be refused after authentication (`ADR-0391`
/// decision 4). Returns `false` when nothing is left: the caller answers the
/// deadline outcome.
fn restate_grpc_timeout_after_park(
    headers: &mut tonic::codegen::http::HeaderMap,
    arrival: Instant,
    now: Instant,
) -> bool {
    let metadata = MetadataMap::from_headers(headers.clone());
    let Ok(Some(requested)) = grpc_timeout(&metadata) else {
        return true;
    };
    let Some(deadline) = arrival.checked_add(requested) else {
        return true;
    };
    let remaining = deadline.saturating_duration_since(now);
    if remaining.is_zero() {
        return false;
    }
    let value = [
        (remaining.as_micros(), "u"),
        (remaining.as_millis(), "m"),
        (u128::from(remaining.as_secs()), "S"),
        (u128::from(remaining.as_secs() / 60), "M"),
        (u128::from(remaining.as_secs() / 3_600), "H"),
    ]
    .into_iter()
    .find(|(amount, _)| *amount <= 99_999_999)
    .map_or_else(
        || "99999999H".to_owned(),
        |(amount, unit)| format!("{amount}{unit}"),
    );
    if let Ok(value) = tonic::codegen::http::HeaderValue::from_str(&value) {
        headers.insert(GRPC_TIMEOUT_METADATA_KEY, value);
    }
    true
}

fn grpc_timeout(metadata: &MetadataMap) -> Result<Option<Duration>, Status> {
    let mut values = metadata.get_all(GRPC_TIMEOUT_METADATA_KEY).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(invalid_request());
    }
    let value = value.to_str().map_err(|_| invalid_request())?;
    if value.len() < 2 || value.len() > 9 {
        return Err(invalid_request());
    }
    let (digits, unit) = value.split_at(value.len() - 1);
    if digits.len() > 8 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid_request());
    }
    let value = digits.parse::<u64>().map_err(|_| invalid_request())?;
    let duration = match unit {
        "H" => Duration::from_secs(value.saturating_mul(60 * 60)),
        "M" => Duration::from_secs(value.saturating_mul(60)),
        "S" => Duration::from_secs(value),
        "m" => Duration::from_millis(value),
        "u" => Duration::from_micros(value),
        "n" => Duration::from_nanos(value),
        _ => return Err(invalid_request()),
    };
    Ok(Some(duration))
}

#[tonic::async_trait]
impl ContractService for GrpcApplication {
    async fn validate_contract(
        &self,
        request: Request<v1::ValidateContractRequest>,
    ) -> Result<Response<v1::ValidateContractResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::ValidateContract,
            &metadata,
        )?;
        let (request_id, request) = validate_contract_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.validate_contract(context, request).await)?;
        Ok(Response::new(contract_validation_result_to_proto(&result)?))
    }

    async fn explain_command(
        &self,
        request: Request<v1::ExplainCommandRequest>,
    ) -> Result<Response<v1::ExplainCommandResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::ExplainCommand,
            &metadata,
        )?;
        let (request_id, request) = explain_command_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.explain_command(context, request).await)?;
        Ok(Response::new(explain_command_result_to_proto(&result)?))
    }

    async fn deploy_contract(
        &self,
        request: Request<v1::DeployContractRequest>,
    ) -> Result<Response<v1::DeployContractResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let (database_alias, lifecycle) = self.select_database(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::DeployContract,
            &metadata,
        )?;
        let (request_id, request) = deploy_contract_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let lifecycle_guard = DeploymentLifecycleGuard::new(lifecycle.as_ref());
        let result = service.deploy_contract(context, request).await;
        let completion = classify_grpc_deployment_completion(&result);
        lifecycle_guard.complete(completion);
        let result = map_service(result)?;
        let response = deploy_contract_result_to_proto(&result)?;
        log_contract_deployment_rejection_response(database_alias.as_str(), &request_id, &response);
        Ok(Response::new(response))
    }

    async fn get_active_contract(
        &self,
        request: Request<v1::GetActiveContractRequest>,
    ) -> Result<Response<v1::GetActiveContractResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let (database_alias, lifecycle) = self.select_database(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::GetActiveContract,
            &metadata,
        )?;
        let (request_id, request) = get_active_contract_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.get_active_contract(context, request).await)?;
        let mut response = get_active_contract_result_to_proto(&result);
        response.database_alias = database_alias.to_string();
        Ok(Response::new(response))
    }

    async fn get_contract_version(
        &self,
        request: Request<v1::GetContractVersionRequest>,
    ) -> Result<Response<v1::GetContractVersionResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::GetContractVersion,
            &metadata,
        )?;
        let (request_id, request) = get_contract_version_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.get_contract_version(context, request).await)?;
        Ok(Response::new(get_contract_version_result_to_proto(&result)))
    }

    async fn discover_command_tools(
        &self,
        request: Request<v1::DiscoverCommandToolsRequest>,
    ) -> Result<Response<v1::DiscoverCommandToolsResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let generation = lifecycle
            .server_generation()
            .ok_or_else(service_not_ready)?;
        let history_incarnation = lifecycle
            .history_incarnation()
            .ok_or_else(service_not_ready)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::DiscoverCommandTools,
            &metadata,
        )?;
        let (request_id, request) = discover_command_tools_request_from_proto(message, generation)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.discover_command_tools(context, request).await)?;
        Ok(Response::new(discover_command_tools_result_to_proto(
            &result,
            generation,
            history_incarnation,
        )?))
    }

    async fn discover_resources(
        &self,
        request: Request<v1::DiscoverResourcesRequest>,
    ) -> Result<Response<v1::DiscoverResourcesResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let generation = lifecycle
            .server_generation()
            .ok_or_else(service_not_ready)?;
        let history_incarnation = lifecycle
            .history_incarnation()
            .ok_or_else(service_not_ready)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::DiscoverResources,
            &metadata,
        )?;
        let (request_id, request) = discover_resources_request_from_proto(message, generation)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.discover_resources(context, request).await)?;
        Ok(Response::new(discover_resources_result_to_proto(
            &result,
            generation,
            history_incarnation,
        )?))
    }

    async fn get_reactive_wakeup(
        &self,
        request: Request<v1::GetReactiveWakeupRequest>,
    ) -> Result<Response<v1::GetReactiveWakeupResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::GetReactiveWakeup,
            &metadata,
        )?;
        let request_id = get_reactive_wakeup_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.get_reactive_wakeup(context).await)?;
        Ok(Response::new(get_reactive_wakeup_result_to_proto(result)))
    }
}

#[tonic::async_trait]
impl ApplicationSessionService for GrpcApplication {
    type OpenStream = ApplicationSessionOutputStream;

    async fn open(
        &self,
        request: Request<tonic::Streaming<v1::ApplicationSessionRequest>>,
    ) -> Result<Response<Self::OpenStream>, Status> {
        let (metadata, _peer, mut inbound) = split_request(request);
        if !has_pre_admitted_invocation(ServiceOperationV1::DescribeContract) {
            let boundary = ApplicationErrorContextBuilder::without_trace(
                ApplicationOperation::DescribeContract,
            );
            let lifecycle = self
                .select_lifecycle(&metadata)
                .map_err(|status| status_from_application_boundary(status, &boundary))?;
            let (service, security) = self
                .normal_admission(
                    lifecycle.as_ref(),
                    &metadata,
                    ServiceOperationV1::DescribeContract,
                )
                .map_err(|status| status_from_application_boundary(status, &boundary))?;
            let authn_started = Instant::now();
            let principal = authenticate_normal_request(
                &metadata,
                security.authenticator.as_ref(),
                &security.authentication,
            )
            .map_err(|status| status_from_application_boundary(status, &boundary))?;
            let _ = (service, principal, authn_started);
        }
        // ADR-0391 decision 4: `grpc-timeout` is parsed only after authentication.
        let deadline = self.limits.deadline(&metadata)?;
        let first =
            tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), inbound.message())
                .await
                .map_err(|_| Status::deadline_exceeded(EMERGENCY_INTERNAL_MESSAGE))??
                .ok_or_else(structural_validation_status)?;
        let Some(v1::application_session_request::Request::Open(open)) = first.request else {
            return Err(structural_validation_status());
        };
        if open.protocol_version != APPLICATION_SESSION_PROTOCOL_V1
            || open.requested_max_in_flight == 0
            || open.requested_max_in_flight as usize > MAX_APPLICATION_SESSION_IN_FLIGHT
        {
            return Err(structural_validation_status());
        }
        let contract = open
            .contract
            .clone()
            .ok_or_else(structural_validation_status)?;

        // Establishment proves the exact contract and every selected query
        // module under the same authenticated, authorized catalog boundary
        // used by unary clients. This grants no reusable allow decision: every
        // operation below re-enters its ordinary handler and authenticates
        // again.
        let mut catalog = Request::new(app_v1::GetApplicationCatalogRequest {
            contract: Some(contract.clone()),
            limit: 1,
            cursor: None,
            request_id: open.request_id.clone(),
        });
        *catalog.metadata_mut() = metadata.clone();
        let described = ApplicationQueryService::get_application_catalog(self, catalog)
            .await?
            .into_inner();
        if described.contract_lineage != contract.lineage
            || described.contract_version != contract.version
            || described.contract_bundle_hash != contract.bundle_hash
        {
            return Err(status_from_application_error(&ApplicationError::new(
                ApplicationErrorCode::ContractMismatch,
                ApplicationOperation::DescribeContract,
                ApplicationErrorContext::empty(),
                None,
            )));
        }
        if open.query_module_hashes.iter().any(|selected| {
            !described
                .query_module_hashes
                .iter()
                .any(|active| active == selected)
        }) {
            return Err(status_from_application_error(&ApplicationError::new(
                ApplicationErrorCode::ModuleUnavailable,
                ApplicationOperation::DescribeContract,
                ApplicationErrorContext::empty(),
                None,
            )));
        }

        let maximum_in_flight = open.requested_max_in_flight as usize;
        let (output, receiver) = tokio::sync::mpsc::channel(maximum_in_flight + 1);
        output
            .send(Ok(v1::ApplicationSessionResponse {
                correlation_id: first.correlation_id,
                response: Some(v1::application_session_response::Response::Opened(
                    v1::ApplicationSessionOpened {
                        protocol_version: APPLICATION_SESSION_PROTOCOL_V1,
                        contract: Some(contract.clone()),
                        query_module_hashes: open.query_module_hashes.clone(),
                        application_lock_hash: open.application_lock_hash,
                        maximum_in_flight: open.requested_max_in_flight,
                    },
                )),
            }))
            .await
            .map_err(|_| Status::unavailable(EMERGENCY_INTERNAL_MESSAGE))?;

        tokio::spawn(run_application_session(
            self.clone(),
            ApplicationSessionMetadata(metadata),
            inbound,
            output,
            ApplicationSessionScope {
                contract,
                query_module_hashes: open.query_module_hashes,
                maximum_in_flight,
                opening_correlation_id: first.correlation_id,
            },
        ));
        let stream = futures_util::stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|item| (item, receiver))
        });
        Ok(Response::new(Box::pin(stream)))
    }
}

#[tonic::async_trait]
impl CommandService for GrpcApplication {
    async fn execute(
        &self,
        request: Request<v1::ExecuteCommandRequest>,
    ) -> Result<Response<v1::ExecuteCommandResponse>, Status> {
        let transport_started = peek_pre_admitted_started_at().unwrap_or_else(Instant::now);
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let history_incarnation = lifecycle
            .history_incarnation()
            .ok_or_else(service_not_ready)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::ExecuteCommand,
            &metadata,
        )?;
        let (request_id, request) = execute_command_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let telemetry = lifecycle.read_stage_telemetry();
        if let Some(telemetry) = &telemetry {
            telemetry.record(ServiceTelemetryEvent::WriteServiceStageCompleted {
                stage: WriteServiceStage::TransportAdapt,
                elapsed: transport_started.elapsed(),
            });
        }
        let result = map_service(service.execute_command(context, request).await)?;
        let encode_started = Instant::now();
        let response = execute_command_result_to_proto(&result, history_incarnation)?;
        if let Some(telemetry) = &telemetry {
            telemetry.record(ServiceTelemetryEvent::WriteServiceStageCompleted {
                stage: WriteServiceStage::EncodeConvert,
                elapsed: encode_started.elapsed(),
            });
        }
        Ok(Response::new(response))
    }

    async fn execute_batch(
        &self,
        request: Request<v1::ExecuteCommandBatchRequest>,
    ) -> Result<Response<v1::ExecuteCommandBatchResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let history_incarnation = lifecycle
            .history_incarnation()
            .ok_or_else(service_not_ready)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::ExecuteCommand,
            &metadata,
        )?;
        // StrictProstCodec has already bounded the complete batch. Decode every
        // item before semantic work so malformed carriage cannot leave a
        // detached sibling invocation running.
        let mut decoded = Vec::with_capacity(message.commands.len());
        for command in message.commands {
            let (request_id, request) = execute_command_request_from_proto(command)?;
            decoded.push((request_id, request));
        }
        let mut invocations = Vec::with_capacity(decoded.len());
        for (request_id, request) in decoded {
            let (control, cancellation) = RequestControl::new(deadline);
            let context = RequestContext::from_authenticated_grpc(
                request_id,
                principal.clone(),
                control,
                None,
            );
            let service = Arc::clone(&service);
            // Per-item carriage names the batch operation (ADR-0084).
            let item_error_context =
                ApplicationErrorContextBuilder::new(ApplicationOperation::BatchCommand, request_id);
            invocations.push(retain_batch_item_cancellation(
                CancellationGuard(cancellation),
                async move {
                    batch_item_from_service_result(
                        service.execute_command(context, request).await,
                        &item_error_context,
                        history_incarnation,
                    )
                },
            ));
        }
        // Await every independently admitted command even when a sibling
        // fails, so the transport never cancels an already-started item merely
        // to provide fail-fast batch behavior.
        let results = join_all(invocations).await;
        let mut items = Vec::with_capacity(results.len());
        for result in results {
            items.push(result?);
        }
        Ok(Response::new(assemble_execute_batch_response(items)?))
    }

    async fn get_outcome(
        &self,
        request: Request<v1::GetOutcomeRequest>,
    ) -> Result<Response<v1::GetOutcomeResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let history_incarnation = lifecycle
            .history_incarnation()
            .ok_or_else(service_not_ready)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::ResolveCommandOutcome,
            &metadata,
        )?;
        let (request_id, request) = resolve_outcome_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.resolve_command_outcome(context, request).await)?;
        Ok(Response::new(resolve_outcome_result_to_proto(
            &result,
            history_incarnation,
        )?))
    }

    async fn recover_outcome(
        &self,
        request: Request<v1::ExecuteCommandRequest>,
    ) -> Result<Response<v1::GetOutcomeResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let history_incarnation = lifecycle
            .history_incarnation()
            .ok_or_else(service_not_ready)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::RecoverCommandOutcome,
            &metadata,
        )?;
        // The submission is decoded by the execution conversion, so recovery
        // compares exactly the request execution would have admitted.
        let (request_id, request) = execute_command_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.recover_command_outcome(context, request).await)?;
        Ok(Response::new(resolve_outcome_result_to_proto(
            &result,
            history_incarnation,
        )?))
    }
}

#[tonic::async_trait]
impl QueryService for GrpcApplication {
    type WatchNamedQueryStream = LiveQueryUpdateStream;

    async fn get_entity(
        &self,
        request: Request<v1::GetEntityRequest>,
    ) -> Result<Response<v1::GetEntityResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::GetEntity,
            &metadata,
        )?;
        let (request_id, request) = get_entity_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.get_entity(context, request).await)?;
        Ok(Response::new(get_entity_result_to_proto(&result)?))
    }

    async fn scan_index(
        &self,
        request: Request<v1::ScanIndexRequest>,
    ) -> Result<Response<v1::ScanIndexResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::ScanIndex,
            &metadata,
        )?;
        let (request_id, request) = scan_index_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.scan_index(context, request).await)?;
        Ok(Response::new(scan_index_result_to_proto(&result)?))
    }

    async fn query_projection(
        &self,
        request: Request<v1::QueryProjectionRequest>,
    ) -> Result<Response<v1::QueryProjectionResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::QueryProjection,
            &metadata,
        )?;
        let (request_id, request) = query_projection_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.query_projection(context, request).await)?;
        Ok(Response::new(query_projection_result_to_proto(&result)?))
    }

    async fn get_projection_status(
        &self,
        request: Request<v1::GetProjectionStatusRequest>,
    ) -> Result<Response<v1::GetProjectionStatusResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::GetProjectionStatus,
            &metadata,
        )?;
        let (request_id, request) = get_projection_status_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.get_projection_status(context, request).await)?;
        Ok(Response::new(get_projection_status_result_to_proto(
            &result,
        )))
    }

    async fn watch_named_query(
        &self,
        request: Request<v1::WatchNamedQueryRequest>,
    ) -> Result<Response<Self::WatchNamedQueryStream>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, _unary_deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::WatchNamedQuery,
            &metadata,
        )?;
        // F-104: Live-query watches are long-lived streams bounded by
        // `MAX_LIVE_QUERY_LIFETIME` (15 minutes) rather than the 30 s unary
        // request ceiling, while still honoring any shorter caller `grpc-timeout`.
        let requested = grpc_timeout(&metadata)?.unwrap_or(riffdb_service::MAX_LIVE_QUERY_LIFETIME);
        let stream_duration = requested.min(riffdb_service::MAX_LIVE_QUERY_LIFETIME);
        let deadline = Instant::now()
            .checked_add(stream_duration)
            .ok_or_else(|| Status::internal(crate::EMERGENCY_INTERNAL_MESSAGE))?;
        let (request_id, request) = watch_named_query_request_from_proto(message)?;
        let (context, cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.watch_live_named_query(context, request).await)?;
        Ok(Response::new(LiveQueryUpdateStream::new(
            result.into_subscription(),
            cancellation,
        )))
    }
}

/// Transport stream for bounded `StreamQuery` responses (`ADR-0436`).
pub type QueryResponseStream =
    Pin<Box<dyn Stream<Item = Result<app_v1::ExecuteQueryResponse, Status>> + Send + 'static>>;

#[tonic::async_trait]
impl ApplicationQueryService for GrpcApplication {
    type StreamQueryStream = QueryResponseStream;

    async fn describe_contract(
        &self,
        request: Request<app_v1::DescribeContractRequest>,
    ) -> Result<Response<app_v1::DescribeContractResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let boundary =
            ApplicationErrorContextBuilder::without_trace(ApplicationOperation::DescribeContract);
        let original = message.clone();
        let (request_id, selector) = describe_symbolic_contract_request_from_proto(message)
            .map_err(|status| status_from_application_boundary(status, &boundary))?;
        let application = application_context(
            ApplicationOperation::DescribeContract,
            request_id,
            original.contract.as_ref(),
            None,
        );
        let (service, context, _cancellation) = self
            .normal_invocation(ServiceOperationV1::DescribeContract, &metadata, request_id)
            .map_err(|status| status_from_application_boundary(status, &application))?;
        let result = map_application_service(
            service.describe_symbolic_contract(context, selector).await,
            &application,
        )?;
        Ok(Response::new(describe_symbolic_contract_result_to_proto(
            &result,
        )))
    }

    async fn get_application_catalog(
        &self,
        request: Request<app_v1::GetApplicationCatalogRequest>,
    ) -> Result<Response<app_v1::GetApplicationCatalogResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let boundary =
            ApplicationErrorContextBuilder::without_trace(ApplicationOperation::DescribeContract);
        let original = message.clone();
        let (request_id, request) = application_catalog_request_from_proto(message)
            .map_err(|status| status_from_application_boundary(status, &boundary))?;
        let application = application_context(
            ApplicationOperation::DescribeContract,
            request_id,
            original.contract.as_ref(),
            None,
        );
        let (service, context, _cancellation) = self
            .normal_invocation(ServiceOperationV1::DescribeContract, &metadata, request_id)
            .map_err(|status| status_from_application_boundary(status, &application))?;
        let result = map_application_service(
            service.get_application_catalog(context, request).await,
            &application,
        )?;
        Ok(Response::new(application_catalog_result_to_proto(&result)))
    }

    async fn check_query(
        &self,
        request: Request<app_v1::CheckQueryRequest>,
    ) -> Result<Response<app_v1::CheckQueryResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let boundary =
            ApplicationErrorContextBuilder::without_trace(ApplicationOperation::CheckQuery);
        let original = message.clone();
        let (request_id, request) = check_symbolic_query_request_from_proto(message)
            .map_err(|status| status_from_application_boundary(status, &boundary))?;
        let application = application_context(
            ApplicationOperation::CheckQuery,
            request_id,
            original.contract.as_ref(),
            None,
        );
        let (service, context, _cancellation) = self
            .normal_invocation(ServiceOperationV1::CheckQuery, &metadata, request_id)
            .map_err(|status| status_from_application_boundary(status, &application))?;
        let result = map_application_service(
            service.check_symbolic_query(context, request).await,
            &application,
        )?;
        Ok(Response::new(check_symbolic_query_result_to_proto(
            &result,
        )?))
    }

    async fn explain_query(
        &self,
        request: Request<app_v1::ExplainQueryRequest>,
    ) -> Result<Response<app_v1::ExplainQueryResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let boundary =
            ApplicationErrorContextBuilder::without_trace(ApplicationOperation::ExplainQuery);
        let original = message.clone();
        let operation_symbol = match original.query.as_ref() {
            Some(app_v1::explain_query_request::Query::QueryName(name)) => Some(name.as_str()),
            Some(app_v1::explain_query_request::Query::Source(_)) | None => None,
        };
        let (request_id, request) = explain_symbolic_query_request_from_proto(message)
            .map_err(|status| status_from_application_boundary(status, &boundary))?;
        let application = application_context(
            ApplicationOperation::ExplainQuery,
            request_id,
            original.contract.as_ref(),
            operation_symbol,
        );
        let (service, context, _cancellation) = self
            .normal_invocation(ServiceOperationV1::ExplainQuery, &metadata, request_id)
            .map_err(|status| status_from_application_boundary(status, &application))?;
        let result = match request {
            ExplainSymbolicQueryInvocation::AdHoc(request) => map_application_service(
                service.explain_symbolic_query(context, request).await,
                &application,
            )?,
            ExplainSymbolicQueryInvocation::Named(request) => map_application_service(
                service.explain_named_symbolic_query(context, request).await,
                &application,
            )?,
        };
        Ok(Response::new(explain_symbolic_query_result_to_proto(
            &result,
        )?))
    }

    async fn execute_query(
        &self,
        request: Request<app_v1::ExecuteQueryRequest>,
    ) -> Result<Response<app_v1::ExecuteQueryResponse>, Status> {
        let transport_started = peek_pre_admitted_started_at().unwrap_or_else(Instant::now);
        let allow_wire_shortcut = request
            .extensions()
            .get::<DisableWireFrameShortcut>()
            .is_none();
        let (metadata, _peer, message) = split_request(request);
        let boundary =
            ApplicationErrorContextBuilder::without_trace(ApplicationOperation::ExecuteQuery);
        let contract_meta = message
            .contract
            .as_ref()
            .map(|c| (c.lineage.clone(), c.version));
        let operation_symbol = match message.query.as_ref() {
            Some(app_v1::execute_query_request::Query::QueryName(name)) => Some(name.clone()),
            Some(app_v1::execute_query_request::Query::Source(_)) | None => None,
        };
        let (request_id, request) = execute_symbolic_query_request_from_proto(message)
            .map_err(|status| status_from_application_boundary(status, &boundary))?;
        let make_application_context = || {
            let mut ctx =
                ApplicationErrorContextBuilder::new(ApplicationOperation::ExecuteQuery, request_id);
            if let Some((lineage, version)) = contract_meta.as_ref()
                && let (Ok(lineage), Some(version)) = (
                    ContractLineage::new(lineage.clone()),
                    ContractVersion::new(*version),
                )
            {
                ctx = ctx.with_contract(lineage, version);
            }
            if let Some(symbol) = operation_symbol.as_deref() {
                ctx = ctx.with_operation_symbol(symbol.to_owned());
            }
            ctx
        };
        // TransportAdapt ends once the domain request is ready; residual stages
        // after this are admission/authn/spawn/service/encode.
        let lifecycle = self.select_lifecycle(&metadata).map_err(|status| {
            status_from_application_boundary(status, &make_application_context())
        })?;
        // Resolved once. The stage sink is an `Arc` clone per call, so taking it
        // three times charged the read path two avoidable atomic pairs.
        let telemetry = lifecycle.read_stage_telemetry();
        if let Some(telemetry) = telemetry.as_ref() {
            telemetry.record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
                stage: ReadPipelineStage::TransportAdapt,
                elapsed: transport_started.elapsed(),
            });
        }
        let (service, context, _cancellation) = self
            .normal_invocation_with(
                lifecycle.as_ref(),
                ServiceOperationV1::ExecuteQuery,
                &metadata,
                request_id,
            )
            .map_err(|status| {
                status_from_application_boundary(status, &make_application_context())
            })?;
        // ServiceAwait is an envelope over SpawnDispatch..AuditFinish. Its excess
        // over those members is spawn queueing plus the completion handoff, which
        // no partition stage can observe from inside the spawned job.
        let service_await_started = telemetry.as_ref().map(|_| Instant::now());
        let result = match request {
            ExecuteSymbolicQueryInvocation::AdHoc(request) => service
                .execute_symbolic_query(context, request)
                .await
                .map_err(|failure| {
                    status_from_application_failure(&failure, &make_application_context())
                })?,
            ExecuteSymbolicQueryInvocation::Named(request) => service
                .execute_named_symbolic_query(context, request)
                .await
                .map_err(|failure| {
                    status_from_application_failure(&failure, &make_application_context())
                })?,
        };
        let encode_started = telemetry.as_ref().map(|_| Instant::now());
        let response = execute_symbolic_query_result_to_proto_cached(result, allow_wire_shortcut)?;
        if let (Some(telemetry), Some(service_await_started), Some(encode_started)) =
            (telemetry.as_ref(), service_await_started, encode_started)
        {
            let encode_elapsed = encode_started.elapsed();
            telemetry.record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
                stage: ReadPipelineStage::ServiceAwait,
                elapsed: encode_started.saturating_duration_since(service_await_started),
            });
            telemetry.record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
                stage: ReadPipelineStage::EncodeConvert,
                elapsed: encode_elapsed,
            });
            // ServerHandler closes last so it contains every stage above it.
            telemetry.record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
                stage: ReadPipelineStage::ServerHandler,
                elapsed: transport_started.elapsed(),
            });
        }
        Ok(Response::new(response))
    }

    async fn stream_query(
        &self,
        request: Request<app_v1::StreamQueryRequest>,
    ) -> Result<Response<Self::StreamQueryStream>, Status> {
        let allow_wire_shortcut = request
            .extensions()
            .get::<DisableWireFrameShortcut>()
            .is_none();
        let (metadata, _peer, message) = split_request(request);
        let boundary =
            ApplicationErrorContextBuilder::without_trace(ApplicationOperation::ExecuteQuery);
        if message.max_pages == 0 || message.max_pages > riffdb_service::MAX_STREAMED_QUERY_PAGES {
            return Err(status_from_application_boundary(
                Status::invalid_argument("invalid request"),
                &boundary,
            ));
        }
        let max_pages = message.max_pages;
        let query_message = message.query.ok_or_else(|| {
            status_from_application_boundary(Status::invalid_argument("invalid request"), &boundary)
        })?;
        let contract_meta = query_message
            .contract
            .as_ref()
            .map(|c| (c.lineage.clone(), c.version));
        let operation_symbol = match query_message.query.as_ref() {
            Some(app_v1::execute_query_request::Query::QueryName(name)) => Some(name.clone()),
            Some(app_v1::execute_query_request::Query::Source(_)) | None => None,
        };
        let (request_id, invocation) = execute_symbolic_query_request_from_proto(query_message)
            .map_err(|status| status_from_application_boundary(status, &boundary))?;
        let mut application_ctx =
            ApplicationErrorContextBuilder::new(ApplicationOperation::ExecuteQuery, request_id);
        if let Some((lineage, version)) = contract_meta.as_ref()
            && let (Ok(lineage), Some(version)) = (
                ContractLineage::new(lineage.clone()),
                ContractVersion::new(*version),
            )
        {
            application_ctx = application_ctx.with_contract(lineage, version);
        }
        if let Some(symbol) = operation_symbol.as_deref() {
            application_ctx = application_ctx.with_operation_symbol(symbol.to_owned());
        }
        let lifecycle = self
            .select_lifecycle(&metadata)
            .map_err(|status| status_from_application_boundary(status, &application_ctx))?;
        let (service, context, cancellation) = self
            .normal_invocation_with(
                lifecycle.as_ref(),
                ServiceOperationV1::ExecuteQuery,
                &metadata,
                request_id,
            )
            .map_err(|status| status_from_application_boundary(status, &application_ctx))?;
        let page_stream = match invocation {
            ExecuteSymbolicQueryInvocation::AdHoc(request) => service
                .stream_symbolic_query(context, request, max_pages)
                .await
                .map_err(|failure| status_from_application_failure(&failure, &application_ctx))?,
            ExecuteSymbolicQueryInvocation::Named(request) => service
                .stream_named_symbolic_query(context, request, max_pages)
                .await
                .map_err(|failure| status_from_application_failure(&failure, &application_ctx))?,
        };
        let stream = futures_util::stream::unfold(
            (page_stream, cancellation, application_ctx, false),
            move |(mut page_stream, cancellation, application_ctx, stopped)| async move {
                if stopped {
                    return None;
                }
                match page_stream.next_page().await {
                    Some(Ok(result)) => {
                        let item = execute_symbolic_query_result_to_proto_cached(
                            result,
                            allow_wire_shortcut,
                        );
                        let stop = item.is_err();
                        Some((item, (page_stream, cancellation, application_ctx, stop)))
                    }
                    Some(Err(failure)) => {
                        let status = status_from_application_failure(&failure, &application_ctx);
                        Some((
                            Err(status),
                            (page_stream, cancellation, application_ctx, true),
                        ))
                    }
                    None => None,
                }
            },
        );
        Ok(Response::new(Box::pin(stream)))
    }

    async fn deploy_query_module(
        &self,
        request: Request<app_v1::DeployQueryModuleRequest>,
    ) -> Result<Response<app_v1::DeployQueryModuleResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let boundary =
            ApplicationErrorContextBuilder::without_trace(ApplicationOperation::DeployQueryModule);
        let original = message.clone();
        let (request_id, request) = deploy_query_module_request_from_proto(message)
            .map_err(|status| status_from_application_boundary(status, &boundary))?;
        let application = application_context(
            ApplicationOperation::DeployQueryModule,
            request_id,
            original.contract.as_ref(),
            Some(original.module_name.as_str()),
        );
        let (service, context, _cancellation) = self
            .normal_invocation(ServiceOperationV1::DeployQueryModule, &metadata, request_id)
            .map_err(|status| status_from_application_boundary(status, &application))?;
        let result = map_application_service(
            service.deploy_query_module(context, request).await,
            &application,
        )?;
        Ok(Response::new(deploy_query_module_result_to_proto(&result)))
    }

    async fn deploy_reactive_module(
        &self,
        request: Request<app_v1::DeployReactiveModuleRequest>,
    ) -> Result<Response<app_v1::DeployReactiveModuleResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let boundary = ApplicationErrorContextBuilder::without_trace(
            ApplicationOperation::DeployReactiveModule,
        );
        let original = message.clone();
        let (request_id, request) = deploy_reactive_module_request_from_proto(message)
            .map_err(|status| status_from_application_boundary(status, &boundary))?;
        let application = application_context(
            ApplicationOperation::DeployReactiveModule,
            request_id,
            original.contract.as_ref(),
            None,
        );
        let (service, context, _cancellation) = self
            .normal_invocation(
                ServiceOperationV1::DeployReactiveModule,
                &metadata,
                request_id,
            )
            .map_err(|status| status_from_application_boundary(status, &application))?;
        let result = map_application_service(
            service.deploy_reactive_module(context, request).await,
            &application,
        )?;
        Ok(Response::new(deploy_reactive_module_result_to_proto(
            &result,
        )))
    }

    async fn get_query_module(
        &self,
        request: Request<app_v1::GetQueryModuleRequest>,
    ) -> Result<Response<app_v1::GetQueryModuleResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let boundary =
            ApplicationErrorContextBuilder::without_trace(ApplicationOperation::GetQueryModule);
        let original = message.clone();
        let (request_id, request) = get_query_module_request_from_proto(message)
            .map_err(|status| status_from_application_boundary(status, &boundary))?;
        let application = application_context(
            ApplicationOperation::GetQueryModule,
            request_id,
            original.contract.as_ref(),
            None,
        );
        let (service, context, _cancellation) = self
            .normal_invocation(ServiceOperationV1::ExplainQuery, &metadata, request_id)
            .map_err(|status| status_from_application_boundary(status, &application))?;
        let result = map_application_service(
            service.get_query_module(context, request).await,
            &application,
        )?;
        Ok(Response::new(get_query_module_result_to_proto(
            result.as_ref(),
        )))
    }

    async fn execute_projected_query(
        &self,
        request: Request<app_v1::ExecuteProjectedQueryRequest>,
    ) -> Result<Response<app_v1::ExecuteProjectedQueryResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let boundary = ApplicationErrorContextBuilder::without_trace(
            ApplicationOperation::ExecuteProjectedQuery,
        );
        let original = message.clone();
        let (request_id, request) = execute_projected_query_request_from_proto(message)
            .map_err(|status| status_from_application_boundary(status, &boundary))?;
        let application = application_context(
            ApplicationOperation::ExecuteProjectedQuery,
            request_id,
            original.contract.as_ref(),
            Some(original.projection_name.as_str()),
        );
        let (service, context, _cancellation) = self
            .normal_invocation(
                ServiceOperationV1::ExecuteProjectedQuery,
                &metadata,
                request_id,
            )
            .map_err(|status| status_from_application_boundary(status, &application))?;
        let result = map_application_service(
            service.execute_projected_query(context, request).await,
            &application,
        )?;
        // Encoding selection is adapter-only (D3): PACKED → ready_packed for Ready;
        // ROW/absent → ready; non-Ready arms identical either way (D4).
        let response = execute_projected_query_result_to_proto_for_request(result, &original)
            .map_err(|status| status_from_application_boundary(status, &application))?;
        Ok(Response::new(response))
    }

    async fn inspect_vector_state(
        &self,
        request: Request<app_v1::InspectVectorStateRequest>,
    ) -> Result<Response<app_v1::InspectVectorStateResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let boundary =
            ApplicationErrorContextBuilder::without_trace(ApplicationOperation::InspectVectorState);
        let original = message.clone();
        let (request_id, request) = inspect_vector_state_request_from_proto(message)
            .map_err(|status| status_from_application_boundary(status, &boundary))?;
        let application = application_context(
            ApplicationOperation::InspectVectorState,
            request_id,
            original.contract.as_ref(),
            Some(original.field.as_str()),
        );
        let (service, context, _cancellation) = self
            .normal_invocation(
                ServiceOperationV1::InspectVectorState,
                &metadata,
                request_id,
            )
            .map_err(|status| status_from_application_boundary(status, &application))?;
        let result = map_application_service(
            service.inspect_vector_state(context, request).await,
            &application,
        )?;
        Ok(Response::new(inspect_vector_state_result_to_proto(result)))
    }
}

#[tonic::async_trait]
impl CommitService for GrpcApplication {
    type SubscribeCommitsStream = CommitNotificationStream;

    async fn get_commit(
        &self,
        request: Request<v1::GetCommitRequest>,
    ) -> Result<Response<v1::GetCommitResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let history_incarnation = lifecycle
            .history_incarnation()
            .ok_or_else(service_not_ready)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::GetCommit,
            &metadata,
        )?;
        let (request_id, request) = get_commit_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.get_commit(context, request).await)?;
        Ok(Response::new(get_commit_result_to_proto(
            &result,
            history_incarnation,
        )?))
    }

    async fn scan_commits(
        &self,
        request: Request<v1::ScanCommitsRequest>,
    ) -> Result<Response<v1::ScanCommitsResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let history_incarnation = lifecycle
            .history_incarnation()
            .ok_or_else(service_not_ready)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::ScanCommits,
            &metadata,
        )?;
        let (request_id, request) = scan_commits_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.scan_commits(context, request).await)?;
        Ok(Response::new(scan_commits_result_to_proto(
            &result,
            history_incarnation,
        )?))
    }

    async fn subscribe_commits(
        &self,
        request: Request<v1::SubscribeCommitsRequest>,
    ) -> Result<Response<Self::SubscribeCommitsStream>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let history_incarnation = lifecycle
            .history_incarnation()
            .ok_or_else(service_not_ready)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::SubscribeToCommits,
            &metadata,
        )?;
        let (request_id, request) = subscribe_commits_request_from_proto(message)?;
        let (context, cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.subscribe_to_commits(context, request).await)?;
        Ok(Response::new(CommitNotificationStream::new(
            result.into_subscription(),
            cancellation,
            history_incarnation,
        )))
    }

    async fn trace_provenance(
        &self,
        request: Request<v1::TraceProvenanceRequest>,
    ) -> Result<Response<v1::TraceProvenanceResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::TraceProvenance,
            &metadata,
        )?;
        let (request_id, request) = trace_provenance_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.trace_provenance(context, request).await)?;
        Ok(Response::new(trace_provenance_result_to_proto(&result)?))
    }
}

#[tonic::async_trait]
impl EventService for GrpcApplication {
    type StreamEventConsumerStream = EventConsumerResponseStream;

    async fn describe_event(
        &self,
        request: Request<v1::DescribeEventRequest>,
    ) -> Result<Response<v1::DescribeEventResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::DescribeEvent,
            &metadata,
        )?;
        let (request_id, request) = describe_event_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.describe_event(context, request).await)?;
        Ok(Response::new(describe_event_result_to_proto(&result)))
    }

    async fn replay_events(
        &self,
        request: Request<v1::ReplayEventsRequest>,
    ) -> Result<Response<v1::ReplayEventsResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::ReplayEvents,
            &metadata,
        )?;
        let (request_id, request) = replay_events_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.replay_events(context, request).await)?;
        Ok(Response::new(replay_events_result_to_proto(&result)?))
    }

    async fn tail_events(
        &self,
        request: Request<v1::TailEventsRequest>,
    ) -> Result<Response<v1::TailEventsResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::TailEvents,
            &metadata,
        )?;
        let (request_id, request) = tail_events_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.tail_events(context, request).await)?;
        Ok(Response::new(tail_events_result_to_proto(&result)?))
    }

    async fn consume_event_stream(
        &self,
        request: Request<v1::ConsumeEventStreamRequest>,
    ) -> Result<Response<v1::ConsumeEventStreamResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::ConsumeEventStream,
            &metadata,
        )?;
        let (request_id, request) = consume_event_stream_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.consume_event_stream(context, request).await)?;
        Ok(Response::new(consume_event_stream_result_to_proto(
            &result,
        )?))
    }

    async fn stream_event_consumer(
        &self,
        request: Request<v1::ConsumeEventStreamRequest>,
    ) -> Result<Response<Self::StreamEventConsumerStream>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let (request_id, request) = consume_event_stream_request_from_proto(message)?;
        if request.maximum_wait().is_zero() {
            return Err(invalid_request());
        }
        // The stream's own deadline from its arrival, when the caller set
        // one: a pull parked behind a cutover gate never waits past it, so it
        // ends with the deadline outcome rather than the transport's
        // cancellation (`ADR-0380` Amendment 3 item 3).
        let stream_deadline = requested_stream_lifetime(&metadata)
            .ok()
            .flatten()
            .map(|deadline| {
                deadline
                    .checked_sub(PARKED_CUTOVER_DEADLINE_LEAD)
                    .unwrap_or(deadline)
            });
        let first_auth = if let Some(pre_admitted) =
            take_pre_admitted_invocation(ServiceOperationV1::ConsumeEventStream)
        {
            let lifecycle = self.select_lifecycle(&metadata)?;
            if let Some(telemetry) = Self::read_stage_telemetry_for_operation(
                lifecycle.as_ref(),
                ServiceOperationV1::ConsumeEventStream,
            ) {
                telemetry.record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
                    stage: ReadPipelineStage::Authn,
                    elapsed: pre_admitted.authn_elapsed,
                });
                telemetry.record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
                    stage: ReadPipelineStage::AdmissionContext,
                    elapsed: pre_admitted.admission_elapsed,
                });
            }
            // Discard the pre-admitted service handle so pull #1 captures the active
            // generation only after acquiring pull #1's `CutoverInFlightGuard` (covering
            // any cutover that starts between stream header return and pull #1).
            drop(pre_admitted.service);
            Some((
                pre_admitted.principal,
                pre_admitted.deadline,
                lifecycle.server_generation(),
            ))
        } else {
            let lifecycle = self.select_lifecycle(&metadata)?;
            let arrival = Instant::now();
            let caller_deadline = grpc_timeout(&metadata).ok().flatten().map(|timeout| {
                let lead = timeout.saturating_sub(PARKED_CUTOVER_DEADLINE_LEAD);
                arrival.checked_add(lead).unwrap_or(arrival)
            });
            let request_deadline = self.limits.parked_cutover_deadline(&metadata);
            if lifecycle.awaiting_successor_routes()
                && !lifecycle.wait_for_successor_routes(request_deadline).await
            {
                let now = Instant::now();
                return Err(if caller_deadline.is_some_and(|d| now >= d) {
                    ParkedCutoverEnd::DeadlineExceeded.status(status_from_public_error)
                } else {
                    status_from_public_error(&PublicError::storage_unavailable())
                });
            }
            let early = Self::authenticate_before_admission(lifecycle.as_ref(), &metadata)?;
            let direct_guard = match lifecycle.try_acquire_cutover_permit(
                ServiceOperationV1::ConsumeEventStream.cutover_hold_class(),
            ) {
                None => None,
                Some(CutoverPermitAttempt::Immediate(guard)) => Some(guard),
                Some(CutoverPermitAttempt::Rejected(err)) => {
                    return Err(status_from_public_error(&err));
                }
                Some(CutoverPermitAttempt::Parked(parked_fut)) => Some(
                    park_within_deadline(parked_fut, request_deadline)
                        .await
                        .map_err(|end| end.status(status_from_public_error))?,
                ),
            };
            let _direct_guard = direct_guard;
            let (service, security) = self.normal_admission(
                lifecycle.as_ref(),
                &metadata,
                ServiceOperationV1::ConsumeEventStream,
            )?;
            let (principal, _) = authenticated_after_admission(early, &metadata, &security)?;
            let deadline = self.limits.deadline(&metadata)?;
            drop(service);
            Some((principal, deadline, lifecycle.server_generation()))
        };
        let state = EventConsumerStreamState {
            application: self.clone(),
            metadata,
            request_id,
            pull_ordinal: 0,
            request,
            first_auth,
            stream_deadline,
            stopped: false,
        };
        let stream = futures_util::stream::unfold(state, |mut state| async move {
            const MAX_CUTOVER_REBIND_HOPS: u8 = 8;
            if state.stopped {
                return None;
            }
            let pull_started = Instant::now();
            let mut rebind_hops: u8 = 0;
            let result = loop {
                let Some(pull_request_id) =
                    derive_stream_pull_request_id(state.request_id, state.pull_ordinal)
                else {
                    break Err(Status::internal(EMERGENCY_INTERNAL_MESSAGE));
                };
                let Some(next_ordinal) = state.pull_ordinal.checked_add(1) else {
                    break Err(Status::resource_exhausted(EMERGENCY_INTERNAL_MESSAGE));
                };
                state.pull_ordinal = next_ordinal;
                let lifecycle = match state.application.select_lifecycle(&state.metadata) {
                    Ok(lifecycle) => lifecycle,
                    Err(status) => break Err(status),
                };
                let per_pull = state
                    .application
                    .limits
                    .parked_cutover_deadline(&state.metadata);
                let pull_deadline = state
                    .stream_deadline
                    .map_or(per_pull, |stream| stream.min(per_pull));
                let caller_deadline = grpc_timeout(&state.metadata).ok().flatten().map(|timeout| {
                    let lead = timeout.saturating_sub(PARKED_CUTOVER_DEADLINE_LEAD);
                    pull_started.checked_add(lead).unwrap_or(pull_started)
                });
                let own_deadline = match (caller_deadline, state.stream_deadline) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (Some(a), None) => Some(a),
                    (None, Some(b)) => Some(b),
                    (None, None) => None,
                };
                let first_auth = state.first_auth.take();
                // ADR-0380 Amendment 4 items 1 and 2: wait out a committed
                // swap holding no gate waiter slot and no inbound permit, then
                // authenticate before acquiring permits or parking.
                if lifecycle.awaiting_successor_routes()
                    && !lifecycle.wait_for_successor_routes(pull_deadline).await
                {
                    let now = Instant::now();
                    break Err(if own_deadline.is_some_and(|d| now >= d) {
                        ParkedCutoverEnd::DeadlineExceeded.status(status_from_public_error)
                    } else {
                        status_from_public_error(&PublicError::storage_unavailable())
                    });
                }
                let early = match &first_auth {
                    Some((principal, _, _)) => Some((principal.clone(), Duration::ZERO)),
                    None => match Self::authenticate_before_admission(
                        lifecycle.as_ref(),
                        &state.metadata,
                    ) {
                        Ok(early) => early,
                        Err(status) => break Err(status),
                    },
                };
                let cutover_guard = match lifecycle.try_acquire_cutover_permit(
                    ServiceOperationV1::ConsumeEventStream.cutover_hold_class(),
                ) {
                    None => None,
                    Some(CutoverPermitAttempt::Immediate(guard)) => Some(guard),
                    Some(CutoverPermitAttempt::Rejected(err)) => {
                        break Err(status_from_public_error(&err));
                    }
                    Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                        match park_within_deadline(parked_fut, pull_deadline).await {
                            Ok(guard) => Some(guard),
                            Err(end) => {
                                break Err(end.status(status_from_public_error));
                            }
                        }
                    }
                };
                let _cutover_guard = cutover_guard;
                let invocation = match first_auth {
                    Some((principal, deadline, _)) => state
                        .application
                        .normal_admission(
                            lifecycle.as_ref(),
                            &state.metadata,
                            ServiceOperationV1::ConsumeEventStream,
                        )
                        .map(|(service, _security)| {
                            let (context, cancellation) = Self::finish_normal_invocation(
                                pull_request_id,
                                principal,
                                deadline,
                            );
                            (service, context, cancellation)
                        }),
                    None => (|| -> Result<_, Status> {
                        let telemetry = Self::read_stage_telemetry_for_operation(
                            lifecycle.as_ref(),
                            ServiceOperationV1::ConsumeEventStream,
                        );
                        let admission_started = Instant::now();
                        let (service, security) = state.application.normal_admission(
                            lifecycle.as_ref(),
                            &state.metadata,
                            ServiceOperationV1::ConsumeEventStream,
                        )?;
                        let (principal, authn_elapsed) =
                            authenticated_after_admission(early, &state.metadata, &security)?;
                        let deadline = state.application.limits.deadline(&state.metadata)?;
                        if let Some(telemetry) = telemetry.as_ref() {
                            telemetry.record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
                                stage: ReadPipelineStage::Authn,
                                elapsed: authn_elapsed,
                            });
                            telemetry.record(ServiceTelemetryEvent::ReadPipelineStageCompleted {
                                stage: ReadPipelineStage::AdmissionContext,
                                elapsed: admission_started.elapsed().saturating_sub(authn_elapsed),
                            });
                        }
                        let (context, cancellation) =
                            Self::finish_normal_invocation(pull_request_id, principal, deadline);
                        Ok((service, context, cancellation))
                    })(),
                };
                match invocation {
                    Ok((service, context, cancellation)) => {
                        let _cancellation = cancellation;
                        let effective_request = if rebind_hops > 0 {
                            state.request.clone().with_remaining_maximum_wait(
                                state
                                    .request
                                    .maximum_wait()
                                    .saturating_sub(pull_started.elapsed()),
                            )
                        } else {
                            state.request.clone()
                        };
                        match map_service(
                            service
                                .consume_event_stream(context, effective_request)
                                .await,
                        ) {
                            Ok(svc_result) => {
                                if svc_result.cutover_rebind()
                                    && state.request.progress_cursor().is_none()
                                    && rebind_hops < MAX_CUTOVER_REBIND_HOPS
                                    && pull_started.elapsed() < state.request.maximum_wait()
                                {
                                    rebind_hops = rebind_hops.saturating_add(1);
                                    drop(service);
                                    drop(_cancellation);
                                    drop(_cutover_guard);
                                    continue;
                                }
                                break consume_event_stream_result_to_proto(&svc_result);
                            }
                            Err(status) => break Err(status),
                        }
                    }
                    Err(status) => break Err(status),
                }
            };
            if result.is_err() {
                state.stopped = true;
            }
            Some((result, state))
        });
        Ok(Response::new(Box::pin(stream)))
    }

    async fn acknowledge_event_stream(
        &self,
        request: Request<v1::AcknowledgeEventStreamRequest>,
    ) -> Result<Response<v1::AcknowledgeEventStreamResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::AcknowledgeEventStream,
            &metadata,
        )?;
        let (request_id, request) = acknowledge_event_stream_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.acknowledge_event_stream(context, request).await)?;
        Ok(Response::new(acknowledge_event_stream_result_to_proto(
            &result,
        )))
    }

    async fn negative_acknowledge_event_stream(
        &self,
        request: Request<v1::NegativeAcknowledgeEventStreamRequest>,
    ) -> Result<Response<v1::EventConsumerMutationResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::NegativeAcknowledgeEventStream,
            &metadata,
        )?;
        let (request_id, request) = negative_acknowledge_event_stream_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .negative_acknowledge_event_stream(context, request)
                .await,
        )?;
        Ok(Response::new(event_consumer_mutation_result_to_proto(
            result,
        )))
    }

    async fn seek_event_stream_consumer(
        &self,
        request: Request<v1::SeekEventStreamConsumerRequest>,
    ) -> Result<Response<v1::EventConsumerMutationResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::SeekEventStreamConsumer,
            &metadata,
        )?;
        let (request_id, request) = seek_event_stream_consumer_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.seek_event_stream_consumer(context, request).await)?;
        Ok(Response::new(event_consumer_mutation_result_to_proto(
            result,
        )))
    }

    async fn retire_event_stream_consumer(
        &self,
        request: Request<v1::RetireEventStreamConsumerRequest>,
    ) -> Result<Response<v1::EventConsumerMutationResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::RetireEventStreamConsumer,
            &metadata,
        )?;
        let (request_id, selection) =
            event_consumer_selection_request_from_proto(message.request_id, message.selection)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .retire_event_stream_consumer(context, selection)
                .await,
        )?;
        Ok(Response::new(event_consumer_mutation_result_to_proto(
            result,
        )))
    }

    async fn get_event_stream_consumer_status(
        &self,
        request: Request<v1::GetEventStreamConsumerStatusRequest>,
    ) -> Result<Response<v1::GetEventStreamConsumerStatusResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::GetEventStreamConsumerStatus,
            &metadata,
        )?;
        let (request_id, selection) =
            event_consumer_selection_request_from_proto(message.request_id, message.selection)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .get_event_stream_consumer_status(context, selection)
                .await,
        )?;
        Ok(Response::new(event_consumer_status_result_to_proto(
            result.as_ref(),
        )))
    }

    async fn consume_contextual_subscription(
        &self,
        request: Request<v1::ConsumeContextualSubscriptionRequest>,
    ) -> Result<Response<v1::ConsumeContextualSubscriptionResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::ConsumeContextualSubscription,
            &metadata,
        )?;
        let (request_id, request) = consume_contextual_subscription_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .consume_contextual_subscription(context, request)
                .await,
        )?;
        Ok(Response::new(
            consume_contextual_subscription_result_to_proto(&result)?,
        ))
    }

    async fn acknowledge_contextual_subscription(
        &self,
        request: Request<v1::AcknowledgeContextualSubscriptionRequest>,
    ) -> Result<Response<v1::EventConsumerMutationResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::AcknowledgeContextualSubscription,
            &metadata,
        )?;
        let (request_id, lease) = acknowledge_contextual_subscription_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .acknowledge_contextual_subscription(context, lease)
                .await,
        )?;
        Ok(Response::new(event_consumer_mutation_result_to_proto(
            result,
        )))
    }

    async fn negative_acknowledge_contextual_subscription(
        &self,
        request: Request<v1::NegativeAcknowledgeContextualSubscriptionRequest>,
    ) -> Result<Response<v1::EventConsumerMutationResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::NegativeAcknowledgeContextualSubscription,
            &metadata,
        )?;
        let (request_id, lease, retry_delay) =
            negative_acknowledge_contextual_subscription_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .negative_acknowledge_contextual_subscription(context, lease, retry_delay)
                .await,
        )?;
        Ok(Response::new(event_consumer_mutation_result_to_proto(
            result,
        )))
    }

    async fn get_contextual_subscription_status(
        &self,
        request: Request<v1::GetContextualSubscriptionStatusRequest>,
    ) -> Result<Response<v1::GetEventStreamConsumerStatusResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::GetContextualSubscriptionStatus,
            &metadata,
        )?;
        let (request_id, selection) =
            event_consumer_selection_request_from_proto(message.request_id, message.selection)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .get_contextual_subscription_status(context, selection)
                .await,
        )?;
        Ok(Response::new(event_consumer_status_result_to_proto(
            result.as_ref(),
        )))
    }

    async fn execute_contextual_reaction(
        &self,
        request: Request<v1::ExecuteContextualReactionRequest>,
    ) -> Result<Response<v1::ExecuteCommandResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let history_incarnation = lifecycle
            .history_incarnation()
            .ok_or_else(service_not_ready)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::ExecuteContextualReaction,
            &metadata,
        )?;
        let (request_id, request) = execute_contextual_reaction_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.execute_contextual_reaction(context, request).await)?;
        Ok(Response::new(execute_command_result_to_proto(
            &result,
            history_incarnation,
        )?))
    }
}

/// Transport stream for event-consumer pull responses.
pub type EventConsumerResponseStream =
    Pin<Box<dyn Stream<Item = Result<v1::ConsumeEventStreamResponse, Status>> + Send + 'static>>;

struct EventConsumerStreamState {
    application: GrpcApplication,
    metadata: MetadataMap,
    request_id: RequestId,
    pull_ordinal: u64,
    request: riffdb_service::ConsumeEventStreamRequest,
    first_auth: Option<(AuthenticatedPrincipal, Instant, Option<[u8; 16]>)>,
    /// The stream's own deadline from its arrival, less the park lead.
    stream_deadline: Option<Instant>,
    stopped: bool,
}

fn derive_stream_pull_request_id(base: RequestId, pull_ordinal: u64) -> Option<RequestId> {
    if pull_ordinal == 0 {
        return Some(base);
    }
    const RAND_B_MASK: u64 = (1_u64 << 62) - 1;
    let b = base.as_bytes();
    let unix_ms = u64::from_be_bytes([0, 0, b[0], b[1], b[2], b[3], b[4], b[5]]);
    let rand_b = u64::from_be_bytes([b[8] & 0x3f, b[9], b[10], b[11], b[12], b[13], b[14], b[15]]);
    let next_rand_b = rand_b.wrapping_add(pull_ordinal) & RAND_B_MASK;
    let tb = next_rand_b.to_be_bytes();
    let random = [
        b[6] & 0x0f,
        b[7],
        tb[0],
        tb[1],
        tb[2],
        tb[3],
        tb[4],
        tb[5],
        tb[6],
        tb[7],
    ];
    RequestId::from_unix_milliseconds_and_random(unix_ms, random).ok()
}

#[tonic::async_trait]
impl AdminService for GrpcApplication {
    async fn health(
        &self,
        request: Request<v1::HealthRequest>,
    ) -> Result<Response<v1::HealthResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let (request_id, request) = health_request_from_proto(message)?;
        let Some(request_id) = request_id else {
            if has_normal_or_bootstrap_credentials(&metadata)
                || metadata.contains_key(DATABASE_METADATA_KEY)
            {
                return Err(unauthenticated());
            }
            return Ok(Response::new(v1::HealthResponse {
                result: Some(v1::health_response::Result::PreBootstrap(
                    v1::PreBootstrapHealth {
                        lifecycle: v1::PreBootstrapLifecycle::Unspecified as i32,
                        liveness: true,
                        readiness: false,
                    },
                )),
                database_alias: String::new(),
                authentication_audience: String::new(),
            }));
        };
        if !metadata.contains_key(AUTHORIZATION_METADATA_KEY) {
            return Err(unauthenticated());
        }
        let (database_alias, lifecycle) = self.select_database(&metadata)?;
        let (service, context, _cancellation) = self.normal_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::GetHealth,
            &metadata,
            request_id,
        )?;
        let result = map_service(
            service
                .health(HealthContext::authenticated(context), request)
                .await,
        )?;
        let history_incarnation = lifecycle.history_incarnation().unwrap_or(0);
        let mut response = health_result_to_proto(&result, history_incarnation);
        response.database_alias = database_alias.to_string();
        response.authentication_audience = self
            .authentication_audience
            .as_ref()
            .map_or_else(String::new, |audience| audience.as_str().to_owned());
        Ok(Response::new(response))
    }

    async fn stats(
        &self,
        request: Request<v1::StatsRequest>,
    ) -> Result<Response<v1::StatsResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let history_incarnation = lifecycle
            .history_incarnation()
            .ok_or_else(service_not_ready)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::GetStatistics,
            &metadata,
        )?;
        let (request_id, request) = statistics_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.statistics(context, request).await)?;
        Ok(Response::new(statistics_result_to_proto(
            result,
            history_incarnation,
        )))
    }

    async fn create_capability(
        &self,
        request: Request<v1::CreateCapabilityRequest>,
    ) -> Result<Response<v1::CreateCapabilityResponse>, Status> {
        let (metadata, peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        match v1::CapabilityCreateMode::try_from(message.mode).map_err(|_| invalid_request())? {
            v1::CapabilityCreateMode::Normal => {
                let (service, security) = self.normal_admission(
                    lifecycle.as_ref(),
                    &metadata,
                    ServiceOperationV1::CreateCapability,
                )?;
                let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
                let (request_id, request) =
                    normal_create_capability_request_from_proto(message, &security.authentication)?;
                let (context, _cancellation) =
                    Self::finish_normal_invocation(request_id, principal, deadline);
                let invocation = CreateCapabilityInvocation::Normal { context, request };
                let result = map_service(service.create_capability(invocation).await)?;
                Ok(Response::new(create_capability_result_to_proto(&result)?))
            }
            v1::CapabilityCreateMode::Bootstrap => {
                let security = self.bootstrap_security(lifecycle.as_ref())?;
                let mut message = message;
                let server_audience = security.authentication.audience().as_str();
                if message.audiences.len() == 2
                    && message.audiences[0] == "riffdb-cli"
                    && message.audiences[1] == "riffdb-mcp"
                    && !message.audiences.iter().any(|item| item == server_audience)
                {
                    message.audiences.push(server_audience.to_owned());
                    message.audiences.sort();
                }
                let (request_id, request) =
                    bootstrap_capability_request_from_proto(message, &security.authentication)?;
                let (context, _cancellation) =
                    self.bootstrap_context(&metadata, peer, request_id, &security)?;
                let _permit =
                    self.try_acquire_inbound_permit("/riffdb.v1.AdminService/CreateCapability")?;
                let service = lifecycle.begin_bootstrap().ok_or_else(service_not_ready)?;
                let lifecycle_guard = BootstrapLifecycleGuard::new(lifecycle.as_ref());
                let invocation = CreateCapabilityInvocation::Bootstrap { context, request };
                let result = service.create_capability(invocation).await;
                let completion = classify_bootstrap_completion(&result);
                lifecycle_guard.complete(completion);
                let result = map_service(result)?;
                Ok(Response::new(create_capability_result_to_proto(&result)?))
            }
            v1::CapabilityCreateMode::Unspecified => return Err(invalid_request()),
        }
    }

    async fn register_follower(
        &self,
        request: Request<v1::RegisterFollowerRequest>,
    ) -> Result<Response<v1::RegisterFollowerResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::RegisterFollower,
            &metadata,
        )?;
        let (request_id, request) = register_follower_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.register_follower(context, request).await)?;
        Ok(Response::new(register_follower_result_to_proto(result)))
    }

    async fn abandon_saga(
        &self,
        request: Request<v1::AbandonSagaRequest>,
    ) -> Result<Response<v1::AbandonSagaResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::AbandonSaga,
            &metadata,
        )?;
        let (request_id, request) = crate::abandon_saga_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.abandon_saga(context, request).await)?;
        Ok(Response::new(crate::abandon_saga_result_to_proto(result)?))
    }

    async fn acknowledge_promotion_receipt_loss(
        &self,
        request: Request<v1::AcknowledgePromotionReceiptLossRequest>,
    ) -> Result<Response<v1::AcknowledgePromotionReceiptLossResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::AcknowledgePromotionReceiptLoss,
            &metadata,
        )?;
        let (request_id, request) =
            crate::acknowledge_promotion_receipt_loss_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .acknowledge_promotion_receipt_loss(context, request)
                .await,
        )?;
        Ok(Response::new(
            crate::acknowledge_promotion_receipt_loss_result_to_proto(result),
        ))
    }

    async fn get_cluster_status(
        &self,
        request: Request<v1::GetClusterStatusRequest>,
    ) -> Result<Response<v1::GetClusterStatusResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::GetClusterStatus,
            &metadata,
        )?;
        let (request_id, request) = crate::get_cluster_status_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.get_cluster_status(context, request).await)?;
        Ok(Response::new(crate::get_cluster_status_result_to_proto(
            result,
        )))
    }

    async fn change_cluster(
        &self,
        request: Request<v1::ChangeClusterRequest>,
    ) -> Result<Response<v1::ChangeClusterResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let (request_id, request) = crate::change_cluster_request_from_proto(message)?;
        let lifecycle = self.select_lifecycle(&metadata)?;
        // Authenticate first (`ADR-0380` decision 3), then coordinate with any
        // open cutover proposal (`ADR-0380` decision 13): `SwitchoverTo` is
        // refused retryably while `Proposed`, voter membership changes signal
        // `MembershipChange` withdrawal, and any parked request waits on the
        // cutover gate holding no graph service so it re-admits onto the live
        // unsealed generation (or swapped successor) once the gate releases.
        let (_, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::ChangeCluster,
            &metadata,
        )?;
        if !lifecycle.prepare_cluster_change_for_cutover(request.change()) {
            return Err(status_from_service_failure(&ServiceFailure::Public(
                PublicError::storage_unavailable(),
            )));
        }
        if let Some(CutoverPermitAttempt::Parked(waiter)) =
            lifecycle.try_acquire_cutover_permit(CutoverHoldClassV1::Write)
        {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let _guard = tokio::time::timeout(remaining, waiter)
                .await
                .map_err(|_| Status::deadline_exceeded("request deadline exceeded"))?
                .map_err(|err| status_from_service_failure(&ServiceFailure::Public(err)))?;
        }
        // Scope these references before awaiting: `cluster promote` on a
        // follower leader replaces this graph, whose store the promotion
        // reopens, while the caller waits (ADR-0387 Amendment 3 item 6).
        let (completion, _cancellation) = {
            let service = lifecycle
                .admit_authenticated(ServiceOperationV1::ChangeCluster)
                .ok_or_else(service_not_ready)?;
            drop(lifecycle);
            let (context, cancellation) =
                Self::finish_normal_invocation(request_id, principal, deadline);
            (service.change_cluster(context, request), cancellation)
        };
        let result = map_service(completion.await)?;
        Ok(Response::new(crate::change_cluster_result_to_proto(result)))
    }

    async fn retire_follower(
        &self,
        request: Request<v1::RetireFollowerRequest>,
    ) -> Result<Response<v1::RetireFollowerResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::RetireFollower,
            &metadata,
        )?;
        let (request_id, request) = retire_follower_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.retire_follower(context, request).await)?;
        Ok(Response::new(retire_follower_result_to_proto(result)))
    }

    async fn promote_follower(
        &self,
        request: Request<v1::PromoteFollowerRequest>,
    ) -> Result<Response<v1::PromoteFollowerResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        // Scope these references before awaiting. The owner must close the old
        // graph, including its authentication reader, to perform the cutover.
        let (completion, _cancellation) = {
            let lifecycle = self.select_lifecycle(&metadata)?;
            let service = lifecycle
                .admit_follower_promotion()
                .ok_or_else(service_not_ready)?;
            let security = lifecycle.security_context().ok_or_else(service_not_ready)?;
            let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
            let (request_id, request) = promote_follower_request_from_proto(message)?;
            let (context, cancellation) =
                Self::finish_normal_invocation(request_id, principal, deadline);
            (service.promote_follower(context, request), cancellation)
        };
        let result = map_service(completion.await)?;
        Ok(Response::new(promote_follower_result_to_proto(result)))
    }

    async fn demote_primary_to_follower(
        &self,
        request: Request<v1::DemotePrimaryToFollowerRequest>,
    ) -> Result<Response<v1::DemotePrimaryToFollowerResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        // Scope these references before awaiting so the daemon demotion owner can
        // drain and shut down the predecessor primary graph in Phase 2.
        let (completion, _cancellation) = {
            let lifecycle = self.select_lifecycle(&metadata)?;
            let service = lifecycle
                .admit_primary_demotion()
                .ok_or_else(service_not_ready)?;
            let security = lifecycle.security_context().ok_or_else(service_not_ready)?;
            let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
            let (request_id, request) = demote_primary_to_follower_request_from_proto(message)?;
            let (context, cancellation) =
                Self::finish_normal_invocation(request_id, principal, deadline);
            (
                service.demote_primary_to_follower(context, request),
                cancellation,
            )
        };
        let result = map_service(completion.await)?;
        Ok(Response::new(demote_primary_to_follower_result_to_proto(
            result,
        )))
    }

    async fn fence_replication_primary(
        &self,
        request: Request<v1::FenceReplicationPrimaryRequest>,
    ) -> Result<Response<v1::FenceReplicationPrimaryResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::FenceReplicationPrimary,
            &metadata,
        )?;
        let (request_id, request) = fence_replication_primary_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.fence_replication_primary(context, request).await)?;
        Ok(Response::new(fence_replication_primary_result_to_proto(
            result,
        )))
    }

    async fn revoke_capability(
        &self,
        request: Request<v1::RevokeCapabilityRequest>,
    ) -> Result<Response<v1::RevokeCapabilityResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::RevokeCapability,
            &metadata,
        )?;
        let (request_id, request) = revoke_capability_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.revoke_capability(context, request).await)?;
        Ok(Response::new(revoke_capability_result_to_proto(result)))
    }

    async fn list_pending_outbox_deliveries(
        &self,
        request: Request<v1::ListPendingOutboxDeliveriesRequest>,
    ) -> Result<Response<v1::ListPendingOutboxDeliveriesResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::ListPendingOutboxDeliveries,
            &metadata,
        )?;
        let (request_id, request) = list_pending_outbox_deliveries_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .list_pending_outbox_deliveries(context, request)
                .await,
        )?;
        Ok(Response::new(
            list_pending_outbox_deliveries_result_to_proto(&result),
        ))
    }

    async fn create_offline_backup(
        &self,
        request: Request<v1::CreateOfflineBackupRequest>,
    ) -> Result<Response<v1::CreateOfflineBackupResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self.ready_maintenance_admission(
            lifecycle.as_ref(),
            &metadata,
            GrpcOfflineMaintenanceOperation::CreateBackup,
        )?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = create_offline_backup_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.create_offline_backup(context, request).await)?;
        let (disposition, operation, busy) = offline_maintenance_start_result_to_proto(&result);
        Ok(Response::new(v1::CreateOfflineBackupResponse {
            disposition,
            operation,
            busy,
        }))
    }

    async fn restore_offline_backup(
        &self,
        request: Request<v1::RestoreOfflineBackupRequest>,
    ) -> Result<Response<v1::RestoreOfflineBackupResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (request_id, request) = restore_offline_backup_request_from_proto(message)?;
        let operation_id = request.operation_id();
        let input_hash = request.input_hash();
        let ready =
            lifecycle.admit_offline_maintenance(GrpcOfflineMaintenanceOperation::RestoreBackup {
                operation_id,
                input_hash,
            });
        let retry = ready
            .is_none()
            .then(|| lifecycle.admit_restore_retry(operation_id, input_hash))
            .flatten();
        let recovery = (ready.is_none() && retry.is_none())
            .then(|| lifecycle.admit_recovery_restore(operation_id, input_hash))
            .flatten();
        let result = match (ready, retry, recovery) {
            (Some(service), None, None) => {
                let security = lifecycle.security_context().ok_or_else(service_not_ready)?;
                let (context, credential, _cancellation) =
                    self.restore_context(&metadata, request_id, &security)?;
                let (_cutover, service) = self
                    .admitted_after_cutover_permit(lifecycle.as_ref(), &metadata, service, |l| {
                        l.admit_offline_maintenance(
                            GrpcOfflineMaintenanceOperation::RestoreBackup {
                                operation_id,
                                input_hash,
                            },
                        )
                    })
                    .await?;
                let invocation = RestoreOfflineBackupInvocation::new(context, request, credential);
                map_service(service.restore_offline_backup(invocation).await)?
            }
            (None, Some(service), None) => {
                let security = lifecycle
                    .restore_retry_security_context()
                    .ok_or_else(service_not_ready)?;
                let (context, credential, _cancellation) =
                    self.restore_retry_context(&metadata, request_id, &security)?;
                let (_cutover, service) = self
                    .admitted_after_cutover_permit(lifecycle.as_ref(), &metadata, service, |l| {
                        l.admit_restore_retry(operation_id, input_hash)
                    })
                    .await?;
                let invocation = RestoreOfflineBackupInvocation::new(context, request, credential);
                map_service(service.restore_offline_backup(invocation).await)?
            }
            (None, None, Some(service)) => {
                let (invocation, _cancellation) =
                    self.recovery_restore_context(&metadata, request_id, request)?;
                let _permit = self.try_acquire_inbound_permit("")?;
                map_service(service.restore_offline_backup(invocation).await)?
            }
            _ => return Err(maintenance_not_admitted(lifecycle.as_ref(), &metadata)),
        };
        let (disposition, operation, busy) = offline_maintenance_start_result_to_proto(&result);
        Ok(Response::new(v1::RestoreOfflineBackupResponse {
            disposition,
            operation,
            busy,
        }))
    }

    async fn restore_archived_backup(
        &self,
        request: Request<v1::RestoreArchivedBackupRequest>,
    ) -> Result<Response<v1::RestoreArchivedBackupResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (request_id, request) = restore_archived_backup_request_from_proto(message)?;
        let operation_id = request.operation_id();
        let input_hash = request.input_hash();
        let ready =
            lifecycle.admit_offline_maintenance(GrpcOfflineMaintenanceOperation::RestoreBackup {
                operation_id,
                input_hash,
            });
        let retry = ready
            .is_none()
            .then(|| lifecycle.admit_restore_retry(operation_id, input_hash))
            .flatten();
        let recovery = (ready.is_none() && retry.is_none())
            .then(|| lifecycle.admit_recovery_restore(operation_id, input_hash))
            .flatten();
        let result = match (ready, retry, recovery) {
            (Some(service), None, None) => {
                let security = lifecycle.security_context().ok_or_else(service_not_ready)?;
                let (context, credential, _cancellation) =
                    self.restore_context(&metadata, request_id, &security)?;
                let (_cutover, service) = self
                    .admitted_after_cutover_permit(lifecycle.as_ref(), &metadata, service, |l| {
                        l.admit_offline_maintenance(
                            GrpcOfflineMaintenanceOperation::RestoreBackup {
                                operation_id,
                                input_hash,
                            },
                        )
                    })
                    .await?;
                map_service(
                    service
                        .restore_archived_backup(
                            riffdb_service::RestoreArchivedBackupInvocation::new(
                                context, request, credential,
                            ),
                        )
                        .await,
                )?
            }
            (None, Some(service), None) => {
                let security = lifecycle
                    .restore_retry_security_context()
                    .ok_or_else(service_not_ready)?;
                let (context, credential, _cancellation) =
                    self.restore_retry_context(&metadata, request_id, &security)?;
                let (_cutover, service) = self
                    .admitted_after_cutover_permit(lifecycle.as_ref(), &metadata, service, |l| {
                        l.admit_restore_retry(operation_id, input_hash)
                    })
                    .await?;
                map_service(
                    service
                        .restore_archived_backup(
                            riffdb_service::RestoreArchivedBackupInvocation::new(
                                context, request, credential,
                            ),
                        )
                        .await,
                )?
            }
            (None, None, Some(service)) => {
                let credential = retain_normal_request_credential(&metadata)?;
                let deadline = self.limits.deadline(&metadata)?;
                let _permit = self.try_acquire_inbound_permit("")?;
                let (control, cancellation) = RequestControl::new(deadline);
                let _cancellation = CancellationGuard(cancellation);
                map_service(service.restore_archived_backup(
                    riffdb_service::RecoveryRestoreArchivedBackupInvocation::from_restricted_grpc(request_id, control, request, credential)
                ).await)?
            }
            _ => return Err(maintenance_not_admitted(lifecycle.as_ref(), &metadata)),
        };
        let (disposition, operation, busy) = offline_maintenance_start_result_to_proto(&result);
        Ok(Response::new(v1::RestoreArchivedBackupResponse {
            disposition,
            operation,
            busy,
        }))
    }

    async fn retire_offline_backup(
        &self,
        request: Request<v1::RetireOfflineBackupRequest>,
    ) -> Result<Response<v1::RetireOfflineBackupResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self.ready_maintenance_admission(
            lifecycle.as_ref(),
            &metadata,
            GrpcOfflineMaintenanceOperation::RetireBackup,
        )?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = retire_offline_backup_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.retire_offline_backup(context, request).await)?;
        let (disposition, operation, busy) = offline_maintenance_start_result_to_proto(&result);
        Ok(Response::new(v1::RetireOfflineBackupResponse {
            disposition,
            operation,
            busy,
        }))
    }

    async fn start_offline_storage_scrub(
        &self,
        request: Request<v1::StartOfflineStorageScrubRequest>,
    ) -> Result<Response<v1::StartOfflineStorageScrubResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self.ready_maintenance_admission(
            lifecycle.as_ref(),
            &metadata,
            GrpcOfflineMaintenanceOperation::StorageScrub,
        )?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = start_offline_storage_scrub_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.start_offline_storage_scrub(context, request).await)?;
        let (disposition, operation, busy) = offline_maintenance_start_result_to_proto(&result);
        Ok(Response::new(v1::StartOfflineStorageScrubResponse {
            disposition,
            operation,
            busy,
        }))
    }

    async fn get_offline_maintenance_operation(
        &self,
        request: Request<v1::GetOfflineMaintenanceOperationRequest>,
    ) -> Result<Response<v1::GetOfflineMaintenanceOperationResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self.ready_maintenance_admission(
            lifecycle.as_ref(),
            &metadata,
            GrpcOfflineMaintenanceOperation::GetOperation,
        )?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = get_offline_maintenance_operation_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .get_offline_maintenance_operation(context, request)
                .await,
        )?;
        Ok(Response::new(
            get_offline_maintenance_operation_result_to_proto(&result),
        ))
    }

    async fn check_contract_migration(
        &self,
        request: Request<v1::CheckContractMigrationRequest>,
    ) -> Result<Response<v1::CheckContractMigrationResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self
            .ready_migration_admission(lifecycle.as_ref(), GrpcContractMigrationOperation::Check)?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = check_contract_migration_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.check_contract_migration(context, request).await)?;
        let (disposition, operation, busy) = contract_migration_start_result_to_proto(&result);
        Ok(Response::new(v1::CheckContractMigrationResponse {
            disposition,
            operation,
            busy,
        }))
    }

    async fn apply_contract_migration(
        &self,
        request: Request<v1::ApplyContractMigrationRequest>,
    ) -> Result<Response<v1::ApplyContractMigrationResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self
            .ready_migration_admission(lifecycle.as_ref(), GrpcContractMigrationOperation::Apply)?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = apply_contract_migration_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.apply_contract_migration(context, request).await)?;
        let (disposition, operation, busy) = contract_migration_start_result_to_proto(&result);
        Ok(Response::new(v1::ApplyContractMigrationResponse {
            disposition,
            operation,
            busy,
        }))
    }

    async fn get_contract_migration_operation(
        &self,
        request: Request<v1::GetContractMigrationOperationRequest>,
    ) -> Result<Response<v1::GetContractMigrationOperationResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self.ready_migration_admission(
            lifecycle.as_ref(),
            GrpcContractMigrationOperation::GetOperation,
        )?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = get_contract_migration_operation_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .get_contract_migration_operation(context, request)
                .await,
        )?;
        Ok(Response::new(
            get_contract_migration_operation_result_to_proto(&result),
        ))
    }

    async fn pause_contract_migration(
        &self,
        request: Request<v1::PauseContractMigrationRequest>,
    ) -> Result<Response<v1::PauseContractMigrationResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self
            .ready_migration_admission(lifecycle.as_ref(), GrpcContractMigrationOperation::Pause)?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = pause_contract_migration_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.pause_contract_migration(context, request).await)?;
        Ok(Response::new(pause_contract_migration_result_to_proto(
            &result,
        )))
    }

    async fn resume_contract_migration(
        &self,
        request: Request<v1::ResumeContractMigrationRequest>,
    ) -> Result<Response<v1::ResumeContractMigrationResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self.ready_migration_admission(
            lifecycle.as_ref(),
            GrpcContractMigrationOperation::Resume,
        )?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = resume_contract_migration_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.resume_contract_migration(context, request).await)?;
        Ok(Response::new(resume_contract_migration_result_to_proto(
            &result,
        )))
    }

    async fn abort_contract_migration(
        &self,
        request: Request<v1::AbortContractMigrationRequest>,
    ) -> Result<Response<v1::AbortContractMigrationResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self
            .ready_migration_admission(lifecycle.as_ref(), GrpcContractMigrationOperation::Abort)?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = abort_contract_migration_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.abort_contract_migration(context, request).await)?;
        Ok(Response::new(abort_contract_migration_result_to_proto(
            &result,
        )))
    }

    async fn start_application_installation(
        &self,
        request: Request<v1::StartApplicationInstallationRequest>,
    ) -> Result<Response<v1::StartApplicationInstallationResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::StartApplicationInstallation,
            &metadata,
        )?;
        let (request_id, request) = start_application_installation_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .start_application_installation(context, request)
                .await,
        )?;
        Ok(Response::new(application_installation_result_to_proto(
            &result,
        )))
    }

    async fn get_application_installation(
        &self,
        request: Request<v1::GetApplicationInstallationRequest>,
    ) -> Result<Response<v1::GetApplicationInstallationResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, principal, deadline) = self.normal_batch_invocation_with(
            lifecycle.as_ref(),
            ServiceOperationV1::GetApplicationInstallation,
            &metadata,
        )?;
        let (request_id, request) = get_application_installation_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(service.get_application_installation(context, request).await)?;
        Ok(Response::new(get_application_installation_result_to_proto(
            &result,
        )))
    }

    async fn start_application_export(
        &self,
        request: Request<v1::StartApplicationExportRequest>,
    ) -> Result<Response<v1::StartApplicationExportResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self.ready_application_export_admission(
            lifecycle.as_ref(),
            GrpcApplicationExportOperation::Start,
        )?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = start_application_export_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .start_application_export(context, request_id, request)
                .await,
        )?;
        Ok(Response::new(application_export_start_result_to_proto(
            &result,
        )))
    }

    async fn get_application_export_page(
        &self,
        request: Request<v1::GetApplicationExportPageRequest>,
    ) -> Result<Response<v1::GetApplicationExportPageResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self.ready_application_export_admission(
            lifecycle.as_ref(),
            GrpcApplicationExportOperation::GetPage,
        )?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = get_application_export_page_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let page = map_service(
            service
                .get_application_export_page(context, request_id, request)
                .await,
        )?;
        Ok(Response::new(application_export_page_to_proto(&page)))
    }

    async fn get_application_export(
        &self,
        request: Request<v1::GetApplicationExportRequest>,
    ) -> Result<Response<v1::GetApplicationExportResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self.ready_application_export_admission(
            lifecycle.as_ref(),
            GrpcApplicationExportOperation::GetOperation,
        )?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = get_application_export_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .get_application_export(context, request_id, request)
                .await,
        )?;
        Ok(Response::new(get_application_export_result_to_proto(
            &result,
        )))
    }

    async fn cancel_application_export(
        &self,
        request: Request<v1::CancelApplicationExportRequest>,
    ) -> Result<Response<v1::CancelApplicationExportResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self.ready_application_export_admission(
            lifecycle.as_ref(),
            GrpcApplicationExportOperation::Cancel,
        )?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = cancel_application_export_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .cancel_application_export(context, request_id, request)
                .await,
        )?;
        Ok(Response::new(cancel_application_export_result_to_proto(
            &result,
        )))
    }

    async fn start_application_reimport(
        &self,
        request: Request<v1::StartApplicationReimportRequest>,
    ) -> Result<Response<v1::StartApplicationReimportResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self.ready_application_reimport_admission(
            lifecycle.as_ref(),
            GrpcApplicationReimportOperation::Start,
        )?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = start_application_reimport_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .start_application_reimport(context, request_id, request)
                .await,
        )?;
        Ok(Response::new(start_application_reimport_result_to_proto(
            &result,
        )))
    }

    async fn apply_application_reimport_page(
        &self,
        request: Request<v1::ApplyApplicationReimportPageRequest>,
    ) -> Result<Response<v1::ApplyApplicationReimportPageResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self.ready_application_reimport_admission(
            lifecycle.as_ref(),
            GrpcApplicationReimportOperation::ApplyPage,
        )?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = apply_application_reimport_page_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .apply_application_reimport_page(context, request_id, request)
                .await,
        )?;
        Ok(Response::new(
            apply_application_reimport_page_result_to_proto(&result),
        ))
    }

    async fn get_application_reimport(
        &self,
        request: Request<v1::GetApplicationReimportRequest>,
    ) -> Result<Response<v1::GetApplicationReimportResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self.ready_application_reimport_admission(
            lifecycle.as_ref(),
            GrpcApplicationReimportOperation::GetOperation,
        )?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = get_application_reimport_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .get_application_reimport(context, request_id, request)
                .await,
        )?;
        Ok(Response::new(get_application_reimport_result_to_proto(
            &result,
        )))
    }

    async fn cancel_application_reimport(
        &self,
        request: Request<v1::CancelApplicationReimportRequest>,
    ) -> Result<Response<v1::CancelApplicationReimportResponse>, Status> {
        let (metadata, _peer, message) = split_request(request);
        let lifecycle = self.select_lifecycle(&metadata)?;
        let (service, security) = self.ready_application_reimport_admission(
            lifecycle.as_ref(),
            GrpcApplicationReimportOperation::Cancel,
        )?;
        let (principal, deadline) = self.pre_authenticate_security(&metadata, &security)?;
        let (request_id, request) = cancel_application_reimport_request_from_proto(message)?;
        let (context, _cancellation) =
            Self::finish_normal_invocation(request_id, principal, deadline);
        let result = map_service(
            service
                .cancel_application_reimport(context, request_id, request)
                .await,
        )?;
        Ok(Response::new(cancel_application_reimport_result_to_proto(
            &result,
        )))
    }
}

fn has_normal_or_bootstrap_credentials(metadata: &MetadataMap) -> bool {
    metadata
        .get_all(AUTHORIZATION_METADATA_KEY)
        .iter()
        .next()
        .is_some()
        || metadata
            .get_all_bin(BOOTSTRAP_TOKEN_METADATA_KEY)
            .iter()
            .next()
            .is_some()
}

type NextCommitFuture = Pin<
    Box<
        dyn Future<
                Output = (
                    Box<dyn CommitSubscription>,
                    ServiceResult<CommitSubscriptionEvent>,
                ),
            > + Send,
    >,
>;

/// Bounded Tonic stream over the service-owned move-only subscription.
pub struct CommitNotificationStream {
    next: Option<NextCommitFuture>,
    _cancellation: CancellationGuard,
    history_incarnation: u64,
    done: bool,
}

impl CommitNotificationStream {
    fn new(
        subscription: Box<dyn CommitSubscription>,
        cancellation: CancellationGuard,
        history_incarnation: u64,
    ) -> Self {
        Self {
            next: Some(next_commit(subscription)),
            _cancellation: cancellation,
            history_incarnation,
            done: false,
        }
    }
}

impl fmt::Debug for CommitNotificationStream {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CommitNotificationStream([CAPABILITY])")
    }
}

impl Stream for CommitNotificationStream {
    type Item = Result<v1::CommitNotification, Status>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        let Some(next) = self.next.as_mut() else {
            self.done = true;
            return Poll::Ready(None);
        };
        let (subscription, result) = match next.as_mut().poll(context) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(result) => result,
        };
        self.next = None;
        match result {
            Ok(event) => {
                let terminal = matches!(event, CommitSubscriptionEvent::Terminal(_));
                let event = commit_subscription_event_to_proto(&event, self.history_incarnation);
                if terminal || event.is_err() {
                    self.done = true;
                } else {
                    self.next = Some(next_commit(subscription));
                }
                Poll::Ready(Some(event))
            }
            Err(failure) => {
                self.done = true;
                Poll::Ready(Some(Err(status_from_service_failure(&failure))))
            }
        }
    }
}

fn next_commit(mut subscription: Box<dyn CommitSubscription>) -> NextCommitFuture {
    Box::pin(async move {
        let event = subscription.next().await;
        (subscription, event)
    })
}

type NextLiveQueryFuture = Pin<
    Box<
        dyn Future<
                Output = (
                    Box<dyn LiveQuerySubscription>,
                    ServiceResult<LiveQueryUpdate>,
                ),
            > + Send,
    >,
>;

/// Transport stream that retains cancellation for the complete live watch.
pub struct LiveQueryUpdateStream {
    next: Option<NextLiveQueryFuture>,
    _cancellation: CancellationGuard,
    done: bool,
}

impl LiveQueryUpdateStream {
    fn new(subscription: Box<dyn LiveQuerySubscription>, cancellation: CancellationGuard) -> Self {
        Self {
            next: Some(next_live_query(subscription)),
            _cancellation: cancellation,
            done: false,
        }
    }
}

impl fmt::Debug for LiveQueryUpdateStream {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("LiveQueryUpdateStream([CAPABILITY])")
    }
}

impl Stream for LiveQueryUpdateStream {
    type Item = Result<v1::LiveQueryUpdate, Status>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        let Some(next) = self.next.as_mut() else {
            self.done = true;
            return Poll::Ready(None);
        };
        let (subscription, result) = match next.as_mut().poll(context) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(result) => result,
        };
        self.next = None;
        match result {
            Ok(update) => {
                let terminal = matches!(update, LiveQueryUpdate::Terminal(_));
                let update = live_query_update_to_proto(&update);
                if terminal || update.is_err() {
                    self.done = true;
                } else {
                    self.next = Some(next_live_query(subscription));
                }
                Poll::Ready(Some(update))
            }
            Err(failure) => {
                self.done = true;
                Poll::Ready(Some(Err(status_from_service_failure(&failure))))
            }
        }
    }
}

fn next_live_query(mut subscription: Box<dyn LiveQuerySubscription>) -> NextLiveQueryFuture {
    Box::pin(async move {
        let update = subscription.next().await;
        (subscription, update)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffdb_auth::{AuthenticatedPrincipal, AuthenticationFailure, OpaqueCredential};
    use riffdb_errors::PublicError;
    use riffdb_service::{CapabilityIdentityView, CapabilityTransitionView};
    use riffdb_types::{
        AdministrationSequence, Audience, BackupNameV1, CapabilityId, DatabaseId, Environment,
        OfflineMaintenanceOperationKind, OfflineMaintenanceReplacementConfirmation, RequestId,
        offline_maintenance_input_hash,
    };
    use std::num::NonZeroU64;
    use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
    use std::sync::{Barrier, Mutex};
    use std::thread;
    use tonic::metadata::MetadataValue;

    struct CountingAuthenticator(AtomicUsize);

    #[test]
    fn dropping_an_unfinished_batch_item_future_cancels_its_independent_control() {
        let deadline = Instant::now()
            .checked_add(Duration::from_secs(1))
            .expect("bounded deadline");
        let (control, cancellation) = RequestControl::new(deadline);
        let future = retain_batch_item_cancellation(
            CancellationGuard(cancellation),
            std::future::pending::<()>(),
        );

        drop(future);

        assert!(control.is_cancelled());
    }

    impl CredentialAuthenticator for CountingAuthenticator {
        fn authenticate(
            &self,
            _credential: OpaqueCredential<'_>,
            _context: &AuthenticationContext,
        ) -> Result<AuthenticatedPrincipal, AuthenticationFailure> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(AuthenticationFailure::Unauthenticated)
        }
    }

    struct InitializingRoute {
        security_fetches: AtomicUsize,
        security: Option<CheckedGrpcSecurityContext>,
    }

    impl InitializingRoute {
        fn without_security() -> Self {
            Self {
                security_fetches: AtomicUsize::new(0),
                security: None,
            }
        }

        fn with_security(security: CheckedGrpcSecurityContext) -> Self {
            Self {
                security_fetches: AtomicUsize::new(0),
                security: Some(security),
            }
        }
    }

    impl GrpcLifecycleRoute for InitializingRoute {
        fn serving_security_context(&self) -> Option<CheckedGrpcSecurityContext> {
            None
        }
        fn admit_authenticated(
            &self,
            _operation: ServiceOperationV1,
        ) -> Option<Arc<dyn ApplicationService>> {
            None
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
            self.security_fetches.fetch_add(1, Ordering::SeqCst);
            self.security.clone()
        }

        fn restore_retry_security_context(&self) -> Option<CheckedGrpcRestoreRetrySecurityContext> {
            None
        }

        fn server_generation(&self) -> Option<[u8; 16]> {
            None
        }

        fn history_incarnation(&self) -> Option<u64> {
            None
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
    }

    struct AtomicBootstrapRoute {
        admitted: AtomicBool,
        phase: AtomicU8,
        completions: Mutex<Vec<GrpcBootstrapCompletion>>,
    }

    impl AtomicBootstrapRoute {
        fn new() -> Self {
            Self {
                admitted: AtomicBool::new(false),
                phase: AtomicU8::new(0),
                completions: Mutex::new(Vec::new()),
            }
        }

        fn claim_bootstrap(&self) -> bool {
            let admitted = self
                .admitted
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok();
            if admitted {
                self.phase.store(1, Ordering::Release);
            }
            admitted
        }
    }

    impl GrpcLifecycleRoute for AtomicBootstrapRoute {
        fn serving_security_context(&self) -> Option<CheckedGrpcSecurityContext> {
            None
        }
        fn admit_authenticated(
            &self,
            _operation: ServiceOperationV1,
        ) -> Option<Arc<dyn ApplicationService>> {
            None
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
            None
        }

        fn restore_retry_security_context(&self) -> Option<CheckedGrpcRestoreRetrySecurityContext> {
            None
        }

        fn server_generation(&self) -> Option<[u8; 16]> {
            None
        }

        fn history_incarnation(&self) -> Option<u64> {
            None
        }

        fn restricted_health(
            &self,
            _request: HealthRequest,
        ) -> Option<ServiceFuture<'_, HealthResult>> {
            None
        }

        fn bootstrap_available(&self) -> bool {
            !self.admitted.load(Ordering::Acquire)
        }

        fn begin_bootstrap(&self) -> Option<Arc<dyn ApplicationService>> {
            None
        }

        fn finish_bootstrap(&self, completion: GrpcBootstrapCompletion) {
            self.completions
                .lock()
                .expect("completion lock")
                .push(completion);
            let phase = match completion {
                GrpcBootstrapCompletion::Created
                | GrpcBootstrapCompletion::Replayed
                | GrpcBootstrapCompletion::Conflict => 2,
                GrpcBootstrapCompletion::OutcomeUnknown
                | GrpcBootstrapCompletion::Failed
                | GrpcBootstrapCompletion::Abandoned => 4,
            };
            self.phase.store(phase, Ordering::Release);
        }

        fn finish_deployment(&self, _completion: GrpcDeploymentCompletion) {}
    }

    struct RejectingMaintenanceRoute {
        ready_admissions: Mutex<Vec<GrpcOfflineMaintenanceOperation>>,
        retry_admissions: Mutex<Vec<(OfflineMaintenanceOperationId, OfflineMaintenanceInputHash)>>,
        recovery_admissions:
            Mutex<Vec<(OfflineMaintenanceOperationId, OfflineMaintenanceInputHash)>>,
        security_fetches: AtomicUsize,
        security: CheckedGrpcSecurityContext,
        retry_security: CheckedGrpcRestoreRetrySecurityContext,
        refusal: Option<PublicError>,
    }

    impl RejectingMaintenanceRoute {
        /// A route in `DeploymentRequired`: maintenance is withheld with the
        /// ADR-0062 Amendment 1 refusal.
        fn without_contract(security: CheckedGrpcSecurityContext) -> Self {
            Self {
                refusal: Some(PublicError::no_active_contract()),
                ..Self::new(security)
            }
        }

        fn new(security: CheckedGrpcSecurityContext) -> Self {
            let retry_security = CheckedGrpcRestoreRetrySecurityContext::new(
                Arc::clone(&security.authenticator),
                security.authentication.clone(),
            );
            Self {
                ready_admissions: Mutex::new(Vec::new()),
                retry_admissions: Mutex::new(Vec::new()),
                recovery_admissions: Mutex::new(Vec::new()),
                security_fetches: AtomicUsize::new(0),
                security,
                retry_security,
                refusal: None,
            }
        }
    }

    impl GrpcLifecycleRoute for RejectingMaintenanceRoute {
        /// A route without a contract is in `DeploymentRequired`, which
        /// authenticates before admission; the other mock state has no
        /// serving context.
        fn serving_security_context(&self) -> Option<CheckedGrpcSecurityContext> {
            self.refusal.as_ref().map(|_| self.security.clone())
        }
        fn admit_authenticated(
            &self,
            _operation: ServiceOperationV1,
        ) -> Option<Arc<dyn ApplicationService>> {
            None
        }

        fn admit_restore_retry(
            &self,
            operation_id: OfflineMaintenanceOperationId,
            input_hash: OfflineMaintenanceInputHash,
        ) -> Option<Arc<dyn RestoreRetryOfflineMaintenanceApplication>> {
            self.retry_admissions
                .lock()
                .expect("retry admission recorder")
                .push((operation_id, input_hash));
            None
        }

        fn admit_offline_maintenance(
            &self,
            operation: GrpcOfflineMaintenanceOperation,
        ) -> Option<Arc<dyn ApplicationService>> {
            self.ready_admissions
                .lock()
                .expect("ready admission recorder")
                .push(operation);
            None
        }

        fn offline_maintenance_refusal(&self) -> Option<PublicError> {
            self.refusal.clone()
        }

        fn admit_recovery_restore(
            &self,
            operation_id: OfflineMaintenanceOperationId,
            input_hash: OfflineMaintenanceInputHash,
        ) -> Option<Arc<dyn RecoveryOfflineMaintenanceApplication>> {
            self.recovery_admissions
                .lock()
                .expect("recovery admission recorder")
                .push((operation_id, input_hash));
            None
        }

        fn security_context(&self) -> Option<CheckedGrpcSecurityContext> {
            self.security_fetches.fetch_add(1, Ordering::SeqCst);
            Some(self.security.clone())
        }

        fn restore_retry_security_context(&self) -> Option<CheckedGrpcRestoreRetrySecurityContext> {
            self.security_fetches.fetch_add(1, Ordering::SeqCst);
            Some(self.retry_security.clone())
        }

        fn server_generation(&self) -> Option<[u8; 16]> {
            None
        }

        fn history_incarnation(&self) -> Option<u64> {
            None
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
    }

    #[test]
    fn request_limit_rejects_zero_and_values_above_the_public_operation_bound() {
        assert!(GrpcRequestLimits::new(Duration::ZERO).is_err());
        assert!(GrpcRequestLimits::new(MAX_COMMIT_SUBSCRIPTION_LIFETIME).is_ok());
        assert!(
            GrpcRequestLimits::new(MAX_COMMIT_SUBSCRIPTION_LIFETIME + Duration::from_nanos(1))
                .is_err()
        );
    }

    #[test]
    fn session_identity_accepts_only_bound_named_operations() {
        let contract = app_v1::ContractSelector {
            lineage: "TicketDesk".to_owned(),
            version: 7,
            bundle_hash: vec![1; 32],
        };
        let module = vec![2; 32];
        let command =
            v1::application_session_request::Request::Command(v1::ExecuteCommandRequest {
                expected_contract_version: Some(7),
                ..v1::ExecuteCommandRequest::default()
            });
        assert_eq!(
            application_session_request_matches(&command, &contract, std::slice::from_ref(&module))
                .expect("bound command"),
            SessionOperationKind::Command
        );
        let stale = v1::application_session_request::Request::Command(v1::ExecuteCommandRequest {
            expected_contract_version: Some(6),
            ..v1::ExecuteCommandRequest::default()
        });
        let stale =
            application_session_request_matches(&stale, &contract, std::slice::from_ref(&module))
                .expect_err("stale command");
        assert_eq!(
            riffdb_proto::decode_public_error(stale.details())
                .expect("typed contract mismatch")
                .kind(),
            PublicErrorKind::ContractMismatch
        );

        let query = v1::application_session_request::Request::Query(app_v1::ExecuteQueryRequest {
            contract: Some(contract.clone()),
            query: Some(app_v1::execute_query_request::Query::QueryName(
                "TicketPage".to_owned(),
            )),
            module_hash: Some(module.clone()),
            ..app_v1::ExecuteQueryRequest::default()
        });
        assert_eq!(
            application_session_request_matches(&query, &contract, std::slice::from_ref(&module))
                .expect("bound query"),
            SessionOperationKind::Query
        );
        let ad_hoc = v1::application_session_request::Request::Query(app_v1::ExecuteQueryRequest {
            contract: Some(contract),
            query: Some(app_v1::execute_query_request::Query::Source(
                "from Ticket take 1".to_owned(),
            )),
            module_hash: Some(module.clone()),
            ..app_v1::ExecuteQueryRequest::default()
        });
        let ad_hoc = application_session_request_matches(
            &ad_hoc,
            &app_v1::ContractSelector {
                lineage: "TicketDesk".to_owned(),
                version: 7,
                bundle_hash: vec![1; 32],
            },
            std::slice::from_ref(&module),
        )
        .expect_err("ad hoc query");
        assert_eq!(
            riffdb_proto::decode_application_error(ad_hoc.details())
                .expect("typed query rejection")
                .code(),
            ApplicationErrorCode::QueryInvalid
        );
    }

    #[test]
    fn session_failure_carriage_is_bounded_and_message_free() {
        let status = Status::with_details(
            tonic::Code::FailedPrecondition,
            "must not cross the envelope",
            tonic::codegen::Bytes::from_static(b"bounded-details"),
        );
        let failure = application_session_failure(9, SessionOperationKind::Query, status);
        let Some(v1::application_session_response::Response::Failure(failure)) = failure.response
        else {
            panic!("failure response")
        };
        assert_eq!(failure.details, b"bounded-details");
        assert_eq!(failure.grpc_code, tonic::Code::FailedPrecondition as i32);

        let oversized = Status::with_details(
            tonic::Code::Internal,
            "must not cross the envelope",
            vec![7; MAX_APPLICATION_SESSION_ERROR_DETAILS_BYTES + 1].into(),
        );
        let response = application_session_failure(10, SessionOperationKind::Command, oversized);
        let Some(v1::application_session_response::Response::Failure(failure)) = response.response
        else {
            panic!("failure response")
        };
        assert!(failure.details.is_empty());
    }

    #[test]
    fn session_capacity_is_typed_for_commands_and_queries() {
        for (kind, application) in [
            (SessionOperationKind::Command, false),
            (SessionOperationKind::Query, true),
        ] {
            let response = application_session_overloaded(11, kind);
            let Some(v1::application_session_response::Response::Failure(failure)) =
                response.response
            else {
                panic!("capacity failure")
            };
            assert_eq!(failure.grpc_code, tonic::Code::ResourceExhausted as i32);
            if application {
                let error = riffdb_proto::decode_application_error(&failure.details)
                    .expect("application overload");
                assert_eq!(
                    error.code(),
                    riffdb_errors::ApplicationErrorCode::Overloaded
                );
            } else {
                let error =
                    riffdb_proto::decode_public_error(&failure.details).expect("public overload");
                assert_eq!(error.kind(), riffdb_errors::PublicErrorKind::Overloaded);
            }
        }
    }

    #[tokio::test]
    async fn session_slow_consumer_hits_the_finite_output_bound() {
        let (output, _receiver) = tokio::sync::mpsc::channel(1);
        assert!(
            send_application_session_output_with_timeout(
                &output,
                Ok(v1::ApplicationSessionResponse::default()),
                Duration::from_secs(1),
            )
            .await
        );
        assert!(
            !send_application_session_output_with_timeout(
                &output,
                Ok(v1::ApplicationSessionResponse::default()),
                Duration::ZERO,
            )
            .await
        );
    }

    #[test]
    fn session_request_correlations_are_nonzero_unique_and_monotonic() {
        let mut last = 8;
        assert!(advance_application_session_correlation(&mut last, 9).is_ok());
        assert_eq!(last, 9);
        for rejected in [0, 8, 9] {
            assert!(advance_application_session_correlation(&mut last, rejected).is_err());
            assert_eq!(last, 9);
        }
    }

    #[test]
    fn session_metadata_debug_is_unconditionally_redacted() {
        let mut metadata = MetadataMap::new();
        metadata.insert(
            AUTHORIZATION_METADATA_KEY,
            MetadataValue::from_static("Bearer secret-presentation"),
        );
        let rendered = format!("{:?}", ApplicationSessionMetadata(metadata));
        assert_eq!(rendered, "ApplicationSessionMetadata([REDACTED])");
        assert!(!rendered.contains("secret-presentation"));
    }

    // A park restates only the caller's own `grpc-timeout`, unclamped and
    // counted from arrival; a request without one keeps none (`ADR-0380`
    // Amendment 3 item 3).
    // req: MIG-022
    #[test]
    fn a_park_restates_only_the_callers_own_timeout_from_arrival() {
        let arrival = Instant::now();
        let now = arrival + Duration::from_secs(1);
        let restated = |value: Option<&'static str>| {
            let mut headers = tonic::codegen::http::HeaderMap::new();
            if let Some(value) = value {
                headers.insert(
                    GRPC_TIMEOUT_METADATA_KEY,
                    tonic::codegen::http::HeaderValue::from_static(value),
                );
            }
            let left = restate_grpc_timeout_after_park(&mut headers, arrival, now);
            (
                left,
                grpc_timeout(&MetadataMap::from_headers(headers)).expect("valid timeout"),
            )
        };
        assert_eq!(restated(None), (true, None), "no timeout stays absent");
        assert_eq!(
            restated(Some("10M")),
            (true, Some(Duration::from_secs(599))),
            "ten minutes less the second parked, not clamped to the request limit"
        );
        assert_eq!(
            restated(Some("2S")),
            (true, Some(Duration::from_secs(1))),
            "what is left of a short deadline"
        );
        assert!(
            !restated(Some("1S")).0,
            "nothing left: the deadline outcome"
        );
        let mut malformed = tonic::codegen::http::HeaderMap::new();
        malformed.insert(
            GRPC_TIMEOUT_METADATA_KEY,
            tonic::codegen::http::HeaderValue::from_static("1X"),
        );
        assert!(restate_grpc_timeout_after_park(
            &mut malformed,
            arrival,
            now
        ));
        assert_eq!(
            malformed
                .get(GRPC_TIMEOUT_METADATA_KEY)
                .map(|value| value.as_bytes()),
            Some(&b"1X"[..]),
            "a malformed value is left for the refusal after authentication"
        );
    }

    #[test]
    fn grpc_timeout_parser_is_exact_and_bounded() {
        let mut metadata = MetadataMap::new();
        metadata.insert(
            GRPC_TIMEOUT_METADATA_KEY,
            MetadataValue::from_static("30000000u"),
        );
        assert_eq!(
            grpc_timeout(&metadata).expect("valid timeout"),
            Some(Duration::from_secs(30))
        );

        metadata.insert(
            GRPC_TIMEOUT_METADATA_KEY,
            MetadataValue::from_static("123456789n"),
        );
        assert!(grpc_timeout(&metadata).is_err());
    }

    #[test]
    fn initializing_adapter_requires_no_full_application_service() {
        let route = Arc::new(InitializingRoute::without_security());
        let status = match route.admit_authenticated(ServiceOperationV1::GetEntity) {
            Some(_) => panic!("initializing route must not expose a full service"),
            None => service_not_ready(),
        };
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(
            riffdb_proto::decode_public_error(status.details()),
            Ok(PublicError::storage_unavailable())
        );
        assert_eq!(route.security_fetches.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    // req: REP-003
    async fn replication_confidentiality_refusal_precedes_credentials_and_ignores_proxy_claims() {
        let route = Arc::new(InitializingRoute::without_security());
        let application = GrpcApplication::new(
            route.clone(),
            GrpcRequestLimits::new(Duration::from_secs(30)).unwrap(),
        );
        // The bidirectional handler refuses here first, before it selects a
        // lifecycle, reads a credential or reads a request message; a
        // forwarded-protocol claim cannot reach this check.
        let result = application.refuse_unconfidential_replication();
        assert_eq!(result.err().unwrap().code(), tonic::Code::PermissionDenied);
        assert_eq!(route.security_fetches.load(Ordering::SeqCst), 0);
    }

    // req: NET-005, PERF-007, PERF-019
    #[test]
    fn database_routes_select_exactly_once_and_missing_is_singleton_only() {
        let alpha: Arc<dyn GrpcLifecycleRoute> = Arc::new(InitializingRoute::without_security());
        let beta: Arc<dyn GrpcLifecycleRoute> = Arc::new(InitializingRoute::without_security());
        let routes = GrpcDatabaseRoutes::new([
            (
                DatabaseAlias::new("alpha").expect("alias"),
                Arc::clone(&alpha),
            ),
            (
                DatabaseAlias::new("beta").expect("alias"),
                Arc::clone(&beta),
            ),
        ])
        .expect("routes");
        assert!(routes.select(&MetadataMap::new()).is_none());

        let mut selected = MetadataMap::new();
        selected.insert(DATABASE_METADATA_KEY, "beta".parse().expect("metadata"));
        let (alias, route) = routes.select(&selected).expect("selected beta");
        assert_eq!(alias.as_str(), "beta");
        assert!(Arc::ptr_eq(&route, &beta));
        let replacement: Arc<dyn GrpcLifecycleRoute> =
            Arc::new(InitializingRoute::without_security());
        routes
            .replace(
                &DatabaseAlias::new("beta").expect("alias"),
                replacement.clone(),
            )
            .expect("replace existing alias");
        let (alias, route) = routes.select(&selected).expect("selected replacement");
        assert_eq!(alias.as_str(), "beta");
        assert!(Arc::ptr_eq(&route, &replacement));

        let gamma_alias = DatabaseAlias::new("gamma").expect("alias");
        let gamma: Arc<dyn GrpcLifecycleRoute> = Arc::new(InitializingRoute::without_security());
        assert!(!routes.contains(&gamma_alias));
        routes
            .insert(gamma_alias.clone(), Arc::clone(&gamma))
            .expect("insert gamma");
        assert!(routes.contains(&gamma_alias));
        assert_eq!(
            routes.insert(gamma_alias.clone(), Arc::clone(&gamma)),
            Err(GrpcDatabaseRoutesError)
        );
        routes.remove(&gamma_alias).expect("remove gamma");
        assert!(!routes.contains(&gamma_alias));
        assert_eq!(
            routes.remove(&gamma_alias),
            Err(GrpcDatabaseRoutesError),
            "removing unknown alias must fail"
        );

        selected.append(DATABASE_METADATA_KEY, "alpha".parse().expect("metadata"));
        assert!(routes.select(&selected).is_none());

        let singleton = GrpcDatabaseRoutes::single(alpha);
        assert!(singleton.select(&MetadataMap::new()).is_some());
        assert_eq!(
            singleton.remove(&DatabaseAlias::default_alias()),
            Err(GrpcDatabaseRoutesError),
            "removing the last remaining route must fail"
        );
        let mut unknown = MetadataMap::new();
        unknown.insert(DATABASE_METADATA_KEY, "unknown".parse().expect("metadata"));
        assert!(singleton.select(&unknown).is_none());
    }

    #[tokio::test]
    async fn unauthenticated_health_is_process_only_and_database_blind() {
        let alpha: Arc<dyn GrpcLifecycleRoute> = Arc::new(InitializingRoute::without_security());
        let beta: Arc<dyn GrpcLifecycleRoute> = Arc::new(InitializingRoute::without_security());
        let routes = Arc::new(
            GrpcDatabaseRoutes::new([
                (DatabaseAlias::new("alpha").expect("alias"), alpha),
                (DatabaseAlias::new("beta").expect("alias"), beta),
            ])
            .expect("routes"),
        );
        let adapter = GrpcApplication::with_database_routes_and_audience(
            routes,
            GrpcRequestLimits::new(Duration::from_secs(30)).expect("request limit"),
            Audience::new("private-audience").expect("audience"),
        );

        let response = AdminService::health(
            &adapter,
            Request::new(v1::HealthRequest { request_id: None }),
        )
        .await
        .expect("process liveness")
        .into_inner();
        let Some(v1::health_response::Result::PreBootstrap(report)) = response.result else {
            panic!("unauthenticated health returned protected readiness");
        };
        assert_eq!(
            report.lifecycle,
            v1::PreBootstrapLifecycle::Unspecified as i32
        );
        assert!(report.liveness);
        assert!(!report.readiness);
        assert!(response.database_alias.is_empty());
        assert!(response.authentication_audience.is_empty());

        let mut selected = Request::new(v1::HealthRequest { request_id: None });
        selected
            .metadata_mut()
            .insert(DATABASE_METADATA_KEY, "alpha".parse().expect("metadata"));
        let status = AdminService::health(&adapter, selected)
            .await
            .expect_err("liveness cannot select a database");
        assert_eq!(status.code(), tonic::Code::Unauthenticated);
        assert!(status.details().is_empty());
    }

    #[test]
    fn initializing_route_rejects_before_fetching_security_or_authenticating() {
        let authenticator = Arc::new(CountingAuthenticator(AtomicUsize::new(0)));
        let security = CheckedGrpcSecurityContext::new(
            authenticator.clone(),
            test_authentication_context(),
            Arc::new(test_bootstrap_keys()),
        );
        let route = Arc::new(InitializingRoute::with_security(security));
        let adapter = GrpcApplication::new(
            route.clone(),
            GrpcRequestLimits::new(Duration::from_secs(30)).expect("valid request limit"),
        );
        let mut metadata = MetadataMap::new();
        metadata.insert(
            AUTHORIZATION_METADATA_KEY,
            MetadataValue::try_from(format!("Bearer {}", "A".repeat(43)))
                .expect("bounded bearer metadata"),
        );

        let status =
            match adapter.normal_invocation(ServiceOperationV1::GetEntity, &metadata, request_id())
            {
                Ok(_) => panic!("initializing route must reject normal invocation"),
                Err(status) => status,
            };

        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(
            riffdb_proto::decode_public_error(status.details()),
            Ok(PublicError::storage_unavailable())
        );
        assert_eq!(route.security_fetches.load(Ordering::SeqCst), 0);
        assert_eq!(authenticator.0.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn restore_decodes_before_all_three_exact_admission_routes() {
        let authenticator = Arc::new(CountingAuthenticator(AtomicUsize::new(0)));
        let security = CheckedGrpcSecurityContext::new(
            authenticator.clone(),
            test_authentication_context(),
            Arc::new(test_bootstrap_keys()),
        );
        let route = Arc::new(RejectingMaintenanceRoute::new(security));
        let adapter = GrpcApplication::new(
            route.clone(),
            GrpcRequestLimits::new(Duration::from_secs(30)).expect("valid request limit"),
        );
        let operation_id =
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(3, [9; 10])
                .expect("valid maintenance operation ID");
        let input_hash = offline_maintenance_input_hash(
            OfflineMaintenanceOperationKind::RestoreBackup,
            &BackupNameV1::new("nightly").expect("valid backup name"),
            OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget,
        );
        let mut request = Request::new(v1::RestoreOfflineBackupRequest {
            request_id: request_id().into_bytes().to_vec(),
            operation_id: operation_id.into_bytes().to_vec(),
            backup_name: "nightly".to_owned(),
            replacement_confirmation:
                v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget as i32,
        });
        request.metadata_mut().insert(
            AUTHORIZATION_METADATA_KEY,
            MetadataValue::try_from(format!("Bearer {}", "A".repeat(43)))
                .expect("bounded bearer metadata"),
        );

        let status = AdminService::restore_offline_backup(&adapter, request)
            .await
            .expect_err("closed exact routes reject the restore");

        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(
            route
                .ready_admissions
                .lock()
                .expect("ready admission recorder")
                .as_slice(),
            &[GrpcOfflineMaintenanceOperation::RestoreBackup {
                operation_id,
                input_hash,
            }]
        );
        assert_eq!(
            route
                .retry_admissions
                .lock()
                .expect("retry admission recorder")
                .as_slice(),
            &[(operation_id, input_hash)]
        );
        assert_eq!(
            route
                .recovery_admissions
                .lock()
                .expect("recovery admission recorder")
                .as_slice(),
            &[(operation_id, input_hash)]
        );
        assert_eq!(route.security_fetches.load(Ordering::SeqCst), 0);
        assert_eq!(authenticator.0.load(Ordering::SeqCst), 0);
    }

    // ADR-0062 Amendment 3 at the handler's own admission, which runs when
    // no pre-admission ran: without a contract, a credential the route
    // cannot authenticate, or none, gets `UNAUTHENTICATED` and no contract
    // detail, and no service is admitted that could write a receipt.
    // req: SEC-001
    #[tokio::test]
    async fn handler_admission_without_a_contract_authenticates_before_refusing() {
        let authenticator = Arc::new(CountingAuthenticator(AtomicUsize::new(0)));
        let security = CheckedGrpcSecurityContext::new(
            authenticator.clone(),
            test_authentication_context(),
            Arc::new(test_bootstrap_keys()),
        );
        let route = Arc::new(RejectingMaintenanceRoute::without_contract(security));
        let adapter = GrpcApplication::new(
            route.clone(),
            GrpcRequestLimits::new(Duration::from_secs(30)).expect("valid request limit"),
        );
        let request = || {
            Request::new(v1::CreateOfflineBackupRequest {
                request_id: request_id().into_bytes().to_vec(),
                operation_id: OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(
                    3, [9; 10],
                )
                .expect("valid maintenance operation ID")
                .into_bytes()
                .to_vec(),
                backup_name: "nightly".to_owned(),
            })
        };

        let mut unknown = request();
        unknown.metadata_mut().insert(
            AUTHORIZATION_METADATA_KEY,
            MetadataValue::try_from(format!("Bearer {}", "A".repeat(43)))
                .expect("bounded bearer metadata"),
        );
        let status = AdminService::create_offline_backup(&adapter, unknown)
            .await
            .expect_err("an unknown credential is refused");
        assert_eq!(status.code(), tonic::Code::Unauthenticated);
        assert!(status.details().is_empty(), "no contract detail");
        assert_eq!(authenticator.0.load(Ordering::SeqCst), 1);

        let status = AdminService::create_offline_backup(&adapter, request())
            .await
            .expect_err("a missing credential is refused");
        assert_eq!(status.code(), tonic::Code::Unauthenticated);
        assert!(status.details().is_empty(), "no contract detail");
        assert_eq!(
            authenticator.0.load(Ordering::SeqCst),
            1,
            "no credential reaches the authenticator"
        );
        assert_eq!(
            route
                .ready_admissions
                .lock()
                .expect("ready admission recorder")
                .as_slice(),
            &[
                GrpcOfflineMaintenanceOperation::CreateBackup,
                GrpcOfflineMaintenanceOperation::CreateBackup
            ],
            "the handler's own admission ran and admitted nothing"
        );
    }

    #[tokio::test]
    async fn malformed_restore_input_reaches_neither_admission_nor_authentication() {
        let authenticator = Arc::new(CountingAuthenticator(AtomicUsize::new(0)));
        let security = CheckedGrpcSecurityContext::new(
            authenticator.clone(),
            test_authentication_context(),
            Arc::new(test_bootstrap_keys()),
        );
        let route = Arc::new(RejectingMaintenanceRoute::new(security));
        let adapter = GrpcApplication::new(
            route.clone(),
            GrpcRequestLimits::new(Duration::from_secs(30)).expect("valid request limit"),
        );
        let operation_id =
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(3, [10; 10])
                .expect("valid maintenance operation ID");
        let mut request = Request::new(v1::RestoreOfflineBackupRequest {
            request_id: request_id().into_bytes().to_vec(),
            operation_id: operation_id.into_bytes().to_vec(),
            backup_name: "../nightly".to_owned(),
            replacement_confirmation:
                v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget as i32,
        });
        request.metadata_mut().insert(
            AUTHORIZATION_METADATA_KEY,
            MetadataValue::try_from(format!("Bearer {}", "A".repeat(43)))
                .expect("bounded bearer metadata"),
        );

        let status = AdminService::restore_offline_backup(&adapter, request)
            .await
            .expect_err("malformed input is rejected structurally");

        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(
            route
                .ready_admissions
                .lock()
                .expect("ready admission recorder")
                .is_empty()
        );
        assert!(
            route
                .retry_admissions
                .lock()
                .expect("retry admission recorder")
                .is_empty()
        );
        assert!(
            route
                .recovery_admissions
                .lock()
                .expect("recovery admission recorder")
                .is_empty()
        );
        assert_eq!(route.security_fetches.load(Ordering::SeqCst), 0);
        assert_eq!(authenticator.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn unavailable_bootstrap_rejects_before_fetching_security() {
        let authenticator = Arc::new(CountingAuthenticator(AtomicUsize::new(0)));
        let security = CheckedGrpcSecurityContext::new(
            authenticator.clone(),
            test_authentication_context(),
            Arc::new(test_bootstrap_keys()),
        );
        let route = Arc::new(InitializingRoute::with_security(security));
        let adapter = GrpcApplication::new(
            route.clone(),
            GrpcRequestLimits::new(Duration::from_secs(30)).expect("valid request limit"),
        );

        let status = adapter
            .bootstrap_security(route.as_ref())
            .expect_err("initializing bootstrap must not fetch security");

        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(route.security_fetches.load(Ordering::SeqCst), 0);
        assert_eq!(authenticator.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn bootstrap_begin_is_atomic_under_a_barrier_race() {
        const CALLERS: usize = 8;
        let route = Arc::new(AtomicBootstrapRoute::new());
        let barrier = Arc::new(Barrier::new(CALLERS + 1));
        let mut callers = Vec::with_capacity(CALLERS);
        for _ in 0..CALLERS {
            let route = Arc::clone(&route);
            let barrier = Arc::clone(&barrier);
            callers.push(thread::spawn(move || {
                barrier.wait();
                route.claim_bootstrap()
            }));
        }

        barrier.wait();
        let admitted = callers
            .into_iter()
            .map(|caller| caller.join().expect("bootstrap caller completed"))
            .filter(|admitted| *admitted)
            .count();

        assert_eq!(admitted, 1);
        assert_eq!(route.phase.load(Ordering::Acquire), 1);
    }

    #[test]
    fn bootstrap_results_have_closed_lifecycle_classifications() {
        let transition = capability_transition();
        let cases = [
            (
                Ok(CreateCapabilityResult::Bootstrap(
                    BootstrapCapabilityResult::Created(transition),
                )),
                GrpcBootstrapCompletion::Created,
            ),
            (
                Ok(CreateCapabilityResult::Bootstrap(
                    BootstrapCapabilityResult::Replayed(transition),
                )),
                GrpcBootstrapCompletion::Replayed,
            ),
            (
                Ok(CreateCapabilityResult::Bootstrap(
                    BootstrapCapabilityResult::BootstrapConflict,
                )),
                GrpcBootstrapCompletion::Conflict,
            ),
            (
                Err(PublicError::outcome_unknown().into()),
                GrpcBootstrapCompletion::OutcomeUnknown,
            ),
            (
                Err(PublicError::storage_unavailable().into()),
                GrpcBootstrapCompletion::Failed,
            ),
        ];

        for (result, expected) in cases {
            assert_eq!(classify_bootstrap_completion(&result), expected);
        }
    }

    #[test]
    fn bootstrap_completion_and_abandonment_are_fail_closed() {
        let success = AtomicBootstrapRoute::new();
        assert!(success.claim_bootstrap());
        BootstrapLifecycleGuard::new(&success).complete(GrpcBootstrapCompletion::Created);
        assert_eq!(success.phase.load(Ordering::Acquire), 2);

        let uncertain = AtomicBootstrapRoute::new();
        assert!(uncertain.claim_bootstrap());
        BootstrapLifecycleGuard::new(&uncertain).complete(GrpcBootstrapCompletion::OutcomeUnknown);
        assert_eq!(uncertain.phase.load(Ordering::Acquire), 4);

        let abandoned = AtomicBootstrapRoute::new();
        assert!(abandoned.claim_bootstrap());
        drop(BootstrapLifecycleGuard::new(&abandoned));
        assert_eq!(abandoned.phase.load(Ordering::Acquire), 4);
        assert_eq!(
            abandoned
                .completions
                .lock()
                .expect("completion lock")
                .as_slice(),
            &[GrpcBootstrapCompletion::Abandoned]
        );
    }

    fn test_authentication_context() -> AuthenticationContext {
        AuthenticationContext::new(
            DatabaseId::from_unix_milliseconds_and_random(1, [0; 10]).expect("valid database ID"),
            Environment::new("test").expect("valid environment"),
            Audience::new("grpc").expect("valid audience"),
        )
    }

    fn test_bootstrap_keys() -> CapabilityDigestKeyProvider {
        CapabilityDigestKeyProvider::parse_document(
            b"riffdb-capability-digest-keys-v1\n7:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n",
        )
        .expect("valid capability digest-key document")
    }

    fn request_id() -> RequestId {
        RequestId::from_unix_milliseconds_and_random(2, [1; 10]).expect("valid request ID")
    }

    fn capability_transition() -> CapabilityTransitionView {
        CapabilityTransitionView::new(
            CapabilityIdentityView::new(
                CapabilityId::from_unix_milliseconds_and_random(3, [2; 10])
                    .expect("valid capability ID"),
                NonZeroU64::MIN,
            ),
            AdministrationSequence::first(),
        )
    }

    fn batch_read_only_item() -> v1::ExecuteCommandBatchItem {
        v1::ExecuteCommandBatchItem {
            result: Some(v1::execute_command_batch_item::Result::Response(
                v1::ExecuteCommandResponse {
                    status: v1::execute_command_response::CompletionStatus::ExecutedReadOnly as i32,
                    commit_sequence: 0,
                    contract_version: 1,
                    plan_hash: vec![0x11; 32],
                    outcome_type: "Ok".to_owned(),
                    outcome: Some(v1::Value {
                        kind: Some(v1::value::Kind::NullValue(v1::NullValue::NullValue as i32)),
                    }),
                    provenance_uri: String::new(),
                    durability_mode: String::new(),
                    outcome_uri: None,
                    history_incarnation: 1,
                },
            )),
        }
    }

    #[test]
    fn batch_item_from_public_failure_carries_batch_operation_error() {
        let context =
            ApplicationErrorContextBuilder::new(ApplicationOperation::BatchCommand, request_id());
        let item =
            batch_item_from_service_result(Err(PublicError::overloaded().into()), &context, 1)
                .expect("capacity is application-classified");
        match item.result.expect("set") {
            v1::execute_command_batch_item::Result::Error(error) => {
                assert_eq!(
                    error.operation,
                    app_v1::ApplicationOperation::BatchCommand as i32
                );
                assert_eq!(error.code, app_v1::ApplicationErrorCode::Overloaded as i32);
            }
            v1::execute_command_batch_item::Result::Response(_) => {
                panic!("expected error arm")
            }
        }
    }

    #[test]
    fn batch_item_from_cancelled_collapses_whole_rpc() {
        let context =
            ApplicationErrorContextBuilder::new(ApplicationOperation::BatchCommand, request_id());
        let status = batch_item_from_service_result(Err(ServiceFailure::Cancelled), &context, 1)
            .expect_err("control failures collapse the batch RPC");
        assert_eq!(status.code(), tonic::Code::Cancelled);
    }

    #[test]
    fn assemble_batch_response_field_one_rule_and_ordering() {
        let success_a = batch_read_only_item();
        let mut success_b = batch_read_only_item();
        if let Some(v1::execute_command_batch_item::Result::Response(response)) =
            success_b.result.as_mut()
        {
            response.plan_hash = vec![0x22; 32];
        }
        let all_success =
            assemble_execute_batch_response(vec![success_a.clone(), success_b.clone()])
                .expect("all success");
        assert_eq!(all_success.items.len(), 2);
        assert_eq!(all_success.responses.len(), 2);
        assert_eq!(all_success.responses[0].plan_hash, vec![0x11; 32]);
        assert_eq!(all_success.responses[1].plan_hash, vec![0x22; 32]);

        let context =
            ApplicationErrorContextBuilder::new(ApplicationOperation::BatchCommand, request_id());
        let error_item = batch_item_from_service_result(
            Err(PublicError::authorization_denied().into()),
            &context,
            1,
        )
        .expect("typed application error");
        let mixed = assemble_execute_batch_response(vec![success_a, error_item, success_b])
            .expect("mixed items");
        assert_eq!(mixed.items.len(), 3);
        assert!(mixed.responses.is_empty(), "field 1 empty on any error");
        assert!(matches!(
            mixed.items[0].result,
            Some(v1::execute_command_batch_item::Result::Response(_))
        ));
        assert!(matches!(
            mixed.items[1].result,
            Some(v1::execute_command_batch_item::Result::Error(_))
        ));
        assert!(matches!(
            mixed.items[2].result,
            Some(v1::execute_command_batch_item::Result::Response(_))
        ));
    }

    #[test]
    fn assemble_batch_size_overflow_maps_to_resource_exhausted() {
        // Value documents are capped at MAX_CANONICAL_DOCUMENT_BYTES (~1 MiB
        // encoded). Leave headroom for protobuf framing so each item validates,
        // then rely on field-1 mirroring to push the assembled batch past 4 MiB.
        let payload_len = riffdb_types::MAX_CANONICAL_DOCUMENT_BYTES - 32;
        let mk = |fill: u8| v1::ExecuteCommandBatchItem {
            result: Some(v1::execute_command_batch_item::Result::Response(
                v1::ExecuteCommandResponse {
                    status: v1::execute_command_response::CompletionStatus::ExecutedReadOnly as i32,
                    commit_sequence: 0,
                    contract_version: 1,
                    plan_hash: vec![fill; 32],
                    outcome_type: "Ok".to_owned(),
                    outcome: Some(v1::Value {
                        kind: Some(v1::value::Kind::BytesValue(vec![fill; payload_len])),
                    }),
                    provenance_uri: String::new(),
                    durability_mode: String::new(),
                    outcome_uri: None,
                    history_incarnation: 1,
                },
            )),
        };
        let items = vec![mk(1), mk(2), mk(3)];
        if let Some(v1::execute_command_batch_item::Result::Response(r)) = &items[0].result {
            riffdb_proto::validate_execute_response(r).expect("per-item valid");
        }
        let status = assemble_execute_batch_response(items)
            .expect_err("legacy mirror doubling must exceed public response ceiling");
        assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status:?}");
        assert_eq!(status.message(), RESPONSE_TOO_LARGE_MESSAGE);
        assert!(status.details().is_empty());
    }

    #[test]
    fn assemble_batch_structural_defect_maps_to_emergency_internal() {
        // Invalid plan_hash (31 bytes) fails validate_execute_response inside
        // validate_public_message — not the assembler's pre-validation None guard.
        let items = vec![v1::ExecuteCommandBatchItem {
            result: Some(v1::execute_command_batch_item::Result::Response(
                v1::ExecuteCommandResponse {
                    status: v1::execute_command_response::CompletionStatus::ExecutedReadOnly as i32,
                    commit_sequence: 0,
                    contract_version: 1,
                    plan_hash: vec![0; 31],
                    outcome_type: "Ok".to_owned(),
                    outcome: Some(v1::Value {
                        kind: Some(v1::value::Kind::NullValue(v1::NullValue::NullValue as i32)),
                    }),
                    provenance_uri: String::new(),
                    durability_mode: String::new(),
                    outcome_uri: None,
                    history_incarnation: 1,
                },
            )),
        }];
        assert!(
            riffdb_proto::validate_public_message(&v1::ExecuteCommandBatchResponse {
                responses: Vec::new(),
                items: items.clone(),
            })
            .is_err()
        );
        let status = assemble_execute_batch_response(items)
            .expect_err("invalid item response must fail assembled validation");
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), crate::EMERGENCY_INTERNAL_MESSAGE);
    }
}
